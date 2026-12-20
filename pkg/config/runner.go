// Package config defines the two documents the machine runner works with: a
// runner spec (one YAML file per machine shape, kept in the calling
// repository) and a run config (the JSON document a benchmark run is
// triggered with). A run config embeds the runner spec it targets so the
// workflow input is self-contained.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Provider kinds. Adding a provider means adding a constant here, a
// provider.Provider implementation and a `<kind>:` block on RunnerSpec.
const (
	ProviderEC2   = "ec2"
	ProviderLocal = "local"
)

// Limits that apply to every runner regardless of what the spec says.
const (
	// MaxInstanceLifetime is the hard cap on how long any instance the
	// runner manages may exist. The cleanup cron terminates anything older,
	// whatever its retention says, and run configs may not ask for more.
	MaxInstanceLifetime = 6 * time.Hour
	// DefaultRetention is how long an instance is kept when the runner spec
	// does not say.
	DefaultRetention = 2 * time.Hour
	// DefaultUbuntuRelease is the Ubuntu LTS the EC2 provider launches when
	// a runner spec names no AMI.
	DefaultUbuntuRelease = "24.04"
	// DefaultEC2WorkDir is where the agent runs steps on an EC2 instance.
	DefaultEC2WorkDir = "/opt/machine-runner"
)

// Character sets for the spec fields that end up in the EC2 boot script.
// They are shell-quoted there too; the allow-lists keep the script readable
// and rule out anything that is not a path, device or user name.
var (
	safePathRE   = regexp.MustCompile(`^/[A-Za-z0-9._/-]+$`)
	safeDeviceRE = regexp.MustCompile(`^/dev/[A-Za-z0-9/_-]+$`)
	safeUserRE   = regexp.MustCompile(`^[a-z_][a-z0-9_-]{0,31}$`)
	// Filesystems the boot script knows how to make.
	allowedFilesystems = map[string]bool{"ext4": true, "xfs": true}
)

// RunnerSpec describes one machine shape: which provider creates it, how it
// is configured, how to reach it and what to run on it before a benchmark.
type RunnerSpec struct {
	// Name is the identifier used to refer to the runner from run configs and
	// in instance tags, e.g. "ec2-i4i-metal".
	Name        string `yaml:"name" json:"name"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
	// Provider is the provider kind: "ec2" or "local".
	Provider string `yaml:"provider" json:"provider"`
	// Retention is how long the instance may live after it is created. The
	// cleanup cron terminates it once this elapses even if the run that
	// created it is still going. Defaults to DefaultRetention, capped at
	// MaxInstanceLifetime.
	Retention Duration `yaml:"retention,omitempty" json:"retention,omitempty"`
	// Labels are free-form key/values copied to instance tags and the
	// exported manifest (e.g. "disk: nvme", "tier: bare-metal").
	Labels map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`

	// EC2 is required when Provider is "ec2".
	EC2 *EC2Spec `yaml:"ec2,omitempty" json:"ec2,omitempty"`
	// Local is optional when Provider is "local".
	Local *LocalSpec `yaml:"local,omitempty" json:"local,omitempty"`

	// WorkDir is where the agent runs steps on the instance. Defaults to
	// DefaultEC2WorkDir on EC2 and the instance's directory for the local
	// provider.
	WorkDir string `yaml:"workDir,omitempty" json:"workDir,omitempty"`

	// ReadyTimeout bounds how long the worker waits for the instance to
	// boot and the agent to report for the first time. Defaults to 15m.
	ReadyTimeout Duration `yaml:"readyTimeout,omitempty" json:"readyTimeout,omitempty"`

	// Bootstrap steps run on the instance before the run config's steps:
	// installing Docker, Go, cloning repos. On EC2 they run as root from
	// cloud-init.
	Bootstrap []Step `yaml:"bootstrap,omitempty" json:"bootstrap,omitempty"`
}

// EC2Spec is the EC2-specific part of a runner spec. Only region and
// instanceType are required; the provider resolves the rest from the
// account at provision time unless overridden here.
type EC2Spec struct {
	Region       string `yaml:"region" json:"region"`
	InstanceType string `yaml:"instanceType" json:"instanceType"`
	// AMI is the image to launch: an image id, or "ssm:<parameter name>"
	// for a public or private SSM parameter holding one. Empty resolves
	// the current Ubuntu LTS image for the instance type's architecture
	// (see DefaultUbuntuRelease).
	AMI string `yaml:"ami,omitempty" json:"ami,omitempty"`
	// UbuntuRelease picks the Ubuntu LTS the default AMI lookup uses, e.g.
	// "24.04". Ignored when AMI is set.
	UbuntuRelease string `yaml:"ubuntuRelease,omitempty" json:"ubuntuRelease,omitempty"`
	// SubnetID pins the subnet (and so the availability zone). Empty picks a
	// default subnet in an availability zone that offers the instance type.
	SubnetID string `yaml:"subnetId,omitempty" json:"subnetId,omitempty"`
	// SecurityGroupIDs pin the security groups. Empty uses the VPC's
	// default group; the instance needs no inbound access at all.
	SecurityGroupIDs []string `yaml:"securityGroupIds,omitempty" json:"securityGroupIds,omitempty"`
	// IAMInstanceProfile is the instance profile whose role may write the
	// run's results to the export bucket. Required: it is the only
	// credential the instance has.
	IAMInstanceProfile string `yaml:"iamInstanceProfile" json:"iamInstanceProfile"`
	// RootVolumeGiB resizes the root EBS volume; 0 keeps the AMI default.
	RootVolumeGiB int32 `yaml:"rootVolumeGiB,omitempty" json:"rootVolumeGiB,omitempty"`
	// RootVolumeType is the EBS volume type for the root volume (gp3 by
	// default when RootVolumeGiB is set).
	RootVolumeType string `yaml:"rootVolumeType,omitempty" json:"rootVolumeType,omitempty"`
	// AssociatePublicIP requests a public address so the instance can reach
	// the internet from a default VPC subnet. Defaults to true.
	AssociatePublicIP *bool `yaml:"associatePublicIp,omitempty" json:"associatePublicIp,omitempty"`
	// Disks are local (instance store) NVMe devices to format and mount at
	// boot through user data, before SSH is reachable.
	Disks []DiskSpec `yaml:"disks,omitempty" json:"disks,omitempty"`
	// UserData is an extra shell script appended to the generated user data.
	UserData string `yaml:"userData,omitempty" json:"userData,omitempty"`
	// Tags are added to the instance in addition to the runner's own tags.
	Tags map[string]string `yaml:"tags,omitempty" json:"tags,omitempty"`
}

// DiskSpec describes a local disk to format and mount when the instance
// boots.
type DiskSpec struct {
	// Device is the block device, e.g. /dev/nvme1n1.
	Device string `yaml:"device" json:"device"`
	// MountPath is where it is mounted, e.g. /mnt/nvme.
	MountPath string `yaml:"mountPath" json:"mountPath"`
	// Filesystem to create if the device has none. Defaults to ext4.
	Filesystem string `yaml:"filesystem,omitempty" json:"filesystem,omitempty"`
	// Owner is the user that ends up owning the mount point. Defaults to
	// root, which is what the agent runs as.
	Owner string `yaml:"owner,omitempty" json:"owner,omitempty"`
}

// LocalSpec is the local-provider-specific part of a runner spec.
type LocalSpec struct {
	// WorkDir is the directory instances are created under. Defaults to the
	// worker's state directory.
	WorkDir string `yaml:"workDir,omitempty" json:"workDir,omitempty"`
}

// Step is a shell script run on the instance.
type Step struct {
	Name string `yaml:"name" json:"name"`
	// Run is executed with `sh -c` (after `set -e`) in WorkDir.
	Run string `yaml:"run" json:"run"`
	// Env is exported before the script runs.
	Env map[string]string `yaml:"env,omitempty" json:"env,omitempty"`
	// WorkDir is relative to the instance's working directory unless
	// absolute. Defaults to the working directory itself.
	WorkDir string `yaml:"workDir,omitempty" json:"workDir,omitempty"`
	// Timeout bounds the step. Defaults to the enclosing run's remaining
	// budget.
	Timeout Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// ContinueOnError records a failure without failing the run.
	ContinueOnError bool `yaml:"continueOnError,omitempty" json:"continueOnError,omitempty"`
}

// Validate checks the spec and fills in defaults in place.
func (s *RunnerSpec) Validate() error {
	var errs []error

	if s.Name == "" {
		errs = append(errs, errors.New("runner name is required"))
	}

	if s.Retention == 0 {
		s.Retention = Duration(DefaultRetention)
	}
	if s.Retention.Duration() < 0 {
		errs = append(errs, fmt.Errorf("runner %q: retention must be positive", s.Name))
	}
	if s.Retention.Duration() > MaxInstanceLifetime {
		errs = append(errs, fmt.Errorf("runner %q: retention %s exceeds the maximum instance lifetime of %s", s.Name, s.Retention, MaxInstanceLifetime))
	}
	if s.ReadyTimeout == 0 {
		s.ReadyTimeout = Duration(15 * time.Minute)
	}

	switch s.Provider {
	case ProviderEC2:
		if s.EC2 == nil {
			errs = append(errs, fmt.Errorf("runner %q: ec2 block is required for the ec2 provider", s.Name))
		} else {
			errs = append(errs, s.EC2.validate(s.Name)...)
		}
		if s.WorkDir == "" {
			s.WorkDir = DefaultEC2WorkDir
		}
		if !safePathRE.MatchString(s.WorkDir) || strings.Contains(s.WorkDir, "..") {
			errs = append(errs, fmt.Errorf("runner %q: workDir %q must be an absolute path of [A-Za-z0-9._/-] without '..'", s.Name, s.WorkDir))
		}
	case ProviderLocal:
		if s.Local == nil {
			s.Local = &LocalSpec{}
		}
	case "":
		errs = append(errs, fmt.Errorf("runner %q: provider is required", s.Name))
	default:
		errs = append(errs, fmt.Errorf("runner %q: unknown provider %q (supported: %s, %s)", s.Name, s.Provider, ProviderEC2, ProviderLocal))
	}

	errs = append(errs, validateSteps(fmt.Sprintf("runner %q bootstrap", s.Name), s.Bootstrap)...)

	return errors.Join(errs...)
}

func (e *EC2Spec) validate(runner string) []error {
	var errs []error
	if e.Region == "" {
		errs = append(errs, fmt.Errorf("runner %q: ec2.region is required", runner))
	}
	if e.InstanceType == "" {
		errs = append(errs, fmt.Errorf("runner %q: ec2.instanceType is required", runner))
	}
	if e.UbuntuRelease == "" {
		e.UbuntuRelease = DefaultUbuntuRelease
	}
	if e.IAMInstanceProfile == "" {
		errs = append(errs, fmt.Errorf("runner %q: ec2.iamInstanceProfile is required (the instance writes results with its role)", runner))
	}
	if e.RootVolumeGiB < 0 {
		errs = append(errs, fmt.Errorf("runner %q: ec2.rootVolumeGiB must not be negative", runner))
	}
	if e.RootVolumeGiB > 0 && e.RootVolumeType == "" {
		e.RootVolumeType = "gp3"
	}
	if e.AssociatePublicIP == nil {
		t := true
		e.AssociatePublicIP = &t
	}
	seen := map[string]bool{}
	for i := range e.Disks {
		d := &e.Disks[i]
		if d.Device == "" {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks[%d].device is required", runner, i))
		} else if !safeDeviceRE.MatchString(d.Device) {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks[%d].device %q must be a /dev path of [A-Za-z0-9/_-]", runner, i, d.Device))
		}
		if d.MountPath == "" {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks[%d].mountPath is required", runner, i))
		} else if !safePathRE.MatchString(d.MountPath) || strings.Contains(d.MountPath, "..") {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks[%d].mountPath %q must be an absolute path of [A-Za-z0-9._/-] without '..'", runner, i, d.MountPath))
		} else if seen[d.MountPath] {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks mount path %q used twice", runner, d.MountPath))
		}
		seen[d.MountPath] = true
		if d.Filesystem == "" {
			d.Filesystem = "ext4"
		}
		if !allowedFilesystems[d.Filesystem] {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks[%d].filesystem %q is not supported (ext4, xfs)", runner, i, d.Filesystem))
		}
		if d.Owner != "" && !safeUserRE.MatchString(d.Owner) {
			errs = append(errs, fmt.Errorf("runner %q: ec2.disks[%d].owner %q must be a plain user name", runner, i, d.Owner))
		}
	}
	return errs
}

func validateSteps(where string, steps []Step) []error {
	var errs []error
	seen := map[string]bool{}
	for i, st := range steps {
		if st.Name == "" {
			errs = append(errs, fmt.Errorf("%s: steps[%d].name is required", where, i))
			continue
		}
		if strings.ContainsAny(st.Name, "/\\") {
			errs = append(errs, fmt.Errorf("%s: step name %q must not contain path separators", where, st.Name))
		}
		if seen[st.Name] {
			errs = append(errs, fmt.Errorf("%s: step name %q used twice", where, st.Name))
		}
		seen[st.Name] = true
		if strings.TrimSpace(st.Run) == "" {
			errs = append(errs, fmt.Errorf("%s: step %q has nothing to run", where, st.Name))
		}
		if st.Timeout.Duration() < 0 {
			errs = append(errs, fmt.Errorf("%s: step %q timeout must not be negative", where, st.Name))
		}
	}
	return errs
}

// LoadRunnerSpec reads and validates one runner YAML file.
func LoadRunnerSpec(path string) (*RunnerSpec, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseRunnerSpec(b)
}

// ParseRunnerSpec parses and validates a runner YAML document.
func ParseRunnerSpec(b []byte) (*RunnerSpec, error) {
	var s RunnerSpec
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("parsing runner spec: %w", err)
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

// LoadRunnerSpecs loads every *.yaml / *.yml file in dir, keyed by runner
// name.
func LoadRunnerSpecs(dir string) (map[string]*RunnerSpec, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	specs := map[string]*RunnerSpec{}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, name := range names {
		ext := filepath.Ext(name)
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		path := filepath.Join(dir, name)
		s, err := LoadRunnerSpec(path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if _, dup := specs[s.Name]; dup {
			return nil, fmt.Errorf("%s: runner %q is defined twice", path, s.Name)
		}
		specs[s.Name] = s
	}
	return specs, nil
}

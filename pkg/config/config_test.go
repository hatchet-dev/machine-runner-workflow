package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestDurationJSONAndYAML(t *testing.T) {
	type doc struct {
		D Duration `json:"d" yaml:"d"`
	}

	var fromJSON doc
	require.NoError(t, json.Unmarshal([]byte(`{"d":"90s"}`), &fromJSON))
	assert.Equal(t, 90*time.Second, fromJSON.D.Duration())

	var fromNumber doc
	require.NoError(t, json.Unmarshal([]byte(`{"d":1000000000}`), &fromNumber))
	assert.Equal(t, time.Second, fromNumber.D.Duration())

	out, err := json.Marshal(doc{D: Duration(2 * time.Hour)})
	require.NoError(t, err)
	assert.JSONEq(t, `{"d":"2h0m0s"}`, string(out))

	var fromYAML doc
	require.NoError(t, yaml.Unmarshal([]byte("d: 15m\n"), &fromYAML))
	assert.Equal(t, 15*time.Minute, fromYAML.D.Duration())

	var bad doc
	assert.Error(t, json.Unmarshal([]byte(`{"d":"soon"}`), &bad))
}

func validEC2Spec() RunnerSpec {
	return RunnerSpec{
		Name:     "ec2-test",
		Provider: ProviderEC2,
		EC2:      &EC2Spec{Region: "us-east-1", InstanceType: "i4i.metal", IAMInstanceProfile: "machine-runner"},
	}
}

func TestRunnerSpecValidateDefaults(t *testing.T) {
	s := validEC2Spec()
	require.NoError(t, s.Validate())
	assert.Equal(t, DefaultRetention, s.Retention.Duration())
	assert.Equal(t, 15*time.Minute, s.ReadyTimeout.Duration())
	assert.Equal(t, DefaultUbuntuRelease, s.EC2.UbuntuRelease)
	assert.Equal(t, DefaultEC2WorkDir, s.WorkDir)
	require.NotNil(t, s.EC2.AssociatePublicIP)
	assert.True(t, *s.EC2.AssociatePublicIP)
}

func TestRunnerSpecValidateErrors(t *testing.T) {
	cases := map[string]func(*RunnerSpec){
		"missing name":        func(s *RunnerSpec) { s.Name = "" },
		"unknown provider":    func(s *RunnerSpec) { s.Provider = "azure" },
		"missing ec2 block":   func(s *RunnerSpec) { s.EC2 = nil },
		"missing region":      func(s *RunnerSpec) { s.EC2.Region = "" },
		"missing type":        func(s *RunnerSpec) { s.EC2.InstanceType = "" },
		"missing profile":     func(s *RunnerSpec) { s.EC2.IAMInstanceProfile = "" },
		"relative workdir":    func(s *RunnerSpec) { s.WorkDir = "work" },
		"retention over cap":  func(s *RunnerSpec) { s.Retention = Duration(7 * time.Hour) },
		"duplicate step name": func(s *RunnerSpec) { s.Bootstrap = []Step{{Name: "a", Run: "x"}, {Name: "a", Run: "y"}} },
		"empty step":          func(s *RunnerSpec) { s.Bootstrap = []Step{{Name: "a", Run: "  "}} },
		"duplicate mount": func(s *RunnerSpec) {
			s.EC2.Disks = []DiskSpec{{Device: "/dev/a", MountPath: "/m"}, {Device: "/dev/b", MountPath: "/m"}}
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := validEC2Spec()
			mutate(&s)
			assert.Error(t, s.Validate())
		})
	}
}

func TestLocalRunnerNeedsNoBlocks(t *testing.T) {
	s := RunnerSpec{Name: "laptop", Provider: ProviderLocal}
	require.NoError(t, s.Validate())
	require.NotNil(t, s.Local)
}

func validRunConfig() RunConfig {
	return RunConfig{
		Name:   "bench",
		Runner: validEC2Spec(),
		Steps:  []Step{{Name: "run", Run: "echo hi"}},
		Export: ExportConfig{Kind: ExportS3, S3: &S3Export{Bucket: "b", Prefix: "/p/"}},
	}
}

func TestRunConfigValidate(t *testing.T) {
	c := validRunConfig()
	require.NoError(t, c.Validate())
	assert.Equal(t, DefaultRetention, c.Timeout.Duration(), "timeout defaults to the runner's retention")
	assert.Equal(t, "p", c.Export.S3.Prefix, "prefix slashes are trimmed")
	assert.Equal(t, "us-east-1", c.Export.S3.Region, "the export region follows the instance's region so the agent needs none in its environment")

	c = validRunConfig()
	c.Export = ExportConfig{}
	assert.ErrorContains(t, c.Validate(), "export.kind is required")

	c = validRunConfig()
	c.Export = ExportConfig{Kind: ExportFS, FS: &FSExport{Dir: "/tmp/x"}}
	assert.ErrorContains(t, c.Validate(), "require the s3 exporter")

	c = validRunConfig()
	c.Runner = RunnerSpec{Name: "laptop", Provider: ProviderLocal}
	c.Export = ExportConfig{Kind: ExportFS, FS: &FSExport{Dir: "/tmp/x"}}
	require.NoError(t, c.Validate())
}

func TestRunConfigValidateErrors(t *testing.T) {
	cases := map[string]func(*RunConfig){
		"missing name":            func(c *RunConfig) { c.Name = "" },
		"name with slash":         func(c *RunConfig) { c.Name = "a/b" },
		"no steps":                func(c *RunConfig) { c.Steps = nil },
		"timeout over cap":        func(c *RunConfig) { c.Timeout = Duration(7 * time.Hour) },
		"timeout over retention":  func(c *RunConfig) { c.Runner.Retention = Duration(time.Hour); c.Timeout = Duration(2 * time.Hour) },
		"s3 without bucket":       func(c *RunConfig) { c.Export = ExportConfig{Kind: ExportS3} },
		"fs without dir":          func(c *RunConfig) { c.Export = ExportConfig{Kind: ExportFS} },
		"unknown export":          func(c *RunConfig) { c.Export = ExportConfig{Kind: "gcs"} },
		"empty artifact":          func(c *RunConfig) { c.Artifacts = []string{" "} },
		"input without key":       func(c *RunConfig) { c.Inputs = []Input{{Dest: "x"}} },
		"input escaping workdir":  func(c *RunConfig) { c.Inputs = []Input{{Key: "k", Dest: "../x"}} },
		"invalid embedded runner": func(c *RunConfig) { c.Runner.Provider = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := validRunConfig()
			mutate(&c)
			assert.Error(t, c.Validate())
		})
	}
}

func TestLoadRunnerSpecsAndRunConfig(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(`
name: a
provider: local
retention: 1h
bootstrap:
  - name: hello
    run: echo hello
`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "b.yml"), []byte(`
name: b
provider: ec2
labels: {disk: nvme}
ec2:
  region: us-east-1
  instanceType: i4i.metal
  iamInstanceProfile: machine-runner
  disks:
    - device: /dev/nvme1n1
      mountPath: /mnt/nvme
`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "README.md"), []byte("not yaml"), 0o644))

	specs, err := LoadRunnerSpecs(dir)
	require.NoError(t, err)
	require.Len(t, specs, 2)
	assert.Equal(t, time.Hour, specs["a"].Retention.Duration())
	assert.Equal(t, "ext4", specs["b"].EC2.Disks[0].Filesystem)

	// unknown fields are rejected so typos do not silently disappear
	require.NoError(t, os.WriteFile(filepath.Join(dir, "c.yaml"), []byte("name: c\nprovider: local\nretenshun: 1h\n"), 0o644))
	_, err = LoadRunnerSpecs(dir)
	assert.ErrorContains(t, err, "retenshun")
	require.NoError(t, os.Remove(filepath.Join(dir, "c.yaml")))

	// duplicate names across files are rejected
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dup.yaml"), []byte("name: a\nprovider: local\n"), 0o644))
	_, err = LoadRunnerSpecs(dir)
	assert.ErrorContains(t, err, "defined twice")

	cfgPath := filepath.Join(dir, "run.json")
	require.NoError(t, os.WriteFile(cfgPath, []byte(`{"name":"x","runner":{"name":"b"},"steps":[{"name":"s","run":"true"}],"export":{"kind":"s3","s3":{"bucket":"b"}}}`), 0o644))
	cfg, err := LoadRunConfig(cfgPath)
	require.NoError(t, err)
	assert.Error(t, cfg.Validate(), "a runner reference alone is not a valid runner")
	cfg.ApplyRunner(*specs["b"])
	require.NoError(t, cfg.Validate())
	assert.Equal(t, "nvme", cfg.Runner.Labels["disk"])

	_, err = ParseRunConfig([]byte(`{"name":"x","stepz":[]}`))
	assert.ErrorContains(t, err, "stepz")
}

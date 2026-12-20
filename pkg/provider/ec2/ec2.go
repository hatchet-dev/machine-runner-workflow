// Package ec2 provisions EC2 instances. It talks to AWS through the narrow
// API interfaces so the whole provider can run against the in-memory Fake in
// tests and in mock mode.
//
// A runner spec only has to name a region, an instance type and an instance
// profile. At provision time the provider resolves the AMI (current Ubuntu
// LTS for the instance type's architecture, from the public SSM parameters)
// and a default subnet in an availability zone that offers the instance
// type. The instance needs no inbound access: its user data fetches the
// agent and the plan from presigned URLs, runs the agent, and shuts the
// machine down (which terminates it).
package ec2

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

// API is the subset of the EC2 client the provider uses. *ec2.Client
// satisfies it; so does *Fake.
type API interface {
	RunInstances(ctx context.Context, params *awsec2.RunInstancesInput, optFns ...func(*awsec2.Options)) (*awsec2.RunInstancesOutput, error)
	DescribeInstances(ctx context.Context, params *awsec2.DescribeInstancesInput, optFns ...func(*awsec2.Options)) (*awsec2.DescribeInstancesOutput, error)
	TerminateInstances(ctx context.Context, params *awsec2.TerminateInstancesInput, optFns ...func(*awsec2.Options)) (*awsec2.TerminateInstancesOutput, error)
	DescribeInstanceTypes(ctx context.Context, params *awsec2.DescribeInstanceTypesInput, optFns ...func(*awsec2.Options)) (*awsec2.DescribeInstanceTypesOutput, error)
	DescribeInstanceTypeOfferings(ctx context.Context, params *awsec2.DescribeInstanceTypeOfferingsInput, optFns ...func(*awsec2.Options)) (*awsec2.DescribeInstanceTypeOfferingsOutput, error)
	DescribeSubnets(ctx context.Context, params *awsec2.DescribeSubnetsInput, optFns ...func(*awsec2.Options)) (*awsec2.DescribeSubnetsOutput, error)
}

// SSMAPI is the subset of the SSM client the provider uses, to resolve AMI
// ids from parameters.
type SSMAPI interface {
	GetParameter(ctx context.Context, params *awsssm.GetParameterInput, optFns ...func(*awsssm.Options)) (*awsssm.GetParameterOutput, error)
}

// ClientFactory returns an EC2 client for a region. Runner specs name their
// region, so one provider serves every region.
type ClientFactory func(region string) API

// SSMClientFactory returns an SSM client for a region.
type SSMClientFactory func(region string) SSMAPI

// Provider is the EC2 implementation of provider.Provider.
type Provider struct {
	clients ClientFactory
	ssm     SSMClientFactory
	boot    provider.BootFunc
	// regions are scanned by List and Sweep. Instances are only ever
	// created in a runner spec's region, so this is the set of regions
	// runner specs use.
	regions []string
	now     func() time.Time

	mu sync.Mutex
	// regionOf remembers which region an instance was created in so
	// Describe and Terminate do not have to scan every region.
	regionOf map[string]string
	// amiCache remembers resolved AMI parameters per region for the
	// process lifetime; Ubuntu publishes new images rarely and a run should
	// not change image between a provision retry and the next.
	amiCache map[string]string
}

// Option configures the provider.
type Option func(*Provider)

// WithClock overrides the clock, for tests.
func WithClock(now func() time.Time) Option {
	return func(p *Provider) { p.now = now }
}

// WithSSM sets the SSM client factory used to resolve AMIs. Without it,
// runner specs must set ec2.ami to an image id.
func WithSSM(f SSMClientFactory) Option {
	return func(p *Provider) { p.ssm = f }
}

// WithBoot makes the provider call f after RunInstances, for mock mode
// where no machine boots. Real EC2 instances boot from their user data.
func WithBoot(f provider.BootFunc) Option {
	return func(p *Provider) { p.boot = f }
}

// New returns an EC2 provider. regions are the regions List scans for
// managed instances.
func New(clients ClientFactory, regions []string, opts ...Option) *Provider {
	p := &Provider{
		clients:  clients,
		regions:  regions,
		now:      time.Now,
		regionOf: map[string]string{},
		amiCache: map[string]string{},
	}
	for _, o := range opts {
		o(p)
	}
	return p
}

// Kind implements provider.Provider.
func (p *Provider) Kind() string { return config.ProviderEC2 }

// scansRegion reports whether region is one List and Cleanup look at.
func (p *Provider) scansRegion(region string) bool {
	for _, r := range p.regions {
		if r == region {
			return true
		}
	}
	return false
}

// Provision implements provider.Provider.
func (p *Provider) Provision(ctx context.Context, req provider.ProvisionRequest) (*provider.Instance, error) {
	spec := req.Runner.EC2
	if spec == nil {
		return nil, errors.New("ec2 runner has no ec2 block")
	}
	// an instance outside the regions this provider scans would be invisible
	// to List and so to the cleanup cron; refuse to create one
	if !p.scansRegion(spec.Region) {
		return nil, fmt.Errorf("ec2 region %q is not one of the worker's regions (%s); add it to --regions or pick another runner", spec.Region, strings.Join(p.regions, ", "))
	}
	client := p.clients(spec.Region)
	tags := req.ManagedTags(p.now())
	for k, v := range spec.Tags {
		if !strings.HasPrefix(k, provider.TagPrefix) {
			tags[k] = v
		}
	}

	if req.PlanURL == "" || req.AgentURL == nil {
		return nil, errors.New("ec2 provisioning needs a plan URL and an agent URL for the instance to boot from")
	}

	// a retried provision (the first attempt died after RunInstances) finds
	// the instance it launched by its run id tag instead of launching a
	// second one
	if existing, err := p.findByRunID(ctx, client, spec.Region, req.RunID); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}

	res, err := p.resolve(ctx, client, spec)
	if err != nil {
		return nil, err
	}
	agent, err := req.AgentURL(ctx, "linux", res.arch)
	if err != nil {
		return nil, fmt.Errorf("agent URL for linux/%s: %w", res.arch, err)
	}

	in := &awsec2.RunInstancesInput{
		ImageId:      aws.String(res.ami),
		InstanceType: types.InstanceType(spec.InstanceType),
		MinCount:     aws.Int32(1),
		MaxCount:     aws.Int32(1),
		// the run id makes a retried provision idempotent on the AWS side
		ClientToken: aws.String("machine-runner-" + req.RunID),
		// the boot script shuts the machine down when the agent is done;
		// this turns that into a termination
		InstanceInitiatedShutdownBehavior: types.ShutdownBehaviorTerminate,
		IamInstanceProfile:                &types.IamInstanceProfileSpecification{Name: aws.String(spec.IAMInstanceProfile)},
		NetworkInterfaces: []types.InstanceNetworkInterfaceSpecification{{
			DeviceIndex:              aws.Int32(0),
			SubnetId:                 aws.String(res.subnetID),
			Groups:                   spec.SecurityGroupIDs,
			AssociatePublicIpAddress: spec.AssociatePublicIP,
		}},
		TagSpecifications: []types.TagSpecification{
			{ResourceType: types.ResourceTypeInstance, Tags: toTags(tags)},
			{ResourceType: types.ResourceTypeVolume, Tags: toTags(tags)},
		},
		UserData: aws.String(base64.StdEncoding.EncodeToString([]byte(UserData(spec, req.Runner.WorkDir, agent, req.PlanURL, req.PlanSHA256, req.BootLogURL)))),
	}
	if spec.RootVolumeGiB > 0 {
		in.BlockDeviceMappings = []types.BlockDeviceMapping{{
			// the root device name depends on the AMI; /dev/sda1 is what
			// the Ubuntu images use
			DeviceName: aws.String("/dev/sda1"),
			Ebs: &types.EbsBlockDevice{
				VolumeSize:          aws.Int32(spec.RootVolumeGiB),
				VolumeType:          types.VolumeType(spec.RootVolumeType),
				DeleteOnTermination: aws.Bool(true),
			},
		}}
	}

	out, err := client.RunInstances(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("ec2 RunInstances (%s, %s, %s): %w", spec.Region, spec.InstanceType, res.zone, err)
	}
	if len(out.Instances) == 0 || out.Instances[0].InstanceId == nil {
		return nil, errors.New("ec2 RunInstances returned no instance")
	}

	inst := fromAWS(out.Instances[0], spec.Region)
	p.mu.Lock()
	p.regionOf[inst.ID] = spec.Region
	p.mu.Unlock()
	if p.boot != nil {
		p.boot(context.WithoutCancel(ctx), inst, req)
	}
	return inst, nil
}

func (p *Provider) findByRunID(ctx context.Context, client API, region, runID string) (*provider.Instance, error) {
	out, err := client.DescribeInstances(ctx, &awsec2.DescribeInstancesInput{
		Filters: []types.Filter{
			{Name: aws.String("tag:" + provider.TagRunID), Values: []string{runID}},
			{Name: aws.String("instance-state-name"), Values: []string{"pending", "running", "stopping", "stopped"}},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("ec2 DescribeInstances by run id (%s): %w", region, err)
	}
	for _, r := range out.Reservations {
		for _, i := range r.Instances {
			return fromAWS(i, region), nil
		}
	}
	return nil, nil
}

// Describe implements provider.Provider.
func (p *Provider) Describe(ctx context.Context, id string) (*provider.Instance, error) {
	for _, region := range p.candidateRegions(id) {
		out, err := p.clients(region).DescribeInstances(ctx, &awsec2.DescribeInstancesInput{InstanceIds: []string{id}})
		if err != nil {
			if isNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("ec2 DescribeInstances %s (%s): %w", id, region, err)
		}
		for _, r := range out.Reservations {
			for _, i := range r.Instances {
				if aws.ToString(i.InstanceId) == id {
					p.mu.Lock()
					p.regionOf[id] = region
					p.mu.Unlock()
					return fromAWS(i, region), nil
				}
			}
		}
	}
	return nil, provider.ErrNotFound
}

// List implements provider.Provider. It returns every instance tagged as
// managed in the configured regions, terminated ones included (EC2 shows them
// for about an hour).
func (p *Provider) List(ctx context.Context) ([]*provider.Instance, error) {
	var all []*provider.Instance
	for _, region := range p.regions {
		client := p.clients(region)
		in := &awsec2.DescribeInstancesInput{
			Filters: []types.Filter{{Name: aws.String("tag:" + provider.TagManaged), Values: []string{"true"}}},
		}
		for {
			out, err := client.DescribeInstances(ctx, in)
			if err != nil {
				return all, fmt.Errorf("ec2 DescribeInstances (%s): %w", region, err)
			}
			for _, r := range out.Reservations {
				for _, i := range r.Instances {
					inst := fromAWS(i, region)
					p.mu.Lock()
					p.regionOf[inst.ID] = region
					p.mu.Unlock()
					all = append(all, inst)
				}
			}
			if out.NextToken == nil || *out.NextToken == "" {
				break
			}
			in.NextToken = out.NextToken
		}
	}
	return all, nil
}

// Terminate implements provider.Provider.
func (p *Provider) Terminate(ctx context.Context, id string) error {
	var lastErr error
	for _, region := range p.candidateRegions(id) {
		_, err := p.clients(region).TerminateInstances(ctx, &awsec2.TerminateInstancesInput{InstanceIds: []string{id}})
		if err == nil {
			return nil
		}
		if isNotFound(err) {
			lastErr = err
			continue
		}
		return fmt.Errorf("ec2 TerminateInstances %s (%s): %w", id, region, err)
	}
	if lastErr != nil && isNotFound(lastErr) {
		return nil
	}
	return lastErr
}

func (p *Provider) candidateRegions(id string) []string {
	p.mu.Lock()
	r, ok := p.regionOf[id]
	p.mu.Unlock()
	if ok {
		out := []string{r}
		for _, other := range p.regions {
			if other != r {
				out = append(out, other)
			}
		}
		return out
	}
	return p.regions
}

func errorCode(err error) string {
	var ae interface{ ErrorCode() string }
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

func isNotFound(err error) bool {
	switch errorCode(err) {
	case "InvalidInstanceID.NotFound", "InvalidInstanceID.Malformed":
		return true
	}
	return false
}

func toTags(m map[string]string) []types.Tag {
	out := make([]types.Tag, 0, len(m))
	for k, v := range m {
		out = append(out, types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return out
}

func fromAWS(i types.Instance, region string) *provider.Instance {
	tags := map[string]string{}
	for _, t := range i.Tags {
		tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
	}
	inst := &provider.Instance{
		ID:        aws.ToString(i.InstanceId),
		Provider:  config.ProviderEC2,
		State:     mapState(i.State),
		Address:   firstNonEmpty(aws.ToString(i.PublicIpAddress), aws.ToString(i.PublicDnsName), aws.ToString(i.PrivateIpAddress)),
		Region:    region,
		Type:      string(i.InstanceType),
		Tags:      tags,
		ExpiresAt: provider.ParseExpiresAt(tags),
	}
	if i.Placement != nil {
		inst.Zone = aws.ToString(i.Placement.AvailabilityZone)
	}
	if i.LaunchTime != nil {
		inst.LaunchedAt = *i.LaunchTime
	}
	return inst
}

func mapState(s *types.InstanceState) provider.State {
	if s == nil {
		return provider.StateUnknown
	}
	switch s.Name {
	case types.InstanceStateNamePending:
		return provider.StatePending
	case types.InstanceStateNameRunning:
		return provider.StateRunning
	case types.InstanceStateNameShuttingDown, types.InstanceStateNameStopping:
		return provider.StateStopping
	case types.InstanceStateNameTerminated:
		return provider.StateTerminated
	case types.InstanceStateNameStopped:
		// a stopped instance still holds its EBS volumes and its NVMe data
		// is gone anyway; treat it as alive so cleanup terminates it
		return provider.StateUnknown
	default:
		return provider.StateUnknown
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// resolved is what RunInstances needs that the spec may have left out.
type resolved struct {
	ami      string
	arch     string
	subnetID string
	zone     string
}

func (p *Provider) resolve(ctx context.Context, client API, spec *config.EC2Spec) (*resolved, error) {
	r := &resolved{}
	var err error
	// the architecture picks both the default image and the agent binary
	if r.arch, err = p.architecture(ctx, client, spec.InstanceType); err != nil {
		return nil, err
	}
	if r.ami, err = p.resolveAMI(ctx, client, spec, r.arch); err != nil {
		return nil, err
	}
	if r.subnetID, r.zone, err = p.resolveSubnet(ctx, client, spec); err != nil {
		return nil, err
	}
	return r, nil
}

// UbuntuAMIParameter is the public SSM parameter Canonical publishes for
// the current image of an Ubuntu release, per region.
func UbuntuAMIParameter(release, arch string) string {
	return fmt.Sprintf("/aws/service/canonical/ubuntu/server/%s/stable/current/%s/hvm/ebs-gp3/ami-id", release, arch)
}

func (p *Provider) resolveAMI(ctx context.Context, client API, spec *config.EC2Spec, arch string) (string, error) {
	var param string
	switch {
	case strings.HasPrefix(spec.AMI, "ssm:"):
		param = strings.TrimPrefix(spec.AMI, "ssm:")
	case spec.AMI != "":
		return spec.AMI, nil
	default:
		release := spec.UbuntuRelease
		if release == "" {
			release = config.DefaultUbuntuRelease
		}
		param = UbuntuAMIParameter(release, arch)
	}

	cacheKey := spec.Region + " " + param
	p.mu.Lock()
	ami, ok := p.amiCache[cacheKey]
	p.mu.Unlock()
	if ok {
		return ami, nil
	}

	if p.ssm == nil {
		return "", fmt.Errorf("resolving AMI from SSM parameter %s: no SSM client configured; set ec2.ami to an image id", param)
	}
	out, err := p.ssm(spec.Region).GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String(param)})
	if err != nil {
		return "", fmt.Errorf("resolving AMI from SSM parameter %s (%s): %w", param, spec.Region, err)
	}
	if out.Parameter == nil || aws.ToString(out.Parameter.Value) == "" {
		return "", fmt.Errorf("SSM parameter %s (%s) has no value", param, spec.Region)
	}
	ami = aws.ToString(out.Parameter.Value)
	p.mu.Lock()
	p.amiCache[cacheKey] = ami
	p.mu.Unlock()
	return ami, nil
}

// architecture maps an instance type to the Ubuntu image architecture name.
func (p *Provider) architecture(ctx context.Context, client API, instanceType string) (string, error) {
	out, err := client.DescribeInstanceTypes(ctx, &awsec2.DescribeInstanceTypesInput{InstanceTypes: []types.InstanceType{types.InstanceType(instanceType)}})
	if err != nil {
		return "", fmt.Errorf("ec2 DescribeInstanceTypes %s: %w", instanceType, err)
	}
	for _, it := range out.InstanceTypes {
		if it.ProcessorInfo == nil {
			continue
		}
		for _, a := range it.ProcessorInfo.SupportedArchitectures {
			switch a {
			case types.ArchitectureTypeX8664:
				return "amd64", nil
			case types.ArchitectureTypeArm64:
				return "arm64", nil
			}
		}
	}
	return "", fmt.Errorf("instance type %s: no supported architecture found (is the type offered in this region?)", instanceType)
}

func (p *Provider) resolveSubnet(ctx context.Context, client API, spec *config.EC2Spec) (subnetID, zone string, err error) {
	if spec.SubnetID != "" {
		out, err := client.DescribeSubnets(ctx, &awsec2.DescribeSubnetsInput{SubnetIds: []string{spec.SubnetID}})
		if err != nil {
			return "", "", fmt.Errorf("ec2 DescribeSubnets %s: %w", spec.SubnetID, err)
		}
		if len(out.Subnets) == 0 {
			return "", "", fmt.Errorf("subnet %s not found in %s", spec.SubnetID, spec.Region)
		}
		return aws.ToString(out.Subnets[0].SubnetId), aws.ToString(out.Subnets[0].AvailabilityZone), nil
	}

	offered, err := p.zonesOffering(ctx, client, spec.InstanceType)
	if err != nil {
		return "", "", err
	}
	if len(offered) == 0 {
		return "", "", fmt.Errorf("instance type %s is not offered in any availability zone of %s", spec.InstanceType, spec.Region)
	}

	out, err := client.DescribeSubnets(ctx, &awsec2.DescribeSubnetsInput{
		Filters: []types.Filter{{Name: aws.String("default-for-az"), Values: []string{"true"}}},
	})
	if err != nil {
		return "", "", fmt.Errorf("ec2 DescribeSubnets (default subnets, %s): %w", spec.Region, err)
	}
	if len(out.Subnets) == 0 {
		return "", "", fmt.Errorf("%s has no default VPC subnets; set ec2.subnetId on the runner", spec.Region)
	}

	// deterministic: the first default subnet, by zone name, in a zone that
	// offers the type
	subnets := out.Subnets
	sort.Slice(subnets, func(i, j int) bool {
		return aws.ToString(subnets[i].AvailabilityZone) < aws.ToString(subnets[j].AvailabilityZone)
	})
	for _, s := range subnets {
		if offered[aws.ToString(s.AvailabilityZone)] {
			return aws.ToString(s.SubnetId), aws.ToString(s.AvailabilityZone), nil
		}
	}
	zones := make([]string, 0, len(offered))
	for z := range offered {
		zones = append(zones, z)
	}
	sort.Strings(zones)
	return "", "", fmt.Errorf("instance type %s is offered in %s but the default VPC has no subnet there; set ec2.subnetId on the runner", spec.InstanceType, strings.Join(zones, ", "))
}

func (p *Provider) zonesOffering(ctx context.Context, client API, instanceType string) (map[string]bool, error) {
	zones := map[string]bool{}
	in := &awsec2.DescribeInstanceTypeOfferingsInput{
		LocationType: types.LocationTypeAvailabilityZone,
		Filters:      []types.Filter{{Name: aws.String("instance-type"), Values: []string{instanceType}}},
	}
	for {
		out, err := client.DescribeInstanceTypeOfferings(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("ec2 DescribeInstanceTypeOfferings %s: %w", instanceType, err)
		}
		for _, o := range out.InstanceTypeOfferings {
			zones[aws.ToString(o.Location)] = true
		}
		if out.NextToken == nil || *out.NextToken == "" {
			return zones, nil
		}
		in.NextToken = out.NextToken
	}
}

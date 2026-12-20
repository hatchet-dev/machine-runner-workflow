package ec2

import (
	"context"
	"encoding/base64"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"
)

// Fake is an in-memory EC2 + SSM API for tests and mock mode. Instances
// start pending and become running after ReadyAfter; terminating moves them
// to shutting-down, then terminated on the next describe. Out of the box it
// describes an account with one default VPC subnet per configured zone,
// offers every instance type everywhere as x86_64, and answers any Ubuntu
// AMI parameter, so a spec with only region + instanceType provisions.
type Fake struct {
	mu sync.Mutex
	// Region is reported in every instance's availability zone.
	Region string
	// ReadyAfter is how long an instance stays pending.
	ReadyAfter time.Duration
	// Now is the clock; defaults to time.Now.
	Now func() time.Time
	// RunErr, when set, is returned from RunInstances (to test failures).
	RunErr error
	// DescribeErr, when set, is returned from DescribeInstances.
	DescribeErr error

	// Zones are the availability zones with a default subnet. Defaults to
	// Region+"a" and Region+"b".
	Zones []string
	// Offerings restricts where instance types are offered: type -> zones.
	// Types not listed are offered in every zone.
	Offerings map[string][]string
	// Architectures maps instance types to their architecture. Types not
	// listed are x86_64.
	Architectures map[string]types.ArchitectureType
	// Parameters are SSM parameter values. Unlisted Ubuntu AMI parameters
	// resolve to "ami-fake-<arch>".
	Parameters map[string]string
	// NoDefaultVPC makes the account look like one without default subnets.
	NoDefaultVPC bool

	seq       int
	instances map[string]*fakeInstance
	// Calls records every API call by name, for assertions.
	Calls []string
}

type fakeInstance struct {
	id          string
	launchedAt  time.Time
	terminating *time.Time
	terminated  bool
	input       awsec2.RunInstancesInput
	tags        map[string]string
	address     string
	zone        string
}

// NewFake returns an empty fake for region.
func NewFake(region string) *Fake {
	return &Fake{
		Region:    region,
		Now:       time.Now,
		instances: map[string]*fakeInstance{},
	}
}

// Factory returns a ClientFactory handing out this fake for any region.
func (f *Fake) Factory() ClientFactory {
	return func(string) API { return f }
}

// SSMFactory returns an SSMClientFactory handing out this fake for any
// region.
func (f *Fake) SSMFactory() SSMClientFactory {
	return func(string) SSMAPI { return f }
}

func (f *Fake) zones() []string {
	if len(f.Zones) > 0 {
		return f.Zones
	}
	return []string{f.Region + "a", f.Region + "b"}
}

func (f *Fake) vpcID() string { return "vpc-fake" }

func (f *Fake) subnetID(zone string) string { return "subnet-fake-" + zone }

// UserData returns the decoded user data an instance was launched with.
func (f *Fake) UserData(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, ok := f.instances[id]
	if !ok || i.input.UserData == nil {
		return ""
	}
	b, err := base64.StdEncoding.DecodeString(*i.input.UserData)
	if err != nil {
		return ""
	}
	return string(b)
}

// Input returns the RunInstances input an instance was launched with.
func (f *Fake) Input(id string) (awsec2.RunInstancesInput, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, ok := f.instances[id]
	if !ok {
		return awsec2.RunInstancesInput{}, false
	}
	return i.input, true
}

// Add inserts an instance directly, for tests that need pre-existing
// instances with a given launch time and tags.
func (f *Fake) Add(id string, launchedAt time.Time, tags map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := map[string]string{}
	for k, v := range tags {
		t[k] = v
	}
	f.instances[id] = &fakeInstance{id: id, launchedAt: launchedAt, tags: t, address: fakeAddress(len(f.instances) + 1), zone: f.zones()[0]}
}

// Alive returns the ids of instances that are not terminated, sorted by id.
func (f *Fake) Alive() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for id, i := range f.instances {
		if !i.terminated && i.terminating == nil {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func (f *Fake) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

func fakeAddress(n int) string {
	return fmt.Sprintf("10.0.%d.%d", n/256, n%256)
}

func notFound(code, msg string) error {
	return &smithy.GenericAPIError{Code: code, Message: msg}
}

// RunInstances implements API.
func (f *Fake) RunInstances(_ context.Context, in *awsec2.RunInstancesInput, _ ...func(*awsec2.Options)) (*awsec2.RunInstancesOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "RunInstances")
	if f.RunErr != nil {
		return nil, f.RunErr
	}
	if in.ImageId == nil || *in.ImageId == "" {
		return nil, notFound("InvalidAMIID.Malformed", "missing image id")
	}
	if in.IamInstanceProfile == nil || aws.ToString(in.IamInstanceProfile.Name) == "" {
		return nil, notFound("InvalidParameterValue", "an instance profile is required")
	}
	zone := f.zones()[0]
	if len(in.NetworkInterfaces) > 0 && in.NetworkInterfaces[0].SubnetId != nil {
		sid := *in.NetworkInterfaces[0].SubnetId
		found := false
		for _, z := range f.zones() {
			if f.subnetID(z) == sid {
				zone, found = z, true
			}
		}
		if !found {
			return nil, notFound("InvalidSubnetID.NotFound", "The subnet ID '"+sid+"' does not exist")
		}
	}

	// ClientToken makes a retry return the existing instance
	if in.ClientToken != nil {
		for _, i := range f.instances {
			if i.input.ClientToken != nil && *i.input.ClientToken == *in.ClientToken {
				return &awsec2.RunInstancesOutput{Instances: []types.Instance{f.toAWS(i)}}, nil
			}
		}
	}

	f.seq++
	id := fmt.Sprintf("i-fake%08d", f.seq)
	tags := map[string]string{}
	for _, ts := range in.TagSpecifications {
		if ts.ResourceType != types.ResourceTypeInstance {
			continue
		}
		for _, t := range ts.Tags {
			tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
		}
	}
	i := &fakeInstance{id: id, launchedAt: f.now(), input: *in, tags: tags, address: fakeAddress(f.seq), zone: zone}
	f.instances[id] = i
	return &awsec2.RunInstancesOutput{Instances: []types.Instance{f.toAWS(i)}}, nil
}

// DescribeInstances implements API.
func (f *Fake) DescribeInstances(_ context.Context, in *awsec2.DescribeInstancesInput, _ ...func(*awsec2.Options)) (*awsec2.DescribeInstancesOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "DescribeInstances")
	if f.DescribeErr != nil {
		return nil, f.DescribeErr
	}

	var matched []types.Instance
	if len(in.InstanceIds) > 0 {
		for _, id := range in.InstanceIds {
			i, ok := f.instances[id]
			if !ok {
				return nil, notFound("InvalidInstanceID.NotFound", "The instance ID '"+id+"' does not exist")
			}
			if f.matches(i, in.Filters) {
				matched = append(matched, f.toAWS(i))
			}
		}
	} else {
		ids := make([]string, 0, len(f.instances))
		for id := range f.instances {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			if i := f.instances[id]; f.matches(i, in.Filters) {
				matched = append(matched, f.toAWS(i))
			}
		}
	}

	out := &awsec2.DescribeInstancesOutput{}
	if len(matched) > 0 {
		out.Reservations = []types.Reservation{{Instances: matched}}
	}
	return out, nil
}

// TerminateInstances implements API.
func (f *Fake) TerminateInstances(_ context.Context, in *awsec2.TerminateInstancesInput, _ ...func(*awsec2.Options)) (*awsec2.TerminateInstancesOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "TerminateInstances")
	out := &awsec2.TerminateInstancesOutput{}
	for _, id := range in.InstanceIds {
		i, ok := f.instances[id]
		if !ok {
			return nil, notFound("InvalidInstanceID.NotFound", "The instance ID '"+id+"' does not exist")
		}
		if i.terminating == nil {
			now := f.now()
			i.terminating = &now
		}
		out.TerminatingInstances = append(out.TerminatingInstances, types.InstanceStateChange{
			InstanceId:   aws.String(id),
			CurrentState: &types.InstanceState{Name: types.InstanceStateNameShuttingDown},
		})
	}
	return out, nil
}

// DescribeInstanceTypes implements API.
func (f *Fake) DescribeInstanceTypes(_ context.Context, in *awsec2.DescribeInstanceTypesInput, _ ...func(*awsec2.Options)) (*awsec2.DescribeInstanceTypesOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "DescribeInstanceTypes")
	out := &awsec2.DescribeInstanceTypesOutput{}
	for _, it := range in.InstanceTypes {
		arch := types.ArchitectureTypeX8664
		if a, ok := f.Architectures[string(it)]; ok {
			arch = a
		}
		out.InstanceTypes = append(out.InstanceTypes, types.InstanceTypeInfo{
			InstanceType:  it,
			ProcessorInfo: &types.ProcessorInfo{SupportedArchitectures: []types.ArchitectureType{arch}},
		})
	}
	return out, nil
}

// DescribeInstanceTypeOfferings implements API.
func (f *Fake) DescribeInstanceTypeOfferings(_ context.Context, in *awsec2.DescribeInstanceTypeOfferingsInput, _ ...func(*awsec2.Options)) (*awsec2.DescribeInstanceTypeOfferingsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "DescribeInstanceTypeOfferings")
	out := &awsec2.DescribeInstanceTypeOfferingsOutput{}
	for _, flt := range in.Filters {
		if aws.ToString(flt.Name) != "instance-type" {
			continue
		}
		for _, it := range flt.Values {
			zones := f.zones()
			if z, ok := f.Offerings[it]; ok {
				zones = z
			}
			for _, z := range zones {
				out.InstanceTypeOfferings = append(out.InstanceTypeOfferings, types.InstanceTypeOffering{
					InstanceType: types.InstanceType(it),
					Location:     aws.String(z),
					LocationType: types.LocationTypeAvailabilityZone,
				})
			}
		}
	}
	return out, nil
}

// DescribeSubnets implements API.
func (f *Fake) DescribeSubnets(_ context.Context, in *awsec2.DescribeSubnetsInput, _ ...func(*awsec2.Options)) (*awsec2.DescribeSubnetsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "DescribeSubnets")
	out := &awsec2.DescribeSubnetsOutput{}
	if f.NoDefaultVPC {
		if len(in.SubnetIds) > 0 {
			return nil, notFound("InvalidSubnetID.NotFound", "The subnet ID '"+in.SubnetIds[0]+"' does not exist")
		}
		return out, nil
	}
	for _, z := range f.zones() {
		s := types.Subnet{
			SubnetId:         aws.String(f.subnetID(z)),
			VpcId:            aws.String(f.vpcID()),
			AvailabilityZone: aws.String(z),
			DefaultForAz:     aws.Bool(true),
		}
		if len(in.SubnetIds) > 0 {
			for _, want := range in.SubnetIds {
				if want == f.subnetID(z) {
					out.Subnets = append(out.Subnets, s)
				}
			}
			continue
		}
		out.Subnets = append(out.Subnets, s)
	}
	if len(in.SubnetIds) > 0 && len(out.Subnets) == 0 {
		return nil, notFound("InvalidSubnetID.NotFound", "The subnet ID '"+in.SubnetIds[0]+"' does not exist")
	}
	return out, nil
}

// GetParameter implements SSMAPI.
func (f *Fake) GetParameter(_ context.Context, in *awsssm.GetParameterInput, _ ...func(*awsssm.Options)) (*awsssm.GetParameterOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = append(f.Calls, "GetParameter")
	name := aws.ToString(in.Name)
	value, ok := f.Parameters[name]
	if !ok {
		switch {
		case strings.HasPrefix(name, "/aws/service/canonical/ubuntu/") && strings.Contains(name, "/amd64/"):
			value = "ami-fake-amd64"
		case strings.HasPrefix(name, "/aws/service/canonical/ubuntu/") && strings.Contains(name, "/arm64/"):
			value = "ami-fake-arm64"
		default:
			return nil, notFound("ParameterNotFound", "parameter "+name+" not found")
		}
	}
	return &awsssm.GetParameterOutput{Parameter: &ssmtypes.Parameter{Name: aws.String(name), Value: aws.String(value)}}, nil
}

func (f *Fake) stateOf(i *fakeInstance) types.InstanceStateName {
	switch {
	case i.terminated:
		return types.InstanceStateNameTerminated
	case i.terminating != nil:
		// terminated on the describe after the one that saw shutting-down
		i.terminated = true
		return types.InstanceStateNameShuttingDown
	case f.now().Sub(i.launchedAt) < f.ReadyAfter:
		return types.InstanceStateNamePending
	default:
		return types.InstanceStateNameRunning
	}
}

func (f *Fake) matches(i *fakeInstance, filters []types.Filter) bool {
	for _, flt := range filters {
		name := aws.ToString(flt.Name)
		var actual string
		switch {
		case strings.HasPrefix(name, "tag:"):
			actual = i.tags[strings.TrimPrefix(name, "tag:")]
		case name == "instance-state-name":
			actual = string(f.stateOf(i))
		default:
			return false
		}
		if !contains(flt.Values, actual) {
			return false
		}
	}
	return true
}

func (f *Fake) toAWS(i *fakeInstance) types.Instance {
	state := f.stateOf(i)
	launched := i.launchedAt
	out := types.Instance{
		InstanceId:   aws.String(i.id),
		ImageId:      i.input.ImageId,
		InstanceType: i.input.InstanceType,
		State:        &types.InstanceState{Name: state},
		LaunchTime:   &launched,
		Tags:         toTags(i.tags),
		Placement:    &types.Placement{AvailabilityZone: aws.String(i.zone)},
	}
	if state == types.InstanceStateNameRunning {
		out.PublicIpAddress = aws.String(i.address)
		out.PrivateIpAddress = aws.String(i.address)
	}
	return out
}

// TerminateInstancesForTest marks an instance terminated immediately.
func (f *Fake) TerminateInstancesForTest(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, ok := f.instances[id]
	if !ok {
		return fmt.Errorf("no instance %s", id)
	}
	now := f.now()
	i.terminating = &now
	i.terminated = true
	return nil
}

func contains(values []string, v string) bool {
	for _, x := range values {
		if x == v {
			return true
		}
	}
	return false
}

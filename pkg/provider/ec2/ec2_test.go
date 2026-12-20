package ec2

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

// testSpec names only region, instance type and instance profile (plus
// disks and tags), so the provider has to resolve the image and subnet.
func testSpec() config.RunnerSpec {
	s := config.RunnerSpec{
		Name:     "i4i",
		Provider: config.ProviderEC2,
		Labels:   map[string]string{"disk": "nvme"},
		EC2: &config.EC2Spec{
			Region:             "us-east-1",
			InstanceType:       "i4i.metal",
			IAMInstanceProfile: "machine-runner",
			RootVolumeGiB:      100,
			Disks:              []config.DiskSpec{{Device: "/dev/nvme1n1", MountPath: "/mnt/nvme"}},
			UserData:           "#!/bin/bash\necho custom",
			Tags:               map[string]string{"team": "bench", provider.TagManaged: "false"},
		},
	}
	if err := s.Validate(); err != nil {
		panic(err)
	}
	return s
}

func request(runID string, spec config.RunnerSpec, expires time.Time) provider.ProvisionRequest {
	return provider.ProvisionRequest{
		RunID:      runID,
		RunName:    "bench",
		Runner:     spec,
		ExpiresAt:  expires,
		Plan:       config.Plan{RunID: runID, Prefix: "runs/bench/" + runID},
		PlanURL:    "https://bucket.s3.amazonaws.com/runs/bench/" + runID + "/plan.json?X-Amz-Signature=abc",
		PlanSHA256: "0000000000000000000000000000000000000000000000000000000000000abc",
		AgentURL: func(_ context.Context, os, arch string) (provider.AgentBinary, error) {
			return provider.AgentBinary{
				URL:    "https://releases.example/machine-runner-" + os + "-" + arch,
				SHA256: "1111111111111111111111111111111111111111111111111111111111111111",
			}, nil
		},
		BootLogURL: "https://bucket.s3.amazonaws.com/runs/bench/" + runID + "/logs/boot.log?X-Amz-Signature=put",
	}
}

func newProvider(t *testing.T, fake *Fake, opts ...Option) *Provider {
	t.Helper()
	opts = append([]Option{WithSSM(fake.SSMFactory())}, opts...)
	return New(fake.Factory(), []string{"us-east-1"}, opts...)
}

func TestProvisionDescribeTerminate(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	fake := NewFake("us-east-1")
	fake.Now = clock
	fake.ReadyAfter = 30 * time.Second
	var booted []string
	p := newProvider(t, fake, WithClock(clock), WithBoot(func(_ context.Context, inst *provider.Instance, req provider.ProvisionRequest) {
		booted = append(booted, inst.ID+" "+req.Plan.RunID)
	}))

	req := request("run-1", testSpec(), now.Add(2*time.Hour))
	inst, err := p.Provision(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, provider.StatePending, inst.State)
	assert.Equal(t, "us-east-1", inst.Region)
	assert.Equal(t, "us-east-1a", inst.Zone)
	assert.Equal(t, "i4i.metal", inst.Type)
	assert.Equal(t, "true", inst.Tags[provider.TagManaged], "spec tags cannot override managed tags")
	assert.Equal(t, "run-1", inst.RunID())
	assert.Equal(t, "i4i", inst.RunnerName())
	assert.Equal(t, "nvme", inst.Tags["disk"])
	assert.Equal(t, "bench", inst.Tags["team"])
	assert.Equal(t, now.Add(2*time.Hour), inst.ExpiresAt)
	assert.Equal(t, []string{inst.ID + " run-1"}, booted)

	in, ok := fake.Input(inst.ID)
	require.True(t, ok)
	assert.Equal(t, "ami-fake-amd64", aws.ToString(in.ImageId), "current Ubuntu LTS for x86_64")
	assert.Equal(t, "machine-runner-run-1", aws.ToString(in.ClientToken))
	assert.Equal(t, types.ShutdownBehaviorTerminate, in.InstanceInitiatedShutdownBehavior)
	assert.Equal(t, "machine-runner", aws.ToString(in.IamInstanceProfile.Name))
	assert.Nil(t, in.KeyName, "no key pair: nothing logs in")
	require.Len(t, in.NetworkInterfaces, 1)
	assert.Equal(t, "subnet-fake-us-east-1a", aws.ToString(in.NetworkInterfaces[0].SubnetId), "a default subnet in a zone offering the type")
	assert.True(t, aws.ToBool(in.NetworkInterfaces[0].AssociatePublicIpAddress))
	assert.Empty(t, in.NetworkInterfaces[0].Groups, "the VPC default group; no inbound rule is needed")
	require.Len(t, in.BlockDeviceMappings, 1)
	assert.Equal(t, int32(100), aws.ToInt32(in.BlockDeviceMappings[0].Ebs.VolumeSize))
	assert.Equal(t, types.VolumeTypeGp3, in.BlockDeviceMappings[0].Ebs.VolumeType)

	ud := fake.UserData(inst.ID)
	assert.True(t, strings.HasPrefix(ud, "#!/bin/bash\nfinish() {\n"), ud)
	assert.Contains(t, ud, "trap finish EXIT", "the machine always powers off")
	assert.Contains(t, ud, `--upload-file /var/log/machine-runner.log '`+req.BootLogURL+`'`, "and ships its boot log first")
	assert.Contains(t, ud, "  shutdown -h now\n}")
	assert.Contains(t, ud, "mkfs.ext4 -F '/dev/nvme1n1'")
	assert.Contains(t, ud, "mount -o noatime,discard '/dev/nvme1n1' '/mnt/nvme'")
	assert.Contains(t, ud, `mount --bind "$existing" '/mnt/nvme'`, "a disk cloud-init already mounted is reused")
	assert.Contains(t, ud, "echo custom")
	assert.Contains(t, ud, `curl -fsSL --retry 10 --retry-all-errors --max-time 600 'https://releases.example/machine-runner-linux-amd64' -o /usr/local/bin/machine-runner`)
	assert.Contains(t, ud, `echo '1111111111111111111111111111111111111111111111111111111111111111  /usr/local/bin/machine-runner' | sha256sum -c -`, "the agent binary is checked before it runs")
	assert.Contains(t, ud, `curl -fsSL --retry 10 --retry-all-errors --max-time 120 '`+req.PlanURL+`' -o plan.json`)
	assert.Contains(t, ud, `echo '0000000000000000000000000000000000000000000000000000000000000abc  plan.json' | sha256sum -c -`, "so is the plan")
	assert.Contains(t, ud, `/usr/local/bin/machine-runner agent --plan plan.json --work-dir '/opt/machine-runner'`)
	assert.Contains(t, ud, "export HOME=${HOME:-/root}")
	assert.Contains(t, ud, "systemctl disable --now apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service")

	// a retried provision for the same run gets the same instance back and
	// boots nothing new
	again, err := p.Provision(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, inst.ID, again.ID)
	assert.Len(t, booted, 1)

	// pending until ReadyAfter elapses
	d, err := p.Describe(ctx, inst.ID)
	require.NoError(t, err)
	assert.Equal(t, provider.StatePending, d.State)
	assert.Empty(t, d.Address)

	now = now.Add(time.Minute)
	d, err = p.Describe(ctx, inst.ID)
	require.NoError(t, err)
	assert.Equal(t, provider.StateRunning, d.State)
	assert.NotEmpty(t, d.Address)

	list, err := p.List(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)

	require.NoError(t, p.Terminate(ctx, inst.ID))
	d, err = p.Describe(ctx, inst.ID)
	require.NoError(t, err)
	assert.Equal(t, provider.StateStopping, d.State)
	d, err = p.Describe(ctx, inst.ID)
	require.NoError(t, err)
	assert.Equal(t, provider.StateTerminated, d.State)
	assert.False(t, d.State.Alive())

	// terminating twice, and terminating an unknown instance, are fine
	require.NoError(t, p.Terminate(ctx, inst.ID))
	require.NoError(t, p.Terminate(ctx, "i-nope"))

	_, err = p.Describe(ctx, "i-nope")
	assert.ErrorIs(t, err, provider.ErrNotFound)
}

func TestProvisionNeedsBootURLs(t *testing.T) {
	fake := NewFake("us-east-1")
	p := newProvider(t, fake)
	req := request("r", testSpec(), time.Now().Add(time.Hour))
	req.PlanURL = ""
	_, err := p.Provision(context.Background(), req)
	assert.ErrorContains(t, err, "plan URL")
	assert.Empty(t, fake.Calls)
}

func TestPinnedNetworkAndImage(t *testing.T) {
	ctx := context.Background()
	fake := NewFake("us-east-1")
	p := New(fake.Factory(), []string{"us-east-1"}) // no SSM

	spec := testSpec()
	spec.EC2.AMI = "ami-pinned"
	spec.EC2.SubnetID = "subnet-fake-us-east-1b"
	spec.EC2.SecurityGroupIDs = []string{"sg-mine"}
	require.NoError(t, spec.Validate())

	inst, err := p.Provision(ctx, request("run-p", spec, time.Now().Add(time.Hour)))
	require.NoError(t, err)
	in, _ := fake.Input(inst.ID)
	assert.Equal(t, "ami-pinned", aws.ToString(in.ImageId))
	assert.Equal(t, "subnet-fake-us-east-1b", aws.ToString(in.NetworkInterfaces[0].SubnetId))
	assert.Equal(t, "us-east-1b", inst.Zone)
	assert.Equal(t, []string{"sg-mine"}, in.NetworkInterfaces[0].Groups)
	assert.NotContains(t, fake.Calls, "GetParameter")
}

func TestResolutionChoices(t *testing.T) {
	ctx := context.Background()

	t.Run("arm64 type gets the arm64 image", func(t *testing.T) {
		fake := NewFake("us-east-1")
		fake.Architectures = map[string]types.ArchitectureType{"i4g.metal": types.ArchitectureTypeArm64}
		p := newProvider(t, fake)
		spec := testSpec()
		spec.EC2.InstanceType = "i4g.metal"
		inst, err := p.Provision(ctx, request("r", spec, time.Now().Add(time.Hour)))
		require.NoError(t, err)
		in, _ := fake.Input(inst.ID)
		assert.Equal(t, "ami-fake-arm64", aws.ToString(in.ImageId))
		assert.Contains(t, fake.UserData(inst.ID), "machine-runner-linux-arm64", "the agent matches the architecture")
	})

	t.Run("explicit ssm parameter", func(t *testing.T) {
		fake := NewFake("us-east-1")
		fake.Parameters = map[string]string{"/my/ami": "ami-from-param"}
		p := newProvider(t, fake)
		spec := testSpec()
		spec.EC2.AMI = "ssm:/my/ami"
		inst, err := p.Provision(ctx, request("r", spec, time.Now().Add(time.Hour)))
		require.NoError(t, err)
		in, _ := fake.Input(inst.ID)
		assert.Equal(t, "ami-from-param", aws.ToString(in.ImageId))
		assert.Equal(t, "/aws/service/canonical/ubuntu/server/22.04/stable/current/amd64/hvm/ebs-gp3/ami-id", UbuntuAMIParameter("22.04", "amd64"))
	})

	t.Run("ami lookups are cached per region", func(t *testing.T) {
		fake := NewFake("us-east-1")
		p := newProvider(t, fake)
		for _, run := range []string{"r1", "r2"} {
			_, err := p.Provision(ctx, request(run, testSpec(), time.Now().Add(time.Hour)))
			require.NoError(t, err)
		}
		assert.Equal(t, 1, countCalls(fake.Calls, "GetParameter"))
	})

	t.Run("zone is one that offers the type", func(t *testing.T) {
		fake := NewFake("us-east-1")
		fake.Zones = []string{"us-east-1a", "us-east-1b", "us-east-1c"}
		fake.Offerings = map[string][]string{"i4i.metal": {"us-east-1c", "us-east-1b"}}
		p := newProvider(t, fake)
		inst, err := p.Provision(ctx, request("r", testSpec(), time.Now().Add(time.Hour)))
		require.NoError(t, err)
		assert.Equal(t, "us-east-1b", inst.Zone, "first offering zone by name")
	})

	t.Run("type offered nowhere", func(t *testing.T) {
		fake := NewFake("us-east-1")
		fake.Offerings = map[string][]string{"i4i.metal": {}}
		p := newProvider(t, fake)
		_, err := p.Provision(ctx, request("r", testSpec(), time.Now().Add(time.Hour)))
		assert.ErrorContains(t, err, "not offered in any availability zone")
		assert.NotContains(t, fake.Calls, "RunInstances")
	})

	t.Run("no default vpc", func(t *testing.T) {
		fake := NewFake("us-east-1")
		fake.NoDefaultVPC = true
		p := newProvider(t, fake)
		_, err := p.Provision(ctx, request("r", testSpec(), time.Now().Add(time.Hour)))
		assert.ErrorContains(t, err, "no default VPC subnets; set ec2.subnetId")
	})

	t.Run("pinned ami still gets the right agent", func(t *testing.T) {
		fake := NewFake("us-east-1")
		fake.Architectures = map[string]types.ArchitectureType{"i4g.metal": types.ArchitectureTypeArm64}
		p := New(fake.Factory(), []string{"us-east-1"}) // no SSM needed
		spec := testSpec()
		spec.EC2.InstanceType = "i4g.metal"
		spec.EC2.AMI = "ami-pinned"
		inst, err := p.Provision(ctx, request("r", spec, time.Now().Add(time.Hour)))
		require.NoError(t, err)
		assert.Contains(t, fake.UserData(inst.ID), "machine-runner-linux-arm64")
	})

	t.Run("no ssm client and no pinned ami", func(t *testing.T) {
		fake := NewFake("us-east-1")
		p := New(fake.Factory(), []string{"us-east-1"})
		_, err := p.Provision(ctx, request("r", testSpec(), time.Now().Add(time.Hour)))
		assert.ErrorContains(t, err, "no SSM client configured")
	})
}

func TestProvisionFailure(t *testing.T) {
	fake := NewFake("us-east-1")
	fake.RunErr = errors.New("InsufficientInstanceCapacity")
	p := newProvider(t, fake)
	_, err := p.Provision(context.Background(), request("r", testSpec(), time.Now().Add(time.Hour)))
	require.Error(t, err)
	assert.ErrorContains(t, err, "us-east-1a")
}

func countCalls(calls []string, name string) int {
	n := 0
	for _, c := range calls {
		if c == name {
			n++
		}
	}
	return n
}

func TestListOnlyReturnsManagedInstances(t *testing.T) {
	ctx := context.Background()
	fake := NewFake("us-east-1")
	fake.Add("i-managed", time.Now(), map[string]string{provider.TagManaged: "true"})
	fake.Add("i-other", time.Now(), map[string]string{"Name": "someone-elses"})
	p := newProvider(t, fake)

	list, err := p.List(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "i-managed", list[0].ID)
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestWaitRunning(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	fake := NewFake("us-east-1")
	fake.Now = clock.Now
	fake.ReadyAfter = 100 * time.Millisecond
	p := newProvider(t, fake)

	inst, err := p.Provision(context.Background(), request("r", testSpec(), clock.Now().Add(time.Hour)))
	require.NoError(t, err)

	go func() {
		time.Sleep(50 * time.Millisecond)
		clock.Advance(time.Second)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	running, err := provider.WaitRunning(ctx, p, inst.ID, 10*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, provider.StateRunning, running.State)
}

func TestUserDataWithoutDisks(t *testing.T) {
	ud := UserData(&config.EC2Spec{}, "", provider.AgentBinary{URL: "https://a/agent"}, "https://b/plan", "", "")
	assert.NotContains(t, ud, "mkfs")
	assert.NotContains(t, ud, "--upload-file")
	assert.NotContains(t, ud, "sha256sum", "no digests, no checks (mock instances)")
	assert.Contains(t, ud, `cd '/opt/machine-runner'`)
}

func TestUserDataQuotesSpecValues(t *testing.T) {
	// validation rejects these characters; the quoting is the second line
	// of defence and must hold on its own
	spec := &config.EC2Spec{Disks: []config.DiskSpec{{Device: "/dev/x$(id)", MountPath: "/mnt/a'b", Filesystem: "ext4", Owner: "u`id`"}}}
	ud := UserData(spec, "/opt/$(touch /pwned)", provider.AgentBinary{URL: "https://a/agent?x=$(id)", SHA256: "ab"}, "https://b/plan", "cd", "")
	for _, raw := range []string{"$(id)", "`id`", "$(touch /pwned)"} {
		for _, line := range strings.Split(ud, "\n") {
			if !strings.Contains(line, raw) || strings.HasPrefix(line, "#") {
				continue
			}
			// every occurrence sits inside single quotes
			assert.Regexp(t, `'[^']*`+regexp.QuoteMeta(raw)+`[^']*'`, line, "unquoted spec value reached the script")
		}
	}
	assert.Contains(t, ud, `'/mnt/a'\''b'`, "embedded single quotes are escaped")
}

func TestProvisionRefusesRegionOutsideScan(t *testing.T) {
	fake := NewFake("us-east-1")
	p := newProvider(t, fake)
	spec := testSpec()
	spec.EC2.Region = "eu-west-1"
	_, err := p.Provision(context.Background(), request("run-1", spec, time.Now().Add(time.Hour)))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not one of the worker's regions")
	assert.Empty(t, fake.Alive(), "nothing was launched")
}

func TestUserDataIsValidBash(t *testing.T) {
	if _, err := os.Stat("/bin/bash"); err != nil {
		t.Skip("no bash")
	}
	spec := testSpec()
	ud := UserData(spec.EC2, "/opt/machine-runner", provider.AgentBinary{URL: "https://a/agent?x=1&y=2", SHA256: "ab"}, "https://b/plan?x=1&y=2", "cd", "https://c/boot.log?x=1&y=2")
	path := filepath.Join(t.TempDir(), "user-data.sh")
	require.NoError(t, os.WriteFile(path, []byte(ud), 0o755))
	out, err := exec.Command("/bin/bash", "-n", path).CombinedOutput()
	require.NoError(t, err, "%s\n%s", out, ud)
}

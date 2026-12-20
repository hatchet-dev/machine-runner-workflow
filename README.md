# machine-runner-workflow

Runs a benchmark on a freshly provisioned machine as a [Hatchet](https://hatchet.run)
workflow. The worker creates an instance that boots straight into the
benchmark, watches the results it exports to S3, and terminates it. A cron
task reclaims any instance that outlives its retention, with a hard cap of
6 hours.

Nothing ever connects to the instance. There is no SSH, no key pair, no
inbound port: the machine's boot script downloads the `machine-runner`
binary and a plan from short-lived presigned URLs, checks both against the
SHA-256 digests the worker put in its user data, runs the agent, which
executes the steps and writes logs, artifacts and a manifest to S3 with the
instance's own role, and then the machine powers itself off (which
terminates it). The worker's only link to the run is the manifest it polls.

The only cloud provider today is EC2 (bare-metal instances with local NVMe in
mind). Everything provider-specific sits behind `provider.Provider`, so
adding Azure means one package under `pkg/provider/` and one `azure:` block
on the runner spec.

## How a run works

```
worker                                   instance (EC2)
──────                                   ──────────────
plan.json ──► S3                         cloud-init user data:
RunInstances(user data with presigned      mount NVMe disks
  plan + agent URLs and their sha256,      curl agent, curl plan
  instance profile)                        sha256sum -c both (power off on mismatch)
                                           machine-runner agent --plan plan.json
poll S3 manifest.json ◄────────────────────  bootstrap steps, run steps
poll instance state                          logs/, artifacts/, manifest.json ──► S3 (instance role)
                                           shutdown -h now  (terminate-on-shutdown)
TerminateInstances (no-op if gone)
manifest.json += instance details
```

Locally and in mock mode the "instance" is a directory and the worker
process runs the agent for it, so the whole pipeline, cleanup included,
works on a laptop with no cloud account.

## Layout

```
cmd/machine-runner/        CLI: worker | run | local | cleanup | validate | agent | otel-replay
pkg/config/                runner spec (YAML), run config (JSON), plan; validation, defaults
pkg/agent/                 what runs ON the instance: steps, logs, artifacts, metrics, manifest
pkg/runner/                what runs on the worker: provision, watch, terminate, cleanup
pkg/provider/              Provider interface, Instance, managed tags, boot hook
pkg/provider/ec2/          EC2 over a narrow API interface (+ SSM) + in-memory Fake
pkg/provider/local/        "instances" are directories on the worker
pkg/transport/             local command execution used by the agent
pkg/export/                Exporter interface (Put/Get/presign), fs + memory exporters
pkg/export/s3export/       S3 exporter + in-memory Fake
pkg/profiler/              profiling tools the agent runs alongside the steps
pkg/workflows/             Hatchet declarations: the run DAG + the cleanup cron task
pkg/app/                   wiring: real AWS clients or the fakes (--mock-aws)
examples/                  run configs for EC2, mock and local mode, and examples/runners/
                           with one illustrative runner spec (yours live in your own repo)
```

## The two documents

**Runner spec** (YAML, one per machine shape). Runner specs are the
operator's, not this repository's: they say which machine shapes a worker
may launch, in which account and network, and what every machine needs
before a run's own steps start (Docker, a mounted disk). Keep them in your
deployment repository, start the worker with `--runners-dir` pointing at
them, and have run configs refer to a spec by name. `examples/runners/`
holds one illustrative spec; anything benchmark-specific (compilers, task
runners, kernel settings a database wants, cloning a repository) belongs in
the run config's steps, where the caller controls it.

```yaml
name: ec2-i4i-metal
provider: ec2
retention: 3h            # the cleanup cron terminates the instance after this; max 6h
labels: { tier: bare-metal }
ec2:
  region: us-east-1      # must be one of the worker's --regions
  instanceType: i4i.metal
  iamInstanceProfile: machine-runner   # may write to the results bucket
  rootVolumeGiB: 100
  disks:                 # formatted + mounted by the boot script
    - device: /dev/nvme1n1
      mountPath: /mnt/nvme
readyTimeout: 20m        # give up if the agent has not reported by then
bootstrap:               # steps run (as root) before the run's steps
  - name: docker
    run: curl -fsSL https://get.docker.com | sh
```

Region, instance type and instance profile are the only required EC2
fields. The provider resolves the rest from the account, each overridable:

| Resolved      | How                                                                 | Override                                 |
| ------------- | ------------------------------------------------------------------- | ---------------------------------------- |
| image         | current Ubuntu LTS (`ubuntuRelease`, default 24.04) for the type's architecture, from Canonical's public SSM parameter | `ami: ami-...` or `ami: ssm:/param/name` |
| subnet / zone | a default subnet in a zone where `DescribeInstanceTypeOfferings` lists the type | `subnetId`                      |
| security group | the VPC default (nothing inbound is needed)                        | `securityGroupIds`                       |

**Run config** (JSON, the workflow input). It names the runner; the worker
resolves the name against its own specs when the run is triggered. The
benchmark itself, cloning and building included, is the config's `steps`
(see `examples/ec2-benchmark.json`):

```json
{
  "name": "hatchet-parent-child",
  "runner": { "name": "ec2-example" },
  "timeout": "2h",
  "env": { "RATE": "100" },
  "steps": [
    { "name": "source", "run": "git clone --depth 1 https://github.com/hatchet-dev/hatchet.git bench" },
    { "name": "bench", "workDir": "bench",
      "run": "mkdir -p ../results && go run ./cmd/bench --rate $RATE | tee ../results/report.txt" }
  ],
  "artifacts": ["results/*"],
  "export": { "kind": "s3", "s3": { "bucket": "<bucket>", "prefix": "machine-runner" } },
  "metadata": { "orchestrator": "hatchet" }
}
```

Steps run with `bash -eo pipefail` (plain `sh -e` where there is no bash)
in the runner's `workDir` (`/opt/machine-runner` on EC2), as root. They see
the run config's `env`, their own `env`, `MACHINE_RUNNER_RUN_ID`,
`MACHINE_RUNNER_RUN_NAME`, `MACHINE_RUNNER_RUNNER` and
`MACHINE_RUNNER_WORKDIR`. The CLI's `--env KEY=VALUE` overrides the config's
`env` for one run. A step fails the run unless it has
`continueOnError`. `timeout` bounds the whole run and must fit inside the
runner's `retention`, which must fit inside 6h. EC2 runs must export to S3:
it is the only channel the instance has.

## What gets exported

Everything for a run lands under `<prefix>/<run name>/<run id>/`:

```
plan.json                           what the instance was told to do (written by the worker)
manifest.json                       status, steps, artifacts, instance; see below
logs/boot.log                       the boot script's output, uploaded as the machine powers off
logs/bootstrap/01-docker.log        one log per step, re-exported every 30s while it runs
logs/run/01-bench.log
artifacts/results/report.txt        every file matched by "artifacts"
metrics/system.csv                  whole-machine utilization, one row per sample
metrics/groups.csv                  utilization per process group (container + process name)
metrics/processes.csv               utilization per process (busy or large ones only)
metrics/containers.csv              block I/O per container from its cgroup, plus the host
profiles/pprof/<epoch>-heap.pb.gz   what the run's profilers collected, one directory per tool
profiles/pgstat/<epoch>-statements.csv
profiles/otel/traces/<epoch>-1.otlp.gz
```

`plan.json` is the only object that carries the run config's real `env`
values; the manifest, the boot log and the workflow output carry a redacted
copy (see [Security model](#security-model)).

### Resource utilization

The agent samples `/proc` and the cgroup filesystem every 5 seconds
(`metrics.interval`) for the whole run and exports four CSV timeseries,
flushed every minute so a dying machine still leaves most of them. Every
row carries the step that was running (`run/bench`, `bootstrap/docker`), so
a plot can mark phases.

- `system.csv`: busy / user / system / iowait CPU in percent of one core
  across all cores, memory used and total, disk read and write bytes/s over
  whole disks, network bytes/s excluding loopback and container bridges,
  process count.
- `groups.csv`: one row per sample per group, where a group is a container
  name (or `host`) plus a process name, e.g. `bench-hatchet-postgres-1/postgres`
  with all its backends summed: process count, CPU %, RSS, read and write
  bytes/s. Container names come from `docker ps` when docker is present.
- `processes.csv`: the same per process, with pid, ppid and command line
  (with secret-looking values masked), for processes above
  `metrics.minCpuPercent` (0.5) or `metrics.minRssBytes` (16 MiB).
- `containers.csv`: block I/O per running container (`read_bytes_s`,
  `write_bytes_s`, `read_ops_s`, `write_ops_s`) from the cgroup's `io.stat`
  (cgroup v2; the v1 `blkio` counters are read where that is what the
  machine has), plus a `host` row: the whole machine's `/proc/diskstats`
  minus the containers, clamped at zero, so the rows of a sample sum to the
  machine. Note that the `read_bytes_s` / `write_bytes_s` of `groups.csv`
  and `processes.csv` are `/proc/<pid>/io` counters that count page
  dirtying (re-dirtying the same WAL or heap page counts again, and writes
  later cancelled are included), not block I/O: a Postgres container can
  show 600 MB/s there while the disk does 20 MB/s. `containers.csv` is the
  accurate per-container figure.

`metrics.disabled: true` turns it off. Sampling needs Linux; in local mode
on macOS the manifest records why it is off.

### Profiling tools

The runner is used for two things: benchmarks, and profiling an engine build
to track down a problem. For the second a run config lists the profiling
tools to run alongside its steps:

```json
"profilers": [
  {"tool": "pprof",  "config": {"url": "http://localhost:6060", "interval": "60s", "cpuSeconds": 30}},
  {"tool": "pgstat", "config": {"url": "postgres://hatchet:hatchet@127.0.0.1:5433/hatchet", "label": "main"}},
  {"tool": "pgstat", "config": {"url": "postgres://hatchet:hatchet@127.0.0.1:5434/hatchet", "label": "olap"}},
  {"tool": "otel",   "steps": ["bench"], "config": {"grpcListen": ":4317"}},
  {"tool": "procstats", "config": {"interval": "2s"}}
]
```

Every entry runs for the whole run phase (after bootstrap, until the steps
are done) unless `steps` names the run steps it should cover; then it starts
when such a step starts and stops when it ends, and writes under
`profiles/<tool>/<step>/`. A tool whose target is not up yet (the stack comes
up in a step) retries every interval; a tool never fails the run. Each start
of each tool reports one entry in the manifest's `profilers`: status `ok`,
`partial` (collected, with errors) or `failed`, sample and error counts, the
exported files, and tool details. `machine-runner validate` rejects unknown
tools and unknown config keys, and the worker does the same when a run is
triggered.

- **pprof** scrapes a Go `net/http/pprof` endpoint: every `interval` (60s)
  it fetches the `profiles` (goroutine, heap, allocs and a `cpuSeconds` CPU
  profile) as `<epoch>-<profile>.pb.gz`, appends the live goroutine count to
  `goroutines.csv`, and at the end writes the full stacks to
  `goroutines-final.txt` (`finalGoroutineDump`). The engine under test needs
  the pprof handlers enabled. Read the files with `go tool pprof`;
  `-base first.pb.gz last.pb.gz` shows what grew during the run.
- **procstats** is the `/proc` utilization sampler described above: the
  entry's `config` is a `metrics` object and overrides the run config's
  `metrics` field. Its files stay under `metrics/`.
- **pgstat** snapshots PostgreSQL statistics over a connection `url`: the top
  `top` (100) rows of `pg_stat_statements` by total time every `interval`
  (60s) as `<epoch>-statements[-label].csv`, plus appended timeseries of
  `pg_stat_database` with each database's `pg_database_size` as
  `db_size_bytes` and the cluster's `pg_stat_wal.wal_bytes` (PG14+, empty
  before; the same on every row of a sample) as `wal_bytes` (`database.csv`),
  checkpoints (`checkpoints.csv`),
  `pg_stat_activity` by state and wait event (`activity.csv`) and waiting
  locks (`locks.csv`); `tables: true` adds per-table counters. It creates
  the `pg_stat_statements` extension if it can; the server must preload it
  (`shared_preload_libraries=pg_stat_statements`). `resetOnStart: true`
  resets the statement counters so a snapshot covers only the run; `label`
  tells two databases apart. The connection URL is redacted in the manifest
  and the logs.
- **otel** receives OpenTelemetry data the system under test exports to the
  box: an OTLP/gRPC listener (`grpcListen`) and an OTLP/HTTP one
  (`httpListen`) for traces, metrics and logs (`signals`). Both listen on
  loopback by default (`127.0.0.1:4317` / `127.0.0.1:4318`); set them to
  `:4317` / `:4318` explicitly to accept telemetry from containers on the
  same host (reachable as `host.docker.internal:4317` from Docker). Payloads
  are stored as they arrive, as gzip-compressed length-delimited OTLP
  protobuf streams under `traces/`, `metrics/`, `logs/`, flushed every
  `flushInterval` (30s), with an `index.csv`. Point the engine at it: Hatchet
  exports gRPC OTLP to `SERVER_OTEL_COLLECTOR_URL`. Load the files into
  HyperDX or a ClickHouse OTel collector afterwards with
  `machine-runner otel-replay --dir <results>/profiles/otel --endpoint https://in-otel.hyperdx.io --header authorization=<api key>`
  (ClickHouse: the collector's OTLP/HTTP endpoint, no header).

Adding a tool is one package under `pkg/profiler/<tool>` that implements
`profiler.Profiler` (or embeds `profiler.Collector` for anything periodic),
registers itself in `init`, and is imported from `pkg/profiler/all`.

The agent writes `manifest.json` when it starts, after bootstrap and at the
end (status `succeeded` or `failed` with the error). The worker writes it
one last time to add the instance details, or to record the failure when
the agent never reported or the machine died first. Its schema is
`agent.Manifest`.

## The Hatchet workflows

`machine-runner-run` is a DAG: `provision → watch → terminate → report`. Each task
re-reads the run config (its input) and the instance (its parent's
output), so any of them can be retried; `provision` finds an instance it
already launched for the run by tag instead of launching another. `watch`
polls the manifest and the instance state until the run ends, the agent
fails to report within `readyTimeout`, the instance disappears, or the
timeout passes; it gives up at once on expired or invalid AWS credentials
and after 10 minutes of seeing neither, and retries with a long backoff, so
a worker restarted with fresh credentials resumes watching the same run
while the instance carries on. `report` fails the workflow when the benchmark failed,
once the machine is gone and the manifest written. The on-failure handler finds the run's instances by the
`machine-runner:run-id` tag, terminates them and makes sure a manifest
records the failure.

`machine-runner-cleanup` is a standalone task on a cron (`*/15 * * * *` by
default) with concurrency 1. It lists every instance tagged
`machine-runner:managed=true` across the registered providers and
terminates those whose `machine-runner:expires-at` has passed or that are
older than the max age. The max age defaults to 6h and cannot be raised
above it, from the worker flags or from an on-demand run's input.

## Running it

### Build

```sh
go build ./cmd/machine-runner          # the worker, the CLI and the agent are one binary
docker build -t machine-runner .       # or the worker image (no credentials baked in)
```

Tagged releases publish the same binary for `linux/amd64` and `linux/arm64`
as raw assets (`machine-runner-linux-amd64`, `machine-runner-linux-arm64`,
with a sha256 `checksums.txt`) and push the worker image to
`ghcr.io/hatchet-dev/machine-runner-workflow`.

### Publish the agent binary

The instance downloads the agent at boot from `--agent-url`, an `https://`
or `s3://bucket/key` template with `{os}` and `{arch}` placeholders. The
simplest choice is the release asset itself:

```sh
export MACHINE_RUNNER_AGENT_URL='https://github.com/hatchet-dev/machine-runner-workflow/releases/download/v0.1.0/machine-runner-{os}-{arch}'
```

For an instance without internet egress, or to pin a build you compiled
yourself, copy the binaries into the results bucket and point the worker at
them with `s3://<bucket>/agent/machine-runner-{os}-{arch}`; the worker
presigns the download. Either way the worker fetches each platform's binary
once, hashes it, and the boot script refuses a download that does not match.
Plain `http://` is rejected.

### Run the worker

The worker reads the usual `HATCHET_CLIENT_*` variables and AWS credentials
from the default chain. Give it the runner specs it may launch and the
regions it may use:

```sh
machine-runner worker \
  --runners-dir /path/to/your/runners \
  --regions us-east-1 \
  --agent-url "$MACHINE_RUNNER_AGENT_URL"
```

Or in Docker, with a read-only mount of the runner specs:

```sh
docker run --rm \
  -e HATCHET_CLIENT_TOKEN \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION \
  -e MACHINE_RUNNER_REGIONS=us-east-1 \
  -e MACHINE_RUNNER_AGENT_URL \
  -e MACHINE_RUNNER_RUNNERS_DIR=/runners \
  -v "/path/to/your/runners:/runners:ro" \
  ghcr.io/hatchet-dev/machine-runner-workflow:latest
```

### Trigger a run

```sh
# validate first: resolves the runner name against your specs and prints the full config
machine-runner validate --runners-dir examples/runners -c examples/ec2-benchmark.json

# trigger the workflow and wait for the manifest
machine-runner run -c examples/ec2-benchmark.json --bucket <bucket> --wait

# trigger the cleanup task on Hatchet right now, dry run
machine-runner cleanup --hatchet --dry-run
```

`machine-runner run` sends the runner **name**; the worker resolves it. Any
Hatchet client can trigger the workflow the same way, with the run config
as the input of `machine-runner-run`. Flags have `MACHINE_RUNNER_*`
environment variable equivalents; see the
[configuration reference](#configuration-reference) and
`machine-runner --help`.

### Credentials and permissions

Four principals touch a run. Each needs a different, small set of
permissions; none of them needs SSH keys, inbound security-group rules, VPC
or IAM write access.

| principal | Hatchet | AWS |
| --- | --- | --- |
| whoever triggers a run (`machine-runner run`, or any Hatchet client) | tenant API token | none |
| the worker (`machine-runner worker`) | tenant API token | EC2 launch/describe/terminate, `iam:PassRole`, SSM AMI lookup, S3 on the results prefix |
| the instance (via its instance profile) | none | S3 put on its own run prefix, S3 get on `inputs/` |
| one-time setup (an operator, not the worker) | none | create the bucket, the instance role and profile |

Replace `<bucket>`, `<prefix>`, `<region>`, `<account-id>` and
`<instance-role>` below with your own values. Never commit them: the
examples and this README are public.

#### Triggering a run

A run is a Hatchet workflow (`machine-runner-run`) whose input is the run
config, so anyone who can trigger workflows on the tenant can start a
machine, and the steps in that config run as root on it with the instance
profile's permissions. Put the worker on a **dedicated tenant** and treat its
API tokens as deploy credentials. The trigger itself needs only the usual
Hatchet client environment:

```sh
HATCHET_CLIENT_TOKEN=...            # API token for the tenant the worker is registered on
# self-hosted only:
HATCHET_CLIENT_HOST_PORT=host:port
HATCHET_CLIENT_TLS_STRATEGY=none    # or tls / mtls
```

`machine-runner run --wait` waits on the Hatchet workflow result; it never
talks to AWS.

#### The worker

The worker takes the same Hatchet variables plus AWS credentials from the
default chain (environment, shared config, an IAM role on the host it runs
on). It needs exactly these actions, derived from the SDK calls in
`pkg/provider/ec2`, `pkg/export/s3export` and `pkg/runner`:

| action | why | scope it to |
| --- | --- | --- |
| `ec2:RunInstances` | launch the runner | the region(s) you pass as `--regions`; optionally require the `machine-runner:managed=true` request tag |
| `ec2:CreateTags` | tags on the instance and its volumes at launch | `ec2:CreateAction = RunInstances` |
| `ec2:DescribeInstances` | wait for the instance, poll its state, find expired instances for cleanup | `*` (Describe calls do not support resource ARNs) |
| `ec2:DescribeSubnets` | resolve `subnetId`, or find the default subnet when the runner spec sets none | `*` |
| `ec2:DescribeInstanceTypes` | pick the AMI architecture (x86_64 or arm64) for the instance type | `*` |
| `ec2:DescribeInstanceTypeOfferings` | choose a zone where the instance type is offered | `*` |
| `ec2:TerminateInstances` | end of run and the cleanup cron | instances tagged `machine-runner:managed=true` |
| `iam:PassRole` | attach the instance profile | the instance role ARN, with `iam:PassedToService = ec2.amazonaws.com` |
| `ssm:GetParameter` | look up the current Ubuntu AMI when the runner spec has no `ami` | `arn:aws:ssm:<region>::parameter/aws/service/canonical/ubuntu/*` |
| `s3:PutObject` | write `plan.json`, presign the boot-log upload | `arn:aws:s3:::<bucket>/<prefix>/*` |
| `s3:GetObject` | poll `manifest.json`, presign the plan download, presign the agent binary when `--agent-url` is `s3://` | `arn:aws:s3:::<bucket>/<prefix>/*` and the agent object |

Presigned URLs are checked against the signer's permissions when they are
used, so the `s3:GetObject`/`s3:PutObject` above are what make the boot
script's downloads and upload work. The worker never lists the bucket,
never creates key pairs, security groups, VPCs or IAM resources, and never
reads instance output except through the manifest in S3.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow",
      "Action": ["ec2:RunInstances"],
      "Resource": "*",
      "Condition": { "StringEquals": { "aws:RequestedRegion": "<region>" } } },
    { "Effect": "Allow",
      "Action": ["ec2:CreateTags"],
      "Resource": "*",
      "Condition": { "StringEquals": { "ec2:CreateAction": "RunInstances" } } },
    { "Effect": "Allow",
      "Action": ["ec2:DescribeInstances", "ec2:DescribeSubnets",
                 "ec2:DescribeInstanceTypes", "ec2:DescribeInstanceTypeOfferings"],
      "Resource": "*" },
    { "Effect": "Allow",
      "Action": ["ec2:TerminateInstances"],
      "Resource": "arn:aws:ec2:<region>:<account-id>:instance/*",
      "Condition": { "StringEquals": { "aws:ResourceTag/machine-runner:managed": "true" } } },
    { "Effect": "Allow",
      "Action": ["iam:PassRole"],
      "Resource": "arn:aws:iam::<account-id>:role/<instance-role>",
      "Condition": { "StringEquals": { "iam:PassedToService": "ec2.amazonaws.com" } } },
    { "Effect": "Allow",
      "Action": ["ssm:GetParameter"],
      "Resource": "arn:aws:ssm:<region>::parameter/aws/service/canonical/ubuntu/*" },
    { "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject"],
      "Resource": "arn:aws:s3:::<bucket>/<prefix>/*" },
    { "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::<bucket>/agent/*" }
  ]
}
```

The `s3:GetObject` on `agent/*` is only needed when `--agent-url` points at
the bucket; with a GitHub release URL drop that statement.

#### The instance profile

The runner spec's `iamInstanceProfile` names a role that EC2 assumes for the
instance. The agent uses it for two things only: writing its run's
`manifest.json`, logs, metrics, profiles and artifacts under
`<prefix>/<run name>/<run id>/`, and downloading the objects a run config
lists under `inputs` (by convention under `inputs/`). The boot script does
not use the role at all (the agent binary, the plan and the boot log go
through presigned URLs), and the agent makes no EC2, SSM or IAM calls.

Trust policy: `ec2.amazonaws.com` may `sts:AssumeRole`. Permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": "arn:aws:s3:::<bucket>/<prefix>/*" },
    { "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::<bucket>/inputs/*" }
  ]
}
```

Everything a step does on the machine runs with this role, so do not widen
it for convenience: if a benchmark needs other AWS access, give it its own
credentials through the run config's `env` or an input file. Keep IMDSv2
reachable (the agent reads its region from it). The instance needs
outbound HTTPS to S3 and to whatever the bootstrap steps download (Docker,
Go, container registries). It needs no inbound rule of its own. Note that
when the runner spec sets no `securityGroupIds` the instance lands in the
VPC's default security group, which admits traffic from other members of
that group, so two runners in the same VPC can reach each other's listening
profilers (`otel` on 4317/4318); give runners a dedicated group with no
inbound rules if that matters.

#### One-time setup

Creating the bucket and the instance role is a human or IaC job, not the
worker's. A setup script or IaC that does it idempotently needs, in
addition to the worker permissions: `sts:GetCallerIdentity`,
`s3:CreateBucket`, `s3:PutPublicAccessBlock` (the bucket is private and
blocks public access), `iam:GetRole`, `iam:CreateRole`,
`iam:PutRolePolicy`, `iam:GetInstanceProfile`, `iam:CreateInstanceProfile`,
`iam:AddRoleToInstanceProfile`, and `ec2:DescribeVpcs` plus
`ec2:CreateDefaultVpc` for accounts without a default VPC. Set a lifecycle
rule on `<prefix>/` if you do not want results kept forever.

### Without a cloud account

`--mock-aws` swaps EC2, SSM and S3 for in-memory fakes: a mock instance is
a directory under `--state-dir`, the worker process runs its agent, and the
"S3 bucket" is listed at the end of the run. The `local` provider is the
same idea without pretending to be EC2 and keeps its instance records on
disk so `cleanup` can see them from another process.

```sh
# the whole pipeline in-process, no Hatchet, no AWS
machine-runner local --mock-aws -c examples/mock-ec2.json
machine-runner local -c examples/local-fs.json
machine-runner local -c examples/local-profilers.json   # pprof against a process serving net/http/pprof on 127.0.0.1:6061

# the Hatchet workflow against a local Hatchet with mocked AWS
machine-runner worker --mock-aws --runners-dir examples/runners --allow-inline-runners
machine-runner run --wait -c examples/mock-ec2.json     # carries its runner inline, hence the worker flag
machine-runner cleanup --hatchet --dry-run
```

Steps in mock / local mode run in the worker process with its privileges:
only run configs you trust. That is why a worker only registers the `local`
provider with `--mock-aws` or `--allow-local`, and only accepts inline
runner specs (like the one in `examples/mock-ec2.json`) with
`--allow-inline-runners`. Disk formatting never runs there because it is
EC2 user data.

## Security model

A run config's `steps` run as root on a machine the operator pays for, so
the boundary that matters is between what the operator configures and what
a run config may ask for. The rules below are enforced by the worker;
[SECURITY.md](SECURITY.md) has the reporting process and the full trust
model.

- **Runner specs are operator-owned.** The worker only accepts run configs
  whose `runner` block is a name (`"runner": {"name": "..."}`) resolved from
  its own `--runners-dir` / `MACHINE_RUNNER_RUNNERS_DIR`. Inline runner
  specs (an `ec2:` block in the workflow input) are rejected unless the
  worker is started with `--allow-inline-runners`
  (`MACHINE_RUNNER_ALLOW_INLINE_RUNNERS=true`). The `machine-runner run` CLI
  therefore sends only the runner name by default; `--runner <file>` embeds
  a spec and needs the worker flag. Region, instance type, AMI, subnet,
  security groups, instance profile, disks and user data never come from
  the workflow input.
- **No execution on the worker.** The `local` provider is only registered
  when the worker runs with `--mock-aws` or `--allow-local`
  (`MACHINE_RUNNER_ALLOW_LOCAL=true`); a production worker rejects
  `provider: local` configs, so a run can never execute on the worker itself
  with the worker's credentials. `machine-runner local` always allows it (it
  is in-process by definition).
- **Live machines are capped.** Provisioning refuses to launch while
  `--max-instances` managed instances (default 10) are alive across all
  runs and providers, whatever the callers ask for; a retried provision of
  the same run does not count. The Hatchet task's retries turn the refusal
  into a wait.
- **Regions are allow-listed.** The EC2 provider refuses to launch in a
  region that is not in the worker's `--regions`, so the cleanup cron always
  sees every instance the worker launched.
- **Integrity of what the instance runs.** The boot script verifies the
  SHA-256 of the agent binary and of `plan.json` before running them. The
  worker computes the agent digest by downloading the binary once per
  platform from `--agent-url` (so the worker needs read access to it) and
  embeds both digests in the user data. A tampered object makes the instance
  power off without running anything.
- **Manifests are attributed.** The worker only accepts a manifest whose
  `runId` matches the run it is watching; a forged `manifest.json` cannot end
  another run early or report success for it.
- **Boot script inputs are constrained.** Runner-spec fields that reach the
  boot script (`device`, `mountPath`, `filesystem`, `owner`, `workDir`) are
  validated against strict character sets and single-quoted; `filesystem`
  must be `ext4` or `xfs`.
- **Secrets hygiene.** The manifest, the workflow output and the boot log
  carry a redacted copy of the run config (every `env` value replaced by
  `<redacted>`); only `plan.json`, which the instance alone reads, has the
  real values. Process command lines in the metrics have `password=`,
  `token=`, `secret=`, `key=` style values and URL userinfo masked.
- **Loopback by default.** The otel profiler listens on 127.0.0.1; set
  `grpcListen` / `httpListen` to `:4317` / `:4318` explicitly to accept
  telemetry from containers.
- **Bounded transfers.** S3 reads are capped at 256 MiB per object and
  uploads at 2 GiB per artifact; artifact globs skip symlinks and
  non-regular files; step logs are capped at 8 MiB.

What the model does not do: it does not sandbox `steps` (they are root on
the instance, with the instance profile), it does not meter spend beyond
retention and the 6h cap, and it does not authenticate who may trigger the
workflow beyond the Hatchet tenant's own API tokens. Run the worker on a
dedicated tenant.

## Configuration reference

### Environment variables and flags

Every flag has an environment variable; the flag wins when both are set.

| variable | flag | commands | meaning |
| --- | --- | --- | --- |
| `MACHINE_RUNNER_AGENT_URL` | `--agent-url` | worker, local | where instances download the agent: `https://...` or `s3://bucket/key` with `{os}` / `{arch}` placeholders. Required for EC2 runs. |
| `MACHINE_RUNNER_BUCKET` | `--bucket` | run, local, validate | export to this S3 bucket instead of what the config says (`--prefix` sets the key prefix) |
| `MACHINE_RUNNER_REGIONS` | `--regions` | worker, cleanup, local | comma-separated AWS regions the worker may launch in and the cleanup scans (default: the SDK's region) |
| `MACHINE_RUNNER_RUNNERS_DIR` | `--runners-dir` | worker, run, local, validate | directory of runner YAML files; the worker resolves run configs' runner names here |
| `MACHINE_RUNNER_STATE_DIR` | `--state-dir` | all | local provider instances and mock EC2 working directories (default `.machine-runner`; `/home/runner/.machine-runner` in the image) |
| `MACHINE_RUNNER_MOCK_AWS` | `--mock-aws` | all | in-memory EC2, SSM and S3 fakes; implies `--allow-local` |
| `MACHINE_RUNNER_ALLOW_LOCAL` | `--allow-local` | worker | register the `local` provider on a real worker (steps run in the worker process) |
| `MACHINE_RUNNER_ALLOW_INLINE_RUNNERS` | `--allow-inline-runners` | worker | accept run configs that embed a full runner spec instead of a name |
| `MACHINE_RUNNER_MAX_INSTANCES` | `--max-instances` | worker, local | refuse to provision while this many managed instances are alive across all runs (default 10; `-1` removes the cap) |
| `MACHINE_RUNNER_LOG_LEVEL` | `--log-level` | all | `debug`, `info` (default), `warn`, `error` |
| `MACHINE_RUNNER_CLEANUP_CRON` | `--cleanup-cron` | worker | cleanup schedule (default `*/15 * * * *`); empty disables the cron |
| `HATCHET_CLIENT_TOKEN`, `HATCHET_CLIENT_HOST_PORT`, `HATCHET_CLIENT_TLS_STRATEGY` | | worker, run, cleanup `--hatchet` | the Hatchet Go SDK's client settings |
| `AWS_REGION`, `AWS_ACCESS_KEY_ID`, ... | | worker, cleanup, local | the AWS SDK default credential chain |

Other worker flags: `--cleanup-max-age` (default and cap 6h),
`--cleanup-dry-run`, `--slots` (10), `--worker-name` (`machine-runner`),
`--poll-interval` (5s; 200ms with `--mock-aws`). Run flags: `--runner-name
<name>` (reference one of the worker's runners, replacing the config's
runner block), `--runner <file>` (embed a spec; needs
`--allow-inline-runners` on the worker), `--name`, `--env KEY=VALUE`,
`--wait`.

### Hatchet names

| what | name |
| --- | --- |
| run workflow | `machine-runner-run` (tasks `provision`, `watch`, `terminate`, `report`; the `report` task's output is the `RunOutput`) |
| cleanup task | `machine-runner-cleanup` |
| cleanup cron | `*/15 * * * *` |
| workflow version | `manifest-v<N>`, from `agent.ManifestVersion` |
| run metadata | `run-name`, `runner` (set by `machine-runner run`) |
| instance tags | `machine-runner:managed=true`, `machine-runner:run-id`, `machine-runner:run-name`, `machine-runner:runner`, `machine-runner:created-at`, `machine-runner:expires-at`, `Name`, plus the runner's `labels` and the spec's `tags` |

### Limits

| limit | value | enforced by |
| --- | --- | --- |
| `DefaultRetention` | 2h | runner spec validation when `retention` is unset |
| `MaxInstanceLifetime` | 6h | runner spec validation (`retention`), run config validation (`timeout`), the cleanup cron (max age, cannot be raised), the worker's `--cleanup-max-age` |
| run `timeout` | positive, at most the runner's `retention` | run config validation |
| `readyTimeout` | 15m default | the worker gives up when the agent has not reported by then |
| S3 object read | 256 MiB | `s3export.MaxGetBytes` |
| S3 object upload | 2 GiB per artifact | `s3export.MaxPutBytes` |
| step log | 8 MiB | `agent.MaxLogBytes` |
| `metrics.interval` | 1s minimum, 5s default | run config validation |
| `inputs[].dest` | relative, no `..` | run config validation |
| runner `workDir` | absolute | runner spec validation |

### The documents

Run config (`config.RunConfig`): `name`, `runner` (`{"name": ...}`),
`inputs[]` (`key`, `dest`), `steps[]` (`name`, `run`, `env`, `workDir`,
`timeout`, `continueOnError`), `artifacts[]`, `env`, `metrics` (`disabled`,
`interval`, `flushInterval`, `minCpuPercent`, `minRssBytes`), `profilers[]`
(`tool`, `steps`, `config`), `export` (`kind`: `s3` with `bucket`, `prefix`,
`region`, or `fs` with `dir`), `timeout`, `metadata`.

Runner spec (`config.RunnerSpec`): `name`, `description`, `provider`
(`ec2` or `local`), `retention`, `labels`, `workDir`, `readyTimeout`,
`bootstrap[]` (steps), and the `ec2` block: `region`, `instanceType`, `ami`,
`ubuntuRelease`, `subnetId`, `securityGroupIds`, `iamInstanceProfile`,
`rootVolumeGiB`, `rootVolumeType`, `associatePublicIp`, `disks[]`
(`device`, `mountPath`, `filesystem`, `owner`), `userData`, `tags`. Unknown
fields are rejected in both documents.

## Adding a provider

1. Add a `ProviderAzure` constant and an `Azure *AzureSpec` block to
   `config.RunnerSpec`, with validation.
2. Implement `provider.Provider` under `pkg/provider/azure/`: `Provision`
   must apply `ProvisionRequest.ManagedTags`, boot the machine into
   `machine-runner agent` using `ProvisionRequest.PlanURL` / `AgentURL`
   (see `ec2.UserData`), verify `PlanSHA256` and the agent digest before
   executing them, and give it an identity that may write to the export
   location; `List` must return every instance carrying
   `provider.TagManaged`. Talk to the SDK through a narrow interface and
   ship a fake.
3. Register it in `pkg/app` and the cleanup covers it automatically.

## Tests

```sh
go test -race ./...
```

The agent tests drive step execution and export; the runner tests drive
the full worker pipeline (success, failure, an agent that never reports, an
instance that dies mid-run, provisioning failure, cleanup decisions) against
the EC2, SSM and S3 fakes with in-process boots. There is no test for the
Hatchet declarations themselves; run them against a local Hatchet as above.

## Dependencies

Dependabot opens weekly pull requests for Go modules (AWS SDK modules
grouped, other minor and patch bumps grouped, majors separate), GitHub
Actions and the Docker base images (`.github/dependabot.yml`). The
`dependabot-auto-merge` workflow approves and enables auto-merge for patch
and minor bumps; auto-merge completes only after the required CI checks
pass. For that to work the repository needs, under Settings: "Allow
auto-merge" (General), a ruleset or branch protection on `main` that
requires the `vet, test, govulncheck`, `golangci-lint` and `docker build`
checks, Dependabot security updates (Code security), and "Allow GitHub
Actions to create and approve pull requests" (Actions, Workflow
permissions).

## License

MIT, see [LICENSE](LICENSE).

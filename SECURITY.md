# Security

## Reporting a vulnerability

Please do not open a public issue for a security problem. Email
**security@hatchet.run** with a description, the affected version or commit,
and reproduction steps if you have them. You will get an acknowledgement
within two business days and a fix or a mitigation plan within 30 days for
confirmed issues. We will credit you in the release notes unless you ask us
not to.

## Trust boundaries

machine-runner launches machines that run arbitrary shell as root and
exports what they produce. Knowing who is trusted with what is most of the
security model.

### Who can do what

| principal | trusted to |
| --- | --- |
| the **operator** who runs the worker | everything: they own the runner specs (`--runners-dir`), the worker's AWS credentials, the Hatchet tenant, the S3 bucket and the agent binary URL |
| whoever can **trigger a run** on the Hatchet tenant | submit a run config: commands, environment, inputs, artifact globs, profilers, export location (within the constraints below) |
| the **instance** (its instance profile) | write under its own run prefix and read `inputs/` in the bucket; nothing else |
| anyone with **write access to the S3 bucket** | not trusted; see integrity below |

### Run configs are operator-trusted, except as constrained

A run config's `steps` run as root on the instance with the instance
profile's credentials. That is the product. What a run config may *not* do
is choose the machine or escape it:

- The `runner` block must be a name (`"runner": {"name": "..."}`) that the
  worker resolves from its own `--runners-dir`. Inline runner specs (an
  `ec2:` block in the workflow input) are rejected unless the worker is
  started with `--allow-inline-runners`. Region, instance type, AMI, subnet,
  security groups, instance profile, disks and user data therefore come from
  files the operator controls.
- The `local` provider, which executes steps in the worker process itself,
  is only registered when the worker runs with `--mock-aws` or
  `--allow-local`. A production worker rejects `provider: local` configs.
- The EC2 provider refuses to launch in a region outside the worker's
  `--regions`, so the cleanup cron can always see what was launched.
- Runner-spec fields that reach the boot script (`device`, `mountPath`,
  `filesystem`, `owner`, `workDir`) are validated against strict character
  sets and single-quoted; `filesystem` must be `ext4` or `xfs`.

Anyone who can trigger workflows on the tenant can start a billable machine.
Run the worker on a dedicated Hatchet tenant and treat its API tokens as
deploy credentials.

### Integrity of what the instance executes

The boot script downloads the agent binary and `plan.json` from URLs that a
bucket writer could otherwise tamper with. The worker computes the SHA-256
of the agent binary (downloaded once per platform from `--agent-url`) and of
the plan, embeds both digests in the instance's user data, and the boot
script verifies them before executing anything. A mismatch powers the
instance off without running the plan. The worker only accepts a manifest
whose `runId` matches the run it is watching, so a forged manifest cannot
end another run early.

### Instance role = root on the box

Everything a step does runs as root with the instance profile. Keep that
role to `s3:PutObject` on `<prefix>/*` and `s3:GetObject` on `inputs/*`; if
a benchmark needs other AWS access, give it its own credentials through the
run config rather than widening the role. Instances in a VPC's default
security group can reach each other; give runners a dedicated group with no
inbound rules if that matters.

### Secrets hygiene

The manifest, the workflow output and the boot log carry a redacted copy of
the run config (every `env` value replaced by `<redacted>`). Only
`plan.json`, which the instance alone reads, has the real values. Process
command lines captured by the metrics sampler have `password=`, `token=`,
`secret=`, `key=` style values and URL userinfo masked. The `pgstat`
profiler redacts connection URLs. Presigned URLs in user data are bearer
credentials for the lifetime of the run; the bucket should block public
access and the worker policy should be scoped to the results prefix.

### Resource bounds

Instances live at most 6 hours whatever the configuration says; the cleanup
cron enforces it every 15 minutes. S3 reads are capped at 256 MiB per object
and uploads at 2 GiB per artifact; artifact globs skip symlinks and
non-regular files. The OTLP receiver (`otel` profiler) listens on
127.0.0.1 by default and caps request bodies.

## Supported versions

Only the latest release receives fixes.

# Contributing

Thanks for helping. This is a small Go module; the bar for a change is that
it builds, is vetted, is tested, and does not widen what a run config may
do (see [SECURITY.md](SECURITY.md)).

## Before you open a pull request

```sh
go build ./...
go vet ./...
go test -race ./...
go run golang.org/x/vuln/cmd/govulncheck@latest ./...
golangci-lint run        # optional locally; CI runs the linters in .golangci.yml
```

CI runs the same commands plus `docker build .`.

## Running the pipeline without a cloud account

`--mock-aws` swaps EC2, SSM and S3 for in-memory fakes, so the whole
provision / watch / terminate / cleanup path runs on a laptop:

```sh
go build ./cmd/machine-runner
./machine-runner local --mock-aws -c examples/mock-ec2.json
./machine-runner local -c examples/local-fs.json
```

To exercise the Hatchet workflows themselves, run a local Hatchet
(hatchet-lite) and set `HATCHET_CLIENT_TOKEN`, then:

```sh
./machine-runner worker --mock-aws --runners-dir examples/runners --allow-inline-runners
./machine-runner run --wait -c examples/mock-ec2.json
./machine-runner cleanup --hatchet --dry-run
```

## What to include

- A test for behaviour changes. The runner tests drive the full pipeline
  against the fakes; the agent tests cover step execution and export.
- A README update when a flag, environment variable, document field or
  exported object changes. The "Configuration reference" section is the
  contract consumers depend on.
- No account-specific values anywhere: no bucket names, account ids, subnet,
  security-group or AMI ids. Use `<bucket>`-style placeholders.

## Releases

Tags `v*` build the linux/amd64 and linux/arm64 agent binaries with
`checksums.txt` and push the worker image to
`ghcr.io/hatchet-dev/machine-runner-workflow`. See
`.github/workflows/release.yml` and `.goreleaser.yaml`.

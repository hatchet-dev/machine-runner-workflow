package ec2

import (
	"fmt"
	"strings"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

// AgentLogPath is where the boot script logs on the instance.
const AgentLogPath = "/var/log/machine-runner.log"

// AgentPath is where the boot script installs the agent binary.
const AgentPath = "/usr/local/bin/machine-runner"

// UserData renders the cloud-init user data for a runner: a root shell
// script that formats and mounts the spec's local disks, runs the spec's own
// user data, fetches the agent binary and the plan from their presigned
// URLs, checks both against the digests the worker computed, runs the
// agent, and powers the machine off, which terminates it. The machine needs
// outbound HTTPS and nothing inbound.
//
// Every value that comes from the runner spec is single-quoted with shq
// (the spec's validation also restricts them to safe character sets); the
// spec's own userData is the one deliberately executable field.
func UserData(spec *config.EC2Spec, workDir string, agent provider.AgentBinary, planURL, planSHA256, bootLogURL string) string {
	if workDir == "" {
		workDir = config.DefaultEC2WorkDir
	}
	var b strings.Builder
	b.WriteString("#!/bin/bash\n")
	// whatever happens, the machine goes away; failures are reported
	// through the manifest and the boot log, not by leaving a box to log
	// into
	b.WriteString("finish() {\n")
	if bootLogURL != "" {
		b.WriteString("  sleep 1\n")
		fmt.Fprintf(&b, "  curl -sS --retry 3 --max-time 120 -X PUT -H 'Content-Type: text/plain' --upload-file %s %s || true\n", AgentLogPath, shq(bootLogURL))
	}
	b.WriteString("  shutdown -h now\n")
	b.WriteString("}\n")
	b.WriteString("trap finish EXIT\n")
	b.WriteString("set -uo pipefail\n")
	fmt.Fprintf(&b, "exec > >(tee -a %s) 2>&1\n", AgentLogPath)
	b.WriteString("echo \"machine-runner boot $(date -u +%FT%TZ) on $(hostname) ($(uname -m))\"\n")
	// unattended-upgrades runs at first boot: it holds the apt lock the
	// bootstrap needs, sometimes for minutes, and competes with the
	// benchmark for CPU. The machine lives for hours; it does not need them.
	b.WriteString("systemctl disable --now apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service >/dev/null 2>&1 || true\n")
	b.WriteString("systemctl stop apt-daily.service apt-daily-upgrade.service >/dev/null 2>&1 || true\n")
	b.WriteString("for _ in $(seq 1 120); do fuser /var/lib/dpkg/lock-frontend /var/lib/apt/lists/lock >/dev/null 2>&1 || break; sleep 1; done\n")

	if spec != nil {
		for _, d := range spec.Disks {
			fs := d.Filesystem
			if fs == "" {
				fs = "ext4"
			}
			dev, mnt := shq(d.Device), shq(d.MountPath)
			fmt.Fprintf(&b, "\n# disk %s -> %s (%s)\n", dev, mnt, shq(fs))
			fmt.Fprintf(&b, "for _ in $(seq 1 60); do [ -b %s ] && break; sleep 1; done\n", dev)
			fmt.Fprintf(&b, "if ! blkid %s >/dev/null 2>&1; then mkfs.%s -F %s; fi\n", dev, fs, dev)
			fmt.Fprintf(&b, "mkdir -p %s\n", mnt)
			// Ubuntu's cloud-init mounts the first instance-store disk at
			// /mnt before user data runs; reuse that mount instead of
			// fighting it
			fmt.Fprintf(&b, "existing=$(findmnt -n -o TARGET --source %s | head -1 || true)\n", dev)
			fmt.Fprintf(&b, "if mountpoint -q %s; then :; elif [ -n \"$existing\" ]; then mount --bind \"$existing\" %s; else mount -o noatime,discard %s %s; fi\n", mnt, mnt, dev, mnt)
			if d.Owner != "" {
				own := shq(d.Owner)
				fmt.Fprintf(&b, "chown %s:%s %s\n", own, own, mnt)
			}
		}
		if ud := strings.TrimSpace(spec.UserData); ud != "" {
			b.WriteString("\n# runner spec userData\n")
			b.WriteString(strings.TrimPrefix(ud, "#!/bin/bash"))
			b.WriteString("\n")
		}
	}

	b.WriteString("\n# machine-runner agent\n")
	// cloud-init runs this as root with no HOME; steps (go, docker, task)
	// need one
	b.WriteString("export HOME=${HOME:-/root}\n")
	wd := shq(workDir)
	fmt.Fprintf(&b, "mkdir -p %s && cd %s || exit 1\n", wd, wd)
	// downloads: bounded in time, and whatever lands is checked against the
	// digest the worker computed before anything is executed. A failed check
	// ends the boot (and so the machine) without running the agent.
	fmt.Fprintf(&b, "curl -fsSL --retry 10 --retry-all-errors --max-time 600 %s -o %s || { echo 'agent download failed'; exit 1; }\n", shq(agent.URL), AgentPath)
	if agent.SHA256 != "" {
		fmt.Fprintf(&b, "echo %s | sha256sum -c - >/dev/null || { echo 'agent binary digest mismatch; refusing to run it'; exit 1; }\n", shq(agent.SHA256+"  "+AgentPath))
	}
	fmt.Fprintf(&b, "chmod +x %s\n", AgentPath)
	fmt.Fprintf(&b, "curl -fsSL --retry 10 --retry-all-errors --max-time 120 %s -o plan.json || { echo 'plan download failed'; exit 1; }\n", shq(planURL))
	if planSHA256 != "" {
		fmt.Fprintf(&b, "echo %s | sha256sum -c - >/dev/null || { echo 'plan digest mismatch; refusing to run it'; exit 1; }\n", shq(planSHA256+"  plan.json"))
	}
	fmt.Fprintf(&b, "%s agent --plan plan.json --work-dir %s\n", AgentPath, wd)
	return b.String()
}

// shq quotes s for a POSIX shell: single quotes, with embedded single
// quotes closed, escaped and reopened. Unlike Go's %q (double quotes), the
// shell expands nothing inside.
func shq(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

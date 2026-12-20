// Package localexec runs commands on this machine, rooted at a working
// directory. The agent uses it on the instance; in local and mock mode the
// worker process uses it, with its own privileges, so only run configs you
// trust.
package localexec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/transport"
)

// Transport runs commands in a directory on the worker.
type Transport struct {
	dir string
}

// New returns a transport rooted at dir, creating it.
func New(dir string) (*Transport, error) {
	if dir == "" {
		return nil, errors.New("localexec: working directory is not set")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // the work dir is read by containers running as other users
		return nil, err
	}
	return &Transport{dir: dir}, nil
}

// Dir is the transport's working directory.
func (t *Transport) Dir() string { return t.dir }

func (t *Transport) resolve(p string) string {
	if p == "" {
		return t.dir
	}
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(t.dir, p)
}

// Run implements transport.Transport.
func (t *Transport) Run(ctx context.Context, cmd transport.Command) (transport.Result, error) {
	workDir := t.resolve(cmd.WorkDir)
	if err := os.MkdirAll(workDir, 0o755); err != nil { //nolint:gosec // same: step work dirs are bind-mounted into containers
		return transport.Result{}, err
	}

	// bash gives pipefail, so `benchmark | tee log` fails when the benchmark
	// does; dash (Ubuntu's sh) has no pipefail, so plain sh only gets -e
	shell, prelude := "/bin/sh", "set -e\n"
	if _, err := os.Stat("/bin/bash"); err == nil {
		shell, prelude = "/bin/bash", "set -eo pipefail\n"
	}
	c := exec.CommandContext(ctx, shell, "-c", prelude+cmd.Script)
	c.Dir = workDir
	c.Env = os.Environ()
	if os.Getenv("HOME") == "" {
		// cloud-init runs boot scripts without HOME; Go, Docker and most
		// tools need one for their caches and config
		c.Env = append(c.Env, "HOME="+t.dir)
	}
	keys := make([]string, 0, len(cmd.Env))
	for k := range cmd.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		c.Env = append(c.Env, k+"="+cmd.Env[k])
	}
	c.Env = append(c.Env, "MACHINE_RUNNER_WORKDIR="+t.dir)
	c.Stdout = cmd.Stdout
	c.Stderr = cmd.Stderr
	c.WaitDelay = 5 * time.Second

	start := time.Now()
	err := c.Run()
	res := transport.Result{Duration: time.Since(start)}

	var ee *exec.ExitError
	switch {
	case err == nil:
		return res, nil
	case errors.As(err, &ee):
		res.ExitCode = ee.ExitCode()
		if ctx.Err() != nil {
			return res, fmt.Errorf("%w: %w", ctx.Err(), &transport.ExitError{Code: res.ExitCode})
		}
		return res, &transport.ExitError{Code: res.ExitCode}
	default:
		return res, err
	}
}

// Upload implements transport.Transport.
func (t *Transport) Upload(_ context.Context, path string, r io.Reader, mode fs.FileMode) error {
	dst := t.resolve(path)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil { //nolint:gosec // inputs land under the work dir, same readers
		return err
	}
	if mode == 0 {
		mode = 0o644
	}
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// Download implements transport.Transport.
func (t *Transport) Download(_ context.Context, path string) (io.ReadCloser, error) {
	return os.Open(t.resolve(path))
}

// Glob implements transport.Transport. Results are relative to the working
// directory when the pattern was.
func (t *Transport) Glob(_ context.Context, pattern string) ([]string, error) {
	abs := filepath.IsAbs(pattern)
	matches, err := filepath.Glob(t.resolve(pattern))
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		// regular files only: no directories, and no symlinks or device
		// nodes, which could point an artifact pattern at anything on the
		// box (or block the collector on /dev/zero)
		info, err := os.Lstat(m)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if !abs {
			rel, err := filepath.Rel(t.dir, m)
			if err == nil && !strings.HasPrefix(rel, "..") {
				m = rel
			}
		}
		out = append(out, m)
	}
	sort.Strings(out)
	return out, nil
}

// Close implements transport.Transport.
func (t *Transport) Close() error { return nil }

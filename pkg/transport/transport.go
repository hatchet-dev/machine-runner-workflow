// Package transport is how the agent runs commands and moves files on the
// machine it is on. The worker never executes anything remotely: the only
// implementation runs locally, on the instance (or on the worker in local
// and mock mode).
package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"
)

// Command is one shell script to run on the instance.
type Command struct {
	// Script is passed to `sh -c`.
	Script string
	// Env is exported before the script runs.
	Env map[string]string
	// WorkDir is the directory to run in, relative to the instance working
	// directory unless absolute. Empty means the working directory.
	WorkDir string
	// Stdout and Stderr receive the command's output when set.
	Stdout io.Writer
	Stderr io.Writer
}

// Result describes a finished command.
type Result struct {
	ExitCode int
	Duration time.Duration
}

// ExitError is returned by Run when the command ran but exited non-zero.
type ExitError struct {
	Code int
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("command exited with status %d", e.Code)
}

// ExitCode returns the exit code wrapped in err, or -1 when err is not an
// ExitError.
func ExitCode(err error) int {
	var ee *ExitError
	if errors.As(err, &ee) {
		return ee.Code
	}
	return -1
}

// Transport runs commands and moves files on the machine the agent runs
// on. Paths are relative to the working directory unless absolute.
type Transport interface {
	// Run executes the command. It returns an *ExitError when the command
	// exits non-zero and some other error when it could not be run at all.
	Run(ctx context.Context, cmd Command) (Result, error)
	// Upload writes r to path, creating parent directories.
	Upload(ctx context.Context, path string, r io.Reader, mode fs.FileMode) error
	// Download opens path for reading.
	Download(ctx context.Context, path string) (io.ReadCloser, error)
	// Glob lists the files matching pattern (sh glob syntax). Directories
	// are not returned.
	Glob(ctx context.Context, pattern string) ([]string, error)
	// Close releases resources.
	Close() error
}

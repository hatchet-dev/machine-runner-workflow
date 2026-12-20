package localexec

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/transport"
)

func TestRunUploadDownloadGlob(t *testing.T) {
	ctx := context.Background()
	tr, err := New(filepath.Join(t.TempDir(), "i-1"))
	require.NoError(t, err)
	defer tr.Close()

	var out bytes.Buffer
	res, err := tr.Run(ctx, transport.Command{
		Script: "echo \"hello $WHO from $(basename \"$PWD\")\"; mkdir -p results; echo data > results/a.json; echo more > results/b.txt",
		Env:    map[string]string{"WHO": "world"},
		Stdout: &out,
		Stderr: &out,
	})
	require.NoError(t, err)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "hello world from i-1\n", out.String())

	// relative work dir
	out.Reset()
	_, err = tr.Run(ctx, transport.Command{Script: "pwd", WorkDir: "results", Stdout: &out})
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(strings.TrimSpace(out.String()), filepath.Join("i-1", "results")))

	// non-zero exit
	out.Reset()
	res, err = tr.Run(ctx, transport.Command{Script: "echo failing >&2; exit 3", Stderr: &out})
	require.Error(t, err)
	assert.Equal(t, 3, transport.ExitCode(err))
	assert.Equal(t, 3, res.ExitCode)
	assert.Equal(t, "failing\n", out.String())

	// set -e stops at the first failing command
	_, err = tr.Run(ctx, transport.Command{Script: "false\necho should-not-run > results/c.txt"})
	require.Error(t, err)

	files, err := tr.Glob(ctx, "results/*")
	require.NoError(t, err)
	assert.Equal(t, []string{"results/a.json", "results/b.txt"}, files)

	files, err = tr.Glob(ctx, "nothing/*")
	require.NoError(t, err)
	assert.Empty(t, files)

	require.NoError(t, tr.Upload(ctx, "in/script.sh", strings.NewReader("echo uploaded\n"), 0o755))
	out.Reset()
	_, err = tr.Run(ctx, transport.Command{Script: "./in/script.sh", Stdout: &out})
	require.NoError(t, err)
	assert.Equal(t, "uploaded\n", out.String())

	rc, err := tr.Download(ctx, "results/a.json")
	require.NoError(t, err)
	b, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "data\n", string(b))

	_, err = tr.Download(ctx, "results/missing")
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestPipelineFailuresAreNotMasked(t *testing.T) {
	tr, err := New(t.TempDir())
	require.NoError(t, err)
	_, err = tr.Run(context.Background(), transport.Command{Script: "false | cat"})
	require.Error(t, err, "pipefail: the benchmark's exit code survives a tee")
	assert.Equal(t, 1, transport.ExitCode(err))
}

func TestHomeIsAlwaysSet(t *testing.T) {
	t.Setenv("HOME", "")
	tr, err := New(t.TempDir())
	require.NoError(t, err)
	var out bytes.Buffer
	_, err = tr.Run(context.Background(), transport.Command{Script: "echo \"$HOME\"", Stdout: &out})
	require.NoError(t, err)
	assert.Equal(t, tr.Dir()+"\n", out.String())
}

func TestRunHonoursContext(t *testing.T) {
	tr, err := New(t.TempDir())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = tr.Run(ctx, transport.Command{Script: "sleep 5"})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 3*time.Second)
}

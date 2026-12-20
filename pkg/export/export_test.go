package export

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunPrefix(t *testing.T) {
	assert.Equal(t, "bench/run-1", RunPrefix("", "bench", "run-1"))
	assert.Equal(t, "p/q/bench/run-1", RunPrefix("/p/q/", "bench", "run-1"))
}

func TestFS(t *testing.T) {
	dir := t.TempDir()
	e := FS{Dir: dir}
	require.NoError(t, e.Put(context.Background(), "/a/b/c.txt", strings.NewReader("x"), "text/plain"))
	b, err := os.ReadFile(filepath.Join(dir, "a", "b", "c.txt"))
	require.NoError(t, err)
	assert.Equal(t, "x", string(b))
	assert.Equal(t, filepath.Join(dir, "a", "b", "c.txt"), e.Location("a/b/c.txt"))
	assert.Error(t, e.Put(context.Background(), "../escape", strings.NewReader("x"), ""))

	got, err := e.Get(context.Background(), "a/b/c.txt")
	require.NoError(t, err)
	assert.Equal(t, "x", string(got))
	_, err = e.Get(context.Background(), "a/b/missing")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestMemory(t *testing.T) {
	m := &Memory{}
	_, err := m.Get(context.Background(), "k")
	assert.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, m.Put(context.Background(), "k", strings.NewReader("v"), ""))
	got, err := m.Get(context.Background(), "k")
	require.NoError(t, err)
	assert.Equal(t, "v", string(got))
}

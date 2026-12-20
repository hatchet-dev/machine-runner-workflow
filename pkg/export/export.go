// Package export is the channel between the instance and the worker: the
// agent writes the plan's results (manifest, step logs, artifacts) there and
// the worker reads the manifest back. S3 is the production destination; the
// filesystem exporter is for local runs and tests.
package export

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned by Get for a missing key.
var ErrNotFound = errors.New("object not found")

// Exporter stores and reads objects under keys. Keys use "/" separators and
// no leading slash.
type Exporter interface {
	Kind() string
	// Put stores r under key.
	Put(ctx context.Context, key string, r io.Reader, contentType string) error
	// Get returns the object under key, or ErrNotFound.
	Get(ctx context.Context, key string) ([]byte, error)
	// Location is a human-readable address for key (an s3:// URL, a path).
	Location(key string) string
}

// Presigner is implemented by exporters that can hand out a URL from which
// an object can be fetched without credentials for a while. The EC2
// provider uses it to give a booting instance its plan and agent binary.
type Presigner interface {
	PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error)
	// PresignPut is the same for writing one object, so a machine can report
	// something (its boot log) before it has any credentials of its own.
	PresignPut(ctx context.Context, key string, ttl time.Duration) (string, error)
}

// RunPrefix is the key prefix every object of a run is written under:
// <prefix>/<run name>/<run id>.
func RunPrefix(prefix, runName, runID string) string {
	parts := []string{}
	if p := strings.Trim(prefix, "/"); p != "" {
		parts = append(parts, p)
	}
	parts = append(parts, runName, runID)
	return strings.Join(parts, "/")
}

// FS writes objects as files under Dir.
type FS struct {
	Dir string
}

// Kind implements Exporter.
func (FS) Kind() string { return "fs" }

// Put implements Exporter.
func (f FS) Put(_ context.Context, key string, r io.Reader, _ string) error {
	if f.Dir == "" {
		return errors.New("fs exporter: directory is not set")
	}
	key = strings.Trim(key, "/")
	if key == "" || strings.Contains(key, "..") {
		return fmt.Errorf("fs exporter: invalid key %q", key)
	}
	path := filepath.Join(f.Dir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	w, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, r); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

// Get implements Exporter.
func (f FS) Get(_ context.Context, key string) ([]byte, error) {
	key = strings.Trim(key, "/")
	if key == "" || strings.Contains(key, "..") {
		return nil, fmt.Errorf("fs exporter: invalid key %q", key)
	}
	b, err := os.ReadFile(filepath.Join(f.Dir, filepath.FromSlash(key)))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	return b, err
}

// Location implements Exporter.
func (f FS) Location(key string) string {
	return filepath.Join(f.Dir, filepath.FromSlash(strings.Trim(key, "/")))
}

// Memory keeps objects in a map, for tests.
type Memory struct {
	mu      sync.Mutex
	objects map[string][]byte
}

// Kind implements Exporter.
func (*Memory) Kind() string { return "memory" }

// Put implements Exporter.
func (m *Memory) Put(_ context.Context, key string, r io.Reader, _ string) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objects == nil {
		m.objects = map[string][]byte{}
	}
	m.objects[strings.Trim(key, "/")] = b
	return nil
}

// Location implements Exporter.
func (*Memory) Location(key string) string { return "memory:" + key }

// Get implements Exporter.
func (m *Memory) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[strings.Trim(key, "/")]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

// PresignGet implements Presigner with a URL nothing serves; mock instances
// never fetch it.
func (*Memory) PresignGet(_ context.Context, key string, _ time.Duration) (string, error) {
	return "https://memory.invalid/" + strings.Trim(key, "/"), nil
}

// PresignPut implements Presigner.
func (*Memory) PresignPut(_ context.Context, key string, _ time.Duration) (string, error) {
	return "https://memory.invalid/" + strings.Trim(key, "/") + "?put", nil
}

// Keys returns the stored keys, sorted.
func (m *Memory) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

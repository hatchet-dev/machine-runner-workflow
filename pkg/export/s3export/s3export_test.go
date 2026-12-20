package s3export

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
)

func TestExporter(t *testing.T) {
	fake := NewFake()
	api, presign := fake.Factory()("us-east-1")
	e, err := New(api, presign, "bucket")
	require.NoError(t, err)

	require.NoError(t, e.Put(context.Background(), "/p/manifest.json", strings.NewReader(`{}`), "application/json"))
	o, ok := fake.Get("bucket", "p/manifest.json")
	require.True(t, ok)
	assert.Equal(t, `{}`, string(o.Body))
	assert.Equal(t, "application/json", o.ContentType)
	assert.Equal(t, "s3://bucket/p/manifest.json", e.Location("p/manifest.json"))
	assert.Equal(t, []string{"p/manifest.json"}, fake.Keys("bucket"))

	got, err := e.Get(context.Background(), "p/manifest.json")
	require.NoError(t, err)
	assert.Equal(t, `{}`, string(got))
	_, err = e.Get(context.Background(), "p/missing")
	assert.ErrorIs(t, err, export.ErrNotFound)

	u, err := e.PresignGet(context.Background(), "p/plan.json", time.Hour)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(u, "https://bucket.s3.fake/p/plan.json?"), u)

	pu, err := e.PresignPut(context.Background(), "p/logs/boot.log", time.Hour)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(pu, "https://bucket.s3.fake/p/logs/boot.log?"), pu)

	_, err = New(nil, nil, "bucket")
	assert.Error(t, err)
	_, err = New(fake, nil, "")
	assert.Error(t, err)
	noPresign, _ := New(fake, nil, "bucket")
	_, err = noPresign.PresignGet(context.Background(), "k", time.Hour)
	assert.Error(t, err)
}

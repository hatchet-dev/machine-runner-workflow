// Package s3export exports run results to S3 through narrow API interfaces
// that *s3.Client, *s3.PresignClient and the in-memory Fake all satisfy.
package s3export

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
)

// API is the subset of the S3 client the exporter uses.
type API interface {
	PutObject(ctx context.Context, params *awss3.PutObjectInput, optFns ...func(*awss3.Options)) (*awss3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *awss3.GetObjectInput, optFns ...func(*awss3.Options)) (*awss3.GetObjectOutput, error)
}

// PresignAPI is the subset of the S3 presign client the exporter uses.
type PresignAPI interface {
	PresignGetObject(ctx context.Context, params *awss3.GetObjectInput, optFns ...func(*awss3.PresignOptions)) (*v4.PresignedHTTPRequest, error)
	PresignPutObject(ctx context.Context, params *awss3.PutObjectInput, optFns ...func(*awss3.PresignOptions)) (*v4.PresignedHTTPRequest, error)
}

// ClientFactory returns the clients for a bucket's region ("" for the
// default region).
type ClientFactory func(region string) (API, PresignAPI)

// Size limits. The worker and the agent buffer objects in memory; an
// object (or a special file offered as an artifact) must not be able to
// exhaust either.
const (
	// MaxPutBytes bounds one upload (an artifact, a profile dump).
	MaxPutBytes int64 = 2 << 30
	// MaxGetBytes bounds one download (a manifest, a plan, an input).
	MaxGetBytes int64 = 256 << 20
)

// ErrTooLarge is returned when an object exceeds the size limits.
var ErrTooLarge = errors.New("object exceeds the size limit")

// Exporter writes to one bucket.
type Exporter struct {
	client  API
	presign PresignAPI
	bucket  string
}

// New returns an exporter for bucket. presign may be nil when presigned
// URLs are not needed (the agent side).
func New(client API, presign PresignAPI, bucket string) (*Exporter, error) {
	if client == nil {
		return nil, errors.New("s3 exporter: client is nil")
	}
	if bucket == "" {
		return nil, errors.New("s3 exporter: bucket is required")
	}
	return &Exporter{client: client, presign: presign, bucket: bucket}, nil
}

// Kind implements export.Exporter.
func (*Exporter) Kind() string { return "s3" }

// Put implements export.Exporter. The body is buffered so the SDK can
// compute checksums and retry.
func (e *Exporter) Put(ctx context.Context, key string, r io.Reader, contentType string) error {
	b, err := readLimited(r, MaxPutBytes)
	if err != nil {
		return fmt.Errorf("s3 PutObject s3://%s/%s: %w", e.bucket, key, err)
	}
	in := &awss3.PutObjectInput{
		Bucket: aws.String(e.bucket),
		Key:    aws.String(strings.Trim(key, "/")),
		Body:   bytes.NewReader(b),
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	if _, err := e.client.PutObject(ctx, in); err != nil {
		return fmt.Errorf("s3 PutObject s3://%s/%s: %w", e.bucket, key, err)
	}
	return nil
}

// Get implements export.Exporter.
func (e *Exporter) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := e.client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(e.bucket), Key: aws.String(strings.Trim(key, "/"))})
	if err != nil {
		var nsk *types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, export.ErrNotFound
		}
		var ae interface{ ErrorCode() string }
		if errors.As(err, &ae) && (ae.ErrorCode() == "NoSuchKey" || ae.ErrorCode() == "NotFound") {
			return nil, export.ErrNotFound
		}
		return nil, fmt.Errorf("s3 GetObject s3://%s/%s: %w", e.bucket, key, err)
	}
	defer out.Body.Close()
	b, err := readLimited(out.Body, MaxGetBytes)
	if err != nil {
		return nil, fmt.Errorf("s3 GetObject s3://%s/%s: %w", e.bucket, key, err)
	}
	return b, nil
}

// readLimited reads r in full, failing with ErrTooLarge past max bytes.
func readLimited(r io.Reader, max int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, fmt.Errorf("%w (%d bytes)", ErrTooLarge, max)
	}
	return b, nil
}

// PresignGet implements export.Presigner.
func (e *Exporter) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	if e.presign == nil {
		return "", errors.New("s3 exporter: no presign client")
	}
	req, err := e.presign.PresignGetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(e.bucket), Key: aws.String(strings.Trim(key, "/"))},
		func(o *awss3.PresignOptions) { o.Expires = ttl })
	if err != nil {
		return "", fmt.Errorf("presigning s3://%s/%s: %w", e.bucket, key, err)
	}
	return req.URL, nil
}

// PresignPut implements export.Presigner.
func (e *Exporter) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, error) {
	if e.presign == nil {
		return "", errors.New("s3 exporter: no presign client")
	}
	req, err := e.presign.PresignPutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String(e.bucket), Key: aws.String(strings.Trim(key, "/")), ContentType: aws.String("text/plain")},
		func(o *awss3.PresignOptions) { o.Expires = ttl })
	if err != nil {
		return "", fmt.Errorf("presigning PUT s3://%s/%s: %w", e.bucket, key, err)
	}
	return req.URL, nil
}

// Location implements export.Exporter.
func (e *Exporter) Location(key string) string {
	return "s3://" + e.bucket + "/" + strings.Trim(key, "/")
}

var (
	_ export.Exporter  = (*Exporter)(nil)
	_ export.Presigner = (*Exporter)(nil)
)

// Object is one stored object in the Fake.
type Object struct {
	Bucket      string
	Key         string
	ContentType string
	Body        []byte
}

// Fake is an in-memory S3 API and presigner.
type Fake struct {
	mu      sync.Mutex
	objects map[string]Object
	// PutErr, when set, is returned from PutObject.
	PutErr error
	// GetErr, when set, is returned from GetObject.
	GetErr error
}

// NewFake returns an empty fake.
func NewFake() *Fake { return &Fake{objects: map[string]Object{}} }

// Factory returns a ClientFactory handing out this fake for any region.
func (f *Fake) Factory() ClientFactory {
	return func(string) (API, PresignAPI) { return f, f }
}

// PutObject implements API.
func (f *Fake) PutObject(_ context.Context, in *awss3.PutObjectInput, _ ...func(*awss3.Options)) (*awss3.PutObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.PutErr != nil {
		return nil, f.PutErr
	}
	var body []byte
	if in.Body != nil {
		var err error
		body, err = io.ReadAll(in.Body)
		if err != nil {
			return nil, err
		}
	}
	bucket, key := aws.ToString(in.Bucket), aws.ToString(in.Key)
	f.objects[bucket+"/"+key] = Object{Bucket: bucket, Key: key, ContentType: aws.ToString(in.ContentType), Body: body}
	return &awss3.PutObjectOutput{}, nil
}

// GetObject implements API.
func (f *Fake) GetObject(_ context.Context, in *awss3.GetObjectInput, _ ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.GetErr != nil {
		return nil, f.GetErr
	}
	o, ok := f.objects[aws.ToString(in.Bucket)+"/"+aws.ToString(in.Key)]
	if !ok {
		return nil, &types.NoSuchKey{Message: aws.String("The specified key does not exist.")}
	}
	return &awss3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(append([]byte(nil), o.Body...))), ContentType: aws.String(o.ContentType)}, nil
}

// PresignGetObject implements PresignAPI with a URL that nothing serves.
func (f *Fake) PresignGetObject(_ context.Context, in *awss3.GetObjectInput, _ ...func(*awss3.PresignOptions)) (*v4.PresignedHTTPRequest, error) {
	return &v4.PresignedHTTPRequest{URL: fmt.Sprintf("https://%s.s3.fake/%s?X-Amz-Signature=fake", aws.ToString(in.Bucket), aws.ToString(in.Key)), Method: "GET"}, nil
}

// PresignPutObject implements PresignAPI with a URL that nothing serves.
func (f *Fake) PresignPutObject(_ context.Context, in *awss3.PutObjectInput, _ ...func(*awss3.PresignOptions)) (*v4.PresignedHTTPRequest, error) {
	return &v4.PresignedHTTPRequest{URL: fmt.Sprintf("https://%s.s3.fake/%s?X-Amz-Signature=fake-put", aws.ToString(in.Bucket), aws.ToString(in.Key)), Method: "PUT"}, nil
}

// Get returns one object.
func (f *Fake) Get(bucket, key string) (Object, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.objects[bucket+"/"+strings.Trim(key, "/")]
	return o, ok
}

// Keys lists the keys stored in bucket, sorted.
func (f *Fake) Keys(bucket string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for _, o := range f.objects {
		if o.Bucket == bucket {
			keys = append(keys, o.Key)
		}
	}
	sort.Strings(keys)
	return keys
}

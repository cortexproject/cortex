package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	cortex_errors "github.com/cortexproject/cortex/pkg/util/errors"
)

var (
	errNotFound  = errors.New("not found")
	errKeyDenied = errors.New("key denied")
)

func TestBucketWithRetries_ShouldRetry(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		err        error
		retryCount int
	}{
		"should not retry on not found": {
			err:        errNotFound,
			retryCount: 1,
		},
		"should not retry on key access denied": {
			err:        errKeyDenied,
			retryCount: 1,
		},
		"should not retry when context canceled": {
			err:        context.Canceled,
			retryCount: 1,
		},
		"should not retry when context deadline exceeded": {
			err:        context.DeadlineExceeded,
			retryCount: 1,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(*testing.T) {
			m := mockBucket{
				FailCount:   3,
				errToReturn: tc.err,
			}

			b := BucketWithRetries{
				logger:           log.NewNopLogger(),
				bucket:           &m,
				operationRetries: 5,
				retryMinBackoff:  10 * time.Millisecond,
				retryMaxBackoff:  time.Second,
			}

			_, _ = b.Get(context.Background(), "something")
			require.Equal(t, 1, m.calledCount)
		})
	}
}

func TestBucketWithRetries_UploadSeekable(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		readerFactory func(i string) io.Reader
		input         string
		err           error
	}{
		"should retry when seekable": {
			err:   nil,
			input: "test input",
			readerFactory: func(i string) io.Reader {
				return bytes.NewReader([]byte(i))
			},
		},

		"should not retry when seekable": {
			err:   fmt.Errorf("failed upload: 2"),
			input: "test input",
			readerFactory: func(i string) io.Reader {
				return bytes.NewBuffer([]byte(i))
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(*testing.T) {
			m := mockBucket{
				FailCount: 3,
			}
			b := BucketWithRetries{
				logger:           log.NewNopLogger(),
				bucket:           &m,
				operationRetries: 5,
				retryMinBackoff:  10 * time.Millisecond,
				retryMaxBackoff:  time.Second,
			}

			err := b.Upload(context.Background(), "dummy", tc.readerFactory(tc.input))
			require.Equal(t, tc.err, err)
			require.Equal(t, tc.input, string(m.uploadedContent))
		})
	}
}

func TestBucketWithRetries_UploadNonSeekable(t *testing.T) {
	t.Parallel()

	maxFailCount := 3
	m := mockBucket{
		FailCount: maxFailCount,
	}
	b := BucketWithRetries{
		logger:           log.NewNopLogger(),
		bucket:           &m,
		operationRetries: 5,
		retryMinBackoff:  10 * time.Millisecond,
		retryMaxBackoff:  time.Second,
	}

	input := &fakeReader{}
	err := b.Upload(context.Background(), "dummy", input)
	require.Errorf(t, err, "empty byte slice")
	require.Equal(t, maxFailCount, m.FailCount)
}

func TestBucketWithRetries_UploadFailed(t *testing.T) {
	t.Parallel()

	m := mockBucket{
		FailCount: 6,
	}
	b := BucketWithRetries{
		logger:           log.NewNopLogger(),
		bucket:           &m,
		operationRetries: 5,
		retryMinBackoff:  10 * time.Millisecond,
		retryMaxBackoff:  time.Second,
	}

	input := []byte("test input")
	err := b.Upload(context.Background(), "dummy", bytes.NewReader(input))
	require.ErrorContains(t, err, "failed upload: ")
}

func TestBucketWithRetries_ContextCanceled(t *testing.T) {
	t.Parallel()

	m := mockBucket{}
	b := BucketWithRetries{
		logger:           log.NewNopLogger(),
		bucket:           &m,
		operationRetries: 5,
		retryMinBackoff:  10 * time.Millisecond,
		retryMaxBackoff:  time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	obj, err := b.GetRange(ctx, "dummy", 0, 10)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, obj)
}

type fakeReader struct {
}

func (f *fakeReader) Read(p []byte) (n int, err error) {
	return 0, fmt.Errorf("empty byte slice")
}

type mockBucket struct {
	FailCount       int
	uploadedContent []byte
	errToReturn     error

	calledCount int
}

func (m *mockBucket) Provider() objstore.ObjProvider {
	return objstore.FILESYSTEM
}

// Upload mocks objstore.Bucket.Upload()
func (m *mockBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(r); err != nil {
		return err
	}
	m.uploadedContent = buf.Bytes()
	if m.FailCount > 0 {
		m.FailCount--
		return fmt.Errorf("failed upload: %d", m.FailCount)
	}
	return nil
}

// Delete mocks objstore.Bucket.Delete()
func (m *mockBucket) Delete(ctx context.Context, name string) error {
	return nil
}

// Name mocks objstore.Bucket.Name()
func (m *mockBucket) Name() string {
	return "mock"
}

// IterWithAttributes mocks objstore.Bucket.IterWithAttributes()
func (m *mockBucket) IterWithAttributes(ctx context.Context, dir string, f func(attrs objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	return nil
}

// SupportedIterOptions mocks objstore.Bucket.SupportedIterOptions()
func (m *mockBucket) SupportedIterOptions() []objstore.IterOptionType {
	return nil
}

// Iter mocks objstore.Bucket.Iter()
func (m *mockBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	return nil
}

// Get mocks objstore.Bucket.Get()
func (m *mockBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	m.calledCount++
	return nil, m.errToReturn
}

// GetRange mocks objstore.Bucket.GetRange()
func (m *mockBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewBuffer(bytes.Repeat([]byte{1}, int(length)))), nil
}

// Exists mocks objstore.Bucket.Exists()
func (m *mockBucket) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

// IsObjNotFoundErr mocks objstore.Bucket.IsObjNotFoundErr()
func (m *mockBucket) IsObjNotFoundErr(err error) bool {
	return err == errNotFound
}

// IsAccessDeniedErr mocks objstore.Bucket.IsAccessDeniedErr()
func (m *mockBucket) IsAccessDeniedErr(err error) bool {
	return err == errKeyDenied
}

// ObjectSize mocks objstore.Bucket.Attributes()
func (m *mockBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	return objstore.ObjectAttributes{Size: 0, LastModified: time.Now()}, nil
}

// Close mocks objstore.Bucket.Close()
func (m *mockBucket) Close() error {
	return nil
}

func TestBucketWithRetries_IterCallbackErrors(t *testing.T) {
	t.Parallel()

	errStop := errors.New("stop iteration")

	cases := map[string]struct {
		callbackErr        error
		expectedListings   int
		expectedErrIsCause error
	}{
		"should not retry when the callback returns a non-retryable error": {
			callbackErr:        cortex_errors.NewNonRetryableError(errStop),
			expectedListings:   1,
			expectedErrIsCause: errStop,
		},
		"should still retry when the callback returns a plain error": {
			callbackErr:        errStop,
			expectedListings:   3,
			expectedErrIsCause: errStop,
		},
	}

	for name, tc := range cases {
		for _, withAttributes := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s (withAttributes=%t)", name, withAttributes), func(t *testing.T) {
				m := &iterMockBucket{objects: []string{"a", "b"}}
				b := BucketWithRetries{
					logger:           log.NewNopLogger(),
					bucket:           m,
					operationRetries: 3,
					retryMinBackoff:  time.Millisecond,
					retryMaxBackoff:  time.Millisecond,
				}

				var err error
				if withAttributes {
					err = b.IterWithAttributes(context.Background(), "", func(objstore.IterObjectAttributes) error { return tc.callbackErr })
				} else {
					err = b.Iter(context.Background(), "", func(string) error { return tc.callbackErr })
				}

				require.ErrorIs(t, err, tc.expectedErrIsCause)
				require.Equal(t, tc.expectedListings, m.listings)
			})
		}
	}
}

// iterMockBucket lists a fixed set of objects and passes each one to the callback,
// returning the callback error unchanged, like the objstore providers do.
type iterMockBucket struct {
	mockBucket
	objects  []string
	listings int
}

func (m *iterMockBucket) IterWithAttributes(_ context.Context, _ string, f func(attrs objstore.IterObjectAttributes) error, _ ...objstore.IterOption) error {
	m.listings++
	for _, name := range m.objects {
		if err := f(objstore.IterObjectAttributes{Name: name}); err != nil {
			return err
		}
	}
	return nil
}

func (m *iterMockBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	return m.IterWithAttributes(ctx, dir, func(attrs objstore.IterObjectAttributes) error {
		return f(attrs.Name)
	}, options...)
}

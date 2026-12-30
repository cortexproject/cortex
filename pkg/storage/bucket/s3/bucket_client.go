package s3

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/common/model"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/s3"

	"github.com/cortexproject/cortex/pkg/util/backoff"
	cortex_errors "github.com/cortexproject/cortex/pkg/util/errors"
)

var defaultOperationRetries = 5
var defaultRetryMinBackoff = 5 * time.Second
var defaultRetryMaxBackoff = 1 * time.Minute

// NewBucketClient creates a new S3 bucket client
func NewBucketClient(cfg Config, hedgedRoundTripper func(rt http.RoundTripper) http.RoundTripper, name string, logger log.Logger) (objstore.Bucket, error) {
	s3Cfg, err := newS3Config(cfg)
	if err != nil {
		return nil, err
	}

	bucket, err := s3.NewBucketWithConfig(logger, s3Cfg, name, hedgedRoundTripper)
	if err != nil {
		return nil, err
	}
	return &BucketWithRetries{
		logger:           logger,
		bucket:           bucket,
		operationRetries: defaultOperationRetries,
		retryMinBackoff:  defaultRetryMinBackoff,
		retryMaxBackoff:  defaultRetryMaxBackoff,
	}, nil
}

// NewBucketReaderClient creates a new S3 bucket client
func NewBucketReaderClient(cfg Config, name string, logger log.Logger) (objstore.BucketReader, error) {
	s3Cfg, err := newS3Config(cfg)
	if err != nil {
		return nil, err
	}

	bucket, err := s3.NewBucketWithConfig(logger, s3Cfg, name, nil)
	if err != nil {
		return nil, err
	}
	return &BucketWithRetries{
		logger:           logger,
		bucket:           bucket,
		operationRetries: defaultOperationRetries,
		retryMinBackoff:  defaultRetryMinBackoff,
		retryMaxBackoff:  defaultRetryMaxBackoff,
	}, nil
}

// NewBucketWithRetries wraps the original bucket into the BucketWithRetries
func NewBucketWithRetries(bucket objstore.Bucket, operationRetries int, retryMinBackoff time.Duration, retryMaxBackoff time.Duration, logger log.Logger) (objstore.Bucket, error) {
	return &BucketWithRetries{
		logger:           logger,
		bucket:           bucket,
		operationRetries: operationRetries,
		retryMinBackoff:  retryMinBackoff,
		retryMaxBackoff:  retryMaxBackoff,
	}, nil
}

func newS3Config(cfg Config) (s3.Config, error) {
	sseCfg, err := cfg.SSE.BuildThanosConfig()
	if err != nil {
		return s3.Config{}, err
	}
	bucketLookupType, err := cfg.bucketLookupType()
	if err != nil {
		return s3.Config{}, err
	}

	return s3.Config{
		Bucket:           cfg.BucketName,
		Endpoint:         cfg.Endpoint,
		Region:           cfg.Region,
		DisableDualstack: cfg.DisableDualstack,
		AccessKey:        cfg.AccessKeyID,
		SecretKey:        cfg.SecretAccessKey.Value,
		Insecure:         cfg.Insecure,
		SSEConfig:        sseCfg,
		SendContentMd5:   cfg.SendContentMd5,
		HTTPConfig: s3.HTTPConfig{
			IdleConnTimeout:       model.Duration(cfg.HTTP.IdleConnTimeout),
			ResponseHeaderTimeout: model.Duration(cfg.HTTP.ResponseHeaderTimeout),
			InsecureSkipVerify:    cfg.HTTP.InsecureSkipVerify,
			TLSHandshakeTimeout:   model.Duration(cfg.HTTP.TLSHandshakeTimeout),
			ExpectContinueTimeout: model.Duration(cfg.HTTP.ExpectContinueTimeout),
			MaxIdleConns:          cfg.HTTP.MaxIdleConns,
			MaxIdleConnsPerHost:   cfg.HTTP.MaxIdleConnsPerHost,
			MaxConnsPerHost:       cfg.HTTP.MaxConnsPerHost,
			Transport:             cfg.HTTP.Transport,
		},
		// Enforce signature version 2 if CLI flag is set
		ListObjectsVersion: cfg.ListObjectsVersion,
		SignatureV2:        cfg.SignatureVersion == SignatureVersionV2,
		BucketLookupType:   bucketLookupType,
		AWSSDKAuth:         cfg.AccessKeyID == "",
	}, nil
}

type BucketWithRetries struct {
	logger           log.Logger
	bucket           objstore.Bucket
	operationRetries int
	retryMinBackoff  time.Duration
	retryMaxBackoff  time.Duration
}

func (b *BucketWithRetries) Provider() objstore.ObjProvider {
	return b.bucket.Provider()
}

func (b *BucketWithRetries) retry(ctx context.Context, f func() error, operationInfo string) error {
	var lastErr error
	retries := backoff.New(ctx, backoff.Config{
		MinBackoff: b.retryMinBackoff,
		MaxBackoff: b.retryMaxBackoff,
		MaxRetries: b.operationRetries,
	})
	for retries.Ongoing() {
		lastErr = f()
		if lastErr == nil {
			return nil
		}
		// No need to retry when context was already canceled.
		if errors.Is(lastErr, context.Canceled) || errors.Is(lastErr, context.DeadlineExceeded) {
			return lastErr
		}
		if b.bucket.IsObjNotFoundErr(lastErr) || b.bucket.IsAccessDeniedErr(lastErr) {
			return lastErr
		}
		// The caller asked for this error to be returned as is, for example a sentinel
		// an Iter callback uses to stop the iteration early.
		if cortex_errors.IsNonRetryableError(lastErr) {
			return lastErr
		}
		retries.Wait()
	}
	if lastErr != nil {
		level.Error(b.logger).Log("msg", "bucket operation fail after retries", "err", lastErr, "operation", operationInfo)
		return lastErr
	}
	return retries.Err()
}

func (b *BucketWithRetries) Name() string {
	return b.bucket.Name()
}

func (b *BucketWithRetries) IterWithAttributes(ctx context.Context, dir string, f func(attrs objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	return b.retry(ctx, func() error {
		return b.bucket.IterWithAttributes(ctx, dir, f, options...)
	}, fmt.Sprintf("IterWithAttributes %s", dir))
}

func (b *BucketWithRetries) SupportedIterOptions() []objstore.IterOptionType {
	return b.bucket.SupportedIterOptions()
}

func (b *BucketWithRetries) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	return b.retry(ctx, func() error {
		return b.bucket.Iter(ctx, dir, f, options...)
	}, fmt.Sprintf("Iter %s", dir))
}

func (b *BucketWithRetries) Get(ctx context.Context, name string) (reader io.ReadCloser, err error) {
	err = b.retry(ctx, func() error {
		reader, err = b.bucket.Get(ctx, name)
		return err
	}, fmt.Sprintf("Get %s", name))
	return
}

func (b *BucketWithRetries) GetRange(ctx context.Context, name string, off, length int64) (closer io.ReadCloser, err error) {
	err = b.retry(ctx, func() error {
		closer, err = b.bucket.GetRange(ctx, name, off, length)
		return err
	}, fmt.Sprintf("GetRange %s (off: %d, length: %d)", name, off, length))
	return
}

func (b *BucketWithRetries) Exists(ctx context.Context, name string) (exists bool, err error) {
	err = b.retry(ctx, func() error {
		exists, err = b.bucket.Exists(ctx, name)
		return err
	}, fmt.Sprintf("Exists %s", name))
	return
}

func (b *BucketWithRetries) Upload(ctx context.Context, name string, r io.Reader, uploadOpts ...objstore.ObjectUploadOption) error {
	rs, ok := r.(io.ReadSeeker)
	if !ok {
		// Skip retry if incoming Reader is not seekable to avoid
		// loading entire content into memory
		err := b.bucket.Upload(ctx, name, r, uploadOpts...)
		if err != nil {
			level.Warn(b.logger).Log("msg", "skip upload retry as reader is not seekable", "file", name, "err", err)
		}
		return err
	}
	return b.retry(ctx, func() error {
		if _, err := rs.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return b.bucket.Upload(ctx, name, rs, uploadOpts...)
	}, fmt.Sprintf("Upload %s", name))
}

func (b *BucketWithRetries) Attributes(ctx context.Context, name string) (attributes objstore.ObjectAttributes, err error) {
	err = b.retry(ctx, func() error {
		attributes, err = b.bucket.Attributes(ctx, name)
		return err
	}, fmt.Sprintf("Attributes %s", name))
	return
}

func (b *BucketWithRetries) Delete(ctx context.Context, name string) error {
	return b.retry(ctx, func() error {
		return b.bucket.Delete(ctx, name)
	}, fmt.Sprintf("Delete %s", name))
}

func (b *BucketWithRetries) IsObjNotFoundErr(err error) bool {
	return b.bucket.IsObjNotFoundErr(err)
}

func (b *BucketWithRetries) IsAccessDeniedErr(err error) bool {
	return b.bucket.IsAccessDeniedErr(err)
}

func (b *BucketWithRetries) Close() error {
	return b.bucket.Close()
}

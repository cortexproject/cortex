package querier

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/cortexproject/cortex/pkg/storage/bucket"
	cortex_tsdb "github.com/cortexproject/cortex/pkg/storage/tsdb"
	"github.com/cortexproject/cortex/pkg/storage/tsdb/bucketindex"
	"github.com/cortexproject/cortex/pkg/util/services"
	cortex_testutil "github.com/cortexproject/cortex/pkg/util/testutil"
	"github.com/cortexproject/cortex/pkg/util/users"
)

func TestBucketScanBlocksFinder_InitialScan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, reg := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	user1Block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	user1Block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)
	user2Block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-2", 10, 20)
	user2Mark1 := bucketindex.BlockDeletionMarkFromThanosMarker(cortex_testutil.MockStorageDeletionMark(t, bucket, "user-2", user2Block1))

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, user1Block2.ULID, blocks[0].ID)
	assert.Equal(t, user1Block1.ULID, blocks[1].ID)
	assert.WithinDuration(t, time.Now(), blocks[0].GetUploadedAt(), 5*time.Second)
	assert.WithinDuration(t, time.Now(), blocks[1].GetUploadedAt(), 5*time.Second)
	assert.Empty(t, deletionMarks)

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-2", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(blocks))
	assert.Equal(t, user2Block1.ULID, blocks[0].ID)
	assert.WithinDuration(t, time.Now(), blocks[0].GetUploadedAt(), 5*time.Second)
	assert.Equal(t, map[ulid.ULID]*bucketindex.BlockDeletionMark{
		user2Block1.ULID: user2Mark1,
	}, deletionMarks)

	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_blocks_meta_syncs_total Total blocks metadata synchronization attempts
		# TYPE cortex_blocks_meta_syncs_total counter
		cortex_blocks_meta_syncs_total{component="querier"} 2

		# HELP cortex_blocks_meta_sync_failures_total Total blocks metadata synchronization failures
		# TYPE cortex_blocks_meta_sync_failures_total counter
		cortex_blocks_meta_sync_failures_total{component="querier"} 0

		# HELP cortex_blocks_meta_sync_consistency_delay_seconds Configured consistency delay in seconds.
		# TYPE cortex_blocks_meta_sync_consistency_delay_seconds gauge
		cortex_blocks_meta_sync_consistency_delay_seconds{component="querier"} 0
	`),
		"cortex_blocks_meta_syncs_total",
		"cortex_blocks_meta_sync_failures_total",
		"cortex_blocks_meta_sync_consistency_delay_seconds",
	))

	assert.Greater(t, testutil.ToFloat64(s.scanLastSuccess), float64(0))
}

func TestBucketScanBlocksFinder_InitialScanFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	bucket := &bucket.ClientMock{}
	reg := prometheus.NewPedanticRegistry()

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()

	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, bucket, log.NewNopLogger(), reg)
	require.NoError(t, err)
	s := NewBucketScanBlocksFinder(cfg, usersScanner, bucket, nil, log.NewNopLogger(), reg)
	defer func() {
		s.StopAsync()
		s.AwaitTerminated(context.Background()) //nolint: errcheck
	}()

	// Mock the storage to simulate a failure when reading objects.
	bucket.MockIter("", []string{"user-1"}, nil)
	bucket.MockIter("__markers__", []string{}, nil)
	bucket.MockIter("user-1/", []string{"user-1/01DTVP434PA9VFXSW2JKB3392D/meta.json"}, nil)
	bucket.MockExists(users.GetGlobalDeletionMarkPath("user-1"), false, nil)
	bucket.MockExists(users.GetLocalDeletionMarkPath("user-1"), false, nil)
	bucket.MockGet("user-1/01DTVP434PA9VFXSW2JKB3392D/meta.json", "invalid", errors.New("mocked error"))

	require.NoError(t, s.StartAsync(ctx))
	require.Error(t, s.AwaitRunning(ctx))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	assert.Equal(t, errBucketScanBlocksFinderNotRunning, err)
	assert.Nil(t, blocks)
	assert.Nil(t, deletionMarks)

	assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_blocks_meta_syncs_total Total blocks metadata synchronization attempts
		# TYPE cortex_blocks_meta_syncs_total counter
		cortex_blocks_meta_syncs_total{component="querier"} 3

		# HELP cortex_blocks_meta_sync_failures_total Total blocks metadata synchronization failures
		# TYPE cortex_blocks_meta_sync_failures_total counter
		cortex_blocks_meta_sync_failures_total{component="querier"} 3

		# HELP cortex_blocks_meta_sync_consistency_delay_seconds Configured consistency delay in seconds.
		# TYPE cortex_blocks_meta_sync_consistency_delay_seconds gauge
		cortex_blocks_meta_sync_consistency_delay_seconds{component="querier"} 0

		# HELP cortex_querier_blocks_last_successful_scan_timestamp_seconds Unix timestamp of the last successful blocks scan.
		# TYPE cortex_querier_blocks_last_successful_scan_timestamp_seconds gauge
		cortex_querier_blocks_last_successful_scan_timestamp_seconds 0
	`),
		"cortex_blocks_meta_syncs_total",
		"cortex_blocks_meta_sync_failures_total",
		"cortex_blocks_meta_sync_consistency_delay_seconds",
		"cortex_querier_blocks_last_successful_scan_timestamp_seconds",
	))
}

func TestBucketScanBlocksFinder_StopWhileRunningTheInitialScanOnManyTenants(t *testing.T) {
	t.Parallel()

	tenantIDs := []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"}

	// Mock the bucket to introduce a 1s sleep while iterating each tenant in the bucket.
	bucket := &bucket.ClientMock{}
	bucket.MockIter("", tenantIDs, nil)
	bucket.MockIter("__markers__", []string{}, nil)
	for _, tenantID := range tenantIDs {
		bucket.MockIterWithCallback(tenantID+"/", []string{}, nil, func() {
			time.Sleep(time.Second)
		})
		bucket.MockExists(users.GetGlobalDeletionMarkPath(tenantID), false, nil)
		bucket.MockExists(users.GetLocalDeletionMarkPath(tenantID), false, nil)
	}

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()
	cfg.MetasConcurrency = 1
	cfg.TenantsConcurrency = 1

	reg := prometheus.NewRegistry()
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, bucket, log.NewNopLogger(), reg)
	require.NoError(t, err)
	s := NewBucketScanBlocksFinder(cfg, usersScanner, bucket, nil, log.NewLogfmtLogger(os.Stdout), reg)

	// Start the scanner, let it run for 1s and then issue a stop.
	require.NoError(t, s.StartAsync(context.Background()))
	time.Sleep(time.Second)

	stopTime := time.Now()
	_ = services.StopAndAwaitTerminated(context.Background(), s)

	// Expect to stop before having completed the full sync (which is expected to take
	// 1s for each tenant due to the delay introduced in the mock).
	assert.Less(t, time.Since(stopTime).Nanoseconds(), (3 * time.Second).Nanoseconds())
}

func TestBucketScanBlocksFinder_StopWhileRunningTheInitialScanOnManyBlocks(t *testing.T) {
	t.Parallel()

	var blockPaths []string
	for i := 1; i <= 10; i++ {
		blockPaths = append(blockPaths, "user-1/"+ulid.MustNew(uint64(i), nil).String())
	}

	// Mock the bucket to introduce a 1s sleep while syncing each block in the bucket.
	bucket := &bucket.ClientMock{}
	bucket.MockIter("", []string{"user-1"}, nil)
	bucket.MockIter("__markers__", []string{}, nil)
	bucket.MockIter("user-1/", blockPaths, nil)
	bucket.On("Exists", mock.Anything, mock.Anything).Return(false, nil).Run(func(args mock.Arguments) {
		// We return the meta.json doesn't exist, but introduce a 1s delay for each call.
		time.Sleep(time.Second)
	})

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()
	cfg.MetasConcurrency = 1
	cfg.TenantsConcurrency = 1

	reg := prometheus.NewRegistry()
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, bucket, log.NewNopLogger(), reg)
	require.NoError(t, err)
	s := NewBucketScanBlocksFinder(cfg, usersScanner, bucket, nil, log.NewLogfmtLogger(os.Stdout), reg)

	// Start the scanner, let it run for 1s and then issue a stop.
	require.NoError(t, s.StartAsync(context.Background()))
	time.Sleep(time.Second)

	stopTime := time.Now()
	_ = services.StopAndAwaitTerminated(context.Background(), s)

	// Expect to stop before having completed the full sync (which is expected to take
	// 1s for each block due to the delay introduced in the mock).
	assert.Less(t, time.Since(stopTime).Nanoseconds(), (3 * time.Second).Nanoseconds())
}

func TestBucketScanBlocksFinder_PeriodicScanFindsNewUser(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 0, len(blocks))
	assert.Empty(t, deletionMarks)

	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)
	mark2 := bucketindex.BlockDeletionMarkFromThanosMarker(cortex_testutil.MockStorageDeletionMark(t, bucket, "user-1", block2))

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.WithinDuration(t, time.Now(), blocks[0].GetUploadedAt(), 5*time.Second)
	assert.WithinDuration(t, time.Now(), blocks[1].GetUploadedAt(), 5*time.Second)
	assert.Equal(t, map[ulid.ULID]*bucketindex.BlockDeletionMark{
		block2.ULID: mark2,
	}, deletionMarks)
}

func TestBucketScanBlocksFinder_PeriodicScanFindsNewBlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(blocks))
	assert.Equal(t, block1.ULID, blocks[0].ID)
	assert.WithinDuration(t, time.Now(), blocks[0].GetUploadedAt(), 5*time.Second)
	assert.Empty(t, deletionMarks)

	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.WithinDuration(t, time.Now(), blocks[0].GetUploadedAt(), 5*time.Second)
	assert.WithinDuration(t, time.Now(), blocks[1].GetUploadedAt(), 5*time.Second)
	assert.Empty(t, deletionMarks)
}

func TestBucketScanBlocksFinder_PeriodicScanFindsBlockMarkedForDeletion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.Empty(t, deletionMarks)

	mark1 := bucketindex.BlockDeletionMarkFromThanosMarker(cortex_testutil.MockStorageDeletionMark(t, bucket, "user-1", block1))

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.Equal(t, map[ulid.ULID]*bucketindex.BlockDeletionMark{
		block1.ULID: mark1,
	}, deletionMarks)
}

func TestBucketScanBlocksFinder_PeriodicScanFindsDeletedBlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.Empty(t, deletionMarks)

	require.NoError(t, bucket.Delete(ctx, fmt.Sprintf("%s/%s", "user-1", block1.ULID.String())))

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Empty(t, deletionMarks)
}

func TestBucketScanBlocksFinder_PeriodicScanFindsDeletedUser(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.Empty(t, deletionMarks)

	require.NoError(t, bucket.Delete(ctx, "user-1"))

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Equal(t, 0, len(blocks))
	assert.Empty(t, deletionMarks)
}

func TestBucketScanBlocksFinder_PeriodicScanFindsUserWhichWasPreviouslyDeleted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 40, nil)
	require.NoError(t, err)
	require.Equal(t, 2, len(blocks))
	assert.Equal(t, block2.ULID, blocks[0].ID)
	assert.Equal(t, block1.ULID, blocks[1].ID)
	assert.Empty(t, deletionMarks)

	require.NoError(t, bucket.Delete(ctx, "user-1"))

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 40, nil)
	require.NoError(t, err)
	require.Equal(t, 0, len(blocks))
	assert.Empty(t, deletionMarks)

	block3 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 30, 40)

	// Trigger a periodic sync
	require.NoError(t, s.scan(ctx))

	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-1", 0, 40, nil)
	require.NoError(t, err)
	require.Equal(t, 1, len(blocks))
	assert.Equal(t, block3.ULID, blocks[0].ID)
	assert.Empty(t, deletionMarks)
}

func TestBucketScanBlocksFinder_PeriodicScanEvictsDeletedUserFetcher(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, reg := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	// The initial scan must have created and cached a per-tenant metadata fetcher, registered a
	// per-tenant Prometheus registry, and created an on-disk meta cache for the active tenant.
	s.fetchersMx.Lock()
	require.Equal(t, 1, len(s.fetchers))
	s.fetchersMx.Unlock()

	userCacheDir := filepath.Join(s.cfg.CacheDir, "user-1")
	metaSyncerDir := filepath.Join(userCacheDir, metaSyncerCacheDirName)
	require.DirExists(t, metaSyncerDir)

	// The per-tenant registry contributes to the aggregated cortex_blocks_meta_synced gauge.
	syncedBefore, err := testutil.GatherAndCount(reg, "cortex_blocks_meta_synced")
	require.NoError(t, err)
	require.Greater(t, syncedBefore, 0)

	// Delete the user from the bucket so it is no longer active.
	require.NoError(t, bucket.Delete(ctx, "user-1"))

	// Trigger a periodic scan.
	require.NoError(t, s.scan(ctx))

	// Once the user is no longer active, its cached fetcher, per-tenant Prometheus registry and
	// on-disk meta cache must all be released, otherwise they leak for the lifetime of the process.
	s.fetchersMx.Lock()
	assert.Equal(t, 0, len(s.fetchers))
	s.fetchersMx.Unlock()

	// The fetcher's own meta-syncer cache must be removed; the now-empty parent dir is then
	// removed on a best-effort basis.
	assert.NoDirExists(t, metaSyncerDir)
	assert.NoDirExists(t, userCacheDir)

	// The per-tenant registry was unregistered, so its gauge series no longer appear.
	syncedAfter, err := testutil.GatherAndCount(reg, "cortex_blocks_meta_synced")
	require.NoError(t, err)
	assert.Equal(t, 0, syncedAfter)
}

func TestBucketScanBlocksFinder_PeriodicScanEvictsOnlyInactiveUserFetchers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	cortex_testutil.MockStorageBlock(t, bucket, "user-2", 10, 20)
	cortex_testutil.MockStorageBlock(t, bucket, "user-3", 10, 20)

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	s.fetchersMx.Lock()
	require.Equal(t, 3, len(s.fetchers))
	s.fetchersMx.Unlock()

	// Delete only user-2.
	require.NoError(t, bucket.Delete(ctx, "user-2"))
	require.NoError(t, s.scan(ctx))

	// Only the inactive tenant's fetcher is evicted; the active tenants' fetchers are retained.
	s.fetchersMx.Lock()
	_, has1 := s.fetchers["user-1"]
	_, has2 := s.fetchers["user-2"]
	_, has3 := s.fetchers["user-3"]
	require.Equal(t, 2, len(s.fetchers))
	s.fetchersMx.Unlock()
	assert.True(t, has1)
	assert.False(t, has2)
	assert.True(t, has3)

	// A returning tenant gets its fetcher re-created on the next scan.
	cortex_testutil.MockStorageBlock(t, bucket, "user-2", 20, 30)
	require.NoError(t, s.scan(ctx))

	s.fetchersMx.Lock()
	_, has2 = s.fetchers["user-2"]
	require.Equal(t, 3, len(s.fetchers))
	s.fetchersMx.Unlock()
	assert.True(t, has2)
}

// failUserBucket makes the per-tenant block listing fail for a single user, so that scanning that
// user returns an error (resErrs != 0) while the top-level user listing used by ScanUsers (Iter
// with an empty prefix) still succeeds.
type failUserBucket struct {
	objstore.InstrumentedBucket
	failUser      string
	failScanUsers bool
}

func (b *failUserBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	if (b.failScanUsers && dir == "") || (b.failUser != "" && strings.HasPrefix(dir, b.failUser)) {
		return errors.New("injected listing failure")
	}
	return b.InstrumentedBucket.Iter(ctx, dir, f, options...)
}

func (b *failUserBucket) IterWithAttributes(ctx context.Context, dir string, f func(objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	if (b.failScanUsers && dir == "") || (b.failUser != "" && strings.HasPrefix(dir, b.failUser)) {
		return errors.New("injected listing failure")
	}
	return b.InstrumentedBucket.IterWithAttributes(ctx, dir, f, options...)
}

func (b *failUserBucket) WithExpectedErrs(objstore.IsOpFailureExpectedFunc) objstore.Bucket {
	return b
}

func (b *failUserBucket) ReaderWithExpectedErrs(objstore.IsOpFailureExpectedFunc) objstore.BucketReader {
	return b
}

func TestBucketScanBlocksFinder_PeriodicScanReconcilesInactiveUserDespiteOtherTenantScanError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	bkt, _ := cortex_testutil.PrepareFilesystemBucket(t)
	wrapped := &failUserBucket{InstrumentedBucket: bkt}

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, wrapped, log.NewNopLogger(), nil)
	require.NoError(t, err)

	s := NewBucketScanBlocksFinder(cfg, usersScanner, wrapped, nil, log.NewNopLogger(), nil)
	t.Cleanup(func() {
		s.StopAsync()
		require.NoError(t, s.AwaitTerminated(context.Background()))
	})

	// Both users initially scan successfully, so they have known-good metas and cached fetchers.
	user1Block := cortex_testutil.MockStorageBlock(t, bkt, "user-1", 10, 20)
	user2Block := cortex_testutil.MockStorageBlock(t, bkt, "user-2", 10, 20)
	cortex_testutil.MockStorageDeletionMark(t, bkt, "user-1", user1Block)
	user2Mark := bucketindex.BlockDeletionMarkFromThanosMarker(cortex_testutil.MockStorageDeletionMark(t, bkt, "user-2", user2Block))
	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	s.fetchersMx.Lock()
	require.Equal(t, 2, len(s.fetchers))
	s.fetchersMx.Unlock()

	// Make user-2's own scan fail while it remains active, and delete user-1.
	wrapped.failUser = "user-2"
	require.NoError(t, bkt.Delete(ctx, "user-1"))

	// This scan collects a per-tenant error for user-2 (resErrs != 0). The failing tenant is
	// retried with the finder's hardcoded backoff, so this scan takes a few seconds; that cost is
	// intrinsic and must not be "optimised" with a short-deadline context, which would cancel the
	// context and make scanBucket skip reconciliation entirely (it is gated on ctx.Err() == nil).
	require.Error(t, s.scanBucket(ctx))

	// The departed user is removed from every metas map even though another user's scan failed.
	s.userMx.RLock()
	_, hasUser1Metas := s.userMetas["user-1"]
	_, hasUser1Lookup := s.userMetasLookup["user-1"]
	_, hasUser1DeletionMarks := s.userDeletionMarks["user-1"]
	_, hasUser2Metas := s.userMetas["user-2"]
	_, hasUser2Lookup := s.userMetasLookup["user-2"]
	_, hasUser2DeletionMarks := s.userDeletionMarks["user-2"]
	s.userMx.RUnlock()
	assert.False(t, hasUser1Metas)
	assert.False(t, hasUser1Lookup)
	assert.False(t, hasUser1DeletionMarks)
	assert.True(t, hasUser2Metas)
	assert.True(t, hasUser2Lookup)
	assert.True(t, hasUser2DeletionMarks)

	// GetBlocks no longer serves stale blocks for the departed user.
	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	assert.Equal(t, 0, len(blocks))
	assert.Equal(t, 0, len(deletionMarks))

	// The active user whose own scan failed keeps its previously-good metas and deletion marks.
	blocks, deletionMarks, err = s.GetBlocks(ctx, "user-2", 0, 30, nil)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	assert.Equal(t, user2Block.ULID, blocks[0].ID)
	assert.Equal(t, map[ulid.ULID]*bucketindex.BlockDeletionMark{user2Block.ULID: user2Mark}, deletionMarks)

	// Fetchers are reconciled against the same active set: user-1 is evicted and user-2 retained.
	s.fetchersMx.Lock()
	_, has1 := s.fetchers["user-1"]
	_, has2 := s.fetchers["user-2"]
	s.fetchersMx.Unlock()
	assert.False(t, has1)
	assert.True(t, has2)
}

func TestBucketScanBlocksFinder_PeriodicScanPreservesMetasWhenUserScanFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	bkt, _ := cortex_testutil.PrepareFilesystemBucket(t)
	wrapped := &failUserBucket{InstrumentedBucket: bkt}

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, wrapped, log.NewNopLogger(), nil)
	require.NoError(t, err)

	s := NewBucketScanBlocksFinder(cfg, usersScanner, wrapped, nil, log.NewNopLogger(), nil)
	t.Cleanup(func() {
		s.StopAsync()
		require.NoError(t, s.AwaitTerminated(context.Background()))
	})

	block := cortex_testutil.MockStorageBlock(t, bkt, "user-1", 10, 20)
	mark := bucketindex.BlockDeletionMarkFromThanosMarker(cortex_testutil.MockStorageDeletionMark(t, bkt, "user-1", block))
	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	// A ScanUsers failure returns before reconciliation and must not treat an unavailable listing
	// as an authoritative empty active set.
	wrapped.failScanUsers = true
	require.Error(t, s.scanBucket(ctx))

	s.userMx.RLock()
	_, hasMetas := s.userMetas["user-1"]
	_, hasLookup := s.userMetasLookup["user-1"]
	_, hasDeletionMarks := s.userDeletionMarks["user-1"]
	s.userMx.RUnlock()
	assert.True(t, hasMetas)
	assert.True(t, hasLookup)
	assert.True(t, hasDeletionMarks)

	blocks, deletionMarks, err := s.GetBlocks(ctx, "user-1", 0, 30, nil)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	assert.Equal(t, block.ULID, blocks[0].ID)
	assert.Equal(t, map[ulid.ULID]*bucketindex.BlockDeletionMark{block.ULID: mark}, deletionMarks)
}

// TestBucketScanBlocksFinder_PeriodicScanPreservesNonMetaSyncerDataOnEviction guards the
// single-binary safety property: CacheDir is the store-gateway's SyncDir, whose block data lives
// under the same per-tenant directory, so evicting a tenant must remove only the fetcher's own
// meta-syncer cache and never the sibling block data.
func TestBucketScanBlocksFinder_PeriodicScanPreservesNonMetaSyncerDataOnEviction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 20)
	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	metaSyncerDir := filepath.Join(s.cfg.CacheDir, "user-1", metaSyncerCacheDirName)
	require.DirExists(t, metaSyncerDir)

	// Simulate a co-located store-gateway's block data under the same per-tenant directory.
	sgBlockFile := filepath.Join(s.cfg.CacheDir, "user-1", "01DTVP434PA9VFXSW2JKB3392D", "index")
	require.NoError(t, os.MkdirAll(filepath.Dir(sgBlockFile), 0o755))
	require.NoError(t, os.WriteFile(sgBlockFile, []byte("block-data"), 0o644))

	require.NoError(t, bucket.Delete(ctx, "user-1"))
	require.NoError(t, s.scan(ctx))

	// The fetcher's own meta-syncer cache is deleted...
	assert.NoDirExists(t, metaSyncerDir)
	// ...but the co-located store-gateway block data under the same per-tenant dir must survive.
	assert.FileExists(t, sgBlockFile)
}

func TestBucketScanBlocksFinder_GetBlocks(t *testing.T) {
	//parallel testing causes data race
	ctx := context.Background()
	s, bucket, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	now := time.Now()
	block1 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 10, 15)
	block2 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 12, 20)
	block3 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 20, 30)
	block4 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", 30, 40)
	block5 := cortex_testutil.MockStorageBlock(t, bucket, "user-1", now.Add(-2*time.Hour).UnixMilli(), now.UnixMilli()) // This block is within ignoreBlocksWithin
	mark3 := bucketindex.BlockDeletionMarkFromThanosMarker(cortex_testutil.MockStorageDeletionMark(t, bucket, "user-1", block3))

	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	tests := map[string]struct {
		minT          int64
		maxT          int64
		expectedMetas []tsdb.BlockMeta
		expectedMarks map[ulid.ULID]*bucketindex.BlockDeletionMark
	}{
		"no matching block because the range is too low": {
			minT:          0,
			maxT:          5,
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{},
		},
		"no matching block because the range is too high": {
			minT:          50,
			maxT:          60,
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{},
		},
		"matching all blocks": {
			minT:          0,
			maxT:          60,
			expectedMetas: []tsdb.BlockMeta{block4, block3, block2, block1},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{
				block3.ULID: mark3,
			},
		},
		"query range starting at a block maxT": {
			minT:          block3.MaxTime,
			maxT:          60,
			expectedMetas: []tsdb.BlockMeta{block4},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{},
		},
		"query range ending at a block minT": {
			minT:          block3.MinTime,
			maxT:          block4.MinTime,
			expectedMetas: []tsdb.BlockMeta{block4, block3},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{
				block3.ULID: mark3,
			},
		},
		"query range within a single block": {
			minT:          block3.MinTime + 2,
			maxT:          block3.MaxTime - 2,
			expectedMetas: []tsdb.BlockMeta{block3},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{
				block3.ULID: mark3,
			},
		},
		"query range within multiple blocks": {
			minT:          13,
			maxT:          16,
			expectedMetas: []tsdb.BlockMeta{block2, block1},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{},
		},
		"query range matching exactly a single block": {
			minT:          block3.MinTime,
			maxT:          block3.MaxTime - 1,
			expectedMetas: []tsdb.BlockMeta{block3},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{
				block3.ULID: mark3,
			},
		},
		"query range matching all blocks but should ignore non-queryable block": {
			minT:          0,
			maxT:          block5.MaxTime,
			expectedMetas: []tsdb.BlockMeta{block4, block3, block2, block1},
			expectedMarks: map[ulid.ULID]*bucketindex.BlockDeletionMark{
				block3.ULID: mark3,
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			metas, deletionMarks, err := s.GetBlocks(ctx, "user-1", testData.minT, testData.maxT, nil)
			require.NoError(t, err)
			require.Equal(t, len(testData.expectedMetas), len(metas))
			require.Equal(t, testData.expectedMarks, deletionMarks)

			for i, expectedBlock := range testData.expectedMetas {
				assert.Equal(t, expectedBlock.ULID, metas[i].ID)
			}
		})
	}
}

func prepareBucketScanBlocksFinder(t *testing.T, cfg BucketScanBlocksFinderConfig) (*BucketScanBlocksFinder, objstore.Bucket, string, *prometheus.Registry) {
	//parallel testing causes data race

	bkt, storageDir := cortex_testutil.PrepareFilesystemBucket(t)

	reg := prometheus.NewPedanticRegistry()
	cfg.CacheDir = t.TempDir()

	// Create a user scanner with list strategy
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, bkt, log.NewNopLogger(), reg)
	require.NoError(t, err)

	s := NewBucketScanBlocksFinder(cfg, usersScanner, bkt, nil, log.NewNopLogger(), reg)

	t.Cleanup(func() {
		s.StopAsync()
		require.NoError(t, s.AwaitTerminated(context.Background()))
	})

	return s, bkt, storageDir, reg
}

func prepareBucketScanBlocksFinderConfig() BucketScanBlocksFinderConfig {
	return BucketScanBlocksFinderConfig{
		ScanInterval:             time.Minute,
		TenantsConcurrency:       10,
		MetasConcurrency:         10,
		IgnoreDeletionMarksDelay: time.Hour,
		IgnoreBlocksWithin:       10 * time.Hour, // All blocks created in the last 10 hour shouldn't be scanned.
		BlockDiscoveryStrategy:   string(cortex_tsdb.RecursiveDiscovery),
	}
}

func TestBucketScanBlocksFinder_FullySuccessfulScanStillReplacesMapWholesale(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, bkt, _, _ := prepareBucketScanBlocksFinder(t, prepareBucketScanBlocksFinderConfig())

	cortex_testutil.MockStorageBlock(t, bkt, "user-1", 10, 20)
	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	// Inject a stale entry for a tenant with no bucket presence at all (neither active, deleting
	// nor deleted), simulating a leftover from the past, and alias the maps: a fully successful
	// scan must REPLACE the maps wholesale — which also reclaims the maps' internal bucket
	// capacity, something merge+prune never does — not merely prune the stale entry out of the
	// old maps. The pointer-identity assertion pins the replacement itself, so the partial-error
	// reconciliation can never silently become the only cleanup mechanism.
	s.userMx.Lock()
	s.userMetas["ghost"] = bucketindex.Blocks{&bucketindex.Block{ID: ulid.MustNew(1, nil)}}
	s.userMetasLookup["ghost"] = map[ulid.ULID]*bucketindex.Block{}
	s.userDeletionMarks["ghost"] = map[ulid.ULID]*bucketindex.BlockDeletionMark{}
	oldMetas := s.userMetas
	s.userMx.Unlock()

	require.NoError(t, s.scanBucket(ctx))

	s.userMx.RLock()
	replaced := reflect.ValueOf(s.userMetas).Pointer() != reflect.ValueOf(oldMetas).Pointer()
	_, hasGhostMetas := s.userMetas["ghost"]
	_, hasGhostLookup := s.userMetasLookup["ghost"]
	_, hasGhostMarks := s.userDeletionMarks["ghost"]
	s.userMx.RUnlock()
	assert.True(t, replaced, "a fully successful scan must replace the metas maps wholesale, not merge into them")
	assert.False(t, hasGhostMetas)
	assert.False(t, hasGhostLookup)
	assert.False(t, hasGhostMarks)
}

// TestBucketScanBlocksFinder_PruningDoesNotRaceWithConcurrentGetBlocks verifies the lock
// discipline between the pruning writer in reconcileActiveUsers and concurrent GetBlocks readers
// under -race. Note the race detector can only prove the absence of unsynchronized access; the
// transient visibility of a departed tenant between the merge and prune critical sections is
// documented at reconcileActiveUsers and is not what this test checks. The final assertion pins
// that pruning actually happened.
func TestBucketScanBlocksFinder_PruningDoesNotRaceWithConcurrentGetBlocks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	bkt, _ := cortex_testutil.PrepareFilesystemBucket(t)
	wrapped := &failUserBucket{InstrumentedBucket: bkt, failUser: "user-2"}

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, wrapped, log.NewNopLogger(), nil)
	require.NoError(t, err)

	s := NewBucketScanBlocksFinder(cfg, usersScanner, wrapped, nil, log.NewNopLogger(), nil)
	t.Cleanup(func() {
		s.StopAsync()
		require.NoError(t, s.AwaitTerminated(context.Background()))
	})

	cortex_testutil.MockStorageBlock(t, bkt, "user-1", 10, 20)
	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	require.NoError(t, bkt.Delete(ctx, "user-1"))
	cortex_testutil.MockStorageBlock(t, bkt, "user-2", 10, 20)

	// Hammer GetBlocks concurrently with a scan that prunes user-1 on the partial-error path, so
	// the race detector can catch any locking gap between the pruning writer and readers.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				_, _, _ = s.GetBlocks(ctx, "user-1", 0, 30, nil)
				_, _, _ = s.GetBlocks(ctx, "user-2", 0, 30, nil)
			}
		}
	})

	// Stop the reader before asserting, so it does not leak if the assertion fails.
	err = s.scanBucket(ctx)
	close(stop)
	wg.Wait()
	require.Error(t, err)

	s.userMx.RLock()
	_, hasUser1 := s.userMetas["user-1"]
	s.userMx.RUnlock()
	assert.False(t, hasUser1)
}

// TestBucketScanBlocksFinder_FetcherCreatedDuringFailingScanIsRetained preserves the original
// #7573 regression scenario: a tenant whose scan errors from the moment it appears still gets a
// metadata fetcher created during the (partially failing) scan, and reconciliation must retain
// that fetcher because the tenant is active — while a departed tenant is still evicted by the
// same reconciliation.
func TestBucketScanBlocksFinder_FetcherCreatedDuringFailingScanIsRetained(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	bkt, _ := cortex_testutil.PrepareFilesystemBucket(t)
	wrapped := &failUserBucket{InstrumentedBucket: bkt, failUser: "user-2"}

	cfg := prepareBucketScanBlocksFinderConfig()
	cfg.CacheDir = t.TempDir()
	usersScanner, err := users.NewScanner(users.UsersScannerConfig{
		Strategy:       users.UserScanStrategyList,
		MaxStalePeriod: time.Hour,
		CacheTTL:       0,
	}, wrapped, log.NewNopLogger(), nil)
	require.NoError(t, err)

	s := NewBucketScanBlocksFinder(cfg, usersScanner, wrapped, nil, log.NewNopLogger(), nil)
	t.Cleanup(func() {
		s.StopAsync()
		require.NoError(t, s.AwaitTerminated(context.Background()))
	})

	// Only user-1 is active at startup, so the initial scan succeeds and caches its fetcher.
	cortex_testutil.MockStorageBlock(t, bkt, "user-1", 10, 20)
	require.NoError(t, services.StartAndAwaitRunning(ctx, s))

	s.fetchersMx.Lock()
	require.Equal(t, 1, len(s.fetchers))
	s.fetchersMx.Unlock()

	// Introduce an active-but-erroring tenant and delete user-1.
	cortex_testutil.MockStorageBlock(t, bkt, "user-2", 10, 20)
	require.NoError(t, bkt.Delete(ctx, "user-1"))

	// This scan collects a per-tenant error for user-2 (resErrs != 0); the failing tenant is
	// retried with the finder's hardcoded backoff, so this scan takes a few seconds.
	require.Error(t, s.scanBucket(ctx))

	// Reconciliation is decoupled from per-tenant scan errors: the now-inactive user-1 is evicted
	// while user-2's fetcher — created during the failing scan — is retained.
	s.fetchersMx.Lock()
	_, has1 := s.fetchers["user-1"]
	_, has2 := s.fetchers["user-2"]
	s.fetchersMx.Unlock()
	assert.False(t, has1)
	assert.True(t, has2)
}

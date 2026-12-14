package ingester

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/concurrency"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const userID = "1"

func defaultIngesterTestConfig(t testing.TB) Config {
	t.Helper()

	consul, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	cfg := Config{}
	flagext.DefaultValues(&cfg)
	flagext.DefaultValues(&cfg.BlocksStorageConfig)
	cfg.LifecyclerConfig.RingConfig.KVStore.Mock = consul
	cfg.LifecyclerConfig.NumTokens = 1
	cfg.LifecyclerConfig.ListenPort = 0
	cfg.LifecyclerConfig.Addr = "localhost"
	cfg.LifecyclerConfig.ID = "localhost"
	cfg.LifecyclerConfig.FinalSleep = 0
	cfg.ActiveSeriesMetricsEnabled = true
	cfg.LabelsStringInterningEnabled = true
	cfg.MatchersCacheMaxItems = 1024
	return cfg
}

func defaultClientTestConfig() client.Config {
	clientConfig := client.Config{}
	flagext.DefaultValues(&clientConfig)
	return clientConfig
}

func defaultLimitsTestConfig() validation.Limits {
	limits := validation.Limits{}
	flagext.DefaultValues(&limits)
	return limits
}

// TestIngesterRestart tests a restarting ingester doesn't keep adding more tokens.
func TestIngesterRestart(t *testing.T) {
	config := defaultIngesterTestConfig(t)
	config.LifecyclerConfig.UnregisterOnShutdown = false

	{
		ingester, err := prepareIngesterWithBlocksStorage(t, config, prometheus.NewRegistry())
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
		time.Sleep(100 * time.Millisecond)
		// Doesn't actually unregister due to UnregisterFromRing: false.
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester))
	}

	test.Poll(t, 100*time.Millisecond, 1, func() any {
		return numTokens(config.LifecyclerConfig.RingConfig.KVStore.Mock, "localhost", RingKey)
	})

	{
		ingester, err := prepareIngesterWithBlocksStorage(t, config, prometheus.NewRegistry())
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
		time.Sleep(100 * time.Millisecond)
		// Doesn't actually unregister due to UnregisterFromRing: false.
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester))
	}

	time.Sleep(200 * time.Millisecond)

	test.Poll(t, 100*time.Millisecond, 1, func() any {
		return numTokens(config.LifecyclerConfig.RingConfig.KVStore.Mock, "localhost", RingKey)
	})
}

// partitionRingIngesterTestConfig returns a config registering one ingester in the
// partition ring, with the in-memory consul holding it.
func partitionRingIngesterTestConfig(t *testing.T) (Config, kv.Client) {
	t.Helper()

	store, closer := consul.NewInMemoryClient(ring.GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	cfg := defaultIngesterTestConfig(t)
	cfg.PartitionRing.Enabled = true
	cfg.LifecyclerConfig.RingConfig.KVStore.Mock = store
	cfg.LifecyclerConfig.RingConfig.ZoneAwarenessEnabled = true
	// One zone covers the partition, so the single ingester here can take writes.
	cfg.LifecyclerConfig.RingConfig.ReplicationFactor = 1
	cfg.LifecyclerConfig.Zone = "zone-a"
	cfg.LifecyclerConfig.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
	cfg.LifecyclerConfig.UnregisterOnShutdown = false
	return cfg, store
}

// partitionRingMemberState returns the state of the instance's member in the committed
// partition ring, or "missing".
func partitionRingMemberState(t *testing.T, store kv.Client, instanceID string) string {
	t.Helper()

	value, err := store.Get(context.Background(), PartitionRingKey)
	require.NoError(t, err)
	if value == nil {
		return "missing"
	}

	for _, p := range value.(*ring.PartitionRingDesc).Partitions {
		if inst, ok := p.Instances[instanceID]; ok {
			return inst.State.String()
		}
	}
	return "missing"
}

// TestIngester_PartitionRingRegistersThroughThePartitionLifecycler tests the flag picks
// the partition lifecycler and the member reaches the ring.
func TestIngester_PartitionRingRegistersThroughThePartitionLifecycler(t *testing.T) {
	cfg, store := partitionRingIngesterTestConfig(t)

	ingester, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.IsType(t, &ring.PartitionLifecycler{}, ingester.lifecycler)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), ingester) })

	// The ingester asks to take writes only once it has replayed its write-ahead log.
	test.Poll(t, time.Second, ring.ACTIVE.String(), func() any {
		return partitionRingMemberState(t, store, cfg.LifecyclerConfig.ID)
	})
}

// TestIngester_RegistersInTheInstanceRingByDefault tests the flag off keeps the instance
// ring lifecycler.
func TestIngester_RegistersInTheInstanceRingByDefault(t *testing.T) {
	ingester, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	assert.IsType(t, &ring.Lifecycler{}, ingester.lifecycler)
}

// TestIngester_PartitionRingTakesTheAssignedPartition tests the ingester registers in
// the partition it is assigned, whatever number its instance ID ends in.
func TestIngester_PartitionRingTakesTheAssignedPartition(t *testing.T) {
	cfg, store := partitionRingIngesterTestConfig(t)
	cfg.PartitionRing.PartitionID = "p-7"
	cfg.LifecyclerConfig.ID = "ingester-zone-a-3"

	ingester, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), ingester) })

	test.Poll(t, time.Second, ring.ACTIVE.String(), func() any {
		return partitionRingMemberState(t, store, cfg.LifecyclerConfig.ID)
	})

	value, err := store.Get(context.Background(), PartitionRingKey)
	require.NoError(t, err)
	_, registered := value.(*ring.PartitionRingDesc).Partitions[ring.FormatPartitionID(7)].Instances[cfg.LifecyclerConfig.ID]
	assert.True(t, registered)
}

// TestIngester_PartitionRingRefusesAMalformedPartitionID tests New refuses a partition
// that is not written p-<N>, and names the flag.
func TestIngester_PartitionRingRefusesAMalformedPartitionID(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)
	cfg.PartitionRing.PartitionID = "7"

	_, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "-ingester.partition-ring.partition-id ")
	assert.Contains(t, err.Error(), `"7"`)
}

// TestIngester_PartitionIDIsIgnoredWithoutThePartitionRing tests the flag, even a
// malformed one, does not stop an instance ring ingester.
func TestIngester_PartitionIDIsIgnoredWithoutThePartitionRing(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.PartitionRing.PartitionID = "not-a-partition"

	ingester, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	assert.IsType(t, &ring.Lifecycler{}, ingester.lifecycler)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester))
}

// TestIngester_PartitionRingRefusesAnEmptyTokenFilePath tests New refuses the partition
// ring without the file recording the instance's partition.
func TestIngester_PartitionRingRefusesAnEmptyTokenFilePath(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)
	cfg.LifecyclerConfig.TokensFilePath = ""

	_, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	assert.ErrorIs(t, err, errPartitionRingNeedsTokensFile)
}

// TestIngester_PartitionIDWarnsOnAnEmptyTokenFilePath tests New starts without a
// tokens file when the partition is assigned, and warns what is lost.
func TestIngester_PartitionIDWarnsOnAnEmptyTokenFilePath(t *testing.T) {
	cfg, store := partitionRingIngesterTestConfig(t)
	cfg.PartitionRing.PartitionID = "p-3"
	cfg.LifecyclerConfig.ID = "ingester-zone-a-3"
	cfg.LifecyclerConfig.TokensFilePath = ""
	cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
	cfg.BlocksStorageConfig.Bucket.Backend = "filesystem"
	cfg.BlocksStorageConfig.Bucket.Filesystem.Directory = t.TempDir()

	logs := &concurrency.SyncBuffer{}
	ingester, err := New(cfg, validation.NewOverrides(defaultLimitsTestConfig(), nil), prometheus.NewRegistry(), log.NewSyncLogger(log.NewLogfmtLogger(logs)), nil)
	require.NoError(t, err)
	assert.Contains(t, logs.String(), "-ingester.tokens-file-path is not set: an ingester whose partition ring entry is lost comes back ACTIVE even if it was READONLY")

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), ingester) })
	test.Poll(t, time.Second, ring.ACTIVE.String(), func() any {
		return partitionRingMemberState(t, store, cfg.LifecyclerConfig.ID)
	})
}

// TestIngester_PartitionRingRefusesUnregisterOnShutdown tests New refuses the partition
// ring when a clean stop would remove the member.
func TestIngester_PartitionRingRefusesUnregisterOnShutdown(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)
	cfg.LifecyclerConfig.UnregisterOnShutdown = true

	_, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	assert.ErrorIs(t, err, errPartitionRingNeedsKeepOnShutdown)
}

// TestIngester_PartitionRingRefusesRingOwnershipForLimits tests New refuses the partition
// ring with limits from the ingester ring's ownership.
func TestIngester_PartitionRingRefusesRingOwnershipForLimits(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)
	cfg.UseRingOwnershipForLimits = true

	_, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	assert.ErrorIs(t, err, errPartitionRingWithRingOwnership)
}

// TestIngester_PartitionRingSetsTheLimiterUp tests the limiter counts a tenant's shard as
// whole partitions when the partition ring is on.
func TestIngester_PartitionRingSetsTheLimiterUp(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)

	ingester, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	assert.True(t, ingester.limiter.partitionRingEnabled)
}

// renewCountingLifecycler counts the token renewals that reach the lifecycler it wraps.
type renewCountingLifecycler struct {
	ring.LifecyclerInterface

	renewals int
}

func (l *renewCountingLifecycler) RenewTokens(ratio float64, ctx context.Context) {
	l.renewals++
	l.LifecyclerInterface.RenewTokens(ratio, ctx)
}

// TestIngester_RenewTokenHandler tests token renewal reaches the lifecycler on the
// instance ring, and is refused before reaching it on the partition ring.
func TestIngester_RenewTokenHandler(t *testing.T) {
	partitionRingCfg, _ := partitionRingIngesterTestConfig(t)

	for name, tc := range map[string]struct {
		cfg              Config
		expectedCode     int
		expectedBody     string
		expectedRenewals int
	}{
		"instance ring": {
			cfg:              defaultIngesterTestConfig(t),
			expectedCode:     http.StatusNoContent,
			expectedRenewals: 1,
		},
		"partition ring": {
			cfg:          partitionRingCfg,
			expectedCode: http.StatusBadRequest,
			expectedBody: errPartitionRingTokensAreFixed.Error() + "\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			ingester, err := prepareIngesterWithBlocksStorage(t, tc.cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			lifecycler := &renewCountingLifecycler{LifecyclerInterface: ingester.lifecycler}
			ingester.lifecycler = lifecycler

			rec := httptest.NewRecorder()
			ingester.RenewTokenHandler(rec, httptest.NewRequest(http.MethodPost, "/ingester/renewTokens", nil))
			assert.Equal(t, tc.expectedCode, rec.Code)
			assert.Equal(t, tc.expectedBody, rec.Body.String())
			assert.Equal(t, tc.expectedRenewals, lifecycler.renewals)
		})
	}
}

func TestIngester_ShutdownHandler(t *testing.T) {
	for _, unregister := range []bool{false, true} {
		t.Run(fmt.Sprintf("unregister=%t", unregister), func(t *testing.T) {
			registry := prometheus.NewRegistry()
			config := defaultIngesterTestConfig(t)
			config.LifecyclerConfig.UnregisterOnShutdown = unregister
			ingester, err := prepareIngesterWithBlocksStorage(t, config, registry)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))

			// Make sure the ingester has been added to the ring.
			test.Poll(t, 100*time.Millisecond, 1, func() any {
				return numTokens(config.LifecyclerConfig.RingConfig.KVStore.Mock, "localhost", RingKey)
			})

			recorder := httptest.NewRecorder()
			ingester.ShutdownHandler(recorder, nil)
			require.Equal(t, http.StatusNoContent, recorder.Result().StatusCode)

			// Make sure the ingester has been removed from the ring even when UnregisterFromRing is false.
			test.Poll(t, 100*time.Millisecond, 0, func() any {
				return numTokens(config.LifecyclerConfig.RingConfig.KVStore.Mock, "localhost", RingKey)
			})
		})
	}
}

// numTokens determines the number of tokens owned by the specified
// address
func numTokens(c kv.Client, name, ringKey string) int {
	ringDesc, err := c.Get(context.Background(), ringKey)

	// The ringDesc may be null if the lifecycler hasn't stored the ring
	// to the KVStore yet.
	if ringDesc == nil || err != nil {
		return 0
	}
	rd := ringDesc.(*ring.Desc)
	return len(rd.Ingesters[name].Tokens)
}

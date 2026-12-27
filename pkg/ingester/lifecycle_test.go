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
	cfg.LifecyclerConfig.ID = "ingester-zone-a-0"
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

// TestIngester_PartitionRingRefusesAnInstanceIDThatIsNotAStatefulSetPodName tests New
// refuses the partition ring for an instance ID not written <statefulset>-<ordinal>.
func TestIngester_PartitionRingRefusesAnInstanceIDThatIsNotAStatefulSetPodName(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)
	cfg.LifecyclerConfig.ID = "localhost"

	_, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the partition ring requires the instance ID to be a StatefulSet pod name, <statefulset>-<ordinal>")
	assert.Contains(t, err.Error(), `"localhost"`)
}

// TestIngester_InstanceIDShapeIsIgnoredWithoutThePartitionRing tests an instance ring
// ingester starts with an instance ID that is not a StatefulSet pod name.
func TestIngester_InstanceIDShapeIsIgnoredWithoutThePartitionRing(t *testing.T) {
	for _, id := range []string{"localhost", "ingester-01"} {
		t.Run(id, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.ID = id

			ingester, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			assert.IsType(t, &ring.Lifecycler{}, ingester.lifecycler)

			require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
			require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester))
		})
	}
}

// TestIngester_PartitionRingWarnsOnAnEmptyTokenFilePath tests New starts without a
// tokens file, warns what is lost, and joins the partition its ordinal names.
func TestIngester_PartitionRingWarnsOnAnEmptyTokenFilePath(t *testing.T) {
	cfg, store := partitionRingIngesterTestConfig(t)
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

	value, err := store.Get(context.Background(), PartitionRingKey)
	require.NoError(t, err)
	_, registered := value.(*ring.PartitionRingDesc).Partitions[ring.FormatPartitionID(3)].Instances[cfg.LifecyclerConfig.ID]
	assert.True(t, registered)
}

// TestIngester_PartitionRingRefusesUnregisterOnShutdown tests New refuses the partition
// ring when a clean stop would remove the member.
func TestIngester_PartitionRingRefusesUnregisterOnShutdown(t *testing.T) {
	cfg, _ := partitionRingIngesterTestConfig(t)
	cfg.LifecyclerConfig.UnregisterOnShutdown = true

	_, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	assert.ErrorIs(t, err, errPartitionRingNeedsKeepOnShutdown)
}

// TestIngester_PartitionRingIgnoresRingOwnershipForLimits tests an ingester on the
// partition ring starts with both ownership flags on, warns, and uses the equal share.
func TestIngester_PartitionRingIgnoresRingOwnershipForLimits(t *testing.T) {
	cfg, store := partitionRingIngesterTestConfig(t)
	cfg.UseRingOwnershipForLimits = true
	cfg.OwnedSeriesLimitEnabled = true
	cfg.DistributorShardByAllLabels = true
	cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
	cfg.BlocksStorageConfig.Bucket.Backend = "filesystem"
	cfg.BlocksStorageConfig.Bucket.Filesystem.Directory = t.TempDir()

	logs := &concurrency.SyncBuffer{}
	ingester, err := New(cfg, validation.NewOverrides(defaultLimitsTestConfig(), nil), prometheus.NewRegistry(), log.NewSyncLogger(log.NewLogfmtLogger(logs)), nil)
	require.NoError(t, err)
	assert.Contains(t, logs.String(), "-ingester.use-ring-ownership-for-limits has no effect on the partition ring")
	assert.Contains(t, logs.String(), "-ingester.owned-series-limit-enabled has no effect on the partition ring")
	assert.Nil(t, ingester.ownershipRefresher)
	assert.Nil(t, ingester.limiter.ownership)
	assert.False(t, ingester.ownedSeriesTrackingEnabled())

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), ingester) })
	test.Poll(t, time.Second, ring.ACTIVE.String(), func() any {
		return partitionRingMemberState(t, store, cfg.LifecyclerConfig.ID)
	})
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

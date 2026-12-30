package ring

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

const (
	// ring key used for testware
	ringKey = "ring"
)

func testLifecyclerConfig(ringConfig Config, id string) LifecyclerConfig {
	var lifecyclerConfig LifecyclerConfig
	flagext.DefaultValues(&lifecyclerConfig)
	lifecyclerConfig.Addr = "0.0.0.0"
	lifecyclerConfig.Port = 1
	lifecyclerConfig.ListenPort = 0
	lifecyclerConfig.RingConfig = ringConfig
	lifecyclerConfig.NumTokens = 1
	lifecyclerConfig.ID = id
	lifecyclerConfig.Zone = "zone1"
	lifecyclerConfig.FinalSleep = 0
	lifecyclerConfig.HeartbeatPeriod = 100 * time.Millisecond

	return lifecyclerConfig
}

// testLifecyclerConfigWithAddr creates a LifecyclerConfig with the given address.
// This is useful for testing when we want to set the address to a specific value.
func testLifecyclerConfigWithAddr(ringConfig Config, id string, addr string) LifecyclerConfig {
	l := testLifecyclerConfig(ringConfig, id)
	l.Addr = addr
	return l
}

func checkNormalised(d any, id string) bool {
	desc, ok := d.(*Desc)
	return ok &&
		len(desc.Ingesters) == 1 &&
		desc.Ingesters[id].State == ACTIVE &&
		len(desc.Ingesters[id].Tokens) == 1
}

func TestLifecycler_JoinShouldNotBlock(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	lifecyclerConfig1 := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig1.HeartbeatPeriod = 100 * time.Millisecond

	l1, err := NewLifecycler(lifecyclerConfig1, &nopFlushTransferer{}, "ingester", ringKey, false, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	c := make(chan struct{})
	go func() {
		l1.Join()
		l1.Join()
		l1.Join()
		c <- struct{}{}
	}()
	select {
	case <-c:
		return
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestLifecycler_RenewTokens(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	ctx := context.Background()
	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig.HeartbeatPeriod = 100 * time.Millisecond
	lifecyclerConfig.NumTokens = 512

	l1, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
	defer services.StopAndAwaitTerminated(ctx, l1) // nolint:errcheck

	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.State != ACTIVE {
			return errors.New("should be active")
		}
		return nil
	})

	originalTokens := l1.getTokens()
	require.Len(t, originalTokens, 512)
	require.IsIncreasing(t, originalTokens)
	l1.RenewTokens(0.1, ctx)
	newTokens := l1.getTokens()
	require.Len(t, newTokens, 512)
	require.IsIncreasing(t, newTokens)
	diff := 0
	for i := range originalTokens {
		if !slices.Contains(originalTokens, newTokens[i]) {
			diff++
		}
	}

	require.Equal(t, 51, diff)
}

func TestLifecycler_RenewTokensSetsRenewedTimestamp(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	ctx := context.Background()
	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig.NumTokens = 64

	l1, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
	defer services.StopAndAwaitTerminated(ctx, l1) // nolint:errcheck

	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.State != ACTIVE {
			return errors.New("should be active")
		}
		if instance.RenewedTimestamp != 0 {
			return fmt.Errorf("expected no renewed timestamp, got %d", instance.RenewedTimestamp)
		}
		return nil
	})

	// The renewal leaves the registered timestamp as it is.
	registeredAt := time.Now().Add(-48 * time.Hour).Truncate(time.Second)
	l1.setRegisteredAt(registeredAt)

	beforeRenew := time.Now().Truncate(time.Second)
	l1.RenewTokens(0.5, ctx)
	assert.Equal(t, registeredAt, l1.getRegisteredAt())
	assert.False(t, l1.getRenewedAt().Before(beforeRenew))

	// The heartbeat keeps writing both, so they must still be in the ring after a few.
	time.Sleep(3 * lifecyclerConfig.HeartbeatPeriod)
	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.RegisteredTimestamp != registeredAt.Unix() {
			return fmt.Errorf("expected registered timestamp %d, got %d", registeredAt.Unix(), instance.RegisteredTimestamp)
		}
		if instance.RenewedTimestamp != l1.getRenewedAt().Unix() {
			return fmt.Errorf("expected renewed timestamp %d, got %d", l1.getRenewedAt().Unix(), instance.RenewedTimestamp)
		}
		return nil
	})
}

// A clean shutdown removes the instance from the ring. After the restart, it restores the
// renewed timestamp from its tokens file.
func TestLifecycler_RenewedTimestampSurvivesUnregister(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	ctx := context.Background()
	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig.NumTokens = 64
	lifecyclerConfig.TokensFilePath = t.TempDir() + "/tokens"
	lifecyclerConfig.UnregisterOnShutdown = true

	getInstance := func() (InstanceDesc, bool) {
		d, err := ringStore.Get(ctx, ringKey)
		require.NoError(t, err)
		desc, ok := d.(*Desc)
		if !ok || desc == nil {
			return InstanceDesc{}, false
		}
		ing, ok := desc.Ingesters["ing1"]
		return ing, ok
	}

	l1, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.State != ACTIVE {
			return errors.New("should be active")
		}
		return nil
	})

	l1.RenewTokens(0.5, ctx)
	renewedAt := l1.getRenewedAt()
	require.False(t, renewedAt.IsZero())
	renewedTokens := slices.Clone(l1.getTokens())
	require.NoError(t, services.StopAndAwaitTerminated(ctx, l1))

	_, inRing := getInstance()
	require.False(t, inRing, "the instance should have unregistered")

	l2, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, l2))
	defer services.StopAndAwaitTerminated(ctx, l2) // nolint:errcheck

	test.Poll(t, 3*time.Second, true, func() any {
		ing, ok := getInstance()
		return ok && ing.State == ACTIVE && ing.RenewedTimestamp == renewedAt.Unix() && slices.Equal(Tokens(ing.Tokens), renewedTokens)
	})
	assert.Equal(t, renewedAt, l2.getRenewedAt())
}

func TestTokenFile_RenewedTimestamp(t *testing.T) {
	path := t.TempDir() + "/tokens"

	// A file written by a version without the field reads as never renewed.
	require.NoError(t, os.WriteFile(path, []byte(`{"previousState":"ACTIVE","tokens":[1,2]}`), 0o644))
	tf, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Zero(t, tf.RenewedTimestamp)

	tf.RenewedTimestamp = 123
	require.NoError(t, tf.StoreToFile(path))
	tf, err = LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, int64(123), tf.RenewedTimestamp)
	assert.Equal(t, Tokens{1, 2}, tf.Tokens)
}

// After a restart, the instance keeps the renewed timestamp it finds in its ring entry.
func TestLifecycler_InitRingAdoptsRenewedTimestamp(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	ctx := context.Background()
	renewedAt := time.Now().Add(-time.Minute).Truncate(time.Second)
	require.NoError(t, ringStore.CAS(ctx, ringKey, func(any) (any, bool, error) {
		desc := NewDesc()
		ing := desc.AddIngester("ing1", "0.0.0.0:1", "zone1", []uint32{1}, ACTIVE, renewedAt)
		ing.RenewedTimestamp = renewedAt.Unix()
		desc.Ingesters["ing1"] = ing
		return desc, true, nil
	}))

	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	l1, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
	defer services.StopAndAwaitTerminated(ctx, l1) // nolint:errcheck

	// initRing runs once the service is running, so wait for it to adopt the timestamp.
	test.Poll(t, 3*time.Second, renewedAt, func() any {
		return l1.getRenewedAt()
	})
	time.Sleep(3 * lifecyclerConfig.HeartbeatPeriod)
	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.RenewedTimestamp != renewedAt.Unix() {
			return fmt.Errorf("expected renewed timestamp %d, got %d", renewedAt.Unix(), instance.RenewedTimestamp)
		}
		return nil
	})
}

// tokenRefusingGenerator never returns tokens, mimicking MinimizeSpreadTokenGenerator
// declining to generate for every instance but the earliest registered one when several
// instances in the same zone hold no tokens. autoJoin() always calls it with force=false.
type tokenRefusingGenerator struct{}

func (g *tokenRefusingGenerator) GenerateTokens(*Desc, string, string, int, bool, bool) []uint32 {
	return []uint32{}
}

func TestLifecycler_AutoJoinShouldNotChangeStateWhenTokenGenerationFails(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	l, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, false, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	l.tg = &tokenRefusingGenerator{}

	// autoJoin() must fail, because no tokens could be generated.
	require.Error(t, l.autoJoin(context.Background(), ACTIVE, false))

	// The instance must be left in PENDING. Were it moved to ACTIVE here, a concurrent
	// heartbeat would persist a tokenless instance in ACTIVE and, on the next startup,
	// initRing() would adopt that state from the ring. autoJoin() only runs while the
	// instance is PENDING, so the instance would never acquire tokens again.
	assert.Equal(t, PENDING, l.GetState())
	assert.Empty(t, l.getTokens())
}

func TestLifecycler_InitRingShouldResetInstanceWithoutTokensToPending(t *testing.T) {
	tests := map[string]struct {
		ringState         InstanceState
		ringTokens        []uint32
		autoJoinOnStartup bool

		// expectedState is the lifecycler state, which is what gates autoJoin().
		expectedState  InstanceState
		expectedTokens int
		// expectedRingState is the state persisted back to the ring by initRing().
		expectedRingState InstanceState
	}{
		// An instance owning no tokens cannot acquire any unless it is PENDING, whichever
		// state the ring entry holds, so all of these must be reset.
		"ACTIVE without tokens is reset to PENDING": {
			ringState: ACTIVE, ringTokens: []uint32{},
			expectedState: PENDING, expectedTokens: 0, expectedRingState: PENDING,
		},
		"READONLY without tokens is reset to PENDING": {
			ringState: READONLY, ringTokens: []uint32{},
			expectedState: PENDING, expectedTokens: 0, expectedRingState: PENDING,
		},
		"LEAVING without tokens is reset to PENDING": {
			ringState: LEAVING, ringTokens: []uint32{},
			expectedState: PENDING, expectedTokens: 0, expectedRingState: PENDING,
		},
		// An instance that kept its tokens must still follow the existing LEAVING
		// recovery path and rejoin with the tokens it already owns. That path updates the
		// lifecycler state and lets the next heartbeat persist it, so the ring entry is
		// deliberately still LEAVING at this point.
		"LEAVING with tokens keeps following the existing recovery path": {
			ringState: LEAVING, ringTokens: []uint32{1, 2, 3}, autoJoinOnStartup: true,
			expectedState: ACTIVE, expectedTokens: 3, expectedRingState: LEAVING,
		},
	}

	for name, testData := range tests {
		t.Run(name, func(t *testing.T) {
			ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
			t.Cleanup(func() { assert.NoError(t, closer.Close()) })

			require.NoError(t, ringStore.CAS(context.Background(), ringKey, func(any) (any, bool, error) {
				desc := NewDesc()
				desc.AddIngester("ing1", "0.0.0.0:1", "zone1", testData.ringTokens, testData.ringState, time.Now())
				return desc, true, nil
			}))

			var ringConfig Config
			flagext.DefaultValues(&ringConfig)
			ringConfig.KVStore.Mock = ringStore

			lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
			l, err := NewLifecycler(lifecyclerConfig, &nopFlushTransferer{}, "ingester", ringKey, testData.autoJoinOnStartup, true, log.NewNopLogger(), nil)
			require.NoError(t, err)

			_, err = l.initRing(context.Background())
			require.NoError(t, err)

			assert.Equal(t, testData.expectedState, l.GetState())
			assert.Len(t, l.getTokens(), testData.expectedTokens)

			desc, err := ringStore.Get(context.Background(), ringKey)
			require.NoError(t, err)
			assert.Equal(t, testData.expectedRingState, desc.(*Desc).Ingesters["ing1"].State)
		})
	}
}

func TestLifecycler_DefferedJoin(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	ctx := context.Background()

	// Add the  ingester to the ring with deferred join
	// Add the  ingester to the ring with autojoin
	lifecyclerConfig1 := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig1.HeartbeatPeriod = 100 * time.Millisecond

	// Add the  ingester to the ring with autojoin
	lifecyclerConfig2 := testLifecyclerConfig(ringConfig, "ing2")
	lifecyclerConfig2.HeartbeatPeriod = 100 * time.Millisecond

	l1, err := NewLifecycler(lifecyclerConfig1, &nopFlushTransferer{}, "ingester", ringKey, false, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	l2, err := NewLifecycler(lifecyclerConfig2, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
	require.NoError(t, services.StartAndAwaitRunning(ctx, l2))
	defer services.StopAndAwaitTerminated(ctx, l1) // nolint:errcheck
	defer services.StopAndAwaitTerminated(ctx, l2) // nolint:errcheck

	waitRingInstance(t, 3*time.Second, l2, func(instance InstanceDesc) error {
		if instance.State != ACTIVE {
			return errors.New("should be active")
		}
		return nil
	})

	require.NoError(t, err)

	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.State != PENDING {
			return errors.New("should be pending")
		}
		return nil
	})

	l1.Join()
	waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error {
		if instance.State != ACTIVE {
			return errors.New("should be active")
		}
		return nil
	})
}

func TestLifecycler_HealthyInstancesCount(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	ctx := context.Background()

	// Add the first ingester to the ring
	lifecyclerConfig1 := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig1.HeartbeatPeriod = 100 * time.Millisecond
	lifecyclerConfig1.JoinAfter = 100 * time.Millisecond

	lifecycler1, err := NewLifecycler(lifecyclerConfig1, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	assert.Equal(t, 0, lifecycler1.HealthyInstancesCount())

	require.NoError(t, services.StartAndAwaitRunning(ctx, lifecycler1))
	defer services.StopAndAwaitTerminated(ctx, lifecycler1) // nolint:errcheck

	// Assert the first ingester joined the ring
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		return lifecycler1.HealthyInstancesCount() == 1
	})

	// Add the second ingester to the ring
	lifecyclerConfig2 := testLifecyclerConfig(ringConfig, "ing2")
	lifecyclerConfig2.HeartbeatPeriod = 100 * time.Millisecond
	lifecyclerConfig2.JoinAfter = 100 * time.Millisecond

	lifecycler2, err := NewLifecycler(lifecyclerConfig2, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	assert.Equal(t, 0, lifecycler2.HealthyInstancesCount())

	require.NoError(t, services.StartAndAwaitRunning(ctx, lifecycler2))
	defer services.StopAndAwaitTerminated(ctx, lifecycler2) // nolint:errcheck

	// Assert the second ingester joined the ring
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		return lifecycler2.HealthyInstancesCount() == 2
	})

	// Assert the first ingester count is updated
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		return lifecycler1.HealthyInstancesCount() == 2
	})
}

func TestLifecycler_ZonesCount(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	events := []struct {
		zone          string
		expectedZones int
	}{
		{"zone-a", 1},
		{"zone-b", 2},
		{"zone-a", 2},
		{"zone-c", 3},
	}

	for idx, event := range events {
		ctx := context.Background()

		// Register an ingester to the ring.
		cfg := testLifecyclerConfig(ringConfig, fmt.Sprintf("instance-%d", idx))
		cfg.HeartbeatPeriod = 100 * time.Millisecond
		cfg.JoinAfter = 100 * time.Millisecond
		cfg.Zone = event.zone

		lifecycler, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
		require.NoError(t, err)
		assert.Equal(t, 0, lifecycler.ZonesCount())

		require.NoError(t, services.StartAndAwaitRunning(ctx, lifecycler))
		defer services.StopAndAwaitTerminated(ctx, lifecycler) // nolint:errcheck

		// Wait until joined.
		test.Poll(t, time.Second, idx+1, func() any {
			return lifecycler.HealthyInstancesCount()
		})

		assert.Equal(t, event.expectedZones, lifecycler.ZonesCount())
	}
}

func TestLifecycler_NilFlushTransferer(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore
	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")

	// Create a lifecycler with nil FlushTransferer to make sure it operates correctly
	lifecycler, err := NewLifecycler(lifecyclerConfig, nil, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), lifecycler))

	// Ensure the lifecycler joined the ring
	test.Poll(t, time.Second, 1, func() any {
		return lifecycler.HealthyInstancesCount()
	})

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), lifecycler))

	assert.Equal(t, 0, lifecycler.HealthyInstancesCount())
}

func TestLifecycler_TwoRingsWithDifferentKeysOnTheSameKVStore(t *testing.T) {
	// Create a shared ring
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	// Create two lifecyclers, each on a separate ring
	lifecyclerConfig1 := testLifecyclerConfig(ringConfig, "instance-1")
	lifecyclerConfig2 := testLifecyclerConfig(ringConfig, "instance-2")

	lifecycler1, err := NewLifecycler(lifecyclerConfig1, nil, "service-1", "ring-1", true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), lifecycler1))
	defer services.StopAndAwaitTerminated(context.Background(), lifecycler1) //nolint:errcheck

	lifecycler2, err := NewLifecycler(lifecyclerConfig2, nil, "service-2", "ring-2", true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), lifecycler2))
	defer services.StopAndAwaitTerminated(context.Background(), lifecycler2) //nolint:errcheck

	// Ensure each lifecycler reports 1 healthy instance, because they're
	// in a different ring
	test.Poll(t, time.Second, 1, func() any {
		return lifecycler1.HealthyInstancesCount()
	})

	test.Poll(t, time.Second, 1, func() any {
		return lifecycler2.HealthyInstancesCount()
	})
}

type nopFlushTransferer struct{}

func (f *nopFlushTransferer) Flush() {}
func (f *nopFlushTransferer) TransferOut(_ context.Context) error {
	return nil
}

func TestLifecycler_ShouldHandleInstanceAbruptlyRestarted(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	// Add an 'ingester' with normalised tokens.
	lifecyclerConfig1 := testLifecyclerConfig(ringConfig, "ing1")
	l1, err := NewLifecycler(lifecyclerConfig1, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check this ingester joined, is active, and has one token.
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)
		return checkNormalised(d, "ing1")
	})

	expectedTokens := l1.getTokens()
	expectedRegisteredAt := l1.getRegisteredAt()

	// Wait 1 second because the registered timestamp has second precision. Without waiting
	// we wouldn't have the guarantee the previous registered timestamp is preserved.
	time.Sleep(time.Second)

	// Add a second ingester with the same settings, so it will think it has restarted
	l2, err := NewLifecycler(lifecyclerConfig1, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l2))

	// Check the new ingester picked up the same tokens and registered timestamp.
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		return checkNormalised(d, "ing1") &&
			expectedTokens.Equals(l2.getTokens()) &&
			expectedRegisteredAt.Unix() == l2.getRegisteredAt().Unix()
	})
}

type MockClient struct {
	ListFunc        func(ctx context.Context, prefix string) ([]string, error)
	GetFunc         func(ctx context.Context, key string) (any, error)
	DeleteFunc      func(ctx context.Context, key string) error
	CASFunc         func(ctx context.Context, key string, f func(in any) (out any, retry bool, err error)) error
	WatchKeyFunc    func(ctx context.Context, key string, f func(any) bool)
	WatchPrefixFunc func(ctx context.Context, prefix string, f func(string, any) bool)
}

func (m *MockClient) List(ctx context.Context, prefix string) ([]string, error) {
	if m.ListFunc != nil {
		return m.ListFunc(ctx, prefix)
	}

	return nil, nil
}

func (m *MockClient) Get(ctx context.Context, key string) (any, error) {
	if m.GetFunc != nil {
		return m.GetFunc(ctx, key)
	}

	return nil, nil
}

func (m *MockClient) GetInstance(ctx context.Context, key, _ string) (any, error) {
	return m.Get(ctx, key)
}

func (m *MockClient) Delete(ctx context.Context, key string) error {
	if m.DeleteFunc != nil {
		return m.DeleteFunc(ctx, key)
	}

	return nil
}

func (m *MockClient) CAS(ctx context.Context, key string, f func(in any) (out any, retry bool, err error)) error {
	if m.CASFunc != nil {
		return m.CASFunc(ctx, key, f)
	}

	return nil
}

func (m *MockClient) WatchKey(ctx context.Context, key string, f func(any) bool) {
	if m.WatchKeyFunc != nil {
		m.WatchKeyFunc(ctx, key, f)
	}
}

func (m *MockClient) WatchPrefix(ctx context.Context, prefix string, f func(string, any) bool) {
	if m.WatchPrefixFunc != nil {
		m.WatchPrefixFunc(ctx, prefix, f)
	}
}

func (m *MockClient) LastUpdateTime(_ string) time.Time {
	return time.Now().UTC()
}

// Ensure a check ready returns error when consul returns a nil key and the ingester already holds keys. This happens if the ring key gets deleted
func TestCheckReady_NoRingInKVStore(t *testing.T) {
	ctx := context.Background()

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = &MockClient{}

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, r.StartAsync(ctx))
	// This is very atypical, but if we used AwaitRunning, that would fail, because of how quickly service terminates ...
	// by the time we check for Running state, it is already terminated, because mock ring has no WatchFunc, so it
	// will just exit.
	require.NoError(t, r.AwaitTerminated(ctx))

	cfg := testLifecyclerConfig(ringConfig, "ring1")
	cfg.MinReadyDuration = 1 * time.Nanosecond
	l1, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(ctx, l1))
	})

	l1.setTokens([]uint32{1})

	err = l1.CheckReady(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no ring returned from the KV store")
}

func TestCheckReady_MinReadyDuration(t *testing.T) {
	tests := map[string]struct {
		minReadyDuration time.Duration
		expectedMinDelay time.Duration
	}{
		"should immediately pass the check if the instance is ACTIVE and healthy and min ready duration is disabled": {
			minReadyDuration: 0,
			expectedMinDelay: 0,
		},
		"should wait min ready duration before passing the check after the instance is ACTIVE and healthy": {
			minReadyDuration: time.Second,
			expectedMinDelay: time.Second,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			ctx := context.Background()

			ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
			t.Cleanup(func() { assert.NoError(t, closer.Close()) })

			var ringConfig Config
			flagext.DefaultValues(&ringConfig)
			ringConfig.KVStore.Mock = ringStore

			cfg := testLifecyclerConfig(ringConfig, "instance-1")
			cfg.ReadinessCheckRingHealth = false
			cfg.MinReadyDuration = testData.minReadyDuration

			l, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ring", ringKey, true, true, log.NewNopLogger(), nil)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(ctx, l))
			t.Cleanup(func() {
				require.NoError(t, services.StopAndAwaitTerminated(ctx, l))
			})

			startTime := time.Now()

			// Wait until the instance is ACTIVE and healthy in the ring.
			waitRingInstance(t, 3*time.Second, l, func(instance InstanceDesc) error {
				return instance.IsReady(time.Now(), cfg.RingConfig.HeartbeatTimeout)
			})

			if testData.expectedMinDelay == 0 {
				// We expect it to be immediately ready.
				assert.NoError(t, l.CheckReady(ctx))
			} else {
				// Poll the readiness check until ready and measure how much time it takes.
				test.Poll(t, 3*time.Second, nil, func() any {
					return l.CheckReady(ctx)
				})

				assert.GreaterOrEqual(t, time.Since(startTime), testData.expectedMinDelay)
			}
		})
	}
}

func TestCheckReady_CheckRingHealth(t *testing.T) {
	tests := map[string]struct {
		checkRingHealthEnabled bool
		firstJoinAfter         time.Duration
		secondJoinAfter        time.Duration
		expectedFirstMinReady  time.Duration
		expectedFirstMaxReady  time.Duration
	}{
		"should wait until the self instance is ACTIVE and healthy in the ring when 'check ring health' is disabled": {
			checkRingHealthEnabled: false,
			firstJoinAfter:         1000 * time.Millisecond,
			secondJoinAfter:        3000 * time.Millisecond,
			expectedFirstMinReady:  900 * time.Millisecond,
			expectedFirstMaxReady:  1900 * time.Millisecond,
		},
		"should wait until all instances are ACTIVE and healthy in the ring when 'check ring health' is enabled": {
			checkRingHealthEnabled: true,
			firstJoinAfter:         1000 * time.Millisecond,
			secondJoinAfter:        3000 * time.Millisecond,
			expectedFirstMinReady:  2900 * time.Millisecond,
			expectedFirstMaxReady:  3900 * time.Millisecond,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			ctx := context.Background()

			ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
			t.Cleanup(func() { assert.NoError(t, closer.Close()) })

			var ringConfig Config
			flagext.DefaultValues(&ringConfig)
			ringConfig.KVStore.Mock = ringStore

			// Create lifecycler #1.
			cfg := testLifecyclerConfig(ringConfig, "instance-1")
			cfg.ReadinessCheckRingHealth = testData.checkRingHealthEnabled
			cfg.MinReadyDuration = 0
			cfg.JoinAfter = testData.firstJoinAfter

			l1, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ring", ringKey, true, true, log.NewNopLogger(), nil)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(ctx, l1))
			t.Cleanup(func() {
				require.NoError(t, services.StopAndAwaitTerminated(ctx, l1))
			})

			// Create lifecycler #2.
			cfg = testLifecyclerConfig(ringConfig, "instance-2")
			cfg.ReadinessCheckRingHealth = testData.checkRingHealthEnabled
			cfg.MinReadyDuration = 0
			cfg.JoinAfter = testData.secondJoinAfter

			l2, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ring", ringKey, true, true, log.NewNopLogger(), nil)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(ctx, l2))
			t.Cleanup(func() {
				require.NoError(t, services.StopAndAwaitTerminated(ctx, l2))
			})

			startTime := time.Now()

			// Wait until both instances are registered in the ring. We expect them to be registered
			// immediately and then switch to ACTIVE after the configured auto join delay.
			waitRingInstance(t, 3*time.Second, l1, func(instance InstanceDesc) error { return nil })
			waitRingInstance(t, 3*time.Second, l2, func(instance InstanceDesc) error { return nil })

			// Poll the readiness check until ready and measure how much time it takes.
			test.Poll(t, 5*time.Second, nil, func() any {
				return l1.CheckReady(ctx)
			})

			assert.GreaterOrEqual(t, time.Since(startTime), testData.expectedFirstMinReady)
			assert.LessOrEqual(t, time.Since(startTime), testData.expectedFirstMaxReady)
		})
	}
}

// oneRowStore is a KV store that can also read one instance. Like the DynamoDB
// client, it keeps the time of its last read of the whole ring.
type oneRowStore struct {
	kv.Client
	lastFullRead time.Time
	readErr      error
	fullReads    int
	oneRowReads  int
}

func (s *oneRowStore) Get(ctx context.Context, key string) (any, error) {
	s.fullReads++
	s.lastFullRead = time.Now()
	return s.Client.Get(ctx, key)
}

func (s *oneRowStore) LastUpdateTime(string) time.Time { return s.lastFullRead }

func (s *oneRowStore) GetInstance(ctx context.Context, key, instanceID string) (any, error) {
	s.oneRowReads++
	if s.readErr != nil {
		return nil, s.readErr
	}
	value, err := s.Client.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	row := NewDesc()
	if instance, ok := value.(*Desc).Ingesters[instanceID]; ok {
		row.Ingesters[instanceID] = instance
	}
	return row, nil
}

// The self-only readiness check reads one row when the KV store can, and it
// measures the heartbeat age from the time of the check. LastUpdateTime can be
// older, or unset, and must not decide the answer.
func TestCheckReady_SelfOnlyReadsOneRow(t *testing.T) {
	now := time.Now()
	instance := func(id string, state InstanceState, heartbeatAge time.Duration) InstanceDesc {
		return InstanceDesc{Addr: id + ":9095", State: state, Tokens: []uint32{1}, Timestamp: now.Add(-heartbeatAge).Unix()}
	}
	const live, expired = 10 * time.Second, 120 * time.Second

	tests := map[string]struct {
		instances       map[string]InstanceDesc
		checkRingHealth bool
		lastFullRead    time.Time
		readErr         error
		expectedErr     string
	}{
		"ready, and the expired heartbeat of another instance is not read": {
			instances: map[string]InstanceDesc{"ing-a": instance("ing-a", ACTIVE, live), "ing-b": instance("ing-b", ACTIVE, expired)},
		},
		"the ring health check still reads the whole ring": {
			instances:       map[string]InstanceDesc{"ing-a": instance("ing-a", ACTIVE, live), "ing-b": instance("ing-b", ACTIVE, expired)},
			checkRingHealth: true,
			expectedErr:     "ing-b:9095 past heartbeat timeout",
		},
		"expired heartbeat, the whole ring was never read": {
			instances:   map[string]InstanceDesc{"ing-a": instance("ing-a", ACTIVE, expired)},
			expectedErr: "ing-a:9095 past heartbeat timeout",
		},
		"expired heartbeat, the whole ring was read 90s ago": {
			instances:    map[string]InstanceDesc{"ing-a": instance("ing-a", ACTIVE, expired)},
			lastFullRead: now.Add(-90 * time.Second),
			expectedErr:  "ing-a:9095 past heartbeat timeout",
		},
		"no row for the instance": {
			instances:   map[string]InstanceDesc{"ing-b": instance("ing-b", ACTIVE, live)},
			expectedErr: "instance ing-a not found in the ring",
		},
		"row in the JOINING state": {
			instances:   map[string]InstanceDesc{"ing-a": instance("ing-a", JOINING, live)},
			expectedErr: "instance ing-a:9095 in state JOINING",
		},
		"the read fails": {
			instances:   map[string]InstanceDesc{"ing-a": instance("ing-a", ACTIVE, live)},
			readErr:     errors.New("query failed"),
			expectedErr: "error talking to the KV store: query failed",
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			ctx := context.Background()

			ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
			t.Cleanup(func() { assert.NoError(t, closer.Close()) })
			require.NoError(t, ringStore.CAS(ctx, ringKey, func(any) (any, bool, error) {
				return &Desc{Ingesters: testData.instances}, true, nil
			}))
			store := &oneRowStore{Client: ringStore, lastFullRead: testData.lastFullRead, readErr: testData.readErr}

			var ringConfig Config
			flagext.DefaultValues(&ringConfig)
			ringConfig.KVStore.Mock = store
			ringConfig.HeartbeatTimeout = time.Minute

			// The lifecycler holds tokens and is not started, so that only CheckReady reads the store.
			cfg := testLifecyclerConfig(ringConfig, "ing-a")
			cfg.ReadinessCheckRingHealth = testData.checkRingHealth
			cfg.MinReadyDuration = 0
			l, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ring", ringKey, true, true, log.NewNopLogger(), nil)
			require.NoError(t, err)
			l.setTokens(Tokens{1})

			err = l.CheckReady(ctx)

			if testData.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, testData.expectedErr)
			}
			if testData.checkRingHealth {
				require.Equal(t, 1, store.fullReads)
				require.Equal(t, 0, store.oneRowReads)
			} else {
				require.Equal(t, 0, store.fullReads)
				require.Equal(t, 1, store.oneRowReads)
			}
		})
	}
}

type noopFlushTransferer struct {
}

func (f *noopFlushTransferer) Flush()                                {}
func (f *noopFlushTransferer) TransferOut(ctx context.Context) error { return nil }

func TestRestartIngester_DisabledHeartbeat_unregister_on_shutdown_false(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))

	// poll function waits for a condition and returning actual state of the ingesters after the condition succeed.
	poll := func(condition func(*Desc) bool) map[string]InstanceDesc {
		var ingesters map[string]InstanceDesc
		test.Poll(t, 5*time.Second, true, func() any {
			d, err := r.KVClient.Get(context.Background(), ringKey)
			require.NoError(t, err)

			desc, ok := d.(*Desc)

			if ok {
				ingesters = desc.Ingesters
			}
			return ok && condition(desc)
		})

		return ingesters
	}

	// Starts Ingester and wait it to became active
	startIngesterAndWaitActive := func(ingId string, addr string) *Lifecycler {
		lifecyclerConfig := testLifecyclerConfigWithAddr(ringConfig, ingId, addr)
		// Disabling heartBeat and unregister_on_shutdown
		lifecyclerConfig.UnregisterOnShutdown = false
		lifecyclerConfig.HeartbeatPeriod = 0
		lifecycler, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "lifecycler", ringKey, true, true, log.NewNopLogger(), nil)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), lifecycler))
		poll(func(desc *Desc) bool {
			return desc.Ingesters[ingId].State == ACTIVE
		})
		return lifecycler
	}

	// We are going to create 2 fake ingester with disabled heart beat and `unregister_on_shutdown=false` then
	// test if the ingester 2 became active after:
	// * Clean Shutdown (LEAVING after shutdown)
	// * Crashes while in the PENDING or JOINING state
	l1 := startIngesterAndWaitActive("ing1", "0.0.0.0")
	defer services.StopAndAwaitTerminated(context.Background(), l1) //nolint:errcheck

	l2 := startIngesterAndWaitActive("ing2", "0.0.0.0")

	ingesters := poll(func(desc *Desc) bool {
		return len(desc.Ingesters) == 2 && desc.Ingesters["ing1"].State == ACTIVE && desc.Ingesters["ing2"].State == ACTIVE
	})

	// Both Ingester should be active and running
	assert.Equal(t, ACTIVE, ingesters["ing1"].State)
	assert.Equal(t, ACTIVE, ingesters["ing2"].State)

	// Stop One ingester gracefully should leave it on LEAVING STATE on the ring
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l2))

	ingesters = poll(func(desc *Desc) bool {
		return len(desc.Ingesters) == 2 && desc.Ingesters["ing2"].State == LEAVING
	})
	assert.Equal(t, LEAVING, ingesters["ing2"].State)

	// Start Ingester2 again - Should flip back to ACTIVE in the ring
	l2 = startIngesterAndWaitActive("ing2", "0.0.0.0")
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l2))

	// Simulate ingester2 crash on startup and left the ring with JOINING state
	err = r.KVClient.CAS(context.Background(), ringKey, func(in any) (out any, retry bool, err error) {
		desc, ok := in.(*Desc)
		require.Equal(t, true, ok)
		ingester2Desc := desc.Ingesters["ing2"]
		ingester2Desc.State = JOINING
		desc.Ingesters["ing2"] = ingester2Desc
		return desc, true, nil
	})
	require.NoError(t, err)

	l2 = startIngesterAndWaitActive("ing2", "0.0.0.0")
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l2))

	// Simulate ingester2 crash on startup and left the ring with PENDING state
	err = r.KVClient.CAS(context.Background(), ringKey, func(in any) (out any, retry bool, err error) {
		desc, ok := in.(*Desc)
		require.Equal(t, true, ok)
		ingester2Desc := desc.Ingesters["ing2"]
		ingester2Desc.State = PENDING
		desc.Ingesters["ing2"] = ingester2Desc
		return desc, true, nil
	})
	require.NoError(t, err)

	l2 = startIngesterAndWaitActive("ing2", "0.0.0.0")
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l2))

	// Simulate ingester2 crashing and left the ring with ACTIVE state, but when it comes up
	// it has a different ip address
	startIngesterAndWaitActive("ing2", "0.0.0.0")
	ingesters = poll(func(desc *Desc) bool {
		return desc.Ingesters["ing2"].State == ACTIVE && desc.Ingesters["ing2"].Addr == "0.0.0.0:1"
	})
	assert.Equal(t, ACTIVE, ingesters["ing2"].State)
	assert.Equal(t, "0.0.0.0:1", ingesters["ing2"].Addr)

	l2 = startIngesterAndWaitActive("ing2", "1.1.1.1")

	// The ring should have the new ip address
	ingesters = poll(func(desc *Desc) bool {
		return desc.Ingesters["ing2"].State == ACTIVE && desc.Ingesters["ing2"].Addr == "1.1.1.1:1"
	})
	assert.Equal(t, ACTIVE, ingesters["ing2"].State)
	assert.Equal(t, "1.1.1.1:1", ingesters["ing2"].Addr)
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l2))
}

func TestRestartIngester_READONLY(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))

	// poll function waits for a condition and returning actual state of the ingesters after the condition succeed.
	poll := func(condition func(*Desc) bool) map[string]InstanceDesc {
		var ingesters map[string]InstanceDesc
		test.Poll(t, 5*time.Second, true, func() any {
			d, err := r.KVClient.Get(context.Background(), ringKey)
			require.NoError(t, err)

			desc, ok := d.(*Desc)

			if ok {
				ingesters = desc.Ingesters
			}
			return ok && condition(desc)
		})

		return ingesters
	}

	startIngesterAndWaitState := func(ingId string, addr string, expectedState InstanceState) *Lifecycler {
		lifecyclerConfig := testLifecyclerConfigWithAddr(ringConfig, ingId, addr)
		lifecyclerConfig.UnregisterOnShutdown = false
		lifecycler, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "lifecycler", ringKey, true, true, log.NewNopLogger(), nil)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), lifecycler))
		poll(func(desc *Desc) bool {
			// A missing entry looks ACTIVE (the zero value), and a retained READONLY
			// entry can predate the restarted lifecycler loading its state.
			ingester, ok := desc.Ingesters[ingId]
			return ok && ingester.State == expectedState && lifecycler.GetState() == expectedState
		})
		return lifecycler
	}

	l1 := startIngesterAndWaitState("ing1", "0.0.0.0", ACTIVE)
	l2 := startIngesterAndWaitState("ing2", "0.0.0.0", ACTIVE)

	err = l2.ChangeState(context.Background(), READONLY)
	require.NoError(t, err)
	poll(func(desc *Desc) bool {
		return desc.Ingesters["ing2"].State == READONLY
	})

	ingesters := poll(func(desc *Desc) bool {
		return len(desc.Ingesters) == 2 && desc.Ingesters["ing1"].State == ACTIVE && desc.Ingesters["ing2"].State == READONLY
	})

	// Both Ingester should be active and running
	assert.Equal(t, ACTIVE, ingesters["ing1"].State)
	assert.Equal(t, READONLY, ingesters["ing2"].State)

	// Stop ingester 1 gracefully should leave it on LEAVING STATE on the ring
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l1))
	// Stop ingester 2 gracefully should keep on READONLY
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l2))

	ingesters = poll(func(desc *Desc) bool {
		return len(desc.Ingesters) == 2 && desc.Ingesters["ing1"].State == LEAVING
	})

	assert.Equal(t, LEAVING, ingesters["ing1"].State)
	assert.Equal(t, READONLY, ingesters["ing2"].State)

	// Start Ingester1 again - Should flip back to ACTIVE in the ring
	defer services.StopAndAwaitTerminated(context.Background(), startIngesterAndWaitState("ing1", "0.0.0.0", ACTIVE)) //nolint:errcheck

	// Start Ingester2 again - Should keep on READONLY
	defer services.StopAndAwaitTerminated(context.Background(), startIngesterAndWaitState("ing2", "0.0.0.0", READONLY)) //nolint:errcheck

	ingesters = poll(func(desc *Desc) bool {
		return len(desc.Ingesters) == 2 && desc.Ingesters["ing1"].State == ACTIVE
	})

	assert.Equal(t, ACTIVE, ingesters["ing1"].State)
	assert.Equal(t, READONLY, ingesters["ing2"].State)
}

func TestLifecycler_NoHeartbeatAfterStop(t *testing.T) {
	ctx := context.Background()
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	cfg := testLifecyclerConfig(ringConfig, "ing1")
	// The first heartbeat fires between 250ms and 500ms, so after the lifecycler has stopped.
	cfg.HeartbeatPeriod = 500 * time.Millisecond

	l, err := NewLifecycler(cfg, &noopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, l))
	require.NoError(t, services.StopAndAwaitTerminated(ctx, l))

	require.Never(t, func() bool {
		d, err := ringStore.Get(ctx, ringKey)
		return err != nil || len(GetOrCreateRingDesc(d).Ingesters) > 0
	}, 2*cfg.HeartbeatPeriod, 20*time.Millisecond, "the stopped instance must not be added back to the ring")
}

func TestTokenFileOnDisk(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	tokenDir := t.TempDir()

	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig.NumTokens = 512
	lifecyclerConfig.TokensFilePath = tokenDir + "/tokens"

	// Start first ingester.
	l1, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check this ingester joined, is active, and has 512 token.
	var expTokens []uint32
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		if ok {
			expTokens = desc.Ingesters["ing1"].Tokens
		}
		return ok &&
			len(desc.Ingesters) == 1 &&
			desc.Ingesters["ing1"].State == ACTIVE &&
			len(desc.Ingesters["ing1"].Tokens) == 512
	})

	// Change state from ACTIVE to READONLY
	err = l1.ChangeState(context.Background(), READONLY)
	require.NoError(t, err)
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			desc.Ingesters["ing1"].State == READONLY
	})

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l1))

	// Start new ingester at same token directory.
	lifecyclerConfig.ID = "ing2"
	l2, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l2))
	defer services.StopAndAwaitTerminated(context.Background(), l2) //nolint:errcheck

	// Check this ingester joined, is active, and has 512 token.
	var actTokens []uint32
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)
		desc, ok := d.(*Desc)
		if ok {
			actTokens = desc.Ingesters["ing2"].Tokens
		}
		return ok &&
			len(desc.Ingesters) == 1 &&
			desc.Ingesters["ing2"].State == READONLY &&
			len(desc.Ingesters["ing2"].Tokens) == 512
	})

	// Check for same tokens.
	slices.Sort(expTokens)
	slices.Sort(actTokens)
	for range 512 {
		require.Equal(t, expTokens, actTokens)
	}
}

func TestTokenFileOnDisk_MinimizeSpreadOrdinalTakesMoreTokens(t *testing.T) {
	ctx := context.Background()
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	cfg := testLifecyclerConfig(ringConfig, "ing-1")
	cfg.NumTokens = 2
	cfg.TokensFilePath = t.TempDir() + "/tokens"
	cfg.TokensGeneratorStrategy = "minimize-spread-ordinal"
	l, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, false, true, log.NewNopLogger(), nil)
	require.NoError(t, err)

	// The instance left the ring. Its tokens file holds the one token that the strategy gave it.
	restored := l.tg.GenerateTokens(NewDesc(), cfg.ID, cfg.Zone, 1, false, false)
	require.NoError(t, (&TokenFile{PreviousState: ACTIVE, Tokens: restored}).StoreToFile(cfg.TokensFilePath))
	alreadyInRing, err := l.initRing(ctx)
	require.NoError(t, err)
	require.False(t, alreadyInRing)

	// The first update of the ring is lost: another instance takes the token that it picked.
	var picked []uint32
	l.KVStore = &MockClient{CASFunc: func(ctx context.Context, key string, f func(in any) (out any, retry bool, err error)) error {
		out, _, err := f(nil)
		require.NoError(t, err)
		picked = slices.DeleteFunc(slices.Clone(out.(*Desc).Ingesters[cfg.ID].Tokens), func(token uint32) bool {
			return token == restored[0]
		})
		require.Len(t, picked, 1)
		require.NoError(t, ringStore.CAS(ctx, key, func(any) (any, bool, error) {
			desc := NewDesc()
			desc.AddIngester("ing-2", "", cfg.Zone, picked, ACTIVE, time.Now())
			return desc, true, nil
		}))
		return ringStore.CAS(ctx, key, f)
	}}
	require.NoError(t, l.autoJoin(ctx, ACTIVE, alreadyInRing))

	// The instance keeps the restored token and takes one that no other instance holds.
	d, err := ringStore.Get(ctx, ringKey)
	require.NoError(t, err)
	desc := d.(*Desc)
	require.Len(t, desc.Ingesters[cfg.ID].Tokens, 2)
	require.Contains(t, desc.Ingesters[cfg.ID].Tokens, restored[0])
	require.Equal(t, picked, desc.Ingesters["ing-2"].Tokens)
	requireUniqueTokens(t, desc)

	// An update that the store applied without confirming it runs again. The tokens stay.
	l.KVStore = ringStore
	require.NoError(t, l.autoJoin(ctx, ACTIVE, alreadyInRing))
	require.Equal(t, Tokens(desc.Ingesters[cfg.ID].Tokens), l.getTokens())
}

func TestRegisteredAtOnBackToActive(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	tokenDir := t.TempDir()

	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig.NumTokens = 512
	lifecyclerConfig.TokensFilePath = tokenDir + "/tokens"

	// Start first ingester.
	l1, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check this ingester joined, is active.
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			len(desc.Ingesters) == 1 &&
			desc.Ingesters["ing1"].State == ACTIVE
	})

	//Get original registeredTime
	d, err := r.KVClient.Get(context.Background(), ringKey)
	require.NoError(t, err)
	desc, ok := d.(*Desc)
	require.True(t, ok)
	originalRegisterTime := desc.Ingesters["ing1"].RegisteredTimestamp

	// Change state from ACTIVE to READONLY
	err = l1.ChangeState(context.Background(), READONLY)
	require.NoError(t, err)
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			desc.Ingesters["ing1"].State == READONLY
	})

	//Guarantee 1s diff for RegisteredTimestamp
	time.Sleep(1 * time.Second)

	// Change state from READONLY to ACTIVE
	err = l1.ChangeState(context.Background(), ACTIVE)
	require.NoError(t, err)
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			desc.Ingesters["ing1"].State == ACTIVE
	})

	d, err = r.KVClient.Get(context.Background(), ringKey)
	require.NoError(t, err)

	desc, ok = d.(*Desc)
	require.True(t, ok)
	ing := desc.Ingesters["ing1"]
	require.True(t, ing.RegisteredTimestamp > originalRegisterTime)

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l1))
}

func TestTokenFileOnDisk_WithoutAutoJoinOnStartup(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	tokenDir := t.TempDir()

	lifecyclerConfig := testLifecyclerConfig(ringConfig, "ing1")
	lifecyclerConfig.NumTokens = 512
	lifecyclerConfig.TokensFilePath = tokenDir + "/tokens"

	// Start first ingester.
	l1, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "ingester", ringKey, false, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// First ingester joins the ring
	l1.Join()

	// Check this ingester joined, is active, and has 512 token.
	var expTokens []uint32
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		if ok {
			expTokens = desc.Ingesters["ing1"].Tokens
		}
		return ok &&
			len(desc.Ingesters) == 1 &&
			desc.Ingesters["ing1"].State == ACTIVE &&
			len(desc.Ingesters["ing1"].Tokens) == 512
	})

	// Change state from ACTIVE to READONLY
	err = l1.ChangeState(context.Background(), READONLY)
	require.NoError(t, err)
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			desc.Ingesters["ing1"].State == READONLY
	})

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l1))

	// Start new ingester at same token directory.
	lifecyclerConfig.ID = "ing2"
	l2, err := NewLifecycler(lifecyclerConfig, &noopFlushTransferer{}, "ingester", ringKey, false, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l2))
	defer services.StopAndAwaitTerminated(context.Background(), l2) //nolint:errcheck

	// Check this ingester should not in the ring before calling Join
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)
		desc, ok := d.(*Desc)
		if ok {
			_, ingesterInRing := desc.Ingesters["ing2"]
			return !ingesterInRing
		}
		return ok
	})

	// New ingester joins the ring
	l2.Join()

	// Check this ingester joined, is in readonly state, and has 512 token.
	var actTokens []uint32
	test.Poll(t, 5*time.Second, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)
		desc, ok := d.(*Desc)
		if ok {
			actTokens = desc.Ingesters["ing2"].Tokens
		}
		return ok &&
			desc.Ingesters["ing2"].State == READONLY &&
			len(desc.Ingesters["ing2"].Tokens) == 512
	})

	// Check for same tokens.
	slices.Sort(expTokens)
	slices.Sort(actTokens)
	for range 512 {
		require.Equal(t, expTokens, actTokens)
	}
}

// JoinInLeavingState ensures that if the lifecycler starts up and the ring already has it in a LEAVING state that it still is able to auto join
func TestJoinInLeavingState(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	cfg := testLifecyclerConfig(ringConfig, "ing1")
	cfg.NumTokens = 2
	cfg.MinReadyDuration = 1 * time.Nanosecond

	// Set state as LEAVING
	err = r.KVClient.CAS(context.Background(), ringKey, func(in any) (any, bool, error) {
		r := &Desc{
			Ingesters: map[string]InstanceDesc{
				"ing1": {
					State:  LEAVING,
					Tokens: []uint32{1, 4},
				},
				"ing2": {
					Tokens: []uint32{2, 3},
				},
			},
		}

		return r, true, nil
	})
	require.NoError(t, err)

	l1, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check that the lifecycler was able to join after coming up in LEAVING
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			len(desc.Ingesters) == 2 &&
			desc.Ingesters["ing1"].State == ACTIVE &&
			len(desc.Ingesters["ing1"].Tokens) == cfg.NumTokens &&
			len(desc.Ingesters["ing2"].Tokens) == 2
	})
}

func TestJoinInLeavingStateAndLessTokens(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	cfg := testLifecyclerConfig(ringConfig, "ing1")
	cfg.NumTokens = 3
	cfg.MinReadyDuration = 1 * time.Nanosecond

	// Set state as LEAVING and 1 less token because of conflict resolution
	err = r.KVClient.CAS(context.Background(), ringKey, func(in any) (any, bool, error) {
		r := &Desc{
			Ingesters: map[string]InstanceDesc{
				"ing1": {
					State:  LEAVING,
					Tokens: []uint32{1, 4},
				},
				"ing2": {
					Tokens: []uint32{2, 3, 5},
				},
			},
		}

		return r, true, nil
	})
	require.NoError(t, err)

	l1, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check that the lifecycler was able to join after coming up in LEAVING
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			len(desc.Ingesters) == 2 &&
			desc.Ingesters["ing1"].State == ACTIVE &&
			len(desc.Ingesters["ing1"].Tokens) == 2 &&
			len(desc.Ingesters["ing2"].Tokens) == cfg.NumTokens
	})
}

// JoinInJoiningState ensures that if the lifecycler starts up and the ring already has it in a JOINING state that it still is able to auto join
func TestJoinInJoiningState(t *testing.T) {
	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	cfg := testLifecyclerConfig(ringConfig, "ing1")
	cfg.NumTokens = 2
	cfg.MinReadyDuration = 1 * time.Nanosecond
	instance1RegisteredAt := time.Now().Add(-1 * time.Hour)
	instance2RegisteredAt := time.Now().Add(-2 * time.Hour)

	// Set state as JOINING
	err = r.KVClient.CAS(context.Background(), ringKey, func(in any) (any, bool, error) {
		r := &Desc{
			Ingesters: map[string]InstanceDesc{
				"ing1": {
					State:               JOINING,
					Tokens:              []uint32{1, 4},
					RegisteredTimestamp: instance1RegisteredAt.Unix(),
				},
				"ing2": {
					Tokens:              []uint32{2, 3},
					RegisteredTimestamp: instance2RegisteredAt.Unix(),
				},
			},
		}

		return r, true, nil
	})
	require.NoError(t, err)

	l1, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check that the lifecycler was able to join after coming up in JOINING
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)

		desc, ok := d.(*Desc)
		return ok &&
			len(desc.Ingesters) == 2 &&
			desc.Ingesters["ing1"].State == ACTIVE &&
			len(desc.Ingesters["ing1"].Tokens) == cfg.NumTokens &&
			len(desc.Ingesters["ing2"].Tokens) == 2 &&
			desc.Ingesters["ing1"].RegisteredTimestamp == instance1RegisteredAt.Unix() &&
			desc.Ingesters["ing2"].RegisteredTimestamp == instance2RegisteredAt.Unix()
	})
}

func TestRestoreOfZoneWhenOverwritten(t *testing.T) {
	// This test is simulating a case during upgrade of pre 1.0 cortex where
	// older ingesters do not have the zone field in their ring structs
	// so it gets removed. The current version of the lifecylcer should
	// write it back on update during its next heartbeat.

	ringStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = ringStore

	r, err := New(ringConfig, "ingester", ringKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	defer services.StopAndAwaitTerminated(context.Background(), r) //nolint:errcheck

	cfg := testLifecyclerConfig(ringConfig, "ing1")

	// Set ing1 to not have a zone
	err = r.KVClient.CAS(context.Background(), ringKey, func(in any) (any, bool, error) {
		r := &Desc{
			Ingesters: map[string]InstanceDesc{
				"ing1": {
					State:  ACTIVE,
					Addr:   "0.0.0.0",
					Tokens: []uint32{1, 4},
				},
				"ing2": {
					Tokens: []uint32{2, 3},
				},
			},
		}

		return r, true, nil
	})
	require.NoError(t, err)

	l1, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l1))

	// Check that the lifecycler was able to reset the zone value to the expected setting
	test.Poll(t, 1000*time.Millisecond, true, func() any {
		d, err := r.KVClient.Get(context.Background(), ringKey)
		require.NoError(t, err)
		desc, ok := d.(*Desc)
		return ok &&
			len(desc.Ingesters) == 2 &&
			desc.Ingesters["ing1"].Zone == l1.Zone &&
			desc.Ingesters["ing2"].Zone == ""

	})
}

func waitRingInstance(t *testing.T, timeout time.Duration, l *Lifecycler, check func(instance InstanceDesc) error) {
	test.Poll(t, timeout, nil, func() any {
		desc, err := l.KVStore.Get(context.Background(), l.RingKey)
		if err != nil {
			return err
		}

		ringDesc, ok := desc.(*Desc)
		if !ok || ringDesc == nil {
			return errors.New("empty ring")
		}

		instance, ok := ringDesc.Ingesters[l.ID]
		if !ok {
			return errors.New("no instance in the ring")
		}

		return check(instance)
	})
}

func TestNewLifecycler_MinimizeSpreadOrdinalStrategyNeedsOrdinal(t *testing.T) {
	// No KV store is set: the instance ID is checked before the KV client is created.
	cfg := testLifecyclerConfig(Config{}, "ingester")
	cfg.TokensGeneratorStrategy = "minimize-spread-ordinal"

	// A component that does not create this lifecycler validates the config too.
	require.NoError(t, cfg.Validate())

	_, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
	require.Equal(t, errOrdinalStrategyNeedsOrdinal, err)
}

func TestNewLifecycler_TokensGenerator(t *testing.T) {
	for strategy, expected := range map[string]TokenGenerator{
		"random":                  NewRandomTokenGenerator(),
		"Minimize-Spread":         NewMinimizeSpreadTokenGenerator(),
		"Minimize-Spread-Ordinal": NewMinimizeSpreadOrdinalTokenGenerator(),
	} {
		cfg := testLifecyclerConfig(Config{}, "ing-1")
		cfg.RingConfig.KVStore.Store = "inmemory"
		cfg.TokensGeneratorStrategy = strategy
		l, err := NewLifecycler(cfg, &nopFlushTransferer{}, "ingester", ringKey, true, true, log.NewNopLogger(), nil)
		require.NoError(t, err)
		require.Equal(t, expected, l.tg, strategy)
	}
}

package ring

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/ring/kv/dynamodb"
	"github.com/cortexproject/cortex/pkg/util/concurrency"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

const (
	// partitionLifecyclerRF is how many zones a partition needs to take writes.
	partitionLifecyclerRF = 3

	// partitionLifecyclerWait bounds every wait for the ring to settle.
	partitionLifecyclerWait = 5 * time.Second

	// partitionTokenFileSaved is what the lifecycler logs when it writes the file.
	partitionTokenFileSaved = "saved the token file to disk"
)

// partitionLifecyclerZones are the zones the tests replicate a partition over.
var partitionLifecyclerZones = []string{"zone-a", "zone-b", "zone-c"}

// partitionLifecyclerStore returns an in-memory consul client holding the
// partition ring, with a raised CAS retry allowance to survive colliding claims.
func partitionLifecyclerStore(t *testing.T) kv.Client {
	t.Helper()

	store, closer := consul.NewInMemoryClientWithConfig(
		GetPartitionRingCodec(),
		consul.Config{MaxCasRetries: 100, CasRetryDelay: 2 * time.Millisecond},
		log.NewNopLogger(),
		nil,
	)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })
	return store
}

// partitionLifecyclerDynamoDBStore returns an in-memory DynamoDB client.
func partitionLifecyclerDynamoDBStore(t *testing.T) kv.Client {
	t.Helper()

	store, closer := dynamodb.NewInMemoryClient(GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })
	return store
}

// partitionLifecyclerBackends are the KV backends the tests run over. They
// serialise a claim differently: consul per ring key, DynamoDB per partition row.
var partitionLifecyclerBackends = []struct {
	name  string
	store func(*testing.T) kv.Client
}{
	{name: "consul", store: partitionLifecyclerStore},
	{name: "dynamodb", store: partitionLifecyclerDynamoDBStore},
}

// partitionLifecyclerGuardedStore returns a store that fails the test if one
// compare-and-swap writes more than one partition, or writes nothing at all.
func partitionLifecyclerGuardedStore(t *testing.T) *partitionCASGuard {
	t.Helper()

	return partitionLifecyclerGuard(t, partitionLifecyclerStore(t))
}

// partitionLifecyclerGuard puts the same guard in front of any store.
func partitionLifecyclerGuard(t *testing.T, store kv.Client) *partitionCASGuard {
	t.Helper()

	guard := &partitionCASGuard{Client: store, t: t}
	// A heartbeat can still be in flight when the test body returns.
	t.Cleanup(guard.report)
	return guard
}

// partitionCASGuard counts the partitions each compare-and-swap writes.
type partitionCASGuard struct {
	kv.Client
	t *testing.T

	mtx        sync.Mutex
	written    int
	violations []string
}

func (g *partitionCASGuard) CAS(ctx context.Context, key string, f func(in any) (any, bool, error)) error {
	return g.Client.CAS(ctx, key, func(in any) (any, bool, error) {
		// The callback mutates the ring it is handed, so copy it first.
		before := partitionRingDescFrom(in).Clone().(*PartitionRingDesc)

		out, retry, err := f(in)
		desc, ok := out.(*PartitionRingDesc)
		if !ok || desc == nil {
			return out, retry, err
		}

		changed := changedPartitions(before, desc)

		g.mtx.Lock()
		g.written++
		switch {
		case len(changed) == 0:
			g.violations = append(g.violations, "one compare-and-swap wrote the ring without changing it")
		case len(changed) > 1:
			g.violations = append(g.violations, fmt.Sprintf("one compare-and-swap wrote %d partitions: %s",
				len(changed), strings.Join(changed, ", ")))
		}
		g.mtx.Unlock()

		return out, retry, err
	})
}

// writes returns how many compare-and-swaps have written the ring.
func (g *partitionCASGuard) writes() int {
	g.mtx.Lock()
	defer g.mtx.Unlock()

	return g.written
}

func (g *partitionCASGuard) report() {
	g.mtx.Lock()
	defer g.mtx.Unlock()

	for _, violation := range g.violations {
		g.t.Error(violation)
	}
}

// changedPartitions returns the IDs of the partitions that differ between two rings.
func changedPartitions(before, after *PartitionRingDesc) []string {
	var changed []string
	for id, p := range after.Partitions {
		if was, found := before.Partitions[id]; !found || !was.Equal(p) {
			changed = append(changed, id)
		}
	}
	for id := range before.Partitions {
		if _, found := after.Partitions[id]; !found {
			changed = append(changed, id)
		}
	}

	slices.Sort(changed)
	return changed
}

// partitionRingWriter returns the client underneath a CAS guard, for seeding.
func partitionRingWriter(store kv.Client) kv.Client {
	if guard, ok := store.(*partitionCASGuard); ok {
		return guard.Client
	}
	return store
}

// partitionLifecyclerTestConfig returns a config registering id in zone.
func partitionLifecyclerTestConfig(store kv.Client, id, zone string) LifecyclerConfig {
	var ringConfig Config
	flagext.DefaultValues(&ringConfig)
	ringConfig.KVStore.Mock = store
	ringConfig.ZoneAwarenessEnabled = true
	ringConfig.ReplicationFactor = partitionLifecyclerRF
	ringConfig.HeartbeatTimeout = time.Minute

	cfg := testLifecyclerConfig(ringConfig, id)
	cfg.Addr = id + ".example"
	cfg.Zone = zone
	cfg.JoinAfter = 0
	cfg.MinReadyDuration = 0
	cfg.FinalSleep = 0
	cfg.HeartbeatPeriod = 50 * time.Millisecond
	return cfg
}

// partitionLifecyclerJoin is how a test's lifecyclers leave PENDING.
type partitionLifecyclerJoin int

const (
	// joinOnStartup promotes the member on the JoinAfter timer.
	joinOnStartup partitionLifecyclerJoin = iota

	// joinOnRequest waits for Join(), as the ingester does after its log replay.
	joinOnRequest

	// joinAlreadyPromoted is joinOnRequest for a member already able to serve.
	joinAlreadyPromoted
)

func newTestPartitionLifecycler(t *testing.T, cfg LifecyclerConfig, join partitionLifecyclerJoin) *PartitionLifecycler {
	t.Helper()

	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, join == joinOnStartup, false, log.NewNopLogger(), nil)
	require.NoError(t, err)
	return l
}

// startTestPartitionLifecycler starts a lifecycler and waits until its member is
// in the given state.
func startTestPartitionLifecycler(t *testing.T, cfg LifecyclerConfig, join partitionLifecyclerJoin, state InstanceState) *PartitionLifecycler {
	t.Helper()

	l := newTestPartitionLifecycler(t, cfg, join)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

	if join == joinOnRequest {
		// Nothing promotes the member until the instance says it can serve.
		awaitPartitionMemberState(t, cfg.RingConfig.KVStore.Mock, l.ID, PENDING)
		l.Join()
	}
	awaitPartitionMemberState(t, cfg.RingConfig.KVStore.Mock, l.ID, state)
	return l
}

// startTestPartitionLifecyclerSet starts one lifecycler per zone for each of
// groups and waits until every member is ACTIVE, ordered by group then zone.
func startTestPartitionLifecyclerSet(t *testing.T, store kv.Client, groups int, join partitionLifecyclerJoin, concurrent bool, tokenDir string) []*PartitionLifecycler {
	t.Helper()

	ls := make([]*PartitionLifecycler, 0, groups*len(partitionLifecyclerZones))
	for group := range groups {
		for _, zone := range partitionLifecyclerZones {
			cfg := partitionLifecyclerTestConfig(store, fmt.Sprintf("ingester-%d-%s", group, zone), zone)
			if tokenDir != "" {
				cfg.TokensFilePath = filepath.Join(tokenDir, cfg.ID+".json")
			}
			ls = append(ls, newTestPartitionLifecycler(t, cfg, join))
		}
	}

	// A failed assertion inside a goroutine may only stop that goroutine.
	errs := make([]error, len(ls))
	if concurrent {
		var wg sync.WaitGroup
		for idx, l := range ls {
			wg.Go(func() {
				errs[idx] = services.StartAndAwaitRunning(context.Background(), l)
			})
		}
		wg.Wait()
	} else {
		for idx, l := range ls {
			errs[idx] = services.StartAndAwaitRunning(context.Background(), l)
		}
	}

	t.Cleanup(func() {
		for _, l := range ls {
			_ = services.StopAndAwaitTerminated(context.Background(), l)
		}
	})

	for idx, err := range errs {
		require.NoErrorf(t, err, "starting %s", ls[idx].ID)
	}
	if join == joinOnRequest {
		for _, l := range ls {
			awaitPartitionMemberState(t, store, l.ID, PENDING)
		}
		for _, l := range ls {
			l.Join()
		}
	}
	for _, l := range ls {
		awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	}
	return ls
}

// readPartitionRing returns the committed ring.
func readPartitionRing(t *testing.T, store kv.Client) *PartitionRingDesc {
	t.Helper()

	value, err := store.Get(context.Background(), partitionRingKey)
	require.NoError(t, err)
	if value == nil {
		return NewPartitionRingDesc()
	}
	return value.(*PartitionRingDesc)
}

// partitionMemberState returns the state of the instance's member, or "missing".
func partitionMemberState(desc *PartitionRingDesc, instanceID string) string {
	for _, p := range desc.Partitions {
		if inst, ok := p.Instances[instanceID]; ok {
			return inst.State.String()
		}
	}
	return "missing"
}

func awaitPartitionMemberState(t *testing.T, store kv.Client, instanceID string, state InstanceState) {
	t.Helper()

	test.Poll(t, partitionLifecyclerWait, state.String(), func() any {
		return partitionMemberState(readPartitionRing(t, store), instanceID)
	})
}

func awaitPartitionState(t *testing.T, store kv.Client, partitionID string, state PartitionState) {
	t.Helper()

	test.Poll(t, partitionLifecyclerWait, state.String(), func() any {
		return readPartitionRing(t, store).Partitions[partitionID].State.String()
	})
}

// mutatePartitionRing applies fn to the committed ring.
func mutatePartitionRing(t *testing.T, store kv.Client, fn func(*PartitionRingDesc)) {
	t.Helper()

	require.NoError(t, partitionRingWriter(store).CAS(context.Background(), partitionRingKey, func(in any) (any, bool, error) {
		desc := partitionRingDescFrom(in)
		fn(desc)
		return desc, true, nil
	}))
}

// partitionOfMember returns the partition the committed ring resolves the instance to.
func partitionOfMember(t *testing.T, store kv.Client, instanceID string) string {
	t.Helper()

	id, err := readPartitionRing(t, store).PartitionForMember(instanceID)
	require.NoError(t, err)
	return id
}

// stampAddressInThePartitionRing writes an address into the instance's member record.
func stampAddressInThePartitionRing(t *testing.T, store kv.Client, partitionID, instanceID, addr string) {
	t.Helper()

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := desc.Partitions[partitionID]
		inst := p.Instances[instanceID]
		inst.Addr = addr
		p.Instances[instanceID] = inst
		desc.Partitions[partitionID] = p
	})
}

// awaitHeartbeats returns once the lifecycler has run at least count more heartbeats.
func awaitHeartbeats(t *testing.T, l *PartitionLifecycler, count int) {
	t.Helper()

	after := promtestutil.ToFloat64(l.metrics.heartbeats) + float64(count)
	test.Poll(t, partitionLifecyclerWait, true, func() any {
		return promtestutil.ToFloat64(l.metrics.heartbeats) >= after
	})
}

// emptyTheRingDuringShutdown stops the lifecycler, empties the ring once it is
// stopping, and returns once its shutdown heartbeats have reacted.
func emptyTheRingDuringShutdown(t *testing.T, store kv.Client, l *PartitionLifecycler) {
	t.Helper()

	stopped := make(chan error, 1)
	go func() { stopped <- services.StopAndAwaitTerminated(context.Background(), l) }()

	test.Poll(t, partitionLifecyclerWait, true, func() any { return l.State() == services.Stopping })
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions = map[string]PartitionDesc{}
	})
	awaitHeartbeats(t, l, 3)

	require.NoError(t, <-stopped)
}

// awaitPartitionWriteAvoids returns once a write for the key avoids addrs.
func awaitPartitionWriteAvoids(t *testing.T, ring *PartitionRing, key uint32, addrs map[string]struct{}) {
	t.Helper()

	test.Poll(t, partitionLifecyclerWait, true, func() any {
		set, err := ring.Get(key, Write, nil, nil, nil)
		if err != nil || len(set.Instances) != len(partitionLifecyclerZones) {
			return false
		}
		for _, inst := range set.Instances {
			if _, avoided := addrs[inst.Addr]; avoided {
				return false
			}
		}
		return true
	})
}

// awaitPartitionWriteReaches returns once a write for the key is served by addrs again.
func awaitPartitionWriteReaches(t *testing.T, ring *PartitionRing, key uint32, addrs map[string]struct{}) {
	t.Helper()

	test.Poll(t, partitionLifecyclerWait, true, func() any {
		set, err := ring.Get(key, Write, nil, nil, nil)
		if err != nil || len(set.Instances) != len(partitionLifecyclerZones) {
			return false
		}
		for _, inst := range set.Instances {
			if _, wanted := addrs[inst.Addr]; !wanted {
				return false
			}
		}
		return true
	})
}

// seededMember returns a member record for an instance with no lifecycler.
func seededMember(instanceID, zone string, state InstanceState) InstanceDesc {
	now := time.Now().Unix()
	return InstanceDesc{Addr: instanceID + ".example", Zone: zone, State: state, Timestamp: now, RegisteredTimestamp: now}
}

// seededPartition returns a partition holding the tokens its index owns.
func seededPartition(t *testing.T, index int, state PartitionState, members map[string]InstanceDesc) PartitionDesc {
	t.Helper()

	tokens, err := GeneratePartitionTokens(index)
	require.NoError(t, err)
	if members == nil {
		members = map[string]InstanceDesc{}
	}

	now := time.Now().Unix()
	return PartitionDesc{State: state, Tokens: tokens, Instances: members, RegisteredTimestamp: now, StateTimestamp: now}
}

// startTestPartitionRing returns a started read-only client of the same ring.
func startTestPartitionRing(t *testing.T, store kv.Client) *PartitionRing {
	t.Helper()

	cfg := Config{ReplicationFactor: partitionLifecyclerRF, ZoneAwarenessEnabled: true, HeartbeatTimeout: time.Minute}
	r, err := NewPartitionRingWithStoreClientAndStrategy(cfg, partitionRingName, partitionRingKey, store, NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), r) })
	return r
}

// assertPartitionZonesUnique fails if a partition holds two live members in one
// zone, or if an instance is a live member of two partitions.
func assertPartitionZonesUnique(t *testing.T, desc *PartitionRingDesc) map[string]string {
	t.Helper()

	partitionByInstance := map[string]string{}
	for id, p := range desc.Partitions {
		instanceByZone := map[string]string{}
		for instanceID, inst := range p.Instances {
			if inst.State == LEFT {
				continue
			}

			other, duplicate := instanceByZone[inst.Zone]
			require.Falsef(t, duplicate, "partition %s holds both %s and %s in zone %s", id, other, instanceID, inst.Zone)
			instanceByZone[inst.Zone] = instanceID

			elsewhere, twice := partitionByInstance[instanceID]
			require.Falsef(t, twice, "instance %s is a member of both %s and %s", instanceID, elsewhere, id)
			partitionByInstance[instanceID] = id
		}
	}
	return partitionByInstance
}

func TestPartitionLifecycler_StartBuildsOnePartitionPerSetOfZones(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))
			const groups = 3

			ls := startTestPartitionLifecyclerSet(t, store, groups, joinOnRequest, false, "")

			desc := readPartitionRing(t, store)
			require.Len(t, desc.Partitions, groups)
			require.Len(t, assertPartitionZonesUnique(t, desc), len(ls))

			for id, p := range desc.Partitions {
				assert.Equalf(t, PARTITION_ACTIVE, p.State, "partition %s", id)
				assert.Lenf(t, p.Instances, len(partitionLifecyclerZones), "partition %s", id)
				for instanceID, inst := range p.Instances {
					assert.Equalf(t, ACTIVE, inst.State, "instance %s", instanceID)
				}
			}

			// A write lands on an ACTIVE partition, and gets one replica per zone.
			ring := startTestPartitionRing(t, store)
			for range 20 {
				set, err := ring.Get(rand.Uint32(), Write, nil, nil, nil)
				require.NoError(t, err)
				require.Len(t, set.Instances, len(partitionLifecyclerZones))

				zones := map[string]struct{}{}
				for _, inst := range set.Instances {
					zones[inst.Zone] = struct{}{}
				}
				assert.Len(t, zones, len(partitionLifecyclerZones))
			}
		})
	}
}

func TestPartitionLifecycler_ConcurrentStartFillsEachZoneSlotOnce(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))
			const groups = 3

			ls := startTestPartitionLifecyclerSet(t, store, groups, joinOnRequest, true, "")

			// The claims were serialised rather than racing.
			desc := readPartitionRing(t, store)
			assert.Len(t, assertPartitionZonesUnique(t, desc), len(ls))
			assert.Len(t, desc.Partitions, groups)
		})
	}
}

// TestPartitionLifecycler_RefusesAZoneBeyondTheReplicationFactor checks an instance in
// one zone too many refuses to start and writes nothing.
func TestPartitionLifecycler_RefusesAZoneBeyondTheReplicationFactor(t *testing.T) {
	const perZone = 2

	store := partitionLifecyclerGuard(t, partitionLifecyclerStore(t))

	// One zone's instances at a time, as a zone by zone rollout starts them.
	for _, zone := range partitionLifecyclerZones {
		for n := range perZone {
			cfg := partitionLifecyclerTestConfig(store, fmt.Sprintf("ingester-%s-%d", zone, n), zone)
			startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
		}
	}

	const extraZone = "zone-d"
	extra := newTestPartitionLifecycler(t, partitionLifecyclerTestConfig(store, "ingester-zone-d-0", extraZone), joinOnStartup)
	err := services.StartAndAwaitRunning(context.Background(), extra)
	require.Error(t, err)
	assert.Contains(t, err.Error(), extraZone)
	for _, zone := range partitionLifecyclerZones {
		assert.Contains(t, err.Error(), zone)
	}

	desc := readPartitionRing(t, store)
	assert.Equal(t, "missing", partitionMemberState(desc, extra.ID))
	require.Len(t, desc.Partitions, perZone)
	for id := range desc.Partitions {
		awaitPartitionState(t, store, id, PARTITION_ACTIVE)
	}
}

// TestPartitionLifecycler_RefusesAnExtraZoneNamedInItsTokenFile checks the zone limit
// holds for an instance whose token file names a lost partition.
func TestPartitionLifecycler_RefusesAnExtraZoneNamedInItsTokenFile(t *testing.T) {
	const lostIndex = 5

	store := partitionLifecyclerStore(t)
	for _, zone := range partitionLifecyclerZones {
		startTestPartitionLifecycler(t, partitionLifecyclerTestConfig(store, "ingester-"+zone, zone), joinOnStartup, ACTIVE)
	}

	cfg := partitionLifecyclerTestConfig(store, "ingester-zone-d", "zone-d")
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(lostIndex)}.StoreToFile(cfg.TokensFilePath))

	l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
	require.Error(t, services.StartAndAwaitRunning(context.Background(), l))

	_, recreated := readPartitionRing(t, store).Partitions[FormatPartitionID(lostIndex)]
	assert.False(t, recreated)
}

// TestPartitionLifecycler_AStaleMemberStillHoldsItsZone checks a zone whose members
// stopped heartbeating still counts towards the zone limit.
func TestPartitionLifecycler_AStaleMemberStillHoldsItsZone(t *testing.T) {
	store := partitionLifecyclerStore(t)

	members := map[string]InstanceDesc{}
	for _, zone := range partitionLifecyclerZones {
		m := seededMember("ingester-"+zone, zone, ACTIVE)
		m.Timestamp = time.Now().Add(-time.Hour).Unix()
		members["ingester-"+zone] = m
	}
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, members)
	})

	l := newTestPartitionLifecycler(t, partitionLifecyclerTestConfig(store, "ingester-zone-d", "zone-d"), joinOnStartup)
	require.Error(t, services.StartAndAwaitRunning(context.Background(), l))
}

// TestPartitionLifecycler_ADeletedPartitionHoldsNoZone checks a zone whose only live
// member is in a DELETED partition isn't counted.
func TestPartitionLifecycler_ADeletedPartitionHoldsNoZone(t *testing.T) {
	store := partitionLifecyclerStore(t)

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"ingester-a": seededMember("ingester-a", partitionLifecyclerZones[0], ACTIVE),
			"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
		})
		// A merge can leave a live member in a DELETED partition.
		desc.Partitions[FormatPartitionID(1)] = seededPartition(t, 1, PARTITION_DELETED, map[string]InstanceDesc{
			"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
		})
	})

	l := startTestPartitionLifecycler(t, partitionLifecyclerTestConfig(store, "ingester-d", "zone-d"), joinOnStartup, ACTIVE)
	assert.Equal(t, FormatPartitionID(0), l.PartitionID())
}

// TestPartitionLifecycler_AZoneCanReplaceOneWhoseMembersLeft checks a new zone can join
// once every member of the zone it replaces has left the ring.
func TestPartitionLifecycler_AZoneCanReplaceOneWhoseMembersLeft(t *testing.T) {
	store := partitionLifecyclerStore(t)

	var replaced *PartitionLifecycler
	for _, zone := range partitionLifecyclerZones {
		cfg := partitionLifecyclerTestConfig(store, "ingester-"+zone, zone)
		cfg.UnregisterOnShutdown = true
		replaced = startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	}
	partition := replaced.PartitionID()

	// Leaving writes a tombstone, which doesn't hold the zone.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), replaced))

	const newZone = "zone-d"
	l := startTestPartitionLifecycler(t, partitionLifecyclerTestConfig(store, "ingester-"+newZone, newZone), joinOnStartup, ACTIVE)
	assert.Equal(t, partition, l.PartitionID())
	awaitPartitionState(t, store, partition, PARTITION_ACTIVE)
}

func TestPartitionLifecycler_JoinPromotesTheMemberWhenAutoJoinIsOff(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l := newTestPartitionLifecycler(t, cfg, joinOnRequest)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

	// With auto-join off nothing promotes the member until it says it can serve.
	awaitPartitionMemberState(t, store, l.ID, PENDING)
	require.Equal(t, PENDING, l.GetState())

	l.Join()
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
}

func TestPartitionLifecycler_RestartWithoutUnregisterKeepsItsPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false

	l := startTestPartitionLifecycler(t, cfg, joinOnRequest, ACTIVE)
	partition := l.PartitionID()
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	// The member is left behind for the restart to find.
	assert.Equal(t, LEAVING, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].State)

	// The pod comes back at a different address.
	restartCfg := cfg
	restartCfg.Addr = "ingester-a-rescheduled.example"
	restarted := startTestPartitionLifecycler(t, restartCfg, joinOnRequest, ACTIVE)

	assert.Equal(t, partition, restarted.PartitionID())
	assert.Equal(t, restarted.Addr, readPartitionRing(t, store).Partitions[partition].Instances[restarted.ID].Addr)
}

func TestPartitionLifecycler_RingEntryWinsOverTheTokenFile(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	// The ring names the first partition, a stale token file the second.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"ingester-a": seededMember("ingester-a", zone, ACTIVE),
		})
		desc.Partitions[FormatPartitionID(1)] = seededPartition(t, 1, PARTITION_ACTIVE, map[string]InstanceDesc{
			"held-b": seededMember("held-b", partitionLifecyclerZones[1], ACTIVE),
			"held-c": seededMember("held-c", partitionLifecyclerZones[2], ACTIVE),
		})
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(1)}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	cfg.TokensFilePath = path
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	// It has to stay in the partition its log holds, and be in only one.
	assert.Equal(t, FormatPartitionID(0), l.PartitionID())

	desc := readPartitionRing(t, store)
	assert.Len(t, assertPartitionZonesUnique(t, desc), 3)
	_, alsoInSecond := desc.Partitions[FormatPartitionID(1)].Instances[l.ID]
	assert.False(t, alsoInSecond)
}

// A restart stays in the partition its token file names against a stray entry.
func TestPartitionLifecycler_RestartHoldsItsPartitionAgainstAStrayEntry(t *testing.T) {
	const strayAddr = "10.0.0.99:0"

	cases := map[string]struct {
		withTokenFile bool
		wantIndex     int
	}{
		"the token file holds it in the partition it owns": {withTokenFile: true, wantIndex: 0},
		"without a token file the newer entry wins":        {withTokenFile: false, wantIndex: 1},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerStore(t)
			zone := partitionLifecyclerZones[0]
			owned, other := FormatPartitionID(0), FormatPartitionID(1)

			// A live member of the first partition, with a stray entry in the second.
			stray := seededMember("ingester-a", zone, ACTIVE)
			stray.Addr = strayAddr
			stray.Timestamp = time.Now().Add(time.Hour).Unix()
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				ownMembers := map[string]InstanceDesc{"ingester-a": seededMember("ingester-a", zone, ACTIVE)}
				otherMembers := map[string]InstanceDesc{"ingester-a": stray}
				for _, peerZone := range partitionLifecyclerZones[1:] {
					ownMembers["own-"+peerZone] = seededMember("own-"+peerZone, peerZone, ACTIVE)
					otherMembers["other-"+peerZone] = seededMember("other-"+peerZone, peerZone, ACTIVE)
				}
				desc.Partitions[owned] = seededPartition(t, 0, PARTITION_ACTIVE, ownMembers)
				desc.Partitions[other] = seededPartition(t, 1, PARTITION_ACTIVE, otherMembers)
			})
			require.Equal(t, other, partitionOfMember(t, store, "ingester-a"))

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
			cfg.HeartbeatPeriod = time.Hour
			path := filepath.Join(t.TempDir(), "tokens.json")
			if tc.withTokenFile {
				cfg.TokensFilePath = path
				require.NoError(t, TokenFile{PartitionID: owned, PreviousState: ACTIVE}.StoreToFile(path))
			}

			// The ring already holds it ACTIVE, so there is nothing left to join.
			l := startTestPartitionLifecycler(t, cfg, joinAlreadyPromoted, ACTIVE)

			want := FormatPartitionID(tc.wantIndex)
			assert.Equal(t, want, l.PartitionID())
			assert.Equal(t, l.Addr, readPartitionRing(t, store).Partitions[want].Instances[l.ID].Addr)

			if !tc.withTokenFile {
				return
			}

			// Startup writes only the partition it keeps; a heartbeat removes the other.
			got := readPartitionRing(t, store).Partitions[other].Instances[l.ID]
			assert.Equal(t, strayAddr, got.Addr)
			assert.Equal(t, stray.Timestamp, got.Timestamp)

			stored, err := LoadTokenFile(path)
			require.NoError(t, err)
			assert.Equal(t, owned, stored.PartitionID)
		})
	}
}

func TestPartitionLifecycler_RestartFromTokenFileRejoinsItsOwnPartition(t *testing.T) {
	store := partitionLifecyclerStore(t)
	tokenDir := t.TempDir()

	// Two partitions, each with one member per zone.
	ls := startTestPartitionLifecyclerSet(t, store, 2, joinOnRequest, false, tokenDir)
	first, second := ls[0], ls[len(partitionLifecyclerZones)]
	require.NotEqual(t, first.PartitionID(), second.PartitionID())
	partition := second.PartitionID()

	// Both unregister, so the lowest free slot is now in the other partition.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), first))
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), second))

	// Its ring entry is gone, so only the token file can send it back.
	require.Equal(t, LEFT, readPartitionRing(t, store).Partitions[partition].Instances[second.ID].State)
	restarted := startTestPartitionLifecycler(t, second.cfg, joinOnRequest, ACTIVE)

	assert.Equal(t, partition, restarted.PartitionID())
	assert.NotEqual(t, first.PartitionID(), restarted.PartitionID())
}

// The ring's record of a restart wins over the token file's saved state.
func TestPartitionLifecycler_RestartComesBackInTheStateTheRingAndFileRecord(t *testing.T) {
	cases := map[string]struct {
		stored        InstanceState
		saved         InstanceState
		partition     PartitionState
		join          partitionLifecyclerJoin
		wantMember    InstanceState
		wantPartition PartitionState
	}{
		"clean shutdown while drained": {
			stored: LEAVING, saved: READONLY, partition: PARTITION_READONLY,
			join: joinOnStartup, wantMember: READONLY, wantPartition: PARTITION_READONLY,
		},
		"clean shutdown while drained, joining on request": {
			stored: LEAVING, saved: READONLY, partition: PARTITION_READONLY,
			join: joinOnRequest, wantMember: READONLY, wantPartition: PARTITION_READONLY,
		},
		"clean shutdown while serving, joining on request": {
			stored: LEAVING, saved: ACTIVE, partition: PARTITION_ACTIVE,
			join: joinOnRequest, wantMember: ACTIVE, wantPartition: PARTITION_ACTIVE,
		},
		"crash while drained": {
			stored: READONLY, saved: ACTIVE, partition: PARTITION_READONLY,
			join: joinOnStartup, wantMember: READONLY, wantPartition: PARTITION_READONLY,
		},
		"crash while serving, with a stale token file": {
			stored: ACTIVE, saved: READONLY, partition: PARTITION_ACTIVE,
			join: joinOnStartup, wantMember: ACTIVE, wantPartition: PARTITION_ACTIVE,
		},
		"crash while serving, with auto-join off": {
			stored: ACTIVE, saved: ACTIVE, partition: PARTITION_ACTIVE,
			join: joinAlreadyPromoted, wantMember: ACTIVE, wantPartition: PARTITION_ACTIVE,
		},
		"killed part way through joining": {
			stored: JOINING, saved: READONLY, partition: PARTITION_NON_READY,
			join: joinOnStartup, wantMember: READONLY, wantPartition: PARTITION_READONLY,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerStore(t)
			zone := partitionLifecyclerZones[0]

			members := map[string]InstanceDesc{"ingester-a": seededMember("ingester-a", zone, tc.stored)}
			for _, peerZone := range partitionLifecyclerZones[1:] {
				members["peer-"+peerZone] = seededMember("peer-"+peerZone, peerZone, ACTIVE)
			}
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, tc.partition, members)
			})

			path := filepath.Join(t.TempDir(), "tokens.json")
			require.NoError(t, TokenFile{PartitionID: FormatPartitionID(0), PreviousState: tc.saved}.StoreToFile(path))

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
			cfg.TokensFilePath = path
			l := startTestPartitionLifecycler(t, cfg, tc.join, tc.wantMember)

			assert.Equal(t, FormatPartitionID(0), l.PartitionID())
			awaitPartitionState(t, store, FormatPartitionID(0), tc.wantPartition)
		})
	}
}

func TestPartitionLifecycler_RefusesToStartWhenAnotherInstanceHoldsItsZone(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	cfg := partitionLifecyclerTestConfig(store, "ingester-first", zone)
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
	first := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	// A replacement gets the same volume and token file, with the original live.
	secondCfg := partitionLifecyclerTestConfig(store, "ingester-second", zone)
	secondCfg.TokensFilePath = cfg.TokensFilePath
	second := newTestPartitionLifecycler(t, secondCfg, joinOnStartup)

	err := services.StartAndAwaitRunning(context.Background(), second)
	require.Error(t, err)
	assert.Contains(t, err.Error(), first.ID)
	assert.Contains(t, err.Error(), second.ID)
	assert.Contains(t, err.Error(), first.PartitionID())
	assert.Contains(t, err.Error(), zone)

	// It claimed nothing on the way out.
	_, twice := readPartitionRing(t, store).Partitions[first.PartitionID()].Instances[second.ID]
	assert.False(t, twice)
	assert.Equal(t, "missing", partitionMemberState(readPartitionRing(t, store), second.ID))
}

func TestPartitionLifecycler_RefusesToStartInADifferentZoneAndSaysWhatToDo(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	// The pod comes back in another zone.
	movedCfg := cfg
	movedCfg.Zone = partitionLifecyclerZones[1]
	moved := newTestPartitionLifecycler(t, movedCfg, joinOnStartup)

	// The error has to name both zones and say what to do.
	err := services.StartAndAwaitRunning(context.Background(), moved)
	require.Error(t, err)
	assert.Contains(t, err.Error(), partitionLifecyclerZones[0])
	assert.Contains(t, err.Error(), partitionLifecyclerZones[1])
	assert.Contains(t, err.Error(), "remove instance "+moved.ID)
	assert.Contains(t, err.Error(), partition)
}

func TestPartitionLifecycler_ClaimsFreshWhenTheTokenFilePartitionCannotBeJoined(t *testing.T) {
	// The first partition is full, so a claim cannot land there.
	full := map[string]InstanceDesc{}
	for _, zone := range partitionLifecyclerZones {
		full["held-"+zone] = seededMember("held-"+zone, zone, ACTIVE)
	}

	cases := map[string]struct {
		named         string
		seed          func(*testing.T, *PartitionRingDesc)
		wantDifferent bool
	}{
		"deleted partition": {
			named: FormatPartitionID(1),
			seed: func(t *testing.T, desc *PartitionRingDesc) {
				p := seededPartition(t, 1, PARTITION_DELETED, map[string]InstanceDesc{
					"gone-b": seededMember("gone-b", partitionLifecyclerZones[1], LEFT),
				})
				// A deleted partition has given up its tokens.
				p.Tokens = nil
				desc.Partitions[FormatPartitionID(1)] = p
			},
		},
		"partition ID that owns no token range": {
			named:         "p-00",
			seed:          func(*testing.T, *PartitionRingDesc) {},
			wantDifferent: true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerStore(t)
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, full)
				tc.seed(t, desc)
			})

			// A token file naming the partition under test.
			path := filepath.Join(t.TempDir(), "tokens.json")
			require.NoError(t, TokenFile{PartitionID: tc.named}.StoreToFile(path))

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.TokensFilePath = path
			l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

			// The partition was claimed and not rejoined.
			p := readPartitionRing(t, store).Partitions[l.PartitionID()]
			assert.Equal(t, PARTITION_NON_READY, p.State)
			assert.Equal(t, 1, partitionLiveMembers(p))
			assert.Equal(t, ACTIVE, p.Instances[l.ID].State)
			assert.NotEmpty(t, p.Tokens)
			assert.NotEqual(t, FormatPartitionID(0), l.PartitionID())

			if tc.wantDifferent {
				assert.NotEqual(t, tc.named, l.PartitionID())
			}
		})
	}
}

func TestPartitionLifecycler_RecreatesThePartitionItOwnsAtItsOwnIndex(t *testing.T) {
	store := partitionLifecyclerStore(t)
	const index = 3

	// Another partition has a free slot in this zone, so a claim would land there.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"held-b": seededMember("held-b", partitionLifecyclerZones[1], ACTIVE),
		})
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(index)}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.TokensFilePath = path
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	// The partition it owns is gone, so its index gives the token range back.
	require.Equal(t, FormatPartitionID(index), l.PartitionID())

	tokens, err := GeneratePartitionTokens(index)
	require.NoError(t, err)
	p := readPartitionRing(t, store).Partitions[FormatPartitionID(index)]
	assert.Equal(t, []uint32(tokens), p.Tokens)
	assert.Equal(t, ACTIVE, p.Instances[l.ID].State)
}

func TestPartitionLifecycler_ATombstoneDoesNotBlockRejoiningItsZone(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	// The partition it owns still holds the tombstone of the previous holder.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"departed-a": seededMember("departed-a", zone, LEFT),
		})
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(0)}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	cfg.TokensFilePath = path

	// A tombstone holds no zone slot.
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	assert.Equal(t, FormatPartitionID(0), l.PartitionID())
}

func TestPartitionLifecycler_TokenFileKeepsTheInstanceRingFields(t *testing.T) {
	store := partitionLifecyclerStore(t)
	path := filepath.Join(t.TempDir(), "tokens.json")

	// A file an instance ring lifecycler wrote: no partition, so it claims one.
	tokens := Tokens{10, 20, 30}
	require.NoError(t, TokenFile{PreviousState: READONLY, Tokens: tokens}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.TokensFilePath = path
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, l.PartitionID(), stored.PartitionID)
	assert.NotEmpty(t, stored.PartitionID)

	// Switching back to the instance ring must still find its tokens.
	assert.Equal(t, tokens, stored.Tokens)
	assert.Equal(t, ACTIVE, stored.PreviousState)
}

// A fresh claim writes the token file once.
func TestPartitionLifecycler_RecordsItsMembershipInOneWrite(t *testing.T) {
	// The partition it was draining is deleted, so it claims a fresh one.
	const goneIndex = 9

	seed := func(t *testing.T, store kv.Client, path string) {
		t.Helper()

		mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
			// Somewhere lower for the claim to land, so it does not reuse that index.
			desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
				"peer-b": seededMember("peer-b", partitionLifecyclerZones[1], ACTIVE),
			})
			gone := seededPartition(t, goneIndex, PARTITION_DELETED, map[string]InstanceDesc{
				"drained-a": seededMember("drained-a", partitionLifecyclerZones[0], LEFT),
			})
			gone.Tokens = nil
			desc.Partitions[FormatPartitionID(goneIndex)] = gone
		})
		require.NoError(t, TokenFile{PartitionID: FormatPartitionID(goneIndex), PreviousState: READONLY}.StoreToFile(path))
	}

	t.Run("the file pairs the partition it claimed with the state it holds there", func(t *testing.T) {
		store := partitionLifecyclerStore(t)
		path := filepath.Join(t.TempDir(), "tokens.json")
		seed(t, store, path)

		cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
		cfg.TokensFilePath = path
		l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

		stored, err := LoadTokenFile(path)
		require.NoError(t, err)
		require.NotEqual(t, FormatPartitionID(goneIndex), l.PartitionID())
		assert.Equal(t, l.PartitionID(), stored.PartitionID)
		assert.Equal(t, ACTIVE, stored.PreviousState)
	})

	t.Run("and is written once", func(t *testing.T) {
		store := partitionLifecyclerStore(t)
		path := filepath.Join(t.TempDir(), "tokens.json")
		seed(t, store, path)

		// Each write logs, so the log is the count.
		logs := &concurrency.SyncBuffer{}
		cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
		cfg.TokensFilePath = path
		cfg.HeartbeatPeriod = time.Hour

		l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false,
			log.NewSyncLogger(log.NewLogfmtLogger(logs)), nil)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
		t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
		awaitPartitionMemberState(t, store, l.ID, ACTIVE)

		assert.Equal(t, 1, strings.Count(logs.String(), partitionTokenFileSaved))
	})
}

func TestPartitionLifecycler_AFreshClaimAfterADrainTakesWrites(t *testing.T) {
	store := partitionLifecyclerStore(t)
	const goneIndex = 9

	// Its drained partition is deleted, and its file still records the drain.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"peer-b": seededMember("peer-b", partitionLifecyclerZones[1], ACTIVE),
		})
		gone := seededPartition(t, goneIndex, PARTITION_DELETED, map[string]InstanceDesc{
			"drained-a": seededMember("drained-a", partitionLifecyclerZones[0], LEFT),
		})
		gone.Tokens = nil
		desc.Partitions[FormatPartitionID(goneIndex)] = gone
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(goneIndex), PreviousState: READONLY}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.TokensFilePath = path
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	// A drain belongs to the partition it was asked for.
	require.NotEqual(t, FormatPartitionID(goneIndex), l.PartitionID())
	p := readPartitionRing(t, store).Partitions[l.PartitionID()]
	assert.Equal(t, PARTITION_NON_READY, p.State)
	assert.Equal(t, ACTIVE, p.Instances[l.ID].State)

	// And the file no longer asks the next restart to come back drained.
	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, ACTIVE, stored.PreviousState)
	assert.Equal(t, l.PartitionID(), stored.PartitionID)
}

// Every member of a deleted partition comes back on the reused index and takes writes.
func TestPartitionLifecycler_ARecreatedPartitionAfterADrainTakesWrites(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		const deletedIndex = 1
		deletedID := FormatPartitionID(deletedIndex)

		for name, firstBack := range map[string]int{
			"the first zone comes back first": 0,
			"the last zone comes back first":  len(partitionLifecyclerZones) - 1,
		} {
			t.Run(backend.name+"/"+name, func(t *testing.T) {
				store := partitionLifecyclerGuard(t, backend.store(t))

				// The ring a scale-down left: one serving, the drained one deleted.
				mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
					serving := map[string]InstanceDesc{}
					forgotten := map[string]InstanceDesc{}
					for _, zone := range partitionLifecyclerZones {
						serving["peer-"+zone] = seededMember("peer-"+zone, zone, ACTIVE)
						forgotten["ingester-"+zone] = seededMember("ingester-"+zone, zone, LEFT)
					}
					desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, serving)

					deleted := seededPartition(t, deletedIndex, PARTITION_DELETED, forgotten)
					deleted.Tokens = nil
					desc.Partitions[deletedID] = deleted
				})

				// Each instance comes back with the file it saved when it was drained.
				dir := t.TempDir()
				cfgs := make([]LifecyclerConfig, 0, len(partitionLifecyclerZones))
				for _, zone := range partitionLifecyclerZones {
					path := filepath.Join(dir, "ingester-"+zone+".json")
					require.NoError(t, TokenFile{PartitionID: deletedID, PreviousState: READONLY}.StoreToFile(path))

					cfg := partitionLifecyclerTestConfig(store, "ingester-"+zone, zone)
					cfg.TokensFilePath = path
					cfgs = append(cfgs, cfg)
				}

				// The order decides which instance claims the reused index fresh.
				for _, cfg := range slices.Concat(cfgs[firstBack:], cfgs[:firstBack]) {
					l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
					assert.Equal(t, deletedID, l.PartitionID(), "%s", l.ID)

					// And nothing is left asking the next restart to come back drained.
					stored, err := LoadTokenFile(cfg.TokensFilePath)
					require.NoError(t, err)
					assert.Equal(t, ACTIVE, stored.PreviousState, "%s", l.ID)
					assert.Equal(t, deletedID, stored.PartitionID, "%s", l.ID)
				}

				awaitPartitionState(t, store, deletedID, PARTITION_ACTIVE)
			})
		}
	}
}

func TestPartitionLifecycler_ReadOnlyDrainsThePartitionAndCanBeCancelled(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	dir := t.TempDir()

	// Two partitions, so a write has somewhere else to go.
	ls := startTestPartitionLifecyclerSet(t, store, 2, joinOnStartup, false, dir)
	drained := ls[0].PartitionID()

	drainedAddrs := map[string]struct{}{}
	for _, inst := range readPartitionRing(t, store).Partitions[drained].Instances {
		drainedAddrs[inst.Addr] = struct{}{}
	}

	// One member asking to be READONLY drains the whole partition.
	require.NoError(t, ls[0].ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, ls[0].ID, READONLY)
	awaitPartitionState(t, store, drained, PARTITION_READONLY)

	// A key resolves to the first token above it, so one less than a token is its owner's.
	tokens := readPartitionRing(t, store).Partitions[drained].Tokens
	require.NotEmpty(t, tokens)
	key := tokens[len(tokens)-1] - 1

	ring := startTestPartitionRing(t, store)
	awaitPartitionWriteAvoids(t, ring, key, drainedAddrs)

	// Reads still reach it, because it keeps its tokens until it is deleted.
	set, err := ring.Get(key, Read, nil, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, set.Instances)
	for _, inst := range set.Instances {
		assert.Contains(t, drainedAddrs, inst.Addr)
	}

	// Going back to ACTIVE cancels the drain.
	require.NoError(t, ls[0].ChangeState(context.Background(), ACTIVE))
	assert.Equal(t, ACTIVE, ls[0].GetState())
	awaitPartitionMemberState(t, store, ls[0].ID, ACTIVE)
	awaitPartitionState(t, store, drained, PARTITION_ACTIVE)
	awaitPartitionWriteReaches(t, ring, key, drainedAddrs)

	// A cancelled drain is durable on disk as soon as it happens.
	stored, err := LoadTokenFile(ls[0].cfg.TokensFilePath)
	require.NoError(t, err)
	assert.Equal(t, ACTIVE, stored.PreviousState)
	assert.Equal(t, drained, stored.PartitionID)
}

// A partition two members are draining stays drained until both have cancelled.
func TestPartitionLifecycler_CancellingOneOfTwoDrainsHoldsThePartition(t *testing.T) {
	store := partitionLifecyclerStore(t)
	ls := startTestPartitionLifecyclerSet(t, store, 1, joinOnStartup, false, t.TempDir())
	partition := ls[0].PartitionID()

	for _, l := range ls[:2] {
		require.NoError(t, l.ChangeState(context.Background(), READONLY))
		awaitPartitionMemberState(t, store, l.ID, READONLY)
	}
	awaitPartitionState(t, store, partition, PARTITION_READONLY)

	// The member comes back, but the second member still drains the partition.
	require.NoError(t, ls[0].ChangeState(context.Background(), ACTIVE))
	awaitPartitionMemberState(t, store, ls[0].ID, ACTIVE)
	assert.Equal(t, ACTIVE, ls[0].GetState())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[partition].State)

	// The file records the member's own state, not the partition's.
	stored, err := LoadTokenFile(ls[0].cfg.TokensFilePath)
	require.NoError(t, err)
	assert.Equal(t, ACTIVE, stored.PreviousState)

	require.NoError(t, ls[1].ChangeState(context.Background(), ACTIVE))
	awaitPartitionMemberState(t, store, ls[1].ID, ACTIVE)
	awaitPartitionState(t, store, partition, PARTITION_ACTIVE)
}

// Ending a drain leaves a partition held back by a zone that cannot take writes.
func TestPartitionLifecycler_CancellingADrainWaitsForTheOtherZones(t *testing.T) {
	store := partitionLifecyclerStore(t)

	var serving []*PartitionLifecycler
	for _, zone := range partitionLifecyclerZones[:2] {
		cfg := partitionLifecyclerTestConfig(store, "ingester-"+zone, zone)
		serving = append(serving, startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE))
	}
	partition := serving[0].PartitionID()
	require.Equal(t, partition, serving[1].PartitionID())

	// The third zone's instance holds its slot but has not said it can serve.
	joiningCfg := partitionLifecyclerTestConfig(store, "ingester-joining", partitionLifecyclerZones[2])
	joining := newTestPartitionLifecycler(t, joiningCfg, joinOnRequest)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), joining))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), joining) })
	awaitPartitionMemberState(t, store, joining.ID, PENDING)
	require.Equal(t, partition, joining.PartitionID())

	require.NoError(t, serving[0].ChangeState(context.Background(), READONLY))
	awaitPartitionState(t, store, partition, PARTITION_READONLY)

	require.NoError(t, serving[0].ChangeState(context.Background(), ACTIVE))
	awaitPartitionMemberState(t, store, serving[0].ID, ACTIVE)
	awaitPartitionState(t, store, partition, PARTITION_NON_READY)

	joining.Join()
	awaitPartitionMemberState(t, store, joining.ID, ACTIVE)
	awaitPartitionState(t, store, partition, PARTITION_ACTIVE)
}

// An instance drained before it ever took a write still drains its partition.
func TestPartitionLifecycler_APendingMemberDrainsItsPartition(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l := newTestPartitionLifecycler(t, cfg, joinOnRequest)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

	awaitPartitionMemberState(t, store, l.ID, PENDING)
	partition := l.PartitionID()
	require.Equal(t, PARTITION_NON_READY, readPartitionRing(t, store).Partitions[partition].State)

	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, l.ID, READONLY)
	awaitPartitionState(t, store, partition, PARTITION_READONLY)
}

// Forgetting the draining member ends the drain and frees its zone slot.
func TestPartitionLifecycler_ForgettingTheDrainingMemberFreesItsSlot(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	drainerCfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	drainerCfg.UnregisterOnShutdown = false
	drainer := startTestPartitionLifecycler(t, drainerCfg, joinOnStartup, ACTIVE)
	partition := drainer.PartitionID()

	for _, peerZone := range partitionLifecyclerZones[1:] {
		peerCfg := partitionLifecyclerTestConfig(store, "peer-"+peerZone, peerZone)
		peerCfg.UnregisterOnShutdown = false
		peer := startTestPartitionLifecycler(t, peerCfg, joinOnStartup, ACTIVE)
		require.Equal(t, partition, peer.PartitionID())
	}
	awaitPartitionState(t, store, partition, PARTITION_ACTIVE)

	require.NoError(t, drainer.ChangeState(context.Background(), READONLY))
	awaitPartitionState(t, store, partition, PARTITION_READONLY)

	// The instance is gone, leaving its member behind draining the partition.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), drainer))
	require.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[partition].State)

	// A forget writes a tombstone rather than dropping the key.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.RemoveMember(partition, drainer.ID, partitionLifecyclerRF, time.Now()))
	})
	require.Equal(t, PARTITION_NON_READY, readPartitionRing(t, store).Partitions[partition].State)

	// A new pod in that zone, with no token file, so only the ring places it.
	replacementCfg := partitionLifecyclerTestConfig(store, "ingester-a2", zone)
	replacement := startTestPartitionLifecycler(t, replacementCfg, joinOnRequest, ACTIVE)

	assert.Equal(t, partition, replacement.PartitionID())
	assert.Len(t, readPartitionRing(t, store).Partitions, 1, "the replacement must not create a partition")
	awaitPartitionState(t, store, partition, PARTITION_ACTIVE)
}

func TestPartitionLifecycler_ReadOnlySurvivesARestart(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, l.ID, READONLY)
	partition := l.PartitionID()
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	// A drained instance must not come back taking writes.
	restarted := startTestPartitionLifecycler(t, cfg, joinOnStartup, READONLY)
	assert.Equal(t, partition, restarted.PartitionID())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[partition].State)

	stored, err := LoadTokenFile(cfg.TokensFilePath)
	require.NoError(t, err)
	assert.Equal(t, READONLY, stored.PreviousState)
}

func TestPartitionLifecycler_ADrainIsSavedAsSoonAsItHappens(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
	// Left running but unable to write the ring, which stands in for a kill.
	cfg.HeartbeatPeriod = time.Hour

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()

	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, l.ID, READONLY)

	// The drain is durable on disk at once, not at a shutdown that may not come.
	stored, err := LoadTokenFile(cfg.TokensFilePath)
	require.NoError(t, err)
	assert.Equal(t, READONLY, stored.PreviousState)
	assert.Equal(t, partition, stored.PartitionID)

	// A crash without another write, and the KV store comes back empty.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions = map[string]PartitionDesc{}
	})

	// The replacement recreates the partition it owns and comes back drained.
	restartCfg := cfg
	restartCfg.HeartbeatPeriod = 50 * time.Millisecond
	restarted := startTestPartitionLifecycler(t, restartCfg, joinOnRequest, READONLY)

	assert.Equal(t, partition, restarted.PartitionID())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[partition].State)
}

// Every member of a drained partition comes back drained after the ring is lost.
func TestPartitionLifecycler_ConcurrentRestartsAfterARingLossAllComeBackDrained(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	drainedID := FormatPartitionID(0)

	dir := t.TempDir()
	cfgs := make([]LifecyclerConfig, 0, len(partitionLifecyclerZones))
	ls := make([]*PartitionLifecycler, 0, len(partitionLifecyclerZones))
	for _, zone := range partitionLifecyclerZones {
		path := filepath.Join(dir, "ingester-"+zone+".json")
		require.NoError(t, TokenFile{PartitionID: drainedID, PreviousState: READONLY}.StoreToFile(path))

		cfg := partitionLifecyclerTestConfig(store, "ingester-"+zone, zone)
		cfg.TokensFilePath = path
		cfgs = append(cfgs, cfg)

		// Every member starts before any of them says it can serve.
		l := newTestPartitionLifecycler(t, cfg, joinOnRequest)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
		t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
		ls = append(ls, l)
	}

	for _, l := range ls {
		awaitPartitionMemberState(t, store, l.ID, PENDING)
		l.Join()
	}

	for idx, l := range ls {
		awaitPartitionMemberState(t, store, l.ID, READONLY)
		assert.Equal(t, drainedID, l.PartitionID(), "%s", l.ID)

		stored, err := LoadTokenFile(cfgs[idx].TokensFilePath)
		require.NoError(t, err)
		assert.Equal(t, READONLY, stored.PreviousState, "%s", l.ID)
	}
	awaitPartitionState(t, store, drainedID, PARTITION_READONLY)
}

// An instance recreates a partition the ring no longer holds on the drain it saved.
func TestPartitionLifecycler_ADrainIsKeptWhenTheRingNoLongerHoldsItsPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	drainedID := FormatPartitionID(1)

	// Another partition is still serving, with a free slot it could claim.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		serving := map[string]InstanceDesc{}
		for _, zone := range partitionLifecyclerZones {
			serving["peer-"+zone] = seededMember("peer-"+zone, zone, ACTIVE)
		}
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, serving)
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: drainedID, PreviousState: READONLY}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.TokensFilePath = path

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, READONLY)
	assert.Equal(t, drainedID, l.PartitionID())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[drainedID].State)

	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, READONLY, stored.PreviousState)
}

// A drained member forgotten while stopped comes back serving its partition.
func TestPartitionLifecycler_ADrainedMemberForgottenWhileStoppedComesBackActive(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	partition := FormatPartitionID(0)

	// The other two zones serve the partition, so this instance drains it alone.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		members := map[string]InstanceDesc{}
		for _, peerZone := range partitionLifecyclerZones[1:] {
			members["peer-"+peerZone] = seededMember("peer-"+peerZone, peerZone, ACTIVE)
		}
		desc.Partitions[partition] = seededPartition(t, 0, PARTITION_ACTIVE, members)
	})

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	require.Equal(t, partition, l.PartitionID())
	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionState(t, store, partition, PARTITION_READONLY)

	// A shutdown leaves the drained member READONLY, and the forget removes it.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.RemoveMember(partition, l.ID, partitionLifecyclerRF, time.Now()))
	})
	require.Equal(t, PARTITION_NON_READY, readPartitionRing(t, store).Partitions[partition].State)

	restarted := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	assert.Equal(t, partition, restarted.PartitionID())
	awaitPartitionState(t, store, partition, PARTITION_ACTIVE)

	// And the file no longer asks the next restart to come back drained.
	stored, err := LoadTokenFile(cfg.TokensFilePath)
	require.NoError(t, err)
	assert.Equal(t, ACTIVE, stored.PreviousState)
}

func TestPartitionLifecycler_RestartIntoADrainingPartitionKeepsItsOwnState(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]
	draining := "peer-" + partitionLifecyclerZones[1]

	// Another zone's instance drained the partition, then this pod restarted.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		members := map[string]InstanceDesc{"ingester-a": seededMember("ingester-a", zone, ACTIVE)}
		for _, peerZone := range partitionLifecyclerZones[1:] {
			members["peer-"+peerZone] = seededMember("peer-"+peerZone, peerZone, ACTIVE)
		}
		members[draining] = seededMember(draining, partitionLifecyclerZones[1], READONLY)
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_READONLY, members)
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(0), PreviousState: ACTIVE}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	cfg.TokensFilePath = path

	// It comes back in its own state and the partition stays drained.
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	assert.Equal(t, FormatPartitionID(0), l.PartitionID())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[FormatPartitionID(0)].State)

	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, ACTIVE, stored.PreviousState)

	// The member that owns the drain cancels it.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.SetMemberState(FormatPartitionID(0), draining, ACTIVE, partitionLifecyclerRF, time.Now()))
	})
	assert.Equal(t, PARTITION_ACTIVE, readPartitionRing(t, store).Partitions[FormatPartitionID(0)].State)
}

// An instance whose ring entry is gone rejoins its own draining partition.
func TestPartitionLifecycler_TokenFileRejoinsItsOwnDrainingPartition(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	// Its own partition is draining with its member gone; another has a free slot.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"peer-b": seededMember("peer-b", partitionLifecyclerZones[1], ACTIVE),
		})
		desc.Partitions[FormatPartitionID(1)] = seededPartition(t, 1, PARTITION_READONLY, map[string]InstanceDesc{
			"peer-c": seededMember("peer-c", partitionLifecyclerZones[2], ACTIVE),
		})
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: FormatPartitionID(1), PreviousState: READONLY}.StoreToFile(path))

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	cfg.TokensFilePath = path

	// It rejoins its own partition rather than claiming the free slot.
	l := startTestPartitionLifecycler(t, cfg, joinOnRequest, READONLY)
	assert.Equal(t, FormatPartitionID(1), l.PartitionID())
	assert.Equal(t, READONLY, l.GetState())

	desc := readPartitionRing(t, store)
	assert.Equal(t, PARTITION_READONLY, desc.Partitions[FormatPartitionID(1)].State)
	assert.Equal(t, READONLY, desc.Partitions[FormatPartitionID(1)].Instances[l.ID].State)
	assert.NotContains(t, desc.Partitions[FormatPartitionID(0)].Instances, l.ID)
}

func TestPartitionLifecycler_AutoJoinsADrainingPartitionInItsOwnState(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	// A restart during join_after, in a partition another zone drained.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_READONLY, map[string]InstanceDesc{
			"ingester-a": seededMember("ingester-a", zone, PENDING),
			"drained-b":  seededMember("drained-b", partitionLifecyclerZones[1], READONLY),
		})
	})

	// Auto-join announces the state this instance can serve in and nothing else.
	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	assert.Equal(t, ACTIVE, l.GetState())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[FormatPartitionID(0)].State)
}

// Shutdown removes the member and never the partition.
func TestPartitionLifecycler_ShutdownLeavesAnEmptiedPartitionInPlace(t *testing.T) {
	tests := map[string]struct {
		drainFirst, drainLast bool
	}{
		"neither member was draining":      {},
		"the draining member left first":   {drainFirst: true},
		"the last member out was draining": {drainLast: true},
		"every member was draining":        {drainFirst: true, drainLast: true},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := partitionLifecyclerGuardedStore(t)

			firstCfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			firstCfg.UnregisterOnShutdown = true
			first := startTestPartitionLifecycler(t, firstCfg, joinOnStartup, ACTIVE)
			partition := first.PartitionID()
			index, err := ParsePartitionID(partition)
			require.NoError(t, err)

			lastCfg := partitionLifecyclerTestConfig(store, "ingester-b", partitionLifecyclerZones[1])
			lastCfg.UnregisterOnShutdown = true
			last := startTestPartitionLifecycler(t, lastCfg, joinOnStartup, ACTIVE)
			require.Equal(t, partition, last.PartitionID())

			if tc.drainFirst {
				require.NoError(t, first.ChangeState(ctx, READONLY))
			}
			if tc.drainLast {
				require.NoError(t, last.ChangeState(ctx, READONLY))
			}
			if tc.drainFirst || tc.drainLast {
				awaitPartitionState(t, store, partition, PARTITION_READONLY)
			}

			// A drain lasts as long as a live member is READONLY.
			require.NoError(t, services.StopAndAwaitTerminated(ctx, first))
			if tc.drainLast {
				awaitPartitionState(t, store, partition, PARTITION_READONLY)
			} else {
				awaitPartitionState(t, store, partition, PARTITION_NON_READY)
			}
			require.NoError(t, services.StopAndAwaitTerminated(ctx, last))

			p, found := readPartitionRing(t, store).Partitions[partition]
			require.True(t, found)
			assert.Equal(t, PARTITION_NON_READY, p.State)
			assert.Equal(t, LEFT, p.Instances[first.ID].State)
			assert.Equal(t, LEFT, p.Instances[last.ID].State)

			tokens, err := GeneratePartitionTokens(index)
			require.NoError(t, err)
			assert.Equal(t, []uint32(tokens), p.Tokens)
		})
	}
}

func TestPartitionLifecycler_ShutdownLeavesADrainedMemberReadOnly(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()

	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, l.ID, READONLY)
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	// LEAVING would reshard reads away from data it still holds, and gain nothing.
	desc := readPartitionRing(t, store)
	assert.Equal(t, READONLY, desc.Partitions[partition].Instances[l.ID].State)
	assert.Equal(t, PARTITION_READONLY, desc.Partitions[partition].State)
}

func TestPartitionLifecycler_ShutdownOfAHalfJoinedMemberLeavesAndKeepsItsSavedState(t *testing.T) {
	store := partitionLifecyclerStore(t)

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PreviousState: ACTIVE}.StoreToFile(path))

	// Stopped before it ever took a write.
	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	cfg.TokensFilePath = path

	l := newTestPartitionLifecycler(t, cfg, joinOnRequest)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	awaitPartitionMemberState(t, store, l.ID, PENDING)
	partition := l.PartitionID()

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	// PENDING would hold the zone slot without counting towards writes.
	assert.Equal(t, LEAVING, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].State)

	// PENDING is not a state an instance can come back in.
	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, ACTIVE, stored.PreviousState)
}

func TestPartitionLifecycler_ShutdownSucceedsWhenTheMemberIsAlreadyGone(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = true
	// No heartbeat may put the member back before the removal runs.
	cfg.HeartbeatPeriod = time.Hour
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()

	// Something removed the member first.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := desc.Partitions[partition]
		delete(p.Instances, l.ID)
		desc.Partitions[partition] = p
	})

	// Nothing left to remove is not a failure.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	desc := readPartitionRing(t, store)
	assert.Equal(t, "missing", partitionMemberState(desc, l.ID))
	assert.NotEmpty(t, desc.Partitions[partition].Tokens)
}

func TestPartitionLifecycler_ShutdownSucceedsWhenTheRingIsGone(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = true
	// No heartbeat may write the key back before the removal runs.
	cfg.HeartbeatPeriod = time.Hour
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	// An emptied KV store removes the member along with every partition.
	require.NoError(t, store.Delete(context.Background(), partitionRingKey))

	// The same as a member already gone: nothing to remove.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	value, err := store.Get(context.Background(), partitionRingKey)
	require.NoError(t, err)
	assert.Nil(t, value)
}

func TestPartitionLifecycler_ShutdownDoesNotRegisterAgainOrRecreateThePartition(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	// The final sleep is the window the shutdown heartbeats run in.
	cfg.FinalSleep = time.Second
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	emptyTheRingDuringShutdown(t, store, l)

	// A partition recreated on the way out would never heartbeat again.
	desc := readPartitionRing(t, store)
	assert.Empty(t, desc.Partitions)
	assert.Equal(t, "missing", partitionMemberState(desc, l.ID))
}

func TestPartitionLifecycler_HeartbeatKeepsTheMemberCountedAsHealthy(t *testing.T) {
	store := partitionLifecyclerStore(t)

	watcherCfg := partitionLifecyclerTestConfig(store, "ingester-watcher", partitionLifecyclerZones[0])
	watcherCfg.RingConfig.HeartbeatTimeout = time.Second
	watcher := startTestPartitionLifecycler(t, watcherCfg, joinOnStartup, ACTIVE)

	peerCfg := partitionLifecyclerTestConfig(store, "ingester-peer", partitionLifecyclerZones[1])
	peerCfg.RingConfig.HeartbeatTimeout = time.Second
	peerCfg.UnregisterOnShutdown = false
	peer := startTestPartitionLifecycler(t, peerCfg, joinOnStartup, ACTIVE)

	test.Poll(t, partitionLifecyclerWait, 2, func() any { return watcher.HealthyInstancesCount() })

	// A heartbeating member's timestamp moves forward.
	partition := peer.PartitionID()
	before := readPartitionRing(t, store).Partitions[partition].Instances[peer.ID].Timestamp
	test.Poll(t, partitionLifecyclerWait, true, func() any {
		return readPartitionRing(t, store).Partitions[partition].Instances[peer.ID].Timestamp > before
	})

	// One that stops heartbeating drops out of the count.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), peer))
	test.Poll(t, partitionLifecyclerWait, 1, func() any { return watcher.HealthyInstancesCount() })
}

func TestPartitionLifecycler_HeartbeatWritesThroughAChangedAddress(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()

	// The ring is left advertising an address nothing answers on.
	stampAddressInThePartitionRing(t, store, partition, l.ID, "10.0.0.99:0")

	test.Poll(t, partitionLifecyclerWait, l.Addr, func() any {
		return readPartitionRing(t, store).Partitions[partition].Instances[l.ID].Addr
	})

	// A changed address is not a lifecycle change, so the state has to come along.
	assert.Equal(t, ACTIVE, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].State)

	// Which holds for a drained member too.
	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, l.ID, READONLY)
	stampAddressInThePartitionRing(t, store, partition, l.ID, "10.0.0.98:0")

	test.Poll(t, partitionLifecyclerWait, l.Addr, func() any {
		return readPartitionRing(t, store).Partitions[partition].Instances[l.ID].Addr
	})
	assert.Equal(t, READONLY, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].State)
}

// A changed address is written through even with the stored timestamp ahead of the clock.
func TestPartitionLifecycler_HeartbeatWritesAChangedAddressAheadOfTheClock(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))
			partition := FormatPartitionID(0)

			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				desc.Partitions[partition] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
					"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
					"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
				})
			})

			// No heartbeat period, so the swap under test is the only writer.
			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = false
			cfg.HeartbeatPeriod = 0
			l := startTestPartitionLifecycler(t, cfg, joinOnRequest, ACTIVE)

			// A timestamp the heartbeat cannot move, with an address nothing answers on.
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				p := desc.Partitions[partition]
				inst := p.Instances[l.ID]
				inst.Addr = "10.0.0.99:0"
				inst.Timestamp = time.Now().Add(2 * time.Minute).Unix()
				p.Instances[l.ID] = inst
				desc.Partitions[partition] = p
			})

			_, err := l.updateRing(context.Background(), true)
			require.NoError(t, err)
			assert.Equal(t, l.Addr, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].Addr)
		})
	}
}

// The heartbeat removes a live entry for this instance in a partition it does not own.
func TestPartitionLifecycler_HeartbeatRemovesAnEntryInAnotherPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	zone := partitionLifecyclerZones[0]

	// Two partitions short of this zone, so it claims the lower one.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		for index := range 2 {
			members := map[string]InstanceDesc{}
			for _, peerZone := range partitionLifecyclerZones[1:] {
				id := fmt.Sprintf("peer-%d-%s", index, peerZone)
				members[id] = seededMember(id, peerZone, ACTIVE)
			}
			desc.Partitions[FormatPartitionID(index)] = seededPartition(t, index, PARTITION_NON_READY, members)
		}
	})

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	owned, other := FormatPartitionID(0), FormatPartitionID(1)
	require.Equal(t, owned, l.PartitionID())
	awaitPartitionState(t, store, other, PARTITION_NON_READY)

	// A stray entry newer than the real one, so the ring resolves to it. Its own
	// member is backdated so the heartbeat's own swap has something to write.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := desc.Partitions[other]
		stray := seededMember(l.ID, zone, ACTIVE)
		stray.Addr = "10.0.0.99:0"
		stray.Timestamp = time.Now().Add(time.Hour).Unix()
		p.Instances[l.ID] = stray
		p.State = PARTITION_ACTIVE
		desc.Partitions[other] = p

		own := desc.Partitions[owned]
		inst := own.Instances[l.ID]
		inst.Timestamp = time.Now().Add(-5 * time.Second).Unix()
		own.Instances[l.ID] = inst
		desc.Partitions[owned] = own
	})
	require.Equal(t, other, partitionOfMember(t, store, l.ID))

	// The heartbeat tombstones it, which gives that zone slot back.
	test.Poll(t, partitionLifecyclerWait, LEFT.String(), func() any {
		return readPartitionRing(t, store).Partitions[other].Instances[l.ID].State.String()
	})
	awaitPartitionState(t, store, other, PARTITION_NON_READY)

	// Its own member is untouched, and the ring resolves it back there.
	desc := readPartitionRing(t, store)
	own := desc.Partitions[owned].Instances[l.ID]
	assert.Equal(t, ACTIVE, own.State)
	assert.Equal(t, l.Addr, own.Addr)
	assert.Equal(t, owned, partitionOfMember(t, store, l.ID))
	assert.Equal(t, owned, l.PartitionID())

	// A reaper drops a tombstone on its own date, so later heartbeats leave it alone.
	tombstone := desc.Partitions[other].Instances[l.ID]
	awaitHeartbeats(t, l, 1)
	assert.Equal(t, tombstone, readPartitionRing(t, store).Partitions[other].Instances[l.ID])
}

// A failed auto-join leaves the member PENDING and retries.
func TestPartitionLifecycler_AFailedAutoJoinIsRetried(t *testing.T) {
	store := partitionLifecyclerStore(t)
	zone := partitionLifecyclerZones[0]

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	cfg.JoinAfter = 100 * time.Millisecond
	l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

	awaitPartitionMemberState(t, store, l.ID, PENDING)
	partition := l.PartitionID()

	// A DELETED partition with a live member fails every write for that member.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := desc.Partitions[partition]
		p.State = PARTITION_DELETED
		desc.Partitions[partition] = p
	})

	// The auto-join has run and failed by now, and the instance is still up.
	time.Sleep(cfg.JoinAfter + 3*cfg.HeartbeatPeriod)
	require.Equal(t, services.Running, l.State())
	require.NoError(t, l.FailureCase())
	require.Equal(t, PENDING, l.GetState())

	// With the partition back, the retry promotes the member.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[partition] = seededPartition(t, 0, PARTITION_NON_READY,
			map[string]InstanceDesc{l.ID: seededMember(l.ID, zone, PENDING)})
	})

	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	assert.Equal(t, services.Running, l.State())
	assert.NoError(t, l.FailureCase())
}

// The first heartbeat is jittered, so the fleet does not keep its starting phase.
func TestPartitionLifecycler_TheFirstHeartbeatIsJittered(t *testing.T) {
	t.Run("the wait is at least half a period and less than one", func(t *testing.T) {
		const period = time.Minute

		for range 100 {
			jitter := partitionHeartbeatJitter(period)
			assert.GreaterOrEqual(t, jitter, period/2)
			assert.Less(t, jitter, period)
		}
	})

	// A period too short to halve would leave nothing to pick from.
	t.Run("a period of one tick waits the period", func(t *testing.T) {
		assert.Equal(t, time.Duration(1), partitionHeartbeatJitter(1))
	})

	t.Run("the first heartbeat comes from the jitter, not the period", func(t *testing.T) {
		store := partitionLifecyclerStore(t)

		cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
		cfg.HeartbeatPeriod = time.Hour
		l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
		l.heartbeatJitter = func(time.Duration) time.Duration { return time.Millisecond }

		require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
		t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

		// A whole period away, so only the jittered first tick can deliver it.
		awaitHeartbeats(t, l, 1)
	})
}

// The heartbeat re-registers over a tombstone of its own member.
func TestPartitionLifecycler_HeartbeatReregistersOverItsOwnTombstone(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()

	// An operator forget, or another writer's removal, leaves a tombstone.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.RemoveMember(partition, l.ID, partitionLifecyclerRF, time.Now()))
	})
	require.Equal(t, LEFT, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].State)

	// It comes back into the partition it owns, in the state it was serving in.
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	assert.Equal(t, partition, partitionOfMember(t, store, l.ID))
}

// Readiness does not count a tombstone as a member that has to be healthy.
func TestPartitionLifecycler_ReadinessIgnoresTombstones(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.ReadinessCheckRingHealth = true
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	// A partition a scale-down left: tombstones with long-expired heartbeats.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		gone := seededMember("ingester-gone", partitionLifecyclerZones[1], LEFT)
		gone.Timestamp = time.Now().Add(-24 * time.Hour).Unix()
		desc.Partitions[FormatPartitionID(7)] = seededPartition(t, 7, PARTITION_NON_READY,
			map[string]InstanceDesc{"ingester-gone": gone})
	})

	test.Poll(t, partitionLifecyclerWait, true, func() any {
		return l.CheckReady(context.Background()) == nil
	})
}

// The join timer writes nothing for a member the ring already holds as serving.
func TestPartitionLifecycler_AutoJoinWritesNothingForAMemberAlreadyServing(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	partition := FormatPartitionID(0)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.JoinAfter = 100 * time.Millisecond
	cfg.HeartbeatPeriod = time.Hour // only the auto-join timer may write

	// Built before the ring is seeded, so the member can carry its address.
	l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		self := seededMember(l.ID, partitionLifecyclerZones[0], ACTIVE)
		self.Addr = l.Addr
		desc.Partitions[partition] = seededPartition(t, 0, PARTITION_NON_READY,
			map[string]InstanceDesc{l.ID: self})
	})

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
	require.Equal(t, ACTIVE, l.GetState())
	writes := store.writes()

	time.Sleep(cfg.JoinAfter + 300*time.Millisecond)
	assert.Equal(t, writes, store.writes(), "the join timer wrote the ring")
	assert.Equal(t, services.Running, l.State())
	assert.NoError(t, l.FailureCase())
}

func TestPartitionLifecycler_HeartbeatReregistersAfterTheRingIsLost(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()

	// The KV store goes away and comes back empty.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions = map[string]PartitionDesc{}
	})
	require.Equal(t, "missing", partitionMemberState(readPartitionRing(t, store), l.ID))

	// The next heartbeat puts it back in the partition it owns, with its tokens.
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	assert.Equal(t, partition, l.PartitionID())

	index, err := ParsePartitionID(partition)
	require.NoError(t, err)
	tokens, err := GeneratePartitionTokens(index)
	require.NoError(t, err)
	assert.Equal(t, []uint32(tokens), readPartitionRing(t, store).Partitions[partition].Tokens)
}

// startInTheSecondPartition starts an instance owning the second partition while
// the first holds its zone slot, with no token file to send it back.
func startInTheSecondPartition(t *testing.T, store kv.Client) *PartitionLifecycler {
	t.Helper()
	zone := partitionLifecyclerZones[0]

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		first := map[string]InstanceDesc{"held-a": seededMember("held-a", zone, ACTIVE)}
		second := map[string]InstanceDesc{}
		for _, peerZone := range partitionLifecyclerZones[1:] {
			first["first-"+peerZone] = seededMember("first-"+peerZone, peerZone, ACTIVE)
			second["second-"+peerZone] = seededMember("second-"+peerZone, peerZone, ACTIVE)
		}
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, first)
		desc.Partitions[FormatPartitionID(1)] = seededPartition(t, 1, PARTITION_NON_READY, second)
	})

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", zone)
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	require.Equal(t, FormatPartitionID(1), l.PartitionID())
	return l
}

// loseTheMemberAndFreeTheFirstPartition drops the instance's own membership and
// frees the first partition's slot in its zone, then waits for its heartbeats.
func loseTheMemberAndFreeTheFirstPartition(t *testing.T, store kv.Client, l *PartitionLifecycler) {
	t.Helper()

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		first := desc.Partitions[FormatPartitionID(0)]
		delete(first.Instances, "held-a")
		desc.Partitions[FormatPartitionID(0)] = first

		own := desc.Partitions[l.PartitionID()]
		delete(own.Instances, l.ID)
		desc.Partitions[l.PartitionID()] = own
	})
	require.Equal(t, "missing", partitionMemberState(readPartitionRing(t, store), l.ID))

	awaitHeartbeats(t, l, 3)
}

func TestPartitionLifecycler_HeartbeatRejoinsOnlyThePartitionItOwns(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	l := startInTheSecondPartition(t, store)
	partition := l.PartitionID()

	loseTheMemberAndFreeTheFirstPartition(t, store, l)

	// A free slot in a lower partition is not somewhere it may go.
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	assert.Equal(t, partition, l.PartitionID())

	desc := readPartitionRing(t, store)
	inst, inItsOwn := desc.Partitions[partition].Instances[l.ID]
	require.True(t, inItsOwn)
	assert.Equal(t, ACTIVE, inst.State)
	_, inTheFirst := desc.Partitions[FormatPartitionID(0)].Instances[l.ID]
	assert.False(t, inTheFirst)
}

func TestPartitionLifecycler_HeartbeatRejoinsItsOwnDrainingPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	l := startInTheSecondPartition(t, store)
	partition := l.PartitionID()

	// The operator drains this instance, which drains the partition it owns.
	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionState(t, store, partition, PARTITION_READONLY)
	require.Equal(t, PARTITION_ACTIVE, readPartitionRing(t, store).Partitions[FormatPartitionID(0)].State)

	loseTheMemberAndFreeTheFirstPartition(t, store, l)

	// A heartbeat may not carry the drain into a partition with a free slot.
	awaitPartitionMemberState(t, store, l.ID, READONLY)
	desc := readPartitionRing(t, store)
	assert.Equal(t, PARTITION_ACTIVE, desc.Partitions[FormatPartitionID(0)].State)
	assert.NotContains(t, desc.Partitions[FormatPartitionID(0)].Instances, l.ID)

	// Its own partition does take it back, still draining.
	assert.Equal(t, partition, l.PartitionID())
	assert.Equal(t, READONLY, desc.Partitions[partition].Instances[l.ID].State)
	assert.Equal(t, PARTITION_READONLY, desc.Partitions[partition].State)
	assert.NoError(t, l.CheckReady(context.Background()))
}

// A rejoin keeps the member's own state while another zone drains the partition.
func TestPartitionLifecycler_HeartbeatRejoinKeepsItsOwnStateWhileAnotherZoneDrains(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	l := startInTheSecondPartition(t, store)
	partition := l.PartitionID()

	// Another zone's member drains the partition this instance belongs to.
	draining := "second-" + partitionLifecyclerZones[1]
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.SetMemberState(partition, draining, READONLY, partitionLifecyclerRF, time.Now()))
	})
	awaitPartitionState(t, store, partition, PARTITION_READONLY)

	loseTheMemberAndFreeTheFirstPartition(t, store, l)

	// It comes back ACTIVE, and the partition stays drained.
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	desc := readPartitionRing(t, store)
	assert.Equal(t, partition, l.PartitionID())
	assert.Equal(t, ACTIVE, desc.Partitions[partition].Instances[l.ID].State)
	assert.Equal(t, PARTITION_READONLY, desc.Partitions[partition].State)
	assert.NotContains(t, desc.Partitions[FormatPartitionID(0)].Instances, l.ID)
}

// A rejoin keeps the time the ring first took this instance.
func TestPartitionLifecycler_HeartbeatRejoinKeepsTheRegisteredTimestamp(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	l := startInTheSecondPartition(t, store)
	partition := l.PartitionID()

	registered := readPartitionRing(t, store).Partitions[partition].Instances[l.ID].RegisteredTimestamp
	require.NotZero(t, registered)

	// A second, so a rejoin that stamps the clock again is a different value.
	time.Sleep(time.Second)
	loseTheMemberAndFreeTheFirstPartition(t, store, l)

	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	rejoined := readPartitionRing(t, store).Partitions[partition].Instances[l.ID]
	assert.Equal(t, registered, rejoined.RegisteredTimestamp)
	assert.Greater(t, rejoined.Timestamp, registered)
}

func TestPartitionLifecycler_CountersIgnoreTombstonesAndDeletedPartitions(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.RingConfig.HeartbeatTimeout = time.Second
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := desc.Partitions[l.PartitionID()]

		// An instance that stopped heartbeating: still in the ring, not up.
		stale := seededMember("ingester-stale", partitionLifecyclerZones[1], ACTIVE)
		stale.Timestamp = time.Now().Add(-time.Hour).Unix()
		p.Instances["ingester-stale"] = stale

		// A tombstone of an instance that left.
		p.Instances["ingester-gone"] = seededMember("ingester-gone", partitionLifecyclerZones[2], LEFT)
		desc.Partitions[l.PartitionID()] = p

		// A deleted partition's members went with it.
		desc.Partitions[FormatPartitionID(9)] = seededPartition(t, 9, PARTITION_DELETED, map[string]InstanceDesc{
			"ingester-deleted": seededMember("ingester-deleted", "zone-d", ACTIVE),
		})
	})

	// Only the zones with a live member outside a deleted partition are counted.
	test.Poll(t, partitionLifecyclerWait, true, func() any {
		return l.HealthyInstancesCount() == 1 &&
			l.ZonesCount() == 2 &&
			slices.Equal(l.Zones(), partitionLifecyclerZones[:2])
	})
}

func TestPartitionLifecycler_CheckReady(t *testing.T) {
	store := partitionLifecyclerStore(t)

	// An instance that is in the ring but has not finished joining.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"ingester-pending": seededMember("ingester-pending", partitionLifecyclerZones[1], PENDING),
		})
	})

	selfOnlyCfg := partitionLifecyclerTestConfig(store, "ingester-self-only", partitionLifecyclerZones[0])
	selfOnlyCfg.ReadinessCheckRingHealth = false
	selfOnly := startTestPartitionLifecycler(t, selfOnlyCfg, joinOnStartup, ACTIVE)

	ringHealthCfg := partitionLifecyclerTestConfig(store, "ingester-ring-health", partitionLifecyclerZones[2])
	ringHealthCfg.ReadinessCheckRingHealth = true
	ringHealth := startTestPartitionLifecycler(t, ringHealthCfg, joinOnStartup, ACTIVE)

	// The partition is not ACTIVE, and readiness must not wait for another zone.
	require.Equal(t, selfOnly.PartitionID(), ringHealth.PartitionID())
	require.Equal(t, PARTITION_NON_READY, readPartitionRing(t, store).Partitions[selfOnly.PartitionID()].State)

	assert.NoError(t, selfOnly.CheckReady(context.Background()))

	err := ringHealth.CheckReady(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), PENDING.String())

	// The min ready duration gates an instance that has passed its checks.
	waitCfg := partitionLifecyclerTestConfig(partitionLifecyclerStore(t), "ingester-wait", partitionLifecyclerZones[0])
	waitCfg.ReadinessCheckRingHealth = false
	waitCfg.MinReadyDuration = time.Hour
	wait := startTestPartitionLifecycler(t, waitCfg, joinOnStartup, ACTIVE)

	err = wait.CheckReady(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "after being ready")
}

// Readiness fails for an instance that is a member of nothing.
func TestPartitionLifecycler_ReadinessNeedsThisInstancesOwnMember(t *testing.T) {
	ready := map[string]InstanceDesc{}
	for _, zone := range partitionLifecyclerZones {
		ready["healthy-"+zone] = seededMember("healthy-"+zone, zone, ACTIVE)
	}

	cases := map[string]struct {
		ringHealth bool
		lose       func(*testing.T, *PartitionRingDesc, string, string)
	}{
		"the ring was emptied": {
			ringHealth: true,
			lose: func(_ *testing.T, desc *PartitionRingDesc, _, _ string) {
				// An emptied ring runs the ring-health loop over no members at all.
				desc.Partitions = map[string]PartitionDesc{}
			},
		},
		"its member is gone and the rest of the ring is healthy": {
			ringHealth: true,
			lose: func(t *testing.T, desc *PartitionRingDesc, partitionID, instanceID string) {
				p := desc.Partitions[partitionID]
				delete(p.Instances, instanceID)
				desc.Partitions[partitionID] = p
				desc.Partitions[FormatPartitionID(9)] = seededPartition(t, 9, PARTITION_ACTIVE, ready)
			},
		},
		"its member is gone and ring health is not checked": {
			ringHealth: false,
			lose: func(_ *testing.T, desc *PartitionRingDesc, partitionID, instanceID string) {
				p := desc.Partitions[partitionID]
				delete(p.Instances, instanceID)
				desc.Partitions[partitionID] = p
			},
		},
		"its partition was deleted while it is still a live member": {
			ringHealth: true,
			lose: func(_ *testing.T, desc *PartitionRingDesc, partitionID, _ string) {
				// The ring-health loop skips a DELETED partition, so only the check
				// on its own member can fail.
				p := desc.Partitions[partitionID]
				p.State, p.Tokens = PARTITION_DELETED, nil
				desc.Partitions[partitionID] = p
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerStore(t)

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.ReadinessCheckRingHealth = tc.ringHealth
			// No heartbeat may put the member back before readiness is checked.
			cfg.HeartbeatPeriod = time.Hour
			l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				tc.lose(t, desc, l.PartitionID(), l.ID)
			})

			err := l.CheckReady(context.Background())
			require.Error(t, err)
			assert.Contains(t, err.Error(), l.PartitionID())
		})
	}
}

func TestNewPartitionLifecycler_RejectsAConfigItCannotPlaceAMemberWith(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cases := map[string]struct {
		mutate func(*LifecyclerConfig)
		expect string
	}{
		"no instance ID": {
			mutate: func(cfg *LifecyclerConfig) { cfg.ID = "" },
			expect: "instance ID",
		},
		"no availability zone": {
			mutate: func(cfg *LifecyclerConfig) { cfg.Zone = "" },
			expect: "availability zone",
		},
		"no replication": {
			mutate: func(cfg *LifecyclerConfig) { cfg.RingConfig.ReplicationFactor = 0 },
			expect: "replication factor",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			tc.mutate(&cfg)

			l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
			require.Error(t, err)
			assert.Nil(t, l)
			assert.Contains(t, err.Error(), tc.expect)
		})
	}

	t.Run("valid", func(t *testing.T) {
		cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
		l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
		require.NoError(t, err)
		assert.NotNil(t, l)
	})
}

// Zone awareness off is allowed, with a warning saying how many unhealthy ingesters fail
// queries. With it on there is no warning.
func TestNewPartitionLifecycler_WarnsWithoutZoneAwareness(t *testing.T) {
	const warning = "zone awareness is disabled: queries fail once 2 or more ingesters are unhealthy, so they don't survive a zone outage"
	store := partitionLifecyclerStore(t)

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("zone awareness %t", enabled), func(t *testing.T) {
			logs := &concurrency.SyncBuffer{}
			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.RingConfig.ZoneAwarenessEnabled = enabled

			l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false,
				log.NewSyncLogger(log.NewLogfmtLogger(logs)), nil)
			require.NoError(t, err)
			assert.NotNil(t, l)
			if enabled {
				assert.NotContains(t, logs.String(), "zone awareness is disabled")
			} else {
				assert.Contains(t, logs.String(), warning)
			}
		})
	}
}

func TestPartitionLifecycler_RegistersMetricsAlongsideAnInstanceLifecycler(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	instanceStore, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	partitionCfg := partitionLifecyclerTestConfig(partitionLifecyclerStore(t), "ingester-a", partitionLifecyclerZones[0])
	instanceCfg := partitionCfg
	instanceCfg.RingConfig.KVStore.Mock = instanceStore

	// The same ring name in the same registry is the case that collides.
	instance, err := NewLifecycler(instanceCfg, &nopFlushTransferer{}, partitionRingName, ringKey, true, false, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NotNil(t, instance)

	partition, err := NewPartitionLifecycler(partitionCfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NotNil(t, partition)

	partition.metrics.observePartitionState(PARTITION_ACTIVE)

	// A pedantic registry rechecks every metric here.
	families, err := reg.Gather()
	require.NoError(t, err)

	names := make([]string, 0, len(families))
	for _, family := range families {
		names = append(names, family.GetName())
	}
	assert.Contains(t, names, "member_consul_heartbeats_total")
	assert.Contains(t, names, "member_partition_ring_heartbeats_total")
	assert.Contains(t, names, "member_partition_ring_heartbeat_failures_total")
	assert.Contains(t, names, "member_partition_ring_last_successful_heartbeat_timestamp_seconds")
	assert.Contains(t, names, "member_partition_ring_partition_state")
}

// errPartitionHeartbeatStoreDown is what a store that cannot be reached returns.
var errPartitionHeartbeatStoreDown = errors.New("the KV store is unreachable")

// partitionHeartbeatStore is a store whose compare-and-swaps can be made to
// fail, which is how a heartbeat that cannot reach the KV store behaves.
type partitionHeartbeatStore struct {
	kv.Client

	failing atomic.Bool
}

func (s *partitionHeartbeatStore) CAS(ctx context.Context, key string, f func(in any) (any, bool, error)) error {
	if s.failing.Load() {
		return errPartitionHeartbeatStoreDown
	}
	return s.Client.CAS(ctx, key, f)
}

// The heartbeat metrics separate a member whose heartbeat reaches the KV store
// from a live one whose heartbeat does not: the attempt counter moves either
// way, and only a heartbeat that leaves the entry current stamps the timestamp.
func TestPartitionLifecycler_HeartbeatMetricsFollowTheKVStore(t *testing.T) {
	store := &partitionHeartbeatStore{Client: partitionLifecyclerStore(t)}
	reg := prometheus.NewPedanticRegistry()

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	// The first heartbeat waits at least half a period, so a period this long
	// keeps the lifecycler's own loop out of the counts below.
	cfg.HeartbeatPeriod = time.Hour

	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

	// Registering is not a heartbeat, so there is no successful heartbeat yet.
	require.Zero(t, promtestutil.ToFloat64(l.metrics.heartbeats))
	require.Zero(t, promtestutil.ToFloat64(l.metrics.lastSuccessfulHeartbeat))

	before := float64(time.Now().Unix())
	l.heartbeat(context.Background())

	assert.Equal(t, float64(1), promtestutil.ToFloat64(l.metrics.heartbeats))
	assert.Zero(t, promtestutil.ToFloat64(l.metrics.heartbeatFailures))
	stamped := promtestutil.ToFloat64(l.metrics.lastSuccessfulHeartbeat)
	assert.GreaterOrEqual(t, stamped, before)

	store.failing.Store(true)
	// Put the store back before the lifecycler shuts down, so the shutdown is not
	// fighting a dead store as well.
	defer store.failing.Store(false)

	l.heartbeat(context.Background())

	assert.Equal(t, float64(2), promtestutil.ToFloat64(l.metrics.heartbeats))
	assert.Equal(t, float64(1), promtestutil.ToFloat64(l.metrics.heartbeatFailures))
	assert.Equal(t, stamped, promtestutil.ToFloat64(l.metrics.lastSuccessfulHeartbeat))
}

// A shutdown heartbeat that finds its membership already gone writes nothing and
// leaves no entry behind, so it stamps no success even though the store answered.
func TestPartitionLifecycler_AHeartbeatThatLeavesNoEntryStampsNoSuccess(t *testing.T) {
	store := partitionLifecyclerStore(t)
	reg := prometheus.NewPedanticRegistry()

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	// No heartbeat may run between the forget and the call below.
	cfg.HeartbeatPeriod = time.Hour

	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)

	// An operator forgets the member while the instance is still running.
	partition := l.PartitionID()
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.RemoveMember(partition, l.ID, partitionLifecyclerRF, time.Now()))
	})

	// False is what the shutdown heartbeat passes: a membership that is gone is
	// left gone.
	_, err = l.updateRing(context.Background(), false)
	require.NoError(t, err)

	assert.Zero(t, promtestutil.ToFloat64(l.metrics.lastSuccessfulHeartbeat))
	assert.Zero(t, promtestutil.ToFloat64(l.metrics.heartbeatFailures))
}

func TestPartitionLifecycler_ThePartitionStateGaugeFollowsItsPartition(t *testing.T) {
	store := partitionLifecyclerStore(t)
	reg := prometheus.NewPedanticRegistry()

	// One zone of the three a partition needs, so it starts short of writes.
	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)

	gauge := func(state PartitionState) float64 {
		return promtestutil.ToFloat64(l.metrics.partitionState.WithLabelValues(state.String()))
	}
	test.Poll(t, partitionLifecyclerWait, float64(1), func() any { return gauge(PARTITION_NON_READY) })
	assert.Equal(t, float64(0), gauge(PARTITION_READONLY))

	// Draining moves the gauge with it, and leaves exactly one state set.
	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	test.Poll(t, partitionLifecyclerWait, float64(1), func() any { return gauge(PARTITION_READONLY) })
	assert.Equal(t, float64(0), gauge(PARTITION_NON_READY))
}

func TestPartitionLifecycler_ThePartitionStateGaugeClearsWhenThePartitionIsGone(t *testing.T) {
	store := partitionLifecyclerStore(t)
	reg := prometheus.NewPedanticRegistry()

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	// The final sleep is the window the shutdown heartbeats run in.
	cfg.FinalSleep = time.Second
	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)

	gauge := func(state PartitionState) float64 {
		return promtestutil.ToFloat64(l.metrics.partitionState.WithLabelValues(state.String()))
	}
	test.Poll(t, partitionLifecyclerWait, float64(1), func() any { return gauge(PARTITION_NON_READY) })

	emptyTheRingDuringShutdown(t, store, l)

	// Every series goes to zero, because the partition is not in the ring.
	for _, name := range PartitionState_name {
		assert.Equalf(t, float64(0), promtestutil.ToFloat64(l.metrics.partitionState.WithLabelValues(name)), "state %s", name)
	}
}

func TestPartitionLifecycler_RenewTokensDoesNothing(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	before := readPartitionRing(t, store).Partitions[l.PartitionID()].Tokens
	require.NotEmpty(t, before)

	// A partition's tokens are its identity, so there is nothing to renew.
	l.RenewTokens(1, context.Background())

	assert.Equal(t, before, readPartitionRing(t, store).Partitions[l.PartitionID()].Tokens)
	assert.Equal(t, ACTIVE, l.GetState())
}

// A failed auto-join is retried a heartbeat period later, or after a floor.
func TestPartitionLifecycler_AFailedAutoJoinWaitsBeforeRetrying(t *testing.T) {
	for name, tc := range map[string]struct {
		heartbeatPeriod time.Duration
		want            time.Duration
	}{
		"one heartbeat period":            {heartbeatPeriod: 15 * time.Second, want: 15 * time.Second},
		"a floor when heartbeats are off": {heartbeatPeriod: 0, want: partitionAutoJoinMinRetryPeriod},
		"a floor for a negative period":   {heartbeatPeriod: -time.Second, want: partitionAutoJoinMinRetryPeriod},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, partitionAutoJoinRetryPeriod(tc.heartbeatPeriod))
		})
	}
}

// A saved state an instance cannot come back in is ignored, and it joins ACTIVE.
func TestPartitionLifecycler_IgnoresASavedStateItCannotComeBackIn(t *testing.T) {
	for _, saved := range []InstanceState{LEAVING, PENDING, JOINING, LEFT} {
		t.Run(saved.String(), func(t *testing.T) {
			store := partitionLifecyclerStore(t)

			path := filepath.Join(t.TempDir(), "tokens.json")
			require.NoError(t, TokenFile{PreviousState: saved, PartitionID: FormatPartitionID(0)}.StoreToFile(path))

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.TokensFilePath = path
			l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
			assert.Equal(t, FormatPartitionID(0), l.PartitionID())

			stored, err := LoadTokenFile(path)
			require.NoError(t, err)
			assert.Equal(t, ACTIVE, stored.PreviousState)
		})
	}
}

// A disallowed state change is refused and writes nothing.
func TestPartitionLifecycler_DisallowedTransitionsAreRefusedAndWriteNothing(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	// Only ChangeState may write.
	cfg.HeartbeatPeriod = time.Hour
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	partition := l.PartitionID()
	before := readPartitionRing(t, store).Partitions[partition].Instances[l.ID]

	for _, state := range []InstanceState{PENDING, JOINING, LEFT} {
		err := l.ChangeState(context.Background(), state)
		require.Errorf(t, err, "ACTIVE -> %s", state)
		assert.Contains(t, err.Error(), "disallowed")
		assert.Equal(t, ACTIVE, l.GetState())
		assert.Equal(t, before, readPartitionRing(t, store).Partitions[partition].Instances[l.ID])
	}

	for _, tc := range []struct {
		from, to InstanceState
		want     bool
	}{
		{PENDING, ACTIVE, true}, {PENDING, READONLY, true}, {PENDING, LEAVING, true},
		{PENDING, JOINING, false}, {PENDING, LEFT, false}, {PENDING, PENDING, false},
		{ACTIVE, LEAVING, true}, {ACTIVE, READONLY, true},
		{ACTIVE, PENDING, false}, {ACTIVE, JOINING, false}, {ACTIVE, ACTIVE, false}, {ACTIVE, LEFT, false},
		{READONLY, ACTIVE, true}, {READONLY, LEAVING, true},
		{READONLY, PENDING, false}, {READONLY, READONLY, false}, {READONLY, LEFT, false},
		{LEAVING, ACTIVE, false}, {LEAVING, LEAVING, false}, {LEAVING, READONLY, false},
		{JOINING, ACTIVE, false}, {LEFT, ACTIVE, false},
	} {
		assert.Equalf(t, tc.want, partitionMemberTransitionAllowed(tc.from, tc.to), "%s -> %s", tc.from, tc.to)
	}
}

func TestPartitionLifecycler_RefusesTheMemberlistKVStore(t *testing.T) {
	// Spelled out, so a typo in the production constants fails this test.
	const (
		memberlistStore = "memberlist"
		multiStore      = "multi"
		consulStore     = "consul"
		etcdStore       = "etcd"
		dynamodbStore   = "dynamodb"
	)
	for _, tc := range []struct {
		name, store, primary, secondary string
		refused                         bool
	}{
		{name: "memberlist", store: memberlistStore, refused: true},
		{name: "multi with a memberlist primary", store: multiStore, primary: memberlistStore, secondary: consulStore, refused: true},
		{name: "multi with a memberlist secondary", store: multiStore, primary: consulStore, secondary: memberlistStore, refused: true},
		{name: "consul", store: consulStore},
		{name: "etcd", store: etcdStore},
		{name: "dynamodb", store: dynamodbStore},
		{name: "multi without memberlist", store: multiStore, primary: consulStore, secondary: etcdStore},
		// The multi fields only mean something when the store is multi.
		{name: "consul with a leftover memberlist multi primary", store: consulStore, primary: memberlistStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(nil, "ingester-1", "zone-a")
			cfg.RingConfig.KVStore.Store = tc.store
			cfg.RingConfig.KVStore.Multi.Primary = tc.primary
			cfg.RingConfig.KVStore.Multi.Secondary = tc.secondary

			err := validatePartitionLifecyclerConfig(cfg)
			if !tc.refused {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "memberlist")

			// The constructor runs the same check before it builds a KV client.
			l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
			require.ErrorContains(t, err, "memberlist")
			require.Nil(t, l)
		})
	}
}

// partitionRecordingLogger keeps the lines logged to it.
type partitionRecordingLogger struct {
	mtx   sync.Mutex
	lines []string
}

func (l *partitionRecordingLogger) Log(keyvals ...any) error {
	parts := make([]string, 0, len(keyvals))
	for _, keyval := range keyvals {
		parts = append(parts, fmt.Sprint(keyval))
	}

	l.mtx.Lock()
	defer l.mtx.Unlock()

	l.lines = append(l.lines, strings.Join(parts, " "))
	return nil
}

// matching returns the recorded lines holding the given substring.
func (l *partitionRecordingLogger) matching(substring string) []string {
	l.mtx.Lock()
	defer l.mtx.Unlock()

	var found []string
	for _, line := range l.lines {
		if strings.Contains(line, substring) {
			found = append(found, line)
		}
	}
	return found
}

// partitionRestoredStates are the states a member comes back in unchanged, with
// the partition state its members put the partition in.
var partitionRestoredStates = []struct {
	member    InstanceState
	partition PartitionState
}{
	{member: ACTIVE, partition: PARTITION_ACTIVE},
	{member: READONLY, partition: PARTITION_READONLY},
	{member: PENDING, partition: PARTITION_ACTIVE},
}

// A restart at the same address writes a fresh heartbeat, so the member reads
// healthy without waiting for its first one.
func TestPartitionLifecycler_RestartAtTheSameAddressWritesAFreshHeartbeat(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		for _, tc := range partitionRestoredStates {
			t.Run(backend.name+"/"+tc.member.String(), func(t *testing.T) {
				store := partitionLifecyclerGuard(t, backend.store(t))
				partition := FormatPartitionID(0)

				cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
				cfg.UnregisterOnShutdown = false
				// Only the startup write may write.
				cfg.HeartbeatPeriod = time.Hour

				// Built before the ring is seeded, so the member can carry its address.
				l := newTestPartitionLifecycler(t, cfg, joinOnRequest)

				// The ring as a crash leaves it: last heard from too long ago.
				crashed := seededMember(l.ID, partitionLifecyclerZones[0], tc.member)
				crashed.Addr = l.Addr
				crashed.Timestamp = time.Now().Add(-time.Hour).Unix()
				mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
					desc.Partitions[partition] = seededPartition(t, 0, tc.partition, map[string]InstanceDesc{
						l.ID:         crashed,
						"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], tc.member),
						"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], tc.member),
					})
				})

				require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
				t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

				require.Equal(t, partition, l.PartitionID())
				require.Equal(t, tc.member, l.GetState())

				restarted := readPartitionRing(t, store).Partitions[partition].Instances[l.ID]
				assert.Greater(t, restarted.Timestamp, crashed.Timestamp, "the startup write left the stored member alone")
				assert.True(t, restarted.IsHeartbeatHealthy(cfg.RingConfig.HeartbeatTimeout, time.Now()))
			})
		}
	}
}

// A stored member timestamp at or past the clock leaves the startup write nothing to do.
func TestPartitionLifecycler_RestartWritesNothingWhenTheStoredEntryIsAheadOfTheClock(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			const instanceID = "ingester-a"
			ownID := FormatPartitionID(0)

			store := partitionLifecyclerGuard(t, backend.store(t))

			path := filepath.Join(t.TempDir(), "tokens.json")
			require.NoError(t, TokenFile{PartitionID: ownID, PreviousState: ACTIVE}.StoreToFile(path))

			cfg := partitionLifecyclerTestConfig(store, instanceID, partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = false
			cfg.TokensFilePath = path
			// Only the startup write may write.
			cfg.HeartbeatPeriod = time.Hour

			// Built before the ring is seeded, so the member can carry its address.
			l := newTestPartitionLifecycler(t, cfg, joinOnRequest)

			// A clock stepped back, or state changes inside one second, leaves this.
			self := seededMember(l.ID, partitionLifecyclerZones[0], ACTIVE)
			self.Addr = l.Addr
			self.Timestamp = time.Now().Add(2 * time.Minute).Unix()
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				desc.Partitions[ownID] = seededPartition(t, 0, PARTITION_ACTIVE, map[string]InstanceDesc{
					instanceID:   self,
					"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
					"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
				})
			})
			before := readPartitionRing(t, store)

			require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
			t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

			assert.Equal(t, ownID, l.PartitionID())
			assert.Equal(t, ACTIVE, l.GetState())
			assert.Equal(t, before, readPartitionRing(t, store))
		})
	}
}

// A restart with a stray entry stamped later writes a fresh heartbeat and
// leaves the stray entry for the first heartbeat to remove.
func TestPartitionLifecycler_RestartWithAStrayEntryWritesAFreshHeartbeat(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			const instanceID = "ingester-a"
			ownID, strayID := FormatPartitionID(0), FormatPartitionID(1)

			store := partitionLifecyclerGuard(t, backend.store(t))

			path := filepath.Join(t.TempDir(), "tokens.json")
			require.NoError(t, TokenFile{PartitionID: ownID, PreviousState: ACTIVE}.StoreToFile(path))

			cfg := partitionLifecyclerTestConfig(store, instanceID, partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = false
			cfg.TokensFilePath = path
			// Only the startup write may write.
			cfg.HeartbeatPeriod = time.Hour

			// Built before the ring is seeded, so the member can carry its address.
			l := newTestPartitionLifecycler(t, cfg, joinOnRequest)

			own := seededMember(l.ID, partitionLifecyclerZones[0], ACTIVE)
			own.Addr = l.Addr
			own.Timestamp = time.Now().Add(-time.Hour).Unix()
			stray := own
			stray.Timestamp = own.Timestamp + 60
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				desc.Partitions[ownID] = seededPartition(t, 0, PARTITION_ACTIVE, map[string]InstanceDesc{
					instanceID:   own,
					"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
					"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
				})
				desc.Partitions[strayID] = seededPartition(t, 1, PARTITION_NON_READY,
					map[string]InstanceDesc{instanceID: stray})
			})

			require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
			t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

			assert.Equal(t, ownID, l.PartitionID())
			assert.Equal(t, ACTIVE, l.GetState())

			after := readPartitionRing(t, store)
			restarted := after.Partitions[ownID].Instances[l.ID]
			assert.Greater(t, restarted.Timestamp, own.Timestamp)
			assert.True(t, restarted.IsHeartbeatHealthy(cfg.RingConfig.HeartbeatTimeout, time.Now()))
			assert.Equal(t, stray.Timestamp, after.Partitions[strayID].Instances[l.ID].Timestamp)
		})
	}
}

// A heartbeat whose member the ring stamped past the clock writes nothing.
func TestPartitionLifecycler_HeartbeatWritesNothingWhenTheMemberIsAheadOfTheClock(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))
			partition := FormatPartitionID(0)

			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				desc.Partitions[partition] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
					"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
					"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
				})
			})

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = false
			// Off, so the only heartbeat is the one this test makes.
			cfg.HeartbeatPeriod = 0
			l := startTestPartitionLifecycler(t, cfg, joinOnRequest, ACTIVE)
			require.Equal(t, partition, l.PartitionID())

			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				p := desc.Partitions[partition]
				inst := p.Instances[l.ID]
				inst.Timestamp = time.Now().Add(2 * time.Minute).Unix()
				p.Instances[l.ID] = inst
				desc.Partitions[partition] = p
			})
			before := readPartitionRing(t, store)

			_, err := l.updateRing(context.Background(), true)
			require.NoError(t, err)
			assert.Equal(t, before, readPartitionRing(t, store))
		})
	}
}

// partitionSkippedHeartbeatPeriod is long enough that only the tests heartbeat.
const partitionSkippedHeartbeatPeriod = time.Minute

// partitionSkippedHeartbeatTimeout is several periods long, so a lead can sit
// between the two.
const partitionSkippedHeartbeatTimeout = 10 * partitionSkippedHeartbeatPeriod

// partitionSkippedHeartbeatMsg is the line a skipped heartbeat logs.
const partitionSkippedHeartbeatMsg = "stored heartbeat is ahead of the clock"

// startPartitionLifecyclerForSkippedHeartbeats starts a lifecycler with the given
// heartbeat timeout, in a partition holding the other zones, with the lines it logs.
func startPartitionLifecyclerForSkippedHeartbeats(t *testing.T, store kv.Client, timeout time.Duration) (*PartitionLifecycler, *partitionRecordingLogger) {
	t.Helper()

	logger := &partitionRecordingLogger{}
	partition := FormatPartitionID(0)

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[partition] = seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
			"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
			"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
		})
	})

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = false
	cfg.HeartbeatPeriod = partitionSkippedHeartbeatPeriod
	cfg.RingConfig.HeartbeatTimeout = timeout

	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, false, false, logger, nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
	awaitPartitionMemberState(t, store, l.ID, PENDING)
	require.Equal(t, partition, l.PartitionID())

	return l, logger
}

// stampPartitionMemberAheadOfTheClock stamps the member's stored timestamp ahead of the clock.
func stampPartitionMemberAheadOfTheClock(t *testing.T, store kv.Client, l *PartitionLifecycler, ahead time.Duration) {
	t.Helper()

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := desc.Partitions[l.PartitionID()]
		inst := p.Instances[l.ID]
		inst.Timestamp = time.Now().Add(ahead).Unix()
		p.Instances[l.ID] = inst
		desc.Partitions[l.PartitionID()] = p
	})
}

// changePartitionMemberStateRepeatedly writes the member's own state back and
// forth, which stamps it a second later on every change.
func changePartitionMemberStateRepeatedly(t *testing.T, l *PartitionLifecycler, changes int) {
	t.Helper()

	for i := range changes {
		state := ACTIVE
		if i%2 == 1 {
			state = PENDING
		}
		err := l.KVStore.CAS(context.Background(), l.RingKey, func(in any) (any, bool, error) {
			return l.casMemberState(partitionRingDescFrom(in), l.PartitionID(), state, time.Now())
		})
		require.NoError(t, err)
	}
}

// partitionMemberLead returns how far the member's stored timestamp is ahead.
func partitionMemberLead(t *testing.T, store kv.Client, l *PartitionLifecycler) time.Duration {
	t.Helper()

	_, inst, err := readPartitionRing(t, store).member(l.PartitionID(), l.ID)
	require.NoError(t, err)
	return time.Duration(inst.Timestamp-time.Now().Unix()) * time.Second
}

// A skipped heartbeat is logged only when the lead is past a heartbeat timeout.
func TestPartitionLifecycler_AHeartbeatSkippedForAClockStepBackIsLogged(t *testing.T) {
	for name, tc := range map[string]struct {
		timeout  time.Duration
		ahead    time.Duration
		wantWarn bool
	}{
		"a state change in flight stamped the member seconds ahead": {timeout: partitionSkippedHeartbeatTimeout, ahead: 10 * time.Second},
		"the lead is past a period and short of the timeout":        {timeout: partitionSkippedHeartbeatTimeout, ahead: 2 * partitionSkippedHeartbeatPeriod},
		"the clock stepped back further than a whole timeout":       {timeout: partitionSkippedHeartbeatTimeout, ahead: 2 * partitionSkippedHeartbeatTimeout, wantWarn: true},
		"the timeout is zero and the lead is short of a period":     {timeout: 0, ahead: 10 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerGuardedStore(t)
			l, logger := startPartitionLifecyclerForSkippedHeartbeats(t, store, tc.timeout)

			stampPartitionMemberAheadOfTheClock(t, store, l, tc.ahead)
			before := readPartitionRing(t, store)

			_, err := l.updateRing(context.Background(), true)
			require.NoError(t, err)
			assert.Equal(t, before, readPartitionRing(t, store))

			skipped := logger.matching(partitionSkippedHeartbeatMsg)
			if !tc.wantWarn {
				assert.Empty(t, skipped)
				return
			}
			require.Len(t, skipped, 1)
			assert.Contains(t, skipped[0], "level warn")
			assert.Contains(t, skipped[0], "partition "+l.PartitionID())
		})
	}
}

// A lead an instance's own state changes left, short of the heartbeat timeout,
// is not logged.
func TestPartitionLifecycler_AHeartbeatSkippedBehindItsOwnStateChangesIsNotLogged(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	l, logger := startPartitionLifecyclerForSkippedHeartbeats(t, store, partitionSkippedHeartbeatTimeout)

	// Two changes per second of the period, so the lead ends up past a whole one.
	changePartitionMemberStateRepeatedly(t, l, 2*int(partitionSkippedHeartbeatPeriod/time.Second))
	lead := partitionMemberLead(t, store, l)
	require.Greater(t, lead, partitionSkippedHeartbeatPeriod)
	require.Less(t, lead, partitionSkippedHeartbeatTimeout)

	before := readPartitionRing(t, store)
	_, err := l.updateRing(context.Background(), true)
	require.NoError(t, err)
	assert.Equal(t, before, readPartitionRing(t, store))

	assert.Empty(t, logger.matching(partitionSkippedHeartbeatMsg))
}

// An instance forgotten before it is stopped reports at info and writes nothing.
func TestPartitionLifecycler_AForgottenMemberStopsCleanlyAndWritesNothing(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))
			logger := &partitionRecordingLogger{}

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = true
			// No heartbeat may run between the forget and the shutdown.
			cfg.HeartbeatPeriod = time.Hour

			l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, logger, nil)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
			awaitPartitionMemberState(t, store, l.ID, ACTIVE)
			partition := l.PartitionID()

			// An operator forgets the member while the instance is still running.
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				require.NoError(t, desc.RemoveMember(partition, l.ID, partitionLifecyclerRF, time.Now()))
			})
			forgotten := readPartitionRing(t, store).Partitions[partition].Instances[l.ID]
			require.Equal(t, LEFT, forgotten.State)

			require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

			refused := logger.matching("failed to set state to LEAVING")
			require.Len(t, refused, 1)
			assert.Contains(t, refused[0], "level info")
			assert.Empty(t, logger.matching("level error"))

			// Nothing was left to remove, so the shutdown says so rather than announcing a removal.
			assert.Empty(t, logger.matching("instance removed from the partition ring"))
			assert.Len(t, logger.matching("nothing to unregister"), 1)

			// The tombstone is left exactly as the forget wrote it, so nothing restamps
			// it past its reaping window.
			assert.Equal(t, forgotten, readPartitionRing(t, store).Partitions[partition].Instances[l.ID])
		})
	}
}

// A shutdown that does remove the member still announces it.
func TestPartitionLifecycler_AStopThatRemovesTheMemberAnnouncesIt(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	logger := &partitionRecordingLogger{}

	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	cfg.UnregisterOnShutdown = true

	l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, logger, nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	partition := l.PartitionID()

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	assert.Len(t, logger.matching("instance removed from the partition ring"), 1)
	assert.Equal(t, LEFT, readPartitionRing(t, store).Partitions[partition].Instances[l.ID].State)
}

// forgetBeforeTheWrite lands an operator forget inside one armed compare-and-swap,
// between the callback's read of the ring and the swap that retries for real.
type forgetBeforeTheWrite struct {
	kv.Client
	t *testing.T

	mtx        sync.Mutex
	skip       int
	armed      bool
	instanceID string
	partition  string
}

func (s *forgetBeforeTheWrite) CAS(ctx context.Context, key string, f func(in any) (any, bool, error)) error {
	s.mtx.Lock()
	fire := false
	if s.armed {
		if s.skip > 0 {
			s.skip--
		} else {
			s.armed = false
			fire = true
		}
	}
	s.mtx.Unlock()

	if fire {
		in, err := s.Get(ctx, key)
		require.NoError(s.t, err)
		_, _, _ = f(in)

		require.NoError(s.t, s.Client.CAS(ctx, key, func(in any) (any, bool, error) {
			desc := partitionRingDescFrom(in)
			require.NoError(s.t, desc.RemoveMember(s.partition, s.instanceID, partitionLifecyclerRF, time.Now()))
			return desc, true, nil
		}))
	}
	return s.Client.CAS(ctx, key, f)
}

// A forget landing inside the unregister swap leaves the stop nothing to remove or announce.
func TestPartitionLifecycler_AForgetDuringTheStopSwapAnnouncesNoRemoval(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			base := backend.store(t)
			store := &forgetBeforeTheWrite{Client: base, t: t}
			logger := &partitionRecordingLogger{}

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = true
			// No heartbeat, so the stop's two swaps are the only ones left to arm.
			cfg.HeartbeatPeriod = time.Hour

			l, err := NewPartitionLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, partitionRingKey, true, false, logger, nil)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
			awaitPartitionMemberState(t, base, l.ID, ACTIVE)

			// Skip one: the LEAVING swap goes through and the unregister swap is raced.
			store.mtx.Lock()
			store.armed, store.skip = true, 1
			store.instanceID, store.partition = l.ID, l.PartitionID()
			store.mtx.Unlock()

			require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

			assert.Len(t, logger.matching("nothing to unregister"), 1)
			assert.Empty(t, logger.matching("instance removed from the partition ring"))
		})
	}
}

func TestPartitionLifecycler_WriteMemberStateOnlyWritesARealChange(t *testing.T) {
	store := partitionLifecyclerStore(t)
	cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
	l := newTestPartitionLifecycler(t, cfg, joinOnRequest)

	partition := FormatPartitionID(0)
	now := time.Now()

	// Every zone covered by an ACTIVE member.
	build := func(t *testing.T, state PartitionState) *PartitionRingDesc {
		t.Helper()

		desc := NewPartitionRingDesc()
		desc.Partitions[partition] = seededPartition(t, 0, state, map[string]InstanceDesc{
			l.ID:         seededMember(l.ID, partitionLifecyclerZones[0], ACTIVE),
			"ingester-b": seededMember("ingester-b", partitionLifecyclerZones[1], ACTIVE),
			"ingester-c": seededMember("ingester-c", partitionLifecyclerZones[2], ACTIVE),
		})
		return desc
	}

	t.Run("the state the ring already holds writes nothing", func(t *testing.T) {
		desc := build(t, PARTITION_ACTIVE)
		before := desc.Clone().(*PartitionRingDesc)

		changed, err := l.writeMemberState(desc, partition, ACTIVE, now)
		require.NoError(t, err)
		assert.False(t, changed)
		assert.Equal(t, before, desc)
	})

	t.Run("a partition out of step with its members is reconciled", func(t *testing.T) {
		desc := build(t, PARTITION_NON_READY)

		changed, err := l.writeMemberState(desc, partition, ACTIVE, now)
		require.NoError(t, err)
		assert.True(t, changed)
		assert.Equal(t, PARTITION_ACTIVE, desc.Partitions[partition].State)
	})

	t.Run("a new state is written", func(t *testing.T) {
		desc := build(t, PARTITION_ACTIVE)

		changed, err := l.writeMemberState(desc, partition, LEAVING, now)
		require.NoError(t, err)
		assert.True(t, changed)
		assert.Equal(t, LEAVING, desc.Partitions[partition].Instances[l.ID].State)
	})

	for _, tc := range []struct {
		name string
		to   func(desc *PartitionRingDesc)
	}{
		{
			name: "a tombstone",
			to: func(desc *PartitionRingDesc) {
				require.NoError(t, desc.RemoveMember(partition, l.ID, partitionLifecyclerRF, now))
			},
		},
		{
			name: "a member that is gone",
			to: func(desc *PartitionRingDesc) {
				p := desc.Partitions[partition]
				delete(p.Instances, l.ID)
				desc.Partitions[partition] = p
			},
		},
		{
			name: "a deleted partition",
			to: func(desc *PartitionRingDesc) {
				p := desc.Partitions[partition]
				p.State = PARTITION_DELETED
				desc.Partitions[partition] = p
			},
		},
		{
			name: "a partition that is gone",
			to: func(desc *PartitionRingDesc) {
				delete(desc.Partitions, partition)
			},
		},
	} {
		t.Run(tc.name+" has no state to change", func(t *testing.T) {
			desc := build(t, PARTITION_ACTIVE)
			tc.to(desc)
			before := desc.Clone().(*PartitionRingDesc)

			changed, err := l.writeMemberState(desc, partition, LEAVING, now)
			require.ErrorIs(t, err, errPartitionMemberNotLive)
			assert.False(t, changed)
			assert.Equal(t, before, desc)
		})
	}
}

// A state change the ring already holds writes nothing.
func TestPartitionLifecycler_AStateChangeTheRingAlreadyHoldsWritesNothing(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))

			cfg := partitionLifecyclerTestConfig(store, "ingester-a", partitionLifecyclerZones[0])
			cfg.UnregisterOnShutdown = false
			// Only the state change may write.
			cfg.HeartbeatPeriod = time.Hour
			l := startTestPartitionLifecycler(t, cfg, joinOnRequest, ACTIVE)
			partition := l.PartitionID()

			// Something else moved the member on first.
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				require.NoError(t, desc.SetMemberState(partition, l.ID, LEAVING, partitionLifecyclerRF, time.Now()))
			})
			before := readPartitionRing(t, store).Partitions[partition]

			require.NoError(t, l.ChangeState(context.Background(), LEAVING))
			assert.Equal(t, LEAVING, l.GetState())
			assert.Equal(t, before, readPartitionRing(t, store).Partitions[partition])
		})
	}
}

package ring

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	shardUtil "github.com/cortexproject/cortex/pkg/ring/shard"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/test"
)

const (
	// partitionRingShuffleRF is the replication factor, and so the zones a partition spans.
	partitionRingShuffleRF = 3

	// partitionRingShuffleTenant is the identifier a test shards for when it needs only one.
	partitionRingShuffleTenant = "tenant-1"

	// partitionRingShuffleSize is a shard size of one partition at this replication factor.
	partitionRingShuffleSize = partitionRingShuffleRF
)

// partitionRingShuffleSpecs returns count ACTIVE partitions, each with one member per
// zone and one token, spread over the whole token space with token 0 left free.
func partitionRingShuffleSpecs(count int, stateTimestamp, heartbeat time.Time) []partitionRingSpec {
	specs := make([]partitionRingSpec, 0, count)
	for i := range count {
		id := fmt.Sprintf("p-%d", i)

		members := partitionRingThreeZoneMembers(id)
		for m := range members {
			members[m].heartbeat = heartbeat
		}

		specs = append(specs, partitionRingSpec{
			id:             id,
			state:          PARTITION_ACTIVE,
			tokens:         []uint32{uint32(uint64(i)*(1<<32)/uint64(count)) + 1},
			members:        members,
			stateTimestamp: stateTimestamp,
		})
	}
	return specs
}

// partitionRingSetState returns the specs with the given partition's state replaced.
func partitionRingSetState(specs []partitionRingSpec, id string, state PartitionState) []partitionRingSpec {
	out := slices.Clone(specs)
	for i := range out {
		if out[i].id == id {
			out[i].state = state
		}
	}
	return out
}

// partitionRingFromDesc builds an unstarted ring and drives desc through updateRingState.
func partitionRingFromDesc(t *testing.T, cfg Config, desc *PartitionRingDesc) *PartitionRing {
	t.Helper()

	if cfg.ReplicationFactor == 0 {
		cfg.ReplicationFactor = partitionRingShuffleRF
	}
	inmem, closer := consul.NewInMemoryClient(GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })

	r, err := NewPartitionRingWithStoreClientAndStrategy(cfg, partitionRingName, partitionRingKey, inmem, NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
	require.NoError(t, err)
	r.updateRingState(desc)
	return r
}

// partitionRingSubring asserts a shuffle-shard result is a partition ring and returns it.
func partitionRingSubring(t *testing.T, rr ReadRing) *PartitionRing {
	t.Helper()

	sub, ok := rr.(*PartitionRing)
	require.True(t, ok, "shuffle sharding the partition ring must return a partition ring")
	return sub
}

// partitionRingShardIDs returns the sorted IDs of the partitions a subring holds.
func partitionRingShardIDs(t *testing.T, rr ReadRing) []string {
	t.Helper()

	sub := partitionRingSubring(t, rr)
	sub.mtx.RLock()
	defer sub.mtx.RUnlock()

	ids := make([]string, 0, len(sub.partitions))
	for id := range sub.partitions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// partitionRingActiveIDs returns the sorted IDs of the ACTIVE partitions a
// subring holds, which with no lookback are the ones counting towards its size.
func partitionRingActiveIDs(t *testing.T, rr ReadRing) []string {
	t.Helper()

	sub := partitionRingSubring(t, rr)
	sub.mtx.RLock()
	defer sub.mtx.RUnlock()

	ids := make([]string, 0, len(sub.partitions))
	for id, p := range sub.partitions {
		if p.state == PARTITION_ACTIVE {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// partitionRingShardMemberIDs returns the sorted instance IDs a subring holds for a partition.
func partitionRingShardMemberIDs(t *testing.T, rr ReadRing, partitionID string) []string {
	t.Helper()

	sub := partitionRingSubring(t, rr)
	sub.mtx.RLock()
	defer sub.mtx.RUnlock()

	p, ok := sub.partitions[partitionID]
	require.Truef(t, ok, "partition %s is not in the subring", partitionID)

	ids := make([]string, 0, len(p.members))
	for _, m := range p.members {
		ids = append(ids, m.instanceID)
	}
	slices.Sort(ids)
	return ids
}

// partitionRingFirstDraw returns the first value the selection's generator draws for the
// identifier, so a test can place a token the walk reaches first.
func partitionRingFirstDraw(identifier string) uint32 {
	return rand.New(rand.NewSource(shardUtil.ShuffleShardSeed(identifier, ""))).Uint32()
}

// partitionRingSorted returns the given IDs sorted, to compare against a shard.
func partitionRingSorted(ids ...string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}

// TestPartitionRing_ShuffleShard_Stability checks the same identifier and size select the
// same partitions.
func TestPartitionRing_ShuffleShard_Stability(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	desc := partitionRingMakeDesc(partitionRingShuffleSpecs(30, now, now)...)

	first := partitionRingFromDesc(t, cfg, desc)
	second := partitionRingFromDesc(t, cfg, desc)

	for _, size := range []int{3, 6, 12} {
		for i := range 10 {
			identifier := fmt.Sprintf("tenant-%d", i)

			want := partitionRingShardIDs(t, first.ShuffleShard(identifier, size))
			require.Lenf(t, want, size/partitionRingShuffleRF, "identifier %s, size %d", identifier, size)
			require.Equalf(t, want, partitionRingShardIDs(t, first.ShuffleShard(identifier, size)), "the same ring, identifier %s, size %d", identifier, size)
			require.Equalf(t, want, partitionRingShardIDs(t, second.ShuffleShard(identifier, size)), "a ring built separately from the same desc, identifier %s, size %d", identifier, size)
		}
	}
}

// TestPartitionRing_ShuffleShard_DifferentIdentifiers checks different identifiers get
// different shards.
func TestPartitionRing_ShuffleShard_DifferentIdentifiers(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(30, now, now)...)

	shards := map[string]struct{}{}
	for i := range 50 {
		ids := partitionRingShardIDs(t, r.ShuffleShard(fmt.Sprintf("tenant-%d", i), partitionRingShuffleSize))
		shards[strings.Join(ids, ",")] = struct{}{}
	}

	require.Greater(t, len(shards), 10, "50 identifiers over 30 partitions got too few distinct shards")
}

// TestPartitionRing_ShuffleShard_SelectsWholePartitions checks a shard keeps every member
// of its partitions.
func TestPartitionRing_ShuffleShard_SelectsWholePartitions(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(30, now, now)...)

	for _, size := range []int{3, 6, 9, 12} {
		sub := r.ShuffleShard(partitionRingShuffleTenant, size)

		ids := partitionRingShardIDs(t, sub)
		require.Lenf(t, ids, size/partitionRingShuffleRF, "shard size %d", size)

		for _, id := range ids {
			require.Equalf(t, []string{id + "-a", id + "-b", id + "-c"}, partitionRingShardMemberIDs(t, sub, id), "partition %s", id)
		}

		// Whole partitions, so one instance per zone for each of them.
		require.Equalf(t, len(ids)*partitionRingShuffleRF, sub.InstancesCount(), "shard size %d", size)
	}
}

// TestPartitionRing_ShuffleShard_ShardSize checks the rounding from an instance size to
// whole partitions.
func TestPartitionRing_ShuffleShard_ShardSize(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}

	// 5 partitions of 3 instances each.
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(5, now, now)...)

	t.Run("a size that isn't positive returns the ring itself", func(t *testing.T) {
		require.Same(t, r, r.ShuffleShard(partitionRingShuffleTenant, 0))
		require.Same(t, r, r.ShuffleShard(partitionRingShuffleTenant, -1))
	})

	t.Run("a shard no smaller than the ring returns the ring itself", func(t *testing.T) {
		// 13 instances already round up to all 5 partitions.
		for _, size := range []int{13, 15, 100} {
			require.Samef(t, r, r.ShuffleShard(partitionRingShuffleTenant, size), "shard size %d", size)
		}
	})

	t.Run("an instance size rounds up to whole partitions", func(t *testing.T) {
		for size, want := range map[int]int{1: 1, 2: 1, 3: 1, 4: 2, 12: 4} {
			require.Lenf(t, partitionRingShardIDs(t, r.ShuffleShard(partitionRingShuffleTenant, size)), want, "shard size %d", size)
		}
	})
}

// TestPartitionRing_ShuffleShard_Consistency checks one partition added or removed
// changes at most one in a shard.
func TestPartitionRing_ShuffleShard_Consistency(t *testing.T) {
	const (
		numTenants = 200
		size       = 9
	)
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	specs := partitionRingShuffleSpecs(30, now, now)

	base := partitionRingMakeRing(t, cfg, specs...)

	added := partitionRingSpec{
		id:             "p-added",
		state:          PARTITION_ACTIVE,
		tokens:         []uint32{specs[7].tokens[0] + 1},
		members:        partitionRingThreeZoneMembers("p-added"),
		stateTimestamp: now,
	}
	grown := partitionRingMakeRing(t, cfg, append(slices.Clone(specs), added)...)
	shrunk := partitionRingMakeRing(t, cfg, specs[1:]...)

	for i := range numTenants {
		identifier := fmt.Sprintf("tenant-%d", i)
		before := partitionRingActiveIDs(t, base.ShuffleShard(identifier, size))

		for name, changed := range map[string]*PartitionRing{"one partition added": grown, "one partition removed": shrunk} {
			after := partitionRingActiveIDs(t, changed.ShuffleShard(identifier, size))

			var gained, lost []string
			for _, id := range after {
				if !slices.Contains(before, id) {
					gained = append(gained, id)
				}
			}
			for _, id := range before {
				if !slices.Contains(after, id) {
					lost = append(lost, id)
				}
			}

			require.LessOrEqualf(t, len(gained), 1, "%s, identifier %s, gained %v", name, identifier, gained)
			require.LessOrEqualf(t, len(lost), 1, "%s, identifier %s, lost %v", name, identifier, lost)
		}
	}
}

// TestPartitionRing_ShuffleShard_PartitionsThatDoNotCount checks a draining or not-ready
// partition stays without counting.
func TestPartitionRing_ShuffleShard_PartitionsThatDoNotCount(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, HeartbeatTimeout: time.Minute, SubringCacheDisabled: true}
	specs := partitionRingShuffleSpecs(8, now, now)

	// On a fully ACTIVE ring the shard is the one partition the walk reaches first.
	full := partitionRingMakeRing(t, cfg, specs...)
	reachedFirst := partitionRingShardIDs(t, full.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize))
	require.Len(t, reachedFirst, 1)

	// Draining that partition leaves it in the shard without counting, so the walk
	// goes on and adds the next one.
	draining := partitionRingMakeRing(t, cfg, partitionRingSetState(specs, reachedFirst[0], PARTITION_READONLY)...)
	sub := draining.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)

	require.Len(t, partitionRingShardIDs(t, sub), 2)
	require.Contains(t, partitionRingShardIDs(t, sub), reachedFirst[0])

	reachedSecond := partitionRingActiveIDs(t, sub)
	require.Len(t, reachedSecond, 1)
	require.NotEqual(t, reachedFirst[0], reachedSecond[0])

	// Every write lands on the ACTIVE partition, wherever the key falls.
	for _, key := range []uint32{0, 1, 1 << 20, 1 << 30, math.MaxUint32} {
		rs, err := sub.Get(key, Write, nil, nil, nil)
		require.NoErrorf(t, err, "key %d", key)
		require.Equalf(t, partitionRingShardMemberIDs(t, sub, reachedSecond[0]), partitionRingSorted(partitionRingInstanceIDs(rs.Instances)...), "key %d", key)
	}

	// The next partition not being ready yet keeps it in the shard too, and the
	// walk adds one more.
	notReady := partitionRingSetState(partitionRingSetState(specs, reachedFirst[0], PARTITION_READONLY), reachedSecond[0], PARTITION_NON_READY)
	third := partitionRingMakeRing(t, cfg, notReady...).ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)

	require.Len(t, partitionRingShardIDs(t, third), 3)
	require.Subset(t, partitionRingShardIDs(t, third), partitionRingSorted(reachedFirst[0], reachedSecond[0]))
	require.Len(t, partitionRingActiveIDs(t, third), 1)
}

// TestPartitionRing_ShuffleShard_NoActivePartition checks the selection ends when nothing counts.
func TestPartitionRing_ShuffleShard_NoActivePartition(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, HeartbeatTimeout: time.Minute, SubringCacheDisabled: true}

	specs := partitionRingShuffleSpecs(5, now, now)
	for i := range specs {
		specs[i].state = PARTITION_NON_READY
	}
	r := partitionRingMakeRing(t, cfg, specs...)

	sub := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)

	// The first draw walks every token, finds nothing that counts and stops, so the
	// shard holds everything the walk reached.
	require.Len(t, partitionRingShardIDs(t, sub), len(specs))
	require.Empty(t, partitionRingActiveIDs(t, sub))

	_, err := sub.Get(100, Write, nil, nil, nil)
	require.ErrorIs(t, err, ErrNoActivePartitions)
}

// TestPartitionRing_ShuffleShard_DeletedPartition checks a DELETED partition is never in a shard.
func TestPartitionRing_ShuffleShard_DeletedPartition(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}

	specs := partitionRingShuffleSpecs(10, now, now)
	deleted := specs[3].id
	r := partitionRingMakeRing(t, cfg, partitionRingSetState(specs, deleted, PARTITION_DELETED)...)

	for i := range 100 {
		identifier := fmt.Sprintf("tenant-%d", i)
		require.NotContainsf(t, partitionRingShardIDs(t, r.ShuffleShard(identifier, partitionRingShuffleSize)), deleted, "identifier %s", identifier)
	}
}

// TestPartitionRing_ShuffleShard_SubringDerivesLikeTheFullRing checks a subring's views
// match a ring built from only its partitions.
func TestPartitionRing_ShuffleShard_SubringDerivesLikeTheFullRing(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	desc := partitionRingMakeDesc(partitionRingShuffleSpecs(20, now, now)...)

	r := partitionRingFromDesc(t, cfg, desc)
	sub := partitionRingSubring(t, r.ShuffleShard(partitionRingShuffleTenant, 9))

	only := NewPartitionRingDesc()
	for _, id := range partitionRingShardIDs(t, sub) {
		only.Partitions[id] = desc.Partitions[id]
	}
	want := partitionRingFromDesc(t, cfg, only)

	require.Equal(t, want.tokens, sub.tokens)
	require.Equal(t, want.partitionByToken, sub.partitionByToken)
	require.Equal(t, want.partitions, sub.partitions)
	require.Equal(t, want.instancesByID, sub.instancesByID)
	require.Equal(t, want.instanceIDByAddr, sub.instanceIDByAddr)
	require.Equal(t, want.zones, sub.zones)
}

// TestPartitionRing_ShuffleShard_SubringShardsAgain checks shuffle sharding a subring
// works and caches nothing.
func TestPartitionRing_ShuffleShard_SubringShardsAgain(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF}
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(20, now, now)...)

	sub := partitionRingSubring(t, r.ShuffleShard(partitionRingShuffleTenant, 12))
	require.Nil(t, sub.shuffledSubringCache, "a subring holds no cache of its own")

	again := sub.ShuffleShard("tenant-2", partitionRingShuffleSize)
	require.Len(t, partitionRingShardIDs(t, again), 1)
	require.Subset(t, partitionRingShardIDs(t, sub), partitionRingShardIDs(t, again))

	// Uncached, so every call computes a new subring.
	require.NotSame(t, again, sub.ShuffleShard("tenant-2", partitionRingShuffleSize))
}

// TestPartitionRing_ShuffleShardWithZoneStability checks it selects the same partitions
// as ShuffleShard.
func TestPartitionRing_ShuffleShardWithZoneStability(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(30, now, now)...)

	for _, size := range []int{1, 3, 4, 7, 12} {
		for i := range 10 {
			identifier := fmt.Sprintf("tenant-%d", i)
			require.Equalf(t,
				partitionRingShardIDs(t, r.ShuffleShard(identifier, size)),
				partitionRingShardIDs(t, r.ShuffleShardWithZoneStability(identifier, size)),
				"identifier %s, size %d", identifier, size)
		}
	}
}

// TestPartitionRing_ShuffleShardWithLookback_NewPartition checks a partition that went
// ACTIVE inside the window does not count.
func TestPartitionRing_ShuffleShardWithLookback_NewPartition(t *testing.T) {
	const lookback = time.Hour

	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	specs := partitionRingShuffleSpecs(30, now.Add(-2*lookback), now)

	// The partition that was taking this identifier's writes before the new one.
	before := partitionRingMakeRing(t, cfg, specs...)
	tookTheWrites := partitionRingShardIDs(t, before.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize))
	require.Len(t, tookTheWrites, 1)

	// Put the new partition on the first token the walk draws, so it is certainly
	// reached, and ahead of the partition that was taking the writes.
	r := partitionRingMakeRing(t, cfg, append(slices.Clone(specs), partitionRingSpec{
		id:             "p-new",
		state:          PARTITION_ACTIVE,
		tokens:         []uint32{partitionRingFirstDraw(partitionRingShuffleTenant) + 1},
		members:        partitionRingThreeZoneMembers("p-new"),
		stateTimestamp: now,
	})...)

	require.Equal(t, []string{"p-new"}, partitionRingShardIDs(t, r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)))

	require.Equal(t,
		partitionRingSorted("p-new", tookTheWrites[0]),
		partitionRingShardIDs(t, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now)))

	require.Equal(t,
		[]string{"p-new"},
		partitionRingShardIDs(t, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now.Add(2*lookback))),
		"past the window the lookback shard equals the plain shard")
}

// TestPartitionRing_ShuffleShardWithLookback_DrainEnded checks a partition whose drain
// ended inside the window does not count.
func TestPartitionRing_ShuffleShardWithLookback_DrainEnded(t *testing.T) {
	const lookback = time.Hour

	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	specs := partitionRingShuffleSpecs(30, now.Add(-2*lookback), now)

	// The partition the identifier's walk reaches first, draining since before the
	// window opened.
	drained := partitionRingSpec{
		id:             "p-drained",
		state:          PARTITION_READONLY,
		tokens:         []uint32{partitionRingFirstDraw(partitionRingShuffleTenant) + 1},
		members:        partitionRingThreeZoneMembers("p-drained"),
		stateTimestamp: now.Add(-2 * lookback),
	}

	draining := partitionRingMakeRing(t, cfg, append(slices.Clone(specs), drained)...)
	tookTheWrites := partitionRingActiveIDs(t, draining.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize))
	require.Len(t, tookTheWrites, 1)

	// The drain ended inside the window.
	backActive := drained
	backActive.state = PARTITION_ACTIVE
	backActive.stateTimestamp = now
	r := partitionRingMakeRing(t, cfg, append(slices.Clone(specs), backActive)...)

	require.Equal(t, []string{"p-drained"}, partitionRingShardIDs(t, r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)))

	require.Equal(t,
		partitionRingSorted("p-drained", tookTheWrites[0]),
		partitionRingShardIDs(t, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now)),
		"the partition that took the writes during the drain must still be readable")
}

// TestPartitionRing_ShuffleShardWithLookback_WindowBoundary checks a timestamp at now
// minus the lookback is inside the window.
func TestPartitionRing_ShuffleShardWithLookback_WindowBoundary(t *testing.T) {
	const lookback = time.Hour

	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, SubringCacheDisabled: true}
	specs := partitionRingShuffleSpecs(30, now.Add(-2*lookback), now)

	edge := partitionRingSpec{
		id:      "p-edge",
		state:   PARTITION_ACTIVE,
		tokens:  []uint32{partitionRingFirstDraw(partitionRingShuffleTenant) + 1},
		members: partitionRingThreeZoneMembers("p-edge"),
	}

	edge.stateTimestamp = now.Add(-lookback)
	onTheEdge := partitionRingMakeRing(t, cfg, append(slices.Clone(specs), edge)...)
	require.Len(t,
		partitionRingShardIDs(t, onTheEdge.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now)),
		2, "a state timestamp exactly at now minus the lookback is inside the window, so it doesn't count")

	edge.stateTimestamp = now.Add(-lookback).Add(-time.Second)
	justOutside := partitionRingMakeRing(t, cfg, append(slices.Clone(specs), edge)...)
	require.Equal(t,
		[]string{"p-edge"},
		partitionRingShardIDs(t, justOutside.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now)),
		"a second earlier it is outside the window, so it counts")
}

// TestPartitionRing_ShuffleShard_Cache checks what keeps a cached subring and what drops it.
func TestPartitionRing_ShuffleShard_Cache(t *testing.T) {
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, HeartbeatTimeout: time.Minute}

	t.Run("a hit returns the same subring", func(t *testing.T) {
		now := time.Now()
		r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(8, now, now)...)

		first := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
		second := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)

		require.Same(t, first, second)
		require.Equal(t, partitionRingShardIDs(t, first), partitionRingShardIDs(t, second))
	})

	t.Run("a member heartbeat keeps the entry and the hit sees it", func(t *testing.T) {
		now := time.Now()
		stale := now.Add(-time.Hour)
		r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(8, now, stale)...)

		first := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
		_, err := first.Get(100, Write, nil, nil, nil)
		require.Error(t, err, "every member is past its heartbeat timeout")

		r.updateRingState(partitionRingMakeDesc(partitionRingShuffleSpecs(8, now, now)...))

		second := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
		require.Same(t, first, second, "a member heartbeat must not drop the cached subring")

		rs, err := second.Get(100, Write, nil, nil, nil)
		require.NoError(t, err, "the hit must see the members that just heartbeated")
		require.Len(t, rs.Instances, partitionRingShuffleRF)
	})

	t.Run("a member state change keeps the entry and the hit sees it", func(t *testing.T) {
		now := time.Now()
		r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(8, now, now)...)

		first := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
		shard := partitionRingShardIDs(t, first)
		require.Len(t, shard, 1)

		member := shard[0] + "-a"
		state, err := first.GetInstanceState(member)
		require.NoError(t, err)
		require.Equal(t, ACTIVE, state)

		changed := partitionRingShuffleSpecs(8, now, now)
		for i := range changed {
			if changed[i].id == shard[0] {
				changed[i].members[0].state = LEAVING
			}
		}
		r.updateRingState(partitionRingMakeDesc(changed...))

		second := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
		require.Same(t, first, second, "a member state change must not drop the cached subring")

		state, err = second.GetInstanceState(member)
		require.NoError(t, err)
		require.Equal(t, LEAVING, state)
	})

	t.Run("a change to what the selection reads drops the entry", func(t *testing.T) {
		now := time.Now()

		for name, change := range map[string]func([]partitionRingSpec, string) []partitionRingSpec{
			"a partition state": func(specs []partitionRingSpec, id string) []partitionRingSpec {
				return partitionRingSetState(specs, id, PARTITION_READONLY)
			},
			"a partition state timestamp": func(specs []partitionRingSpec, id string) []partitionRingSpec {
				out := slices.Clone(specs)
				for i := range out {
					if out[i].id == id {
						out[i].stateTimestamp = now.Add(time.Minute)
					}
				}
				return out
			},
			"a partition's tokens": func(specs []partitionRingSpec, id string) []partitionRingSpec {
				out := slices.Clone(specs)
				for i := range out {
					if out[i].id == id {
						out[i].tokens = []uint32{out[i].tokens[0] + 1}
					}
				}
				return out
			},
			"the set of partitions": func(specs []partitionRingSpec, _ string) []partitionRingSpec {
				return specs[1:]
			},
		} {
			t.Run(name, func(t *testing.T) {
				specs := partitionRingShuffleSpecs(8, now, now)
				r := partitionRingMakeRing(t, cfg, specs...)

				first := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
				shard := partitionRingShardIDs(t, first)
				require.Len(t, shard, 1)

				r.updateRingState(partitionRingMakeDesc(change(specs, shard[0])...))
				require.NotSame(t, first, r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize))
			})
		}
	})

	t.Run("a lookback entry expires", func(t *testing.T) {
		const lookback = time.Hour

		now := time.Now()
		r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(8, now, now)...)

		first := r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now)
		require.Same(t, first, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now.Add(time.Minute)))
		require.NotSame(t, first, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now.Add(lookback)))
	})

	t.Run("a lookback entry expires when its earliest partition leaves the window", func(t *testing.T) {
		const (
			lookback = time.Hour
			earlier  = 30 * time.Minute
		)

		// Every partition changed state inside the window, so none counts and the
		// shard holds them all. One changed earlier than the rest.
		now := time.Now()
		specs := partitionRingShuffleSpecs(8, now, now)
		specs[0].stateTimestamp = now.Add(-earlier)
		r := partitionRingMakeRing(t, cfg, specs...)

		first := r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now)
		require.Contains(t, partitionRingShardIDs(t, first), specs[0].id)

		require.Same(t, first, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now.Add(lookback-earlier-time.Second)))
		require.NotSame(t, first, r.ShuffleShardWithLookback(partitionRingShuffleTenant, partitionRingShuffleSize, lookback, now.Add(lookback-earlier)))
	})

	t.Run("a subring computed before a change to the selection isn't cached", func(t *testing.T) {
		now := time.Now()
		specs := partitionRingShuffleSpecs(8, now, now)
		r := partitionRingMakeRing(t, cfg, specs...)

		stale, expiry := r.shuffleShard(partitionRingShuffleTenant, 1, 0, now)
		shard := partitionRingShardIDs(t, stale)
		require.Len(t, shard, 1)

		// The ring changes between computing the subring and caching it.
		r.updateRingState(partitionRingMakeDesc(partitionRingSetState(specs, shard[0], PARTITION_READONLY)...))
		r.setCachedShuffledSubring(partitionRingShuffleTenant, partitionRingShuffleSize, 0, stale, expiry)

		require.NotSame(t, stale, r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize))
	})

	t.Run("CleanupShuffleShardCache drops one identifier's entries", func(t *testing.T) {
		now := time.Now()
		r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(8, now, now)...)

		dropped := r.ShuffleShard("tenant-dropped", partitionRingShuffleSize)
		kept := r.ShuffleShard("tenant-kept", partitionRingShuffleSize)

		r.CleanupShuffleShardCache("tenant-dropped")

		require.NotSame(t, dropped, r.ShuffleShard("tenant-dropped", partitionRingShuffleSize))
		require.Same(t, kept, r.ShuffleShard("tenant-kept", partitionRingShuffleSize))
	})

	t.Run("SubringCacheDisabled computes every time", func(t *testing.T) {
		now := time.Now()
		uncached := cfg
		uncached.SubringCacheDisabled = true
		r := partitionRingMakeRing(t, uncached, partitionRingShuffleSpecs(8, now, now)...)

		first := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)
		second := r.ShuffleShard(partitionRingShuffleTenant, partitionRingShuffleSize)

		require.NotSame(t, first, second)
		require.Equal(t, partitionRingShardIDs(t, first), partitionRingShardIDs(t, second))
	})
}

// TestPartitionRing_ShuffleShard_Concurrency checks sharding, reading a subring and
// updating the ring run safely together.
func TestPartitionRing_ShuffleShard_Concurrency(t *testing.T) {
	const (
		readers                 = 8
		rounds                  = 200
		concurrencyTenants      = 2
		concurrencyCleanupEvery = 50
	)

	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, HeartbeatTimeout: time.Minute}
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(20, now, now)...)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range readers {
		wg.Go(func() {
			// Readers share identifiers, so cache hits and their member refreshes
			// race each other on one subring.
			identifier := fmt.Sprintf("tenant-%d", i%concurrencyTenants)
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}

				sub := r.ShuffleShard(identifier, 6)
				_, _ = sub.Get(uint32(i), Write, nil, nil, nil)
				_ = sub.InstancesCount()
				_, _ = sub.GetReplicationSetForOperation(Read)
				_ = r.ShuffleShardWithLookback(identifier, 6, time.Hour, time.Now())
				if i == 0 && n%concurrencyCleanupEvery == 0 {
					r.CleanupShuffleShardCache(identifier)
				}
			}
		})
	}

	for round := range rounds {
		specs := partitionRingShuffleSpecs(20, now, time.Now())
		if round%3 == 0 {
			specs = partitionRingSetState(specs, specs[round%len(specs)].id, PARTITION_READONLY)
		}
		r.updateRingState(partitionRingMakeDesc(specs...))
	}

	close(stop)
	wg.Wait()
}

// TestPartitionRing_ShuffleShard_LimiterExpectedInstances checks a shard holds the
// instance count the limiter expects.
func TestPartitionRing_ShuffleShard_LimiterExpectedInstances(t *testing.T) {
	now := time.Now()
	cfg := Config{ReplicationFactor: partitionRingShuffleRF, ZoneAwarenessEnabled: true, SubringCacheDisabled: true}
	r := partitionRingMakeRing(t, cfg, partitionRingShuffleSpecs(20, now, now)...)

	zones := len(partitionRingThreeZoneMembers("p"))
	require.Equal(t, partitionRingShuffleRF, zones)

	for size := 1; size <= 12; size++ {
		sub := r.ShuffleShard(partitionRingShuffleTenant, size)
		require.Equalf(t, util.ShuffleShardExpectedInstances(size, zones), sub.InstancesCount(), "shard size %d", size)
	}
}

// TestPartitionLifecycler_CountsInstancesAndZones checks the lifecycler counts instances
// and zones, not partitions.
func TestPartitionLifecycler_CountsInstancesAndZones(t *testing.T) {
	const groups = 2

	store := partitionLifecyclerStore(t)
	ls := startTestPartitionLifecyclerSet(t, store, groups, joinOnStartup, false, "")

	require.Len(t, readPartitionRing(t, store).Partitions, groups)

	for _, l := range ls {
		test.Poll(t, partitionLifecyclerWait, true, func() any {
			return l.HealthyInstancesCount() == groups*len(partitionLifecyclerZones) &&
				l.ZonesCount() == len(partitionLifecyclerZones)
		})
	}
}

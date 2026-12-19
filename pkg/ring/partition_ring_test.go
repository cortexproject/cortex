package ring

import (
	"context"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

const (
	partitionRingKey  = "partition-ring"
	partitionRingName = "test"
)

// partitionRingMember describes an instance to place in a test partition.
type partitionRingMember struct {
	id    string
	addr  string
	zone  string
	state InstanceState
	// heartbeat is the member's heartbeat time. Zero means "now".
	heartbeat time.Time
}

// partitionRingSpec describes a partition to build in a test ring.
type partitionRingSpec struct {
	id      string
	state   PartitionState
	tokens  []uint32
	members []partitionRingMember
	// stateTimestamp is when the partition entered state. Zero means "now".
	stateTimestamp time.Time
}

func partitionRingMakeDesc(specs ...partitionRingSpec) *PartitionRingDesc {
	desc := NewPartitionRingDesc()
	for _, spec := range specs {
		instances := map[string]InstanceDesc{}
		for _, m := range spec.members {
			hb := m.heartbeat
			if hb.IsZero() {
				hb = time.Now()
			}
			addr := m.addr
			if addr == "" {
				addr = m.id
			}
			instances[m.id] = InstanceDesc{
				Addr:      addr,
				Timestamp: hb.Unix(),
				State:     m.state,
				Zone:      m.zone,
			}
		}
		stateTimestamp := spec.stateTimestamp
		if stateTimestamp.IsZero() {
			stateTimestamp = time.Now()
		}
		desc.Partitions[spec.id] = PartitionDesc{
			State:          spec.state,
			Tokens:         spec.tokens,
			Instances:      instances,
			StateTimestamp: stateTimestamp.Unix(),
		}
	}
	return desc
}

// partitionRingMakeRing builds a ring from the given specs and drives it through
// updateRingState, without starting the service.
func partitionRingMakeRing(t *testing.T, cfg Config, specs ...partitionRingSpec) *PartitionRing {
	t.Helper()
	return partitionRingFromDesc(t, cfg, partitionRingMakeDesc(specs...))
}

func partitionRingActiveMember(id, zone string) partitionRingMember {
	return partitionRingMember{id: id, zone: zone, state: ACTIVE}
}

func partitionRingThreeZoneMembers(prefix string) []partitionRingMember {
	return []partitionRingMember{
		partitionRingActiveMember(prefix+"-a", "zone-a"),
		partitionRingActiveMember(prefix+"-b", "zone-b"),
		partitionRingActiveMember(prefix+"-c", "zone-c"),
	}
}

func partitionRingInstanceIDs(instances []InstanceDesc) []string {
	ids := make([]string, 0, len(instances))
	for _, i := range instances {
		ids = append(ids, i.Addr)
	}
	return ids
}

func TestPartitionRing_Get_WriteToActivePartition(t *testing.T) {
	cfg := Config{ReplicationFactor: 3}
	r := partitionRingMakeRing(t, cfg, partitionRingSpec{
		id:      "p1",
		state:   PARTITION_ACTIVE,
		tokens:  []uint32{100, 200, 300},
		members: partitionRingThreeZoneMembers("p1"),
	})

	rs, err := r.Get(50, Write, nil, nil, nil)
	require.NoError(t, err)
	require.Len(t, rs.Instances, 3)
	require.Equal(t, 1, rs.MaxErrors)
}

func TestPartitionRing_Get_MembersSortedByZone(t *testing.T) {
	// IDs sort in a different order from their zones, so this pins zone as the
	// sort key. Each iteration rebuilds from the map, so a missing sort shows up.
	members := []partitionRingMember{
		partitionRingActiveMember("ing-1", "zone-b"),
		partitionRingActiveMember("ing-2", "zone-c"),
		partitionRingActiveMember("ing-3", "zone-a"),
	}
	for range 50 {
		r := partitionRingMakeRing(t, Config{ReplicationFactor: 3}, partitionRingSpec{
			id:      "p1",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: members,
		})
		rs, err := r.Get(50, Write, nil, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"ing-3", "ing-1", "ing-2"}, partitionRingInstanceIDs(rs.Instances))
	}
}

func TestPartitionRing_Get_WriteWithUnhealthyMember(t *testing.T) {
	stale := time.Now().Add(-time.Hour)

	t.Run("one stale heartbeat", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id:     "p1",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				partitionRingActiveMember("p1-b", "zone-b"),
				{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: stale},
			},
		})

		rs, err := r.Get(50, Write, nil, nil, nil)
		require.NoError(t, err)
		require.Len(t, rs.Instances, 2)
		require.Equal(t, 0, rs.MaxErrors)
	})

	t.Run("one non-ACTIVE instance state", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id:     "p1",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				partitionRingActiveMember("p1-b", "zone-b"),
				{id: "p1-c", zone: "zone-c", state: LEAVING},
			},
		})

		rs, err := r.Get(50, Write, nil, nil, nil)
		require.NoError(t, err)
		require.Len(t, rs.Instances, 2)
		require.Equal(t, 0, rs.MaxErrors)
	})

	t.Run("two unhealthy fails quorum", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id:     "p1",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				{id: "p1-b", zone: "zone-b", state: ACTIVE, heartbeat: stale},
				{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: stale},
			},
		})

		_, err := r.Get(50, Write, nil, nil, nil)
		require.Error(t, err)
	})

	t.Run("does not walk past ACTIVE partition on quorum failure", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
		r := partitionRingMakeRing(t, cfg,
			partitionRingSpec{
				id:     "p1",
				state:  PARTITION_ACTIVE,
				tokens: []uint32{100},
				members: []partitionRingMember{
					partitionRingActiveMember("p1-a", "zone-a"),
					{id: "p1-b", zone: "zone-b", state: ACTIVE, heartbeat: stale},
					{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: stale},
				},
			},
			partitionRingSpec{
				id:      "p2",
				state:   PARTITION_ACTIVE,
				tokens:  []uint32{200},
				members: partitionRingThreeZoneMembers("p2"),
			},
		)

		// Key 50 routes to p1 (token 100). p1 is ACTIVE but fails quorum, so the
		// write must error rather than walk on to p2.
		_, err := r.Get(50, Write, nil, nil, nil)
		require.Error(t, err)
	})
}

func TestPartitionRing_Get_WriteWalksToNextActive(t *testing.T) {
	for _, state := range []PartitionState{PARTITION_READONLY, PARTITION_NON_READY} {
		for _, op := range []Operation{Write, WriteNoExtend} {
			r := partitionRingMakeRing(t, Config{ReplicationFactor: 3},
				partitionRingSpec{
					id:      "p1",
					state:   state,
					tokens:  []uint32{100},
					members: partitionRingThreeZoneMembers("p1"),
				},
				partitionRingSpec{
					id:      "p2",
					state:   PARTITION_ACTIVE,
					tokens:  []uint32{200},
					members: partitionRingThreeZoneMembers("p2"),
				},
			)

			rs, err := r.Get(50, op, nil, nil, nil)
			require.NoError(t, err)
			ids := partitionRingInstanceIDs(rs.Instances)
			require.ElementsMatch(t, []string{"p2-a", "p2-b", "p2-c"}, ids)
		}
	}
}

func TestPartitionRing_Get_WriteNoActivePartition(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3}, partitionRingSpec{
		id:      "p1",
		state:   PARTITION_READONLY,
		tokens:  []uint32{100},
		members: partitionRingThreeZoneMembers("p1"),
	})

	_, err := r.Get(50, Write, nil, nil, nil)
	require.ErrorIs(t, err, ErrNoActivePartitions)
	assert.Equal(t, ErrNoActivePartitions.Error(), err.Error())
}

// With ingesters in fewer zones than the replication factor, the write error says
// how many zones are registered and how many a partition needs.
func TestPartitionRing_Get_WriteNoActivePartitionTooFewZones(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3}, partitionRingSpec{
		id:     "p1",
		state:  PARTITION_NON_READY,
		tokens: []uint32{100},
		members: []partitionRingMember{
			partitionRingActiveMember("p1-a", "zone-a"),
			partitionRingActiveMember("p1-b", "zone-b"),
		},
	})

	_, err := r.Get(50, Write, nil, nil, nil)
	require.ErrorIs(t, err, ErrNoActivePartitions)
	assert.Equal(t, "no ACTIVE partition in the partition ring: ingesters are registered in 2 of the 3 zones a partition needs", err.Error())
}

func TestPartitionRing_Get_ReadServedFromPartition(t *testing.T) {
	for _, state := range []PartitionState{PARTITION_READONLY, PARTITION_NON_READY} {
		r := partitionRingMakeRing(t, Config{ReplicationFactor: 3},
			partitionRingSpec{
				id:      "p1",
				state:   state,
				tokens:  []uint32{100},
				members: partitionRingThreeZoneMembers("p1"),
			},
			partitionRingSpec{
				id:      "p2",
				state:   PARTITION_ACTIVE,
				tokens:  []uint32{200},
				members: partitionRingThreeZoneMembers("p2"),
			},
		)

		rs, err := r.Get(50, Read, nil, nil, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"p1-a", "p1-b", "p1-c"}, partitionRingInstanceIDs(rs.Instances))
	}
}

func TestPartitionRing_Get_DeletedPartition(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3},
		partitionRingSpec{
			id:      "p1",
			state:   PARTITION_DELETED,
			tokens:  []uint32{100},
			members: partitionRingThreeZoneMembers("p1"),
		},
		partitionRingSpec{
			id:      "p2",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{200},
			members: partitionRingThreeZoneMembers("p2"),
		},
	)

	// p1's tokens are gone, so key 50 routes to p2 for both read and write.
	for _, op := range []Operation{Read, Write} {
		rs, err := r.Get(50, op, nil, nil, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"p2-a", "p2-b", "p2-c"}, partitionRingInstanceIDs(rs.Instances))
	}

	// p1's instances are absent from every instance-level view.
	require.False(t, r.HasInstance("p1-a"))
	require.Equal(t, 3, r.InstancesCount())
	_, err := r.GetInstanceState("p1-a")
	require.ErrorIs(t, err, ErrInstanceNotFound)
}

func TestPartitionRing_LeftInstanceHidden(t *testing.T) {
	cfg := Config{ReplicationFactor: 3, ZoneAwarenessEnabled: true}
	r := partitionRingMakeRing(t, cfg, partitionRingSpec{
		id:     "p1",
		state:  PARTITION_ACTIVE,
		tokens: []uint32{100},
		members: []partitionRingMember{
			partitionRingActiveMember("p1-a", "zone-a"),
			partitionRingActiveMember("p1-b", "zone-b"),
			{id: "p1-c", zone: "zone-c", state: LEFT},
		},
	})

	// LEFT instance absent from Get.
	rs, err := r.Get(50, Read, nil, nil, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"p1-a", "p1-b"}, partitionRingInstanceIDs(rs.Instances))

	// Absent from the instance-level views.
	require.False(t, r.HasInstance("p1-c"))
	require.Equal(t, 2, r.InstancesCount())

	// It does not mark zone-c failed: both remaining zones are healthy.
	set, err := r.GetReplicationSetForOperation(Read)
	require.NoError(t, err)
	require.Len(t, set.Instances, 2)
}

func TestPartitionRing_Get_TokenWraparoundAndBoundary(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3},
		partitionRingSpec{
			id:      "p1",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: partitionRingThreeZoneMembers("p1"),
		},
		partitionRingSpec{
			id:      "p2",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{200},
			members: partitionRingThreeZoneMembers("p2"),
		},
	)

	// Key above the largest token wraps around to the first token's partition.
	rs, err := r.Get(1000, Read, nil, nil, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"p1-a", "p1-b", "p1-c"}, partitionRingInstanceIDs(rs.Instances))

	// Key equal to a token picks the first token strictly greater (token 200, p2).
	rs, err = r.Get(100, Read, nil, nil, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"p2-a", "p2-b", "p2-c"}, partitionRingInstanceIDs(rs.Instances))
}

func TestPartitionRing_DuplicateTokenResolvesToSmallerID(t *testing.T) {
	buildBoth := func(first, second string) *PartitionRingDesc {
		return partitionRingMakeDesc(
			partitionRingSpec{id: first, state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers(first)},
			partitionRingSpec{id: second, state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers(second)},
		)
	}

	// Run enough times that both map iteration orders are exercised.
	for range 50 {
		r, err := NewPartitionRingWithStoreClientAndStrategy(Config{ReplicationFactor: 3}, partitionRingName, partitionRingKey, partitionRingNoopKV(t), NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
		require.NoError(t, err)
		r.updateRingState(buildBoth("pa", "pb"))
		require.Equal(t, "pa", r.partitionByToken[100])

		r.updateRingState(buildBoth("pb", "pa"))
		require.Equal(t, "pa", r.partitionByToken[100])
	}
}

func TestPartitionRing_InstanceInTwoPartitionsResolvesDeterministically(t *testing.T) {
	now := time.Now()
	older, newer := now.Add(-10*time.Second), now.Add(-5*time.Second)

	build := func(p1, p2 partitionRingMember) *PartitionRingDesc {
		return partitionRingMakeDesc(
			partitionRingSpec{id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: []partitionRingMember{p1}},
			partitionRingSpec{id: "p2", state: PARTITION_ACTIVE, tokens: []uint32{200}, members: []partitionRingMember{p2}},
		)
	}
	cases := map[string]struct {
		p1, p2 partitionRingMember
		want   InstanceState
	}{
		"newer heartbeat wins": {
			p1:   partitionRingMember{id: "dup", zone: "zone-a", state: ACTIVE, heartbeat: older},
			p2:   partitionRingMember{id: "dup", zone: "zone-a", state: READONLY, heartbeat: newer},
			want: READONLY,
		},
		"tie goes to the smaller partition ID": {
			p1:   partitionRingMember{id: "dup", zone: "zone-a", state: ACTIVE, heartbeat: older},
			p2:   partitionRingMember{id: "dup", zone: "zone-a", state: LEAVING, heartbeat: older},
			want: ACTIVE,
		},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Map iteration order is random, so repeat to cover both visit orders.
			for range 50 {
				r, err := NewPartitionRingWithStoreClientAndStrategy(Config{ReplicationFactor: 3}, partitionRingName, partitionRingKey, partitionRingNoopKV(t), NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
				require.NoError(t, err)
				r.updateRingState(build(c.p1, c.p2))

				require.Equal(t, 1, r.InstancesCount())
				state, err := r.GetInstanceState("dup")
				require.NoError(t, err)
				require.Equal(t, c.want, state)
			}
		})
	}
}

func TestPartitionRing_InstanceInTwoPartitionsUsesWinnerZoneAndAddr(t *testing.T) {
	now := time.Now()
	older, newer := now.Add(-10*time.Second), now.Add(-5*time.Second)

	// "dup" moved from zone-b at old-addr to zone-a at new-addr, and "other" has
	// since taken old-addr. The stale copy in p1 must not add zone-b or claim
	// old-addr.
	desc := func() *PartitionRingDesc {
		return partitionRingMakeDesc(
			partitionRingSpec{id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: []partitionRingMember{
				{id: "dup", addr: "old-addr", zone: "zone-b", state: ACTIVE, heartbeat: older},
			}},
			partitionRingSpec{id: "p2", state: PARTITION_ACTIVE, tokens: []uint32{200}, members: []partitionRingMember{
				{id: "dup", addr: "new-addr", zone: "zone-a", state: ACTIVE, heartbeat: newer},
				{id: "other", addr: "old-addr", zone: "zone-a", state: ACTIVE, heartbeat: newer},
			}},
		)
	}

	// Map iteration order is random, so repeat to cover both visit orders.
	for range 50 {
		r, err := NewPartitionRingWithStoreClientAndStrategy(Config{ReplicationFactor: 3}, partitionRingName, partitionRingKey, partitionRingNoopKV(t), NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
		require.NoError(t, err)
		r.updateRingState(desc())

		require.Equal(t, []string{"zone-a"}, r.zones)

		id, err := r.GetInstanceIdByAddr("new-addr")
		require.NoError(t, err)
		require.Equal(t, "dup", id)

		id, err = r.GetInstanceIdByAddr("old-addr")
		require.NoError(t, err)
		require.Equal(t, "other", id)
	}
}

func TestPartitionRing_Get_NeverAliasesInternalState(t *testing.T) {
	cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
	r := partitionRingMakeRing(t, cfg, partitionRingSpec{
		id:     "p1",
		state:  PARTITION_ACTIVE,
		tokens: []uint32{100},
		members: []partitionRingMember{
			partitionRingActiveMember("p1-a", "zone-a"),
			partitionRingActiveMember("p1-b", "zone-b"),
			{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: time.Now().Add(-time.Hour)},
		},
	})

	rs, err := r.Get(50, Read, nil, nil, nil)
	require.NoError(t, err)
	before := len(rs.Instances)

	// Mutate the returned slice and its backing array.
	for i := range rs.Instances {
		rs.Instances[i].Addr = "mutated"
	}
	rs.Instances = append(rs.Instances, InstanceDesc{Addr: "extra"})

	rs2, err := r.Get(50, Read, nil, nil, nil)
	require.NoError(t, err)
	require.Len(t, rs2.Instances, before)
	for _, i := range rs2.Instances {
		require.NotEqual(t, "mutated", i.Addr)
	}
}

func TestPartitionRing_GetReplicationSetForOperation(t *testing.T) {
	stale := time.Now().Add(-time.Hour)

	t.Run("zone-aware all healthy", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute, ZoneAwarenessEnabled: true}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
			members: partitionRingThreeZoneMembers("p1"),
		})

		set, err := r.GetReplicationSetForOperation(Read)
		require.NoError(t, err)
		require.Len(t, set.Instances, 3)
		require.Equal(t, 1, set.MaxUnavailableZones)
	})

	t.Run("zone-aware one failing zone", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute, ZoneAwarenessEnabled: true}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				partitionRingActiveMember("p1-b", "zone-b"),
				{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: stale},
			},
		})

		set, err := r.GetReplicationSetForOperation(Read)
		require.NoError(t, err)
		// zone-c dropped entirely, leaving zones a and b.
		require.Len(t, set.Instances, 2)
		require.Equal(t, 0, set.MaxUnavailableZones)
		for _, i := range set.Instances {
			require.NotEqual(t, "zone-c", i.Zone)
		}
	})

	t.Run("zone-aware drops healthy instances sharing a failing zone", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute, ZoneAwarenessEnabled: true}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				partitionRingActiveMember("p1-b", "zone-b"),
				// zone-c holds two instances: one healthy, one stale. The stale one
				// fails the whole zone, so the healthy co-zone instance must also be
				// excluded from the returned set.
				partitionRingActiveMember("p1-c1", "zone-c"),
				{id: "p1-c2", zone: "zone-c", state: ACTIVE, heartbeat: stale},
			},
		})

		set, err := r.GetReplicationSetForOperation(Read)
		require.NoError(t, err)
		// zone-c dropped entirely (both instances), leaving only zones a and b.
		require.Len(t, set.Instances, 2)
		require.Equal(t, 0, set.MaxUnavailableZones)
		for _, i := range set.Instances {
			require.NotEqual(t, "zone-c", i.Zone)
		}
		ids := partitionRingInstanceIDs(set.Instances)
		require.NotContains(t, ids, "p1-c1")
		require.NotContains(t, ids, "p1-c2")
	})

	t.Run("zone-aware two failing zones errors", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute, ZoneAwarenessEnabled: true}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				{id: "p1-b", zone: "zone-b", state: ACTIVE, heartbeat: stale},
				{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: stale},
			},
		})

		_, err := r.GetReplicationSetForOperation(Read)
		require.ErrorIs(t, err, ErrTooManyUnhealthyInstances)
	})

	t.Run("READONLY PENDING JOINING count healthy for Read", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute, ZoneAwarenessEnabled: true}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
			members: []partitionRingMember{
				{id: "p1-a", zone: "zone-a", state: READONLY},
				{id: "p1-b", zone: "zone-b", state: PENDING},
				{id: "p1-c", zone: "zone-c", state: JOINING},
			},
		})

		set, err := r.GetReplicationSetForOperation(Read)
		require.NoError(t, err)
		require.Len(t, set.Instances, 3)
	})

	t.Run("non-zone-aware", func(t *testing.T) {
		cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
		r := partitionRingMakeRing(t, cfg, partitionRingSpec{
			id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("p1-a", "zone-a"),
				partitionRingActiveMember("p1-b", "zone-b"),
				{id: "p1-c", zone: "zone-c", state: ACTIVE, heartbeat: stale},
			},
		})

		set, err := r.GetReplicationSetForOperation(Read)
		require.NoError(t, err)
		// 3 required - RF/2 = 2 needed; 2 healthy, 0 errors tolerated.
		require.Len(t, set.Instances, 2)
		require.Equal(t, 0, set.MaxErrors)
	})

	t.Run("empty ring", func(t *testing.T) {
		r := partitionRingMakeRing(t, Config{ReplicationFactor: 3})
		_, err := r.GetReplicationSetForOperation(Read)
		require.ErrorIs(t, err, ErrEmptyRing)
	})
}

func TestPartitionRing_ExcludedZones(t *testing.T) {
	cfg := Config{ReplicationFactor: 3, ExcludedZones: []string{"zone-c"}}
	r := partitionRingMakeRing(t, cfg, partitionRingSpec{
		id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
		members: partitionRingThreeZoneMembers("p1"),
	})

	require.False(t, r.HasInstance("p1-c"))
	require.Equal(t, 2, r.InstancesCount())

	rs, err := r.Get(50, Read, nil, nil, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"p1-a", "p1-b"}, partitionRingInstanceIDs(rs.Instances))
}

func TestPartitionRing_InstanceLevelViews(t *testing.T) {
	cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
	r := partitionRingMakeRing(t, cfg, partitionRingSpec{
		id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100},
		members: []partitionRingMember{
			{id: "p1-a", addr: "addr-a", zone: "zone-a", state: ACTIVE},
			{id: "p1-b", addr: "addr-b", zone: "zone-b", state: LEAVING},
			{id: "p1-c", addr: "addr-c", zone: "zone-c", state: ACTIVE, heartbeat: time.Now().Add(-time.Hour)},
		},
	})

	require.Equal(t, 3, r.ReplicationFactor())
	require.Equal(t, 3, r.InstancesCount())
	require.True(t, r.HasInstance("p1-a"))
	require.False(t, r.HasInstance("missing"))

	state, err := r.GetInstanceState("p1-b")
	require.NoError(t, err)
	require.Equal(t, LEAVING, state)
	_, err = r.GetInstanceState("missing")
	require.ErrorIs(t, err, ErrInstanceNotFound)

	id, err := r.GetInstanceIdByAddr("addr-a")
	require.NoError(t, err)
	require.Equal(t, "p1-a", id)
	_, err = r.GetInstanceIdByAddr("missing")
	require.ErrorIs(t, err, ErrInstanceNotFound)

	// GetAllHealthy for Write: only ACTIVE and healthy heartbeat (p1-a).
	healthy, err := r.GetAllHealthy(Write)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"addr-a"}, partitionRingInstanceIDs(healthy.Instances))

	h, u, err := r.GetAllInstanceDescs(Write)
	require.NoError(t, err)
	require.Len(t, h, 1)
	require.Len(t, u, 2)

	descs, err := r.GetInstanceDescsForOperation(Write)
	require.NoError(t, err)
	require.Len(t, descs, 1)
	require.Contains(t, descs, "p1-a")
}

func TestPartitionRing_InstanceLevelViews_EmptyRing(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3})

	_, _, err := r.GetAllInstanceDescs(Read)
	require.ErrorIs(t, err, ErrEmptyRing)

	_, err = r.GetAllHealthy(Read)
	require.ErrorIs(t, err, ErrEmptyRing)

	_, err = r.GetInstanceDescsForOperation(Read)
	require.ErrorIs(t, err, ErrEmptyRing)

	_, err = r.Get(50, Read, nil, nil, nil)
	require.ErrorIs(t, err, ErrEmptyRing)
}

func TestPartitionRing_Service(t *testing.T) {
	ctx := context.Background()
	inmem, closer := consul.NewInMemoryClient(GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })

	cfg := Config{ReplicationFactor: 3, KVStore: kv.Config{Mock: inmem}}
	r, err := NewPartitionRing(cfg, partitionRingName, partitionRingKey, log.NewNopLogger(), nil)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, r))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(ctx, r) })

	// Ring absent at start.
	require.Equal(t, 0, r.InstancesCount())

	// Created via CAS: the ring picks it up.
	writeRing := func(specs ...partitionRingSpec) {
		require.NoError(t, inmem.CAS(ctx, partitionRingKey, func(any) (any, bool, error) {
			return partitionRingMakeDesc(specs...), true, nil
		}))
	}

	writeRing(partitionRingSpec{id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("p1")})
	test.Poll(t, time.Second, 3, func() any { return r.InstancesCount() })

	// An update via CAS is observed.
	writeRing(
		partitionRingSpec{id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("p1")},
		partitionRingSpec{id: "p2", state: PARTITION_ACTIVE, tokens: []uint32{200}, members: partitionRingThreeZoneMembers("p2")},
	)
	test.Poll(t, time.Second, 6, func() any { return r.InstancesCount() })
}

func TestPartitionRing_ServiceInitialStatePresent(t *testing.T) {
	ctx := context.Background()
	inmem, closer := consul.NewInMemoryClient(GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })

	require.NoError(t, inmem.CAS(ctx, partitionRingKey, func(any) (any, bool, error) {
		return partitionRingMakeDesc(partitionRingSpec{id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("p1")}), true, nil
	}))

	cfg := Config{ReplicationFactor: 3, KVStore: kv.Config{Mock: inmem}}
	r, err := NewPartitionRing(cfg, partitionRingName, partitionRingKey, log.NewNopLogger(), nil)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, r))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(ctx, r) })

	// Initial state is present immediately after starting.
	require.Equal(t, 3, r.InstancesCount())
}

func TestPartitionRing_Concurrency(t *testing.T) {
	cfg := Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}
	r := partitionRingMakeRing(t, cfg, partitionRingSpec{
		id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100, 200}, members: partitionRingThreeZoneMembers("p1"),
	})

	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				r.updateRingState(partitionRingMakeDesc(partitionRingSpec{
					id: "p1", state: PARTITION_ACTIVE, tokens: []uint32{100, 200},
					members: partitionRingThreeZoneMembers("p1"),
				}))
			}
		}
	})

	for range 4 {
		wg.Go(func() {
			for j := range 1000 {
				_, _ = r.Get(uint32(j), Read, nil, nil, nil)
				_, _ = r.GetReplicationSetForOperation(Read)
			}
		})
	}

	// Let readers run a bit, then stop the writer.
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// partitionRingNoopKV returns an in-memory KV client for unit tests that only
// drive updateRingState directly.
func partitionRingNoopKV(t *testing.T) kv.Client {
	t.Helper()
	inmem, closer := consul.NewInMemoryClient(GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })
	return inmem
}

func TestPartitionRing_Property(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	states := []PartitionState{PARTITION_NON_READY, PARTITION_ACTIVE, PARTITION_READONLY, PARTITION_DELETED}

	// firstActiveClockwise returns the ID of the first ACTIVE partition clockwise
	// from key, computed independently of the ring internals.
	firstActiveClockwise := func(desc *PartitionRingDesc, key uint32) (string, bool) {
		// Resolve duplicate tokens to the smaller partition ID, matching the ring.
		owner := map[uint32]string{}
		for id, p := range desc.Partitions {
			if p.State == PARTITION_DELETED {
				continue
			}
			for _, tk := range p.Tokens {
				if cur, ok := owner[tk]; !ok || id < cur {
					owner[tk] = id
				}
			}
		}
		toks := make([]uint32, 0, len(owner))
		for tk := range owner {
			toks = append(toks, tk)
		}
		if len(toks) == 0 {
			return "", false
		}
		slices.Sort(toks)
		start := 0
		for start < len(toks) && toks[start] <= key {
			start++
		}
		if start >= len(toks) {
			start = 0
		}
		for n := 0; n < len(toks); n++ {
			id := owner[toks[(start+n)%len(toks)]]
			if desc.Partitions[id].State == PARTITION_ACTIVE {
				return id, true
			}
		}
		return "", false
	}

	for range 1000 {
		numPartitions := 2 + rng.Intn(11)
		specs := make([]partitionRingSpec, 0, numPartitions)
		usedTokens := map[uint32]struct{}{}
		for p := range numPartitions {
			id := partitionRingPropertyID(p)
			numTokens := 1 + rng.Intn(4)
			tokens := make([]uint32, 0, numTokens)
			for range numTokens {
				tk := rng.Uint32()
				if _, ok := usedTokens[tk]; ok {
					continue
				}
				usedTokens[tk] = struct{}{}
				tokens = append(tokens, tk)
			}
			specs = append(specs, partitionRingSpec{
				id:      id,
				state:   states[rng.Intn(len(states))],
				tokens:  tokens,
				members: partitionRingThreeZoneMembers(id),
			})
		}

		desc := partitionRingMakeDesc(specs...)
		r, err := NewPartitionRingWithStoreClientAndStrategy(Config{ReplicationFactor: 3}, partitionRingName, partitionRingKey, partitionRingNoopKV(t), NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
		require.NoError(t, err)
		r.updateRingState(desc)

		key := rng.Uint32()

		wantID, wantOK := firstActiveClockwise(desc, key)
		rs, err := r.Get(key, Write, nil, nil, nil)
		if !wantOK {
			if partitionRingHasTokens(desc) {
				require.ErrorIs(t, err, ErrNoActivePartitions)
			} else {
				require.ErrorIs(t, err, ErrEmptyRing)
			}
			continue
		}
		require.NoError(t, err)
		// (a) a write always returns members of the first ACTIVE partition clockwise.
		require.ElementsMatch(t, []string{wantID + "-a", wantID + "-b", wantID + "-c"}, partitionRingInstanceIDs(rs.Instances))
		require.Equal(t, PARTITION_ACTIVE, desc.Partitions[wantID].State)

		// (b) consistency: flip one partition between ACTIVE and non-ACTIVE and
		// confirm only keys whose target was P before or is P after can change.
		flip := specs[rng.Intn(len(specs))].id
		flipped := partitionRingFlipState(desc, flip)
		rFlip, err := NewPartitionRingWithStoreClientAndStrategy(Config{ReplicationFactor: 3}, partitionRingName, partitionRingKey, partitionRingNoopKV(t), NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
		require.NoError(t, err)
		rFlip.updateRingState(flipped)

		// target returns the ID of the partition a write to k lands on, or "" if
		// the write has no ACTIVE partition or the ring has no tokens.
		target := func(ring *PartitionRing, k uint32) string {
			rs, err := ring.Get(k, Write, nil, nil, nil)
			if err != nil {
				return ""
			}
			// All three members share the partition prefix, so derive it from one.
			return partitionRingPrefix(rs.Instances[0].Addr)
		}

		for range 20 {
			k := rng.Uint32()
			before := target(r, k)
			after := target(rFlip, k)
			if before == flip || after == flip {
				continue
			}
			require.Equal(t, before, after)
		}
	}
}

// partitionRingPrefix returns the partition ID encoded as the prefix of a test
// member ID of the form "<id>-<zone suffix>".
func partitionRingPrefix(memberID string) string {
	prefix, _, _ := strings.CutLast(memberID, "-")
	return prefix
}

// partitionRingFlipState returns a copy of desc with partition id toggled
// between ACTIVE and NON_READY; DELETED partitions are left unchanged.
func partitionRingFlipState(desc *PartitionRingDesc, id string) *PartitionRingDesc {
	out := desc.Clone().(*PartitionRingDesc)
	p := out.Partitions[id]
	switch p.State {
	case PARTITION_ACTIVE:
		p.State = PARTITION_NON_READY
	case PARTITION_DELETED:
		// leave as is
	default:
		p.State = PARTITION_ACTIVE
	}
	out.Partitions[id] = p
	return out
}

func partitionRingPropertyID(i int) string {
	return "p" + string(rune('A'+i))
}

// partitionRingHasTokens reports whether any non-DELETED partition owns a token.
func partitionRingHasTokens(desc *PartitionRingDesc) bool {
	for _, p := range desc.Partitions {
		if p.State != PARTITION_DELETED && len(p.Tokens) > 0 {
			return true
		}
	}
	return false
}

const (
	testPartitionID             = "p-0"
	testPartitionIDOther        = "p-1"
	testPartitionInstanceID     = "ingester-az0-0"
	testPartitionInstanceAddr   = "10.0.0.1:9095"
	testPartitionInstanceZone   = "us-west-2a"
	testPartitionRegisteredTime = int64(1760000000)
	testPartitionStateTime      = int64(1760000500)
	testPartitionTokenOne       = uint32(100)
	testPartitionTokenTwo       = uint32(200)
)

// TestPartitionState_ZeroValueIsNotWritable pins the enum ordering. proto3 cannot
// distinguish an unset field from its zero value, so a default-constructed or
// partially deserialized PartitionDesc deserializes with State at whichever value
// holds 0. That value must be a non-writable one, otherwise a truncated or
// never-initialized record presents as a fully writable partition.
//
// This test exists to fail loudly if the enum is ever reordered.
func TestPartitionState_ZeroValueIsNotWritable(t *testing.T) {
	t.Parallel()

	assert.Equal(t, PartitionState(0), PARTITION_NON_READY,
		"the zero value must stay PARTITION_NON_READY; reordering this enum changes the on-disk format")

	var zeroValued PartitionDesc
	assert.Equal(t, PARTITION_NON_READY, zeroValued.GetState(),
		"a default-constructed PartitionDesc must not be writable")
	assert.NotEqual(t, PARTITION_ACTIVE, zeroValued.GetState())
}

// TestPartitionState_Names guards the text representation, which surfaces in the
// ring debug page and in any JSON rendering of the ring.
func TestPartitionState_Names(t *testing.T) {
	t.Parallel()

	for state, expected := range map[PartitionState]string{
		PARTITION_NON_READY: "PARTITION_NON_READY",
		PARTITION_ACTIVE:    "PARTITION_ACTIVE",
		PARTITION_READONLY:  "PARTITION_READONLY",
		PARTITION_DELETED:   "PARTITION_DELETED",
	} {
		assert.Equal(t, expected, state.String())
	}
}

func TestPartitionRingDesc_RoundTrip(t *testing.T) {
	t.Parallel()

	original := PartitionRingDesc{
		Partitions: map[string]PartitionDesc{
			testPartitionID: {
				State:  PARTITION_ACTIVE,
				Tokens: []uint32{testPartitionTokenOne, testPartitionTokenTwo},
				Instances: map[string]InstanceDesc{
					testPartitionInstanceID: {
						Addr:                testPartitionInstanceAddr,
						State:               ACTIVE,
						Zone:                testPartitionInstanceZone,
						RegisteredTimestamp: testPartitionRegisteredTime,
					},
				},
				RegisteredTimestamp: testPartitionRegisteredTime,
				StateTimestamp:      testPartitionStateTime,
			},
			// A tombstone, which must survive a round trip for deletion to
			// propagate rather than be dropped on the floor.
			testPartitionIDOther: {
				State:          PARTITION_DELETED,
				StateTimestamp: testPartitionStateTime,
			},
		},
	}

	encoded, err := original.Marshal()
	require.NoError(t, err)

	var decoded PartitionRingDesc
	require.NoError(t, decoded.Unmarshal(encoded))

	assert.Equal(t, original, decoded)
	assert.True(t, original.Equal(decoded))

	// Spot-check each field individually, so a field-number change fails here
	// rather than silently in production.
	require.Contains(t, decoded.Partitions, testPartitionID)
	active := decoded.Partitions[testPartitionID]
	assert.Equal(t, PARTITION_ACTIVE, active.State)
	assert.Equal(t, testPartitionRegisteredTime, active.RegisteredTimestamp)
	assert.Equal(t, testPartitionStateTime, active.StateTimestamp)
	assert.Equal(t, testPartitionInstanceZone, active.Instances[testPartitionInstanceID].Zone)

	require.Contains(t, decoded.Partitions, testPartitionIDOther)
	assert.Equal(t, PARTITION_DELETED, decoded.Partitions[testPartitionIDOther].State)
}

// TestPartitionDesc_InstancesAreValuesNotPointers documents the consequence of
// nullable=false on both maps: entries are values, so mutating one is a
// read-modify-write rather than a pointer dereference. Callers that change a
// partition have to write the struct back into the map.
func TestPartitionDesc_InstancesAreValuesNotPointers(t *testing.T) {
	t.Parallel()

	desc := PartitionRingDesc{
		Partitions: map[string]PartitionDesc{
			testPartitionID: {State: PARTITION_NON_READY},
		},
	}

	partition := desc.Partitions[testPartitionID]
	partition.State = PARTITION_ACTIVE

	assert.Equal(t, PARTITION_NON_READY, desc.Partitions[testPartitionID].State,
		"mutating the copy must not affect the map; mutations require a write-back")

	desc.Partitions[testPartitionID] = partition
	assert.Equal(t, PARTITION_ACTIVE, desc.Partitions[testPartitionID].State)
}

// A DELETED partition and a LEFT member are written once and never written
// again, so a DynamoDB item expiry drops them and the ring loses its record of
// the retirement. Every partition ring KV client turns the expiry off, and does
// it on a copy, so the instance ring keeps whatever expiry it was configured
// with.
func TestPartitionRing_KVClientsDoNotExpireRingRows(t *testing.T) {
	t.Parallel()

	const (
		configuredTTL        = 120 * time.Hour
		configuredTable      = "CortexRingKVStore"
		configuredCasRetries = 7
	)

	original := kv.Config{Store: "dynamodb"}
	original.DynamoDB.TTL = configuredTTL
	original.DynamoDB.TableName = configuredTable
	original.DynamoDB.MaxCasRetries = configuredCasRetries

	copied := partitionRingKVConfig(original)

	assert.Zero(t, copied.DynamoDB.TTL)
	// The caller's config belongs to the instance ring, which does rely on the
	// expiry to reap the rows of instances it no longer knows about.
	assert.Equal(t, configuredTTL, original.DynamoDB.TTL)
	// Everything else is the config the operator gave.
	assert.Equal(t, "dynamodb", copied.Store)
	assert.Equal(t, configuredTable, copied.DynamoDB.TableName)
	assert.Equal(t, configuredCasRetries, copied.DynamoDB.MaxCasRetries)
}

package ring

import (
	"fmt"
	"maps"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	partitionTestZones = 3
	partitionTestSeed  = 1
	partitionTestIters = 2000
)

var partitionTestBase = time.Unix(1_700_000_000, 0).UTC()

// Member states the random run picks from, excluding READONLY, which drains the
// whole partition, and LEFT, which only RemoveMember writes.
var partitionTestMemberStates = []InstanceState{ACTIVE, JOINING, LEAVING, PENDING}

// States the random run re-writes a live member in. READONLY is included because
// a member write carries its own state, so it can start and end a drain.
var partitionTestOverwriteStates = []InstanceState{ACTIVE, JOINING, LEAVING, PENDING, READONLY}

// partitionTestMember returns a member in the state an instance joins in.
func partitionTestMember(id, zone string) PartitionMember {
	return PartitionMember{ID: id, Addr: id + ":1234", Zone: zone, State: JOINING}
}

// partitionTestDesc builds a ring from a per-partition list of members, each
// joining and then moving to ACTIVE the way a lifecycler takes it.
func partitionTestDesc(t *testing.T, requiredZones int, members ...[]PartitionMember) *PartitionRingDesc {
	t.Helper()

	d := NewPartitionRingDesc()
	for index, partitionMembers := range members {
		id, err := d.createPartition(index, partitionTestBase)
		require.NoError(t, err)
		for _, m := range partitionMembers {
			require.NoError(t, d.AddMember(id, m, requiredZones, partitionTestBase))
			require.NoError(t, d.SetMemberState(id, m.ID, ACTIVE, requiredZones, partitionTestBase))
		}
	}
	return d
}

// partitionTestDraining builds a single partition from the given members, each
// taken to ACTIVE, and then puts drainer into READONLY.
func partitionTestDraining(t *testing.T, drainer string, members ...PartitionMember) *PartitionRingDesc {
	t.Helper()

	d := partitionTestDesc(t, partitionTestZones, members)
	require.NoError(t, d.SetMemberState("p-0", drainer, READONLY, partitionTestZones, partitionTestBase))
	require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
	return d
}

// partitionTestThreeZones returns one joining member per required zone, built
// fresh on every call because a test mutates what it is given.
func partitionTestThreeZones() []PartitionMember {
	return []PartitionMember{
		partitionTestMember("a", "z0"),
		partitionTestMember("b", "z1"),
		partitionTestMember("c", "z2"),
	}
}

func partitionTestStates(d *PartitionRingDesc) map[string]PartitionState {
	out := make(map[string]PartitionState, len(d.Partitions))
	for id, p := range d.Partitions {
		out[id] = p.State
	}
	return out
}

// FormatPartitionID and ParsePartitionID round-trip a valid index.
func TestFormatAndParsePartitionID(t *testing.T) {
	for _, index := range []int{0, 1, 9, 10, 512, maxPartitionIndex} {
		id := FormatPartitionID(index)
		require.Equal(t, fmt.Sprintf("p-%d", index), id)

		parsed, err := ParsePartitionID(id)
		require.NoError(t, err)
		require.Equal(t, index, parsed)
	}
}

// ParsePartitionID rejects anything but the canonical p-<N> form.
func TestParsePartitionID_Invalid(t *testing.T) {
	for _, id := range []string{
		"", "p-", "p", "0", "partition-0", "P-0", "p_0",
		"p-00", "p-007", "p-+1", "p--1", "p-1 ", " p-1", "p-1.0", "p-0x10",
		"p-2147483648", "p-99999999999999999999",
	} {
		_, err := ParsePartitionID(id)
		require.Error(t, err, "%q should be rejected", id)
	}
}

// Re-claiming with the entry the ring already holds leaves the ring untouched.
func TestClaimPartition_KeepsExistingMembership(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones,
		[]PartitionMember{partitionTestMember("a", "z0")},
		[]PartitionMember{partitionTestMember("b", "z1")},
	)
	before := d.Clone().(*PartitionRingDesc)

	same := partitionTestMember("b", "z1")
	same.State = ACTIVE

	id, created, err := d.ClaimPartition(same, partitionTestZones, partitionTestBase.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, "p-1", id)
	require.False(t, created)
	require.Equal(t, before, d, "an unchanged member must leave the ring untouched")
}

// A re-claim writes a live member's address and state through, not its zone.
func TestClaimPartition_RefreshesLiveMember(t *testing.T) {
	const newAddr = "a:5678"

	t.Run("a new address is written through", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		was := d.Partitions["p-0"].Instances["a"]
		stateTimestamp := d.Partitions["p-0"].StateTimestamp

		moved := partitionTestMember("a", "z0")
		moved.Addr = newAddr
		moved.State = was.State

		id, created, err := d.ClaimPartition(moved, partitionTestZones, partitionTestBase.Add(time.Hour))
		require.NoError(t, err)
		require.Equal(t, "p-0", id)
		require.False(t, created)

		inst := d.Partitions["p-0"].Instances["a"]
		require.Equal(t, newAddr, inst.Addr)
		require.Equal(t, was.RegisteredTimestamp, inst.RegisteredTimestamp, "the slot is the same one")
		require.Greater(t, inst.Timestamp, was.Timestamp, "the write has to outrank the entry it replaces")
		require.Equal(t, stateTimestamp, d.Partitions["p-0"].StateTimestamp, "the partition state did not change")
	})

	t.Run("an ACTIVE partition keeps its writes when a member re-claims as JOINING", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
		require.Equal(t, ACTIVE, d.Partitions["p-0"].Instances["c"].State)
		stateTimestamp := d.Partitions["p-0"].StateTimestamp

		rejoin := partitionTestMember("c", "z2")
		require.Equal(t, JOINING, rejoin.State)

		id, created, err := d.ClaimPartition(rejoin, partitionTestZones, partitionTestBase.Add(time.Hour))
		require.NoError(t, err)
		require.Equal(t, "p-0", id)
		require.False(t, created)

		require.Equal(t, JOINING, d.Partitions["p-0"].Instances["c"].State)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State, "the zone is still covered")
		require.Equal(t, stateTimestamp, d.Partitions["p-0"].StateTimestamp)
	})

	t.Run("a zone change is refused", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		before := d.Clone().(*PartitionRingDesc)

		_, _, err := d.ClaimPartition(partitionTestMember("a", "z1"), partitionTestZones, partitionTestBase.Add(time.Hour))
		require.Error(t, err)
		require.Equal(t, before, d, "a refused zone move must not write")
	})
}

// partitionTestDuplicate builds a ring holding the same live instance in every
// given partition, with the given instance timestamp.
func partitionTestDuplicate(t *testing.T, instanceID string, at map[string]int64, deleted ...string) *PartitionRingDesc {
	t.Helper()

	d := NewPartitionRingDesc()
	for id, timestamp := range at {
		index, err := ParsePartitionID(id)
		require.NoError(t, err)
		tokens, err := GeneratePartitionTokens(index)
		require.NoError(t, err)

		m := partitionTestMember(instanceID, "z0")
		d.Partitions[id] = PartitionDesc{
			State:          PARTITION_NON_READY,
			Tokens:         tokens,
			StateTimestamp: partitionTestBase.Unix(),
			Instances: map[string]InstanceDesc{
				instanceID: {Addr: m.Addr, Zone: m.Zone, State: m.State, Timestamp: timestamp},
			},
		}
	}
	for _, id := range deleted {
		p := d.Partitions[id]
		p.State = PARTITION_DELETED
		d.Partitions[id] = p
	}
	return d
}

// An instance listed in two partitions resolves to the one PartitionRing picks.
func TestPartitionForMember_ResolvesDuplicates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		at      map[string]int64
		deleted []string
		want    string
	}{
		{
			name: "a tie goes to the lower partition ID",
			at:   map[string]int64{"p-0": 100, "p-1": 100},
			want: "p-0",
		},
		{
			name: "the greater timestamp wins",
			at:   map[string]int64{"p-0": 100, "p-1": 200},
			want: "p-1",
		},
		{
			name: "the greater timestamp wins from the lower ID too",
			at:   map[string]int64{"p-0": 200, "p-1": 100},
			want: "p-0",
		},
		{
			name: "a tie is broken on the ID as a string, not as a number",
			at:   map[string]int64{"p-2": 100, "p-10": 100},
			want: "p-10",
		},
		{
			name: "the greater timestamp wins across three partitions",
			at:   map[string]int64{"p-0": 100, "p-1": 300, "p-2": 300},
			want: "p-1",
		},
		{
			name:    "a DELETED partition is passed over whatever its timestamp",
			at:      map[string]int64{"p-0": 900, "p-1": 100},
			deleted: []string{"p-0"},
			want:    "p-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := partitionTestDuplicate(t, "a", tc.at, tc.deleted...)

			got, err := d.PartitionForMember("a")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)

			// The claim follows the same owner and writes nothing.
			before := d.Clone().(*PartitionRingDesc)
			id, created, err := d.ClaimPartition(partitionTestMember("a", "z0"), partitionTestZones, partitionTestBase.Add(time.Hour))
			require.NoError(t, err)
			require.Equal(t, tc.want, id)
			require.False(t, created)
			require.Equal(t, before, d)
		})
	}
}

// The claim picks the lowest partition that takes the member, or creates one.
func TestClaimPartition_Selection(t *testing.T) {
	for _, tc := range []struct {
		name        string
		build       func(t *testing.T) *PartitionRingDesc
		zone        string
		wantID      string
		wantCreated bool
	}{
		{
			name:        "empty ring creates partition 0",
			build:       func(t *testing.T) *PartitionRingDesc { return partitionTestDesc(t, partitionTestZones) },
			zone:        "z0",
			wantID:      "p-0",
			wantCreated: true,
		},
		{
			name: "joins the lowest partition with a free zone",
			build: func(t *testing.T) *PartitionRingDesc {
				return partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
					[]PartitionMember{partitionTestMember("d", "z0")},
				)
			},
			zone:   "z1",
			wantID: "p-1",
		},
		{
			name: "skips a partition that already has this zone",
			build: func(t *testing.T) *PartitionRingDesc {
				return partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{partitionTestMember("a", "z0")},
					[]PartitionMember{partitionTestMember("b", "z1")},
				)
			},
			zone:   "z1",
			wantID: "p-0",
		},
		{
			name: "skips a READONLY partition",
			build: func(t *testing.T) *PartitionRingDesc {
				d := partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{partitionTestMember("a", "z0")},
					[]PartitionMember{partitionTestMember("b", "z0")},
				)
				require.NoError(t, d.SetMemberState("p-0", "a", READONLY, partitionTestZones, partitionTestBase))
				return d
			},
			zone:   "z1",
			wantID: "p-1",
		},
		{
			name: "skips a DELETED partition and reuses its index",
			build: func(t *testing.T) *PartitionRingDesc {
				d := partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{},
					[]PartitionMember{partitionTestMember("b", "z0")},
				)
				require.NoError(t, d.DeletePartition("p-0", partitionTestBase))
				return d
			},
			zone:        "z0",
			wantID:      "p-0",
			wantCreated: true,
		},
		{
			name: "creates at the lowest absent index when every partition is full",
			build: func(t *testing.T) *PartitionRingDesc {
				return partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
				)
			},
			zone:        "z0",
			wantID:      "p-1",
			wantCreated: true,
		},
		{
			name: "ignores a tombstoned member when checking the zone",
			build: func(t *testing.T) *PartitionRingDesc {
				d := partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{partitionTestMember("a", "z0")},
				)
				require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
				return d
			},
			zone:   "z0",
			wantID: "p-0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := tc.build(t)
			now := partitionTestBase.Add(time.Hour)

			id, created, err := d.ClaimPartition(partitionTestMember("new", tc.zone), partitionTestZones, now)
			require.NoError(t, err)
			require.Equal(t, tc.wantID, id)
			require.Equal(t, tc.wantCreated, created)

			inst, ok := d.Partitions[id].Instances["new"]
			require.True(t, ok)
			require.Equal(t, tc.zone, inst.Zone)
			require.Empty(t, inst.Tokens, "tokens belong to the partition, not the member")
		})
	}
}

// Reusing a DELETED index leaves no live member from the partition before it.
func TestClaimPartition_ReusedIndexHasNoLiveMembersFromBefore(t *testing.T) {
	for _, tc := range []struct {
		name         string
		removeFirst  bool
		wantPrevious []string
	}{
		{name: "members removed before the delete", removeFirst: true, wantPrevious: []string{"a", "b"}},
		{name: "members still live at the delete", wantPrevious: []string{"a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := partitionTestDesc(t, partitionTestZones,
				[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1")},
			)

			if tc.removeFirst {
				for _, id := range tc.wantPrevious {
					require.NoError(t, d.RemoveMember("p-0", id, partitionTestZones, partitionTestBase))
				}
				require.NoError(t, d.DeletePartition("p-0", partitionTestBase))
			} else {
				// DeletePartition refuses while members are live, but a merge
				// resolves metadata and members separately, so this is reachable.
				p := d.Partitions["p-0"]
				p.State = PARTITION_DELETED
				p.Tokens = nil
				p.StateTimestamp = partitionTestBase.Unix()
				d.Partitions["p-0"] = p
				require.Equal(t, 2, partitionLiveMembers(d.Partitions["p-0"]))
			}
			oldStateTimestamp := d.Partitions["p-0"].StateTimestamp

			id, created, err := d.ClaimPartition(partitionTestMember("c", "z2"), partitionTestZones, partitionTestBase.Add(time.Minute))
			require.NoError(t, err)
			require.Equal(t, "p-0", id)
			require.True(t, created)

			p := d.Partitions["p-0"]
			require.Equal(t, PARTITION_NON_READY, p.State)
			require.Greater(t, p.StateTimestamp, oldStateTimestamp)
			require.Equal(t, 1, partitionLiveMembers(p))

			for _, old := range tc.wantPrevious {
				inst, ok := p.Instances[old]
				require.True(t, ok, "%s should remain as a tombstone", old)
				require.Equal(t, LEFT, inst.State)
			}

			tokens, err := GeneratePartitionTokens(0)
			require.NoError(t, err)
			require.Equal(t, []uint32(tokens), p.Tokens)
		})
	}
}

// Reusing an index tombstones live members without restamping older tombstones.
func TestPartitionRingDesc_ReusedIndexKeepsEarlierTombstones(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones,
		[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1")},
	)
	require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))

	tombstone := d.Partitions["p-0"].Instances["a"]
	require.Equal(t, LEFT, tombstone.State)
	live := d.Partitions["p-0"].Instances["b"]
	require.NotEqual(t, LEFT, live.State)

	// A merge resolves metadata and members separately, so a DELETED partition
	// can still be holding a live member.
	p := d.Partitions["p-0"]
	p.State = PARTITION_DELETED
	p.Tokens = nil
	d.Partitions["p-0"] = p

	_, err := d.createPartition(0, partitionTestBase.Add(time.Hour))
	require.NoError(t, err)

	require.Equal(t, tombstone, d.Partitions["p-0"].Instances["a"], "an earlier tombstone is left as it is")

	converted := d.Partitions["p-0"].Instances["b"]
	require.Equal(t, LEFT, converted.State)
	require.Greater(t, converted.Timestamp, live.Timestamp, "a live member is tombstoned as of now")
}

// A rejoining member's timestamp passes the tombstone it replaces.
func TestClaimPartition_RejoinOutrunsTombstone(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
	require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
	tombstone := d.Partitions["p-0"].Instances["a"].Timestamp

	id, created, err := d.ClaimPartition(partitionTestMember("a", "z0"), partitionTestZones, partitionTestBase)
	require.NoError(t, err)
	require.Equal(t, "p-0", id)
	require.False(t, created)

	inst := d.Partitions["p-0"].Instances["a"]
	require.Equal(t, JOINING, inst.State)
	require.Greater(t, inst.Timestamp, tombstone)
}

// A claim with an invalid member or zone count fails and writes nothing.
func TestClaimPartition_Rejections(t *testing.T) {
	for _, tc := range []struct {
		name          string
		member        PartitionMember
		requiredZones int
	}{
		{name: "no instance ID", member: PartitionMember{Addr: "a:1", Zone: "z0"}, requiredZones: 3},
		{name: "no address", member: PartitionMember{ID: "a", Zone: "z0"}, requiredZones: 3},
		{name: "no zone", member: PartitionMember{ID: "a", Addr: "a:1"}, requiredZones: 3},
		{name: "member state LEFT", member: PartitionMember{ID: "a", Addr: "a:1", Zone: "z0", State: LEFT}, requiredZones: 3},
		{name: "zero required zones", member: partitionTestMember("a", "z0"), requiredZones: 0},
		{name: "negative required zones", member: partitionTestMember("a", "z0"), requiredZones: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
			before := d.Clone().(*PartitionRingDesc)

			_, _, err := d.ClaimPartition(tc.member, tc.requiredZones, partitionTestBase)
			require.Error(t, err)
			require.Equal(t, before, d, "a rejected claim must not write")
		})
	}
}

// A member new to a partition arrives only as PENDING or JOINING.
func TestPartitionRingDesc_ArrivingMemberJoinsPendingOrJoining(t *testing.T) {
	arriving := func(instanceID, zone string, state InstanceState) PartitionMember {
		m := partitionTestMember(instanceID, zone)
		m.State = state
		return m
	}

	t.Run("refused", func(t *testing.T) {
		for _, state := range []InstanceState{ACTIVE, READONLY, LEAVING} {
			t.Run(state.String(), func(t *testing.T) {
				t.Run("by creating a partition", func(t *testing.T) {
					d := NewPartitionRingDesc()

					_, _, err := d.ClaimPartition(arriving("a", "z0", state), 1, partitionTestBase)
					require.Error(t, err)
					require.Empty(t, d.Partitions, "a rejected claim must not create a partition")
				})

				t.Run("by joining an empty partition", func(t *testing.T) {
					d := partitionTestDesc(t, partitionTestZones, []PartitionMember{})
					before := d.Clone().(*PartitionRingDesc)

					_, _, err := d.ClaimPartition(arriving("a", "z0", state), partitionTestZones, partitionTestBase)
					require.Error(t, err)
					require.Error(t, d.AddMember("p-0", arriving("a", "z0", state), partitionTestZones, partitionTestBase))
					require.Equal(t, before, d, "a rejected member must not be written")
				})

				t.Run("by rejoining on top of its own tombstone", func(t *testing.T) {
					d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
					require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
					before := d.Clone().(*PartitionRingDesc)

					_, _, err := d.ClaimPartition(arriving("a", "z0", state), partitionTestZones, partitionTestBase)
					require.Error(t, err)
					require.Error(t, d.AddMember("p-0", arriving("a", "z0", state), partitionTestZones, partitionTestBase))
					require.Equal(t, before, d, "a rejected member must not be written")
				})
			})
		}
	})

	t.Run("accepted", func(t *testing.T) {
		for _, state := range []InstanceState{PENDING, JOINING} {
			t.Run(state.String(), func(t *testing.T) {
				d := partitionTestDesc(t, partitionTestZones, []PartitionMember{})

				require.NoError(t, d.AddMember("p-0", arriving("a", "z0", state), partitionTestZones, partitionTestBase))
				require.Equal(t, state, d.Partitions["p-0"].Instances["a"].State)
				require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
			})
		}
	})

	// ACTIVE is the zero value of InstanceState, so a member built without a
	// State is asking to arrive ACTIVE, and validate only refuses LEFT.
	t.Run("a state field left out is refused", func(t *testing.T) {
		require.Equal(t, InstanceState(0), ACTIVE, "the case only arises while ACTIVE is the zero value")

		forgotten := PartitionMember{ID: "a", Addr: "a:1234", Zone: "z0"}
		require.NoError(t, forgotten.validate())

		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{})
		require.Error(t, d.AddMember("p-0", forgotten, partitionTestZones, partitionTestBase))
	})

	// A live member is re-written rather than arriving, so it carries any state.
	t.Run("a live member is written in any state", func(t *testing.T) {
		for _, state := range []InstanceState{ACTIVE, READONLY, LEAVING, PENDING, JOINING} {
			t.Run(state.String(), func(t *testing.T) {
				d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
				require.Equal(t, ACTIVE, d.Partitions["p-0"].Instances["a"].State)

				require.NoError(t, d.AddMember("p-0", arriving("a", "z0", state), partitionTestZones, partitionTestBase.Add(time.Hour)))
				require.Equal(t, state, d.Partitions["p-0"].Instances["a"].State)
			})
		}
	})
}

// An empty partition ID still resolves by timestamp, whatever the map order.
func TestPartitionForMember_EmptyPartitionIDDoesNotCorruptTheResult(t *testing.T) {
	// Enough runs to exercise Go's randomised map order in both directions.
	const runs = 1000

	build := func(timestamps map[string]int64) func() *PartitionRingDesc {
		return func() *PartitionRingDesc {
			d := NewPartitionRingDesc()
			for id, timestamp := range timestamps {
				d.Partitions[id] = PartitionDesc{
					State:     PARTITION_ACTIVE,
					Instances: map[string]InstanceDesc{"a": {Addr: "a:1234", Zone: "z0", State: ACTIVE, Timestamp: timestamp}},
				}
			}
			return d
		}
	}

	for _, tc := range []struct {
		name  string
		build func() *PartitionRingDesc
		want  string
	}{
		{
			name:  "the empty ID wins on the greater timestamp",
			build: build(map[string]int64{"": 9999, "p-1": 1}),
			want:  "",
		},
		{
			name:  "the empty ID loses on the lower timestamp",
			build: build(map[string]int64{"": 1, "p-1": 9999}),
			want:  "p-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range runs {
				got, err := tc.build().PartitionForMember("a")
				require.NoError(t, err, "a live member is a member whatever the map order")
				require.Equal(t, tc.want, got)
			}
		})
	}
}

// An unchanged member write reconciles the partition, writing no member.
func TestPartitionRingDesc_UnchangedMemberWrite(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	// Every zone ACTIVE, so the partition belongs in PARTITION_ACTIVE.
	build := func(t *testing.T) *PartitionRingDesc {
		t.Helper()

		d := partitionTestDesc(t, partitionTestZones, partitionTestThreeZones())
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
		return d
	}

	// The entry the ring already holds for a.
	same := func() PartitionMember {
		m := partitionTestMember("a", "z0")
		m.State = ACTIVE
		return m
	}

	for _, tc := range []struct {
		name string
		run  func(t *testing.T, d *PartitionRingDesc)
	}{
		{
			name: "AddMember",
			run: func(t *testing.T, d *PartitionRingDesc) {
				require.NoError(t, d.AddMember("p-0", same(), partitionTestZones, later))
			},
		},
		{
			name: "ClaimPartition",
			run: func(t *testing.T, d *PartitionRingDesc) {
				id, created, err := d.ClaimPartition(same(), partitionTestZones, later)
				require.NoError(t, err)
				require.Equal(t, "p-0", id)
				require.False(t, created)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("leaves the member and the partition alone", func(t *testing.T) {
				d := build(t)
				before := d.Clone().(*PartitionRingDesc)

				tc.run(t, d)
				require.Equal(t, before, d)
			})

			t.Run("still reconciles a stored state its members disagree with", func(t *testing.T) {
				d := build(t)
				p := d.Partitions["p-0"]
				p.State = PARTITION_READONLY
				d.Partitions["p-0"] = p
				require.False(t, partitionHasReadOnlyMember(d.Partitions["p-0"]))
				member := d.Partitions["p-0"].Instances["a"]
				drainedAt := d.Partitions["p-0"].StateTimestamp

				tc.run(t, d)

				require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
				require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)
				require.Equal(t, member, d.Partitions["p-0"].Instances["a"], "the partition was repaired without writing a member")
			})
		})
	}
}

// A stored drain with no draining member is joined and reconciled away.
func TestClaimPartition_StaleStoredDrainIsJoinedAndReconciled(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
	p := d.Partitions["p-0"]
	p.State = PARTITION_READONLY
	d.Partitions["p-0"] = p
	require.False(t, partitionHasReadOnlyMember(d.Partitions["p-0"]))
	drainedAt := d.Partitions["p-0"].StateTimestamp

	id, created, err := d.ClaimPartition(partitionTestMember("new", "z1"), partitionTestZones, partitionTestBase.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, "p-0", id)
	require.False(t, created)
	require.Len(t, d.Partitions, 1, "the claimer took the free slot rather than a new partition")

	require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
	require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)
}

// A non-canonical partition ID blocks creating a partition but not joining.
func TestClaimPartition_NonCanonicalPartitionID(t *testing.T) {
	t.Run("joining a canonical partition still works", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		d.Partitions["p-00"] = PartitionDesc{State: PARTITION_ACTIVE}

		id, created, err := d.ClaimPartition(partitionTestMember("b", "z1"), partitionTestZones, partitionTestBase)
		require.NoError(t, err)
		require.Equal(t, "p-0", id)
		require.False(t, created)
	})

	t.Run("creating fails closed, and the unplaceable partition is not joined", func(t *testing.T) {
		d := NewPartitionRingDesc()
		// Room for a member, but an ID that cannot be placed by index.
		d.Partitions["p-00"] = PartitionDesc{State: PARTITION_ACTIVE}

		_, _, err := d.ClaimPartition(partitionTestMember("a", "z0"), partitionTestZones, partitionTestBase)
		require.Error(t, err)
		require.Len(t, d.Partitions, 1, "a rejected claim must not write")
		require.Empty(t, d.Partitions["p-00"].Instances)
	})
}

// The partition state follows its members through activation, drain and delete.
func TestPartitionState_Rules(t *testing.T) {
	t.Run("NON_READY becomes ACTIVE once every required zone has an ACTIVE member", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{})
		for i, zone := range []string{"z0", "z1", "z2"} {
			id := fmt.Sprintf("i%d", i)
			require.NoError(t, d.AddMember("p-0", partitionTestMember(id, zone), partitionTestZones, partitionTestBase))
			require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State, "%s has only joined", id)

			require.NoError(t, d.SetMemberState("p-0", id, ACTIVE, partitionTestZones, partitionTestBase))

			want := PARTITION_NON_READY
			if i == partitionTestZones-1 {
				want = PARTITION_ACTIVE
			}
			require.Equal(t, want, d.Partitions["p-0"].State)
		}
	})

	t.Run("covering the zones is not enough while the members are still joining", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{})
		for i, zone := range []string{"z0", "z1", "z2"} {
			m := partitionTestMember(fmt.Sprintf("i%d", i), zone)
			m.State = JOINING
			require.NoError(t, d.AddMember("p-0", m, partitionTestZones, partitionTestBase))
		}

		// A write counts only ACTIVE members, so covered zones are not enough.
		require.Equal(t, partitionTestZones, partitionLiveZones(d.Partitions["p-0"]))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

		for i := range partitionTestZones {
			require.NoError(t, d.SetMemberState("p-0", fmt.Sprintf("i%d", i), ACTIVE, partitionTestZones, partitionTestBase))

			want := PARTITION_NON_READY
			if i == partitionTestZones-1 {
				want = PARTITION_ACTIVE
			}
			require.Equal(t, want, d.Partitions["p-0"].State, "with %d ACTIVE member(s)", i+1)
		}
	})

	t.Run("an ACTIVE partition rides out a member restart", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

		for _, state := range []InstanceState{LEAVING, PENDING, JOINING} {
			require.NoError(t, d.SetMemberState("p-0", "c", state, partitionTestZones, partitionTestBase))
			require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State, "member in state %s", state)
		}
		require.Equal(t, partitionTestZones-1, partitionActiveZones(d.Partitions["p-0"]))
	})

	t.Run("re-activation needs every zone ACTIVE again", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.NoError(t, d.SetMemberState("p-0", "a", JOINING, partitionTestZones, partitionTestBase))

		// Losing the zone drops the partition, and getting it back does not
		// restore ACTIVE while the member cannot serve.
		require.NoError(t, d.RemoveMember("p-0", "c", partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

		rejoin := partitionTestMember("c", "z2")
		rejoin.State = JOINING
		require.NoError(t, d.AddMember("p-0", rejoin, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

		require.NoError(t, d.SetMemberState("p-0", "c", ACTIVE, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

		require.NoError(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
	})

	t.Run("an ACTIVE partition that loses a zone goes back to NON_READY", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

		require.NoError(t, d.RemoveMember("p-0", "c", partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
	})

	t.Run("readiness counts zones not members", func(t *testing.T) {
		// AddMember refuses a second member in a zone, so these are set by hand.
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		require.Error(t, d.AddMember("p-0", partitionTestMember("b", "z0"), partitionTestZones, partitionTestBase))

		p := d.Partitions["p-0"]
		p.Instances["b"] = InstanceDesc{Addr: "b:1", Zone: "z0", State: ACTIVE}
		p.Instances["c"] = InstanceDesc{Addr: "c:1", Zone: "z0", State: ACTIVE}
		d.Partitions["p-0"] = p

		require.Equal(t, 1, partitionLiveZones(d.Partitions["p-0"]))
		require.Equal(t, PARTITION_NON_READY, partitionTargetState(d.Partitions["p-0"], partitionTestZones))
	})

	t.Run("a drain holds for as long as a live member is READONLY", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1")},
		)
		require.NoError(t, d.SetMemberState("p-0", "a", READONLY, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)

		// a is still READONLY, so none of these writes ends the drain.
		require.NoError(t, d.AddMember("p-0", partitionTestMember("c", "z2"), partitionTestZones, partitionTestBase))
		require.NoError(t, d.SetMemberState("p-0", "c", ACTIVE, partitionTestZones, partitionTestBase))
		require.NoError(t, d.RemoveMember("p-0", "b", partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)

		// Ending the drain leaves two of three zones ACTIVE, so not writable yet.
		require.NoError(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
	})

	t.Run("DELETED is a tombstone", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
		require.NoError(t, d.DeletePartition("p-0", partitionTestBase))

		require.Empty(t, d.Partitions["p-0"].Tokens, "a tombstone owns nothing")
		require.Error(t, d.AddMember("p-0", partitionTestMember("b", "z1"), partitionTestZones, partitionTestBase))
		require.Error(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, partitionTestBase))
		require.NoError(t, d.DeletePartition("p-0", partitionTestBase), "deleting twice is a no-op")
		require.Equal(t, PARTITION_DELETED, d.Partitions["p-0"].State)
	})
}

// DeletePartition refuses while a member is live and succeeds once it is gone.
func TestPartitionRingDesc_DeletePartition_RefusesWithLiveMembers(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})

	require.Error(t, d.DeletePartition("p-0", partitionTestBase))
	require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

	require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
	require.NoError(t, d.DeletePartition("p-0", partitionTestBase))
}

// AddMember refuses an unknown partition, a held zone and a full partition.
func TestPartitionRingDesc_AddMember_Rejections(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(t *testing.T) *PartitionRingDesc
		zone  string
	}{
		{
			name:  "unknown partition",
			build: func(t *testing.T) *PartitionRingDesc { return NewPartitionRingDesc() },
			zone:  "z0",
		},
		{
			name: "zone already taken",
			build: func(t *testing.T) *PartitionRingDesc {
				return partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
			},
			zone: "z0",
		},
		{
			name: "partition already at the required zone count",
			build: func(t *testing.T) *PartitionRingDesc {
				return partitionTestDesc(t, partitionTestZones,
					[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
				)
			},
			zone: "z3",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := tc.build(t)
			before := partitionTestStates(d)

			require.Error(t, d.AddMember("p-0", partitionTestMember("new", tc.zone), partitionTestZones, partitionTestBase))
			require.NotContains(t, d.Partitions["p-0"].Instances, "new")
			require.Equal(t, before, partitionTestStates(d))
		})
	}
}

// A heartbeat moves only the member timestamp, and only forward.
func TestPartitionRingDesc_HeartbeatMember(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
	stateTimestamp := d.Partitions["p-0"].StateTimestamp

	t.Run("moves the timestamp forward only", func(t *testing.T) {
		require.NoError(t, d.HeartbeatMember("p-0", "a", partitionTestBase.Add(time.Minute)))
		require.Equal(t, partitionTestBase.Add(time.Minute).Unix(), d.Partitions["p-0"].Instances["a"].Timestamp)

		require.NoError(t, d.HeartbeatMember("p-0", "a", partitionTestBase.Add(-time.Hour)))
		require.Equal(t, partitionTestBase.Add(time.Minute).Unix(), d.Partitions["p-0"].Instances["a"].Timestamp)
	})

	t.Run("leaves the partition timestamp alone", func(t *testing.T) {
		require.Equal(t, stateTimestamp, d.Partitions["p-0"].StateTimestamp)
	})

	t.Run("rejections", func(t *testing.T) {
		require.Error(t, d.HeartbeatMember("p-1", "a", partitionTestBase))
		require.ErrorIs(t, d.HeartbeatMember("p-0", "missing", partitionTestBase), ErrPartitionMemberNotFound)

		require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
		require.Error(t, d.HeartbeatMember("p-0", "a", partitionTestBase), "a tombstone must not be restamped")
	})
}

// A DELETED partition is never reconciled into a live state.
func TestPartitionRingDesc_DeletedPartitionIsNeverReconciled(t *testing.T) {
	// Set directly: only a merge leaves live members in a DELETED partition.
	deleted := func(t *testing.T) *PartitionRingDesc {
		t.Helper()

		d := partitionTestDesc(t, partitionTestZones, partitionTestThreeZones())
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

		p := d.Partitions["p-0"]
		p.State = PARTITION_DELETED
		d.Partitions["p-0"] = p
		return d
	}

	t.Run("a heartbeat is refused and writes nothing", func(t *testing.T) {
		d := deleted(t)

		// Compared as clones, so both sides get the same round trip and the
		// difference is the write rather than the encoding.
		before := d.Clone()
		require.Error(t, d.HeartbeatMember("p-0", "a", partitionTestBase.Add(time.Hour)))
		require.Equal(t, before, d.Clone(), "a refused heartbeat must leave the ring exactly as it found it")
	})

	t.Run("a member state change is refused and writes nothing", func(t *testing.T) {
		d := deleted(t)

		before := d.Clone()
		require.Error(t, d.SetMemberState("p-0", "a", READONLY, partitionTestZones, partitionTestBase.Add(time.Hour)))
		require.Equal(t, before, d.Clone(), "a refused state change must leave the ring exactly as it found it")
	})

	t.Run("the target state stays DELETED with every zone ACTIVE", func(t *testing.T) {
		p := deleted(t).Partitions["p-0"]
		require.Equal(t, partitionTestZones, partitionActiveZones(p), "the members have to be the ones that would otherwise make it ACTIVE")

		// The same membership in a live state does reconcile to ACTIVE, so what
		// holds the partition at DELETED is the stored state, not its members.
		live := p
		live.State = PARTITION_ACTIVE
		require.Equal(t, PARTITION_ACTIVE, partitionTargetState(live, partitionTestZones))

		require.Equal(t, PARTITION_DELETED, partitionTargetState(p, partitionTestZones))
	})
}

// Writing a live member as READONLY drains the partition on any write path.
func TestPartitionRingDesc_ReadOnlyMemberDrainsOnAnyWrite(t *testing.T) {
	t.Run("re-writing a live member as READONLY", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1")},
		)
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

		// Only a live member may be written READONLY.
		m := partitionTestMember("b", "z1")
		m.State = READONLY
		require.NoError(t, d.AddMember("p-0", m, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
	})

	t.Run("re-claiming as READONLY", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

		m := partitionTestMember("b", "z1")
		m.State = READONLY
		id, created, err := d.ClaimPartition(m, partitionTestZones, partitionTestBase)
		require.NoError(t, err)
		require.Equal(t, "p-0", id)
		require.False(t, created)
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
	})
}

// SetMemberState moves one member and reconciles the partition around it.
func TestPartitionRingDesc_SetMemberState(t *testing.T) {
	t.Run("a READONLY member makes the whole partition READONLY", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

		require.NoError(t, d.SetMemberState("p-0", "b", READONLY, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
		require.Equal(t, READONLY, d.Partitions["p-0"].Instances["b"].State)
	})

	t.Run("a member dropping out of ACTIVE does not drop the partition", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.NoError(t, d.SetMemberState("p-0", "b", JOINING, partitionTestZones, partitionTestBase))
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
		require.Equal(t, JOINING, d.Partitions["p-0"].Instances["b"].State)
	})

	// Re-asserting the state a member already holds must not restamp it.
	t.Run("setting the state a member already has writes nothing", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		before := d.Partitions["p-0"].Instances["a"]

		require.NoError(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, partitionTestBase.Add(time.Hour)))
		require.Equal(t, before, d.Partitions["p-0"].Instances["a"])
	})

	t.Run("a state change outruns a heartbeat in the same second", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		require.NoError(t, d.HeartbeatMember("p-0", "a", partitionTestBase))
		beat := d.Partitions["p-0"].Instances["a"].Timestamp

		require.NoError(t, d.SetMemberState("p-0", "a", LEAVING, partitionTestZones, partitionTestBase))
		require.Greater(t, d.Partitions["p-0"].Instances["a"].Timestamp, beat)
	})

	t.Run("rejections", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		require.Error(t, d.SetMemberState("p-0", "a", LEFT, partitionTestZones, partitionTestBase))
		require.Error(t, d.SetMemberState("p-0", "a", ACTIVE, 0, partitionTestBase))
		require.Error(t, d.SetMemberState("p-1", "a", ACTIVE, partitionTestZones, partitionTestBase))
		require.ErrorIs(t, d.SetMemberState("p-0", "missing", ACTIVE, partitionTestZones, partitionTestBase), ErrPartitionMemberNotFound)
		require.Equal(t, ACTIVE, d.Partitions["p-0"].Instances["a"].State)

		// A tombstone takes no state and must not be restamped.
		require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
		tombstone := d.Partitions["p-0"].Instances["a"]
		require.Error(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, partitionTestBase.Add(time.Hour)))
		require.Equal(t, tombstone, d.Partitions["p-0"].Instances["a"])
	})
}

// A drain ends only when the last live READONLY member leaves that state.
func TestPartitionRingDesc_SetMemberState_CancelsDrain(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)
	threeZones := partitionTestThreeZones

	t.Run("the partition is writable again with every other zone ACTIVE", func(t *testing.T) {
		d := partitionTestDraining(t, "b", threeZones()...)
		drainedAt := d.Partitions["p-0"].StateTimestamp

		require.NoError(t, d.SetMemberState("p-0", "b", ACTIVE, partitionTestZones, later))

		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
		require.Equal(t, ACTIVE, d.Partitions["p-0"].Instances["b"].State)
		require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)
	})

	t.Run("the partition is NON_READY while another zone is still joining", func(t *testing.T) {
		d := partitionTestDraining(t, "b", threeZones()...)
		require.NoError(t, d.SetMemberState("p-0", "c", JOINING, partitionTestZones, later))

		require.NoError(t, d.SetMemberState("p-0", "b", ACTIVE, partitionTestZones, later))

		// A write counts only ACTIVE members, so the partition is not writable.
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
	})

	t.Run("another draining member holds the partition", func(t *testing.T) {
		d := partitionTestDraining(t, "b", threeZones()...)
		require.NoError(t, d.SetMemberState("p-0", "c", READONLY, partitionTestZones, later))
		drainedAt := d.Partitions["p-0"].StateTimestamp

		require.NoError(t, d.SetMemberState("p-0", "b", ACTIVE, partitionTestZones, later))
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
		require.Equal(t, ACTIVE, d.Partitions["p-0"].Instances["b"].State, "the member comes back either way")
		require.Equal(t, drainedAt, d.Partitions["p-0"].StateTimestamp, "the partition state did not change")

		require.NoError(t, d.SetMemberState("p-0", "c", ACTIVE, partitionTestZones, later))
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
	})

	t.Run("a tombstoned member that was draining holds nothing", func(t *testing.T) {
		d := partitionTestDraining(t, "b", threeZones()...)
		require.NoError(t, d.SetMemberState("p-0", "c", READONLY, partitionTestZones, later))
		require.NoError(t, d.RemoveMember("p-0", "c", partitionTestZones, later))
		require.Equal(t, LEFT, d.Partitions["p-0"].Instances["c"].State)
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)

		// Two zones are left, so the drain is over but the partition is not.
		require.NoError(t, d.SetMemberState("p-0", "b", ACTIVE, partitionTestZones, later))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
	})

	t.Run("a member restarting does not end another member's drain", func(t *testing.T) {
		for _, restart := range []InstanceState{PENDING, JOINING} {
			t.Run(restart.String(), func(t *testing.T) {
				d := partitionTestDraining(t, "c", threeZones()...)
				require.NoError(t, d.SetMemberState("p-0", "a", restart, partitionTestZones, later))
				drainedAt := d.Partitions["p-0"].StateTimestamp

				require.NoError(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, later))

				require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
				require.Equal(t, READONLY, d.Partitions["p-0"].Instances["c"].State)
				require.Equal(t, drainedAt, d.Partitions["p-0"].StateTimestamp)
			})
		}
	})

	t.Run("a removed draining member holds nothing", func(t *testing.T) {
		d := partitionTestDraining(t, "c", threeZones()...)
		drainedAt := d.Partitions["p-0"].StateTimestamp

		// The drain belonged to c, so removing c ends it, with two zones ACTIVE.
		require.NoError(t, d.RemoveMember("p-0", "c", partitionTestZones, later))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
		require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)

		// Another member restarting then reconciles on the ordinary rules.
		reconciledAt := d.Partitions["p-0"].StateTimestamp
		require.NoError(t, d.SetMemberState("p-0", "a", JOINING, partitionTestZones, later))
		require.NoError(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, later))
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
		require.Equal(t, reconciledAt, d.Partitions["p-0"].StateTimestamp)
	})

	t.Run("the only draining member leaving READONLY ends the drain", func(t *testing.T) {
		for _, step := range []struct {
			name string
			run  func(d *PartitionRingDesc) error
		}{
			{
				name: "going LEAVING",
				run: func(d *PartitionRingDesc) error {
					return d.SetMemberState("p-0", "c", LEAVING, partitionTestZones, later)
				},
			},
			{
				name: "being removed",
				run: func(d *PartitionRingDesc) error {
					return d.RemoveMember("p-0", "c", partitionTestZones, later)
				},
			},
		} {
			t.Run(step.name, func(t *testing.T) {
				d := partitionTestDraining(t, "c", threeZones()...)
				drainedAt := d.Partitions["p-0"].StateTimestamp

				require.NoError(t, step.run(d))

				// c is no longer READONLY either way, with two zones ACTIVE.
				require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
				require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)
			})
		}
	})
}

// Every write path that clears the last READONLY member ends the drain.
func TestPartitionRingDesc_DrainEndsOnEveryWritePath(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	// The drainer coming back as ACTIVE.
	active := func() PartitionMember {
		m := partitionTestMember("b", "z1")
		m.State = ACTIVE
		return m
	}

	for _, tc := range []struct {
		name string
		run  func(t *testing.T, d *PartitionRingDesc)
	}{
		{
			name: "SetMemberState",
			run: func(t *testing.T, d *PartitionRingDesc) {
				require.NoError(t, d.SetMemberState("p-0", "b", ACTIVE, partitionTestZones, later))
			},
		},
		{
			name: "AddMember",
			run: func(t *testing.T, d *PartitionRingDesc) {
				require.NoError(t, d.AddMember("p-0", active(), partitionTestZones, later))
			},
		},
		{
			name: "ClaimPartition",
			run: func(t *testing.T, d *PartitionRingDesc) {
				id, created, err := d.ClaimPartition(active(), partitionTestZones, later)
				require.NoError(t, err)
				require.Equal(t, "p-0", id)
				require.False(t, created, "the drainer re-claims the partition it already owns")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := partitionTestDraining(t, "b", partitionTestThreeZones()...)
			drainedAt := d.Partitions["p-0"].StateTimestamp

			tc.run(t, d)

			require.Equal(t, ACTIVE, d.Partitions["p-0"].Instances["b"].State)
			require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
			require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)
		})
	}
}

// A drained instance re-claiming its partition refills it in place.
func TestPartitionRingDesc_ReclaimedDrainerRefillsItsPartition(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	d := partitionTestDraining(t, "b", partitionTestThreeZones()...)
	tokens := d.Partitions["p-0"].Tokens
	registered := d.Partitions["p-0"].RegisteredTimestamp

	// The instance comes back the way a lifecycler starts it, not as ACTIVE.
	id, created, err := d.ClaimPartition(partitionTestMember("b", "z1"), partitionTestZones, later)
	require.NoError(t, err)
	require.Equal(t, "p-0", id)
	require.False(t, created)

	// The drain is over, and the two zones still ACTIVE are short of three.
	require.Equal(t, JOINING, d.Partitions["p-0"].Instances["b"].State)
	require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)

	for _, instanceID := range []string{"a", "b", "c"} {
		require.NoError(t, d.SetMemberState("p-0", instanceID, ACTIVE, partitionTestZones, later))
	}
	require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

	// The partition still owns the token range it was serving.
	require.Len(t, d.Partitions, 1)
	require.Equal(t, tokens, d.Partitions["p-0"].Tokens)
	require.Equal(t, registered, d.Partitions["p-0"].RegisteredTimestamp)
}

// Removing the draining member ends the drain and frees its slot for a claim.
func TestPartitionRingDesc_RemovedDrainerFreesTheSlot(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	d := partitionTestDraining(t, "b", partitionTestThreeZones()...)
	drainedAt := d.Partitions["p-0"].StateTimestamp

	require.NoError(t, d.RemoveMember("p-0", "b", partitionTestZones, later))
	require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
	require.Greater(t, d.Partitions["p-0"].StateTimestamp, drainedAt)

	// A new member in that zone lands here rather than creating a partition.
	id, created, err := d.ClaimPartition(partitionTestMember("new", "z1"), partitionTestZones, later)
	require.NoError(t, err)
	require.Equal(t, "p-0", id)
	require.False(t, created)
	require.Len(t, d.Partitions, 1)

	require.NoError(t, d.SetMemberState("p-0", "new", ACTIVE, partitionTestZones, later))
	require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
}

// Two members can drain one partition, which stays drained until both stop.
func TestPartitionRingDesc_TwoDrainingMembers(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	for _, tc := range []struct {
		name string
		want PartitionState
		run  func(t *testing.T, d *PartitionRingDesc, instanceID string)
	}{
		{
			name: "taken back to ACTIVE",
			want: PARTITION_ACTIVE,
			run: func(t *testing.T, d *PartitionRingDesc, instanceID string) {
				require.NoError(t, d.SetMemberState("p-0", instanceID, ACTIVE, partitionTestZones, later))
			},
		},
		{
			name: "removed",
			// Only one zone is left ACTIVE once both are gone.
			want: PARTITION_NON_READY,
			run: func(t *testing.T, d *PartitionRingDesc, instanceID string) {
				require.NoError(t, d.RemoveMember("p-0", instanceID, partitionTestZones, later))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := partitionTestDraining(t, "b", partitionTestThreeZones()...)
			require.NoError(t, d.SetMemberState("p-0", "c", READONLY, partitionTestZones, later))
			require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)

			tc.run(t, d, "b")
			require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State, "c is still draining")

			tc.run(t, d, "c")
			require.Equal(t, tc.want, d.Partitions["p-0"].State)
		})
	}
}

// A write clears a stored drain with no drainer, and a heartbeat does not.
func TestPartitionRingDesc_StoredDrainWithoutADrainerIsReconciled(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	stored := func(t *testing.T) *PartitionRingDesc {
		t.Helper()

		d := partitionTestDesc(t, partitionTestZones, partitionTestThreeZones())
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)

		p := d.Partitions["p-0"]
		p.State = PARTITION_READONLY
		d.Partitions["p-0"] = p
		require.False(t, partitionHasReadOnlyMember(d.Partitions["p-0"]))
		return d
	}

	for _, tc := range []struct {
		name string
		want PartitionState
		run  func(t *testing.T, d *PartitionRingDesc)
	}{
		{
			name: "SetMemberState",
			want: PARTITION_ACTIVE,
			run: func(t *testing.T, d *PartitionRingDesc) {
				require.NoError(t, d.SetMemberState("p-0", "a", ACTIVE, partitionTestZones, later))
			},
		},
		{
			name: "AddMember",
			want: PARTITION_ACTIVE,
			run: func(t *testing.T, d *PartitionRingDesc) {
				rewritten := partitionTestMember("a", "z0")
				rewritten.State = ACTIVE
				require.NoError(t, d.AddMember("p-0", rewritten, partitionTestZones, later))
			},
		},
		{
			name: "RemoveMember",
			// The removal costs a zone, so it reconciles to NON_READY.
			want: PARTITION_NON_READY,
			run: func(t *testing.T, d *PartitionRingDesc) {
				require.NoError(t, d.RemoveMember("p-0", "c", partitionTestZones, later))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := stored(t)

			tc.run(t, d)
			require.Equal(t, tc.want, d.Partitions["p-0"].State)
		})
	}

	t.Run("a heartbeat leaves it alone", func(t *testing.T) {
		d := stored(t)

		require.NoError(t, d.HeartbeatMember("p-0", "a", later))
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
	})
}

// AddMember takes a draining partition on the same terms as any other.
func TestPartitionRingDesc_AddMember_ReadOnlyPartition(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	// p-0 drains: a is ACTIVE in z0, b is READONLY in z1, and z2 is free.
	draining := func(t *testing.T) *PartitionRingDesc {
		t.Helper()
		return partitionTestDraining(t, "b",
			partitionTestMember("a", "z0"), partitionTestMember("b", "z1"))
	}

	t.Run("a member joining the free slot keeps its own state", func(t *testing.T) {
		d := draining(t)
		drainedAt := d.Partitions["p-0"].StateTimestamp

		arriving := partitionTestMember("c", "z2")
		arriving.State = PENDING
		require.NoError(t, d.AddMember("p-0", arriving, partitionTestZones, later))

		require.Equal(t, PENDING, d.Partitions["p-0"].Instances["c"].State, "the drain belongs to the member that asked for it")
		require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)
		require.Equal(t, drainedAt, d.Partitions["p-0"].StateTimestamp, "the join changed no partition state")
	})

	t.Run("rejections", func(t *testing.T) {
		arrivingActive := partitionTestMember("c", "z2")
		arrivingActive.State = ACTIVE

		for _, tc := range []struct {
			name   string
			build  func(t *testing.T) *PartitionRingDesc
			member PartitionMember
		}{
			{name: "a new member arriving ACTIVE", build: draining, member: arrivingActive},
			{name: "a zone a live member holds", build: draining, member: partitionTestMember("c", "z0")},
			{
				name: "a partition already at its required zones",
				build: func(t *testing.T) *PartitionRingDesc {
					t.Helper()
					return partitionTestDraining(t, "c",
						partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2"))
				},
				member: partitionTestMember("d", "z3"),
			},
			{
				name: "a DELETED partition",
				build: func(t *testing.T) *PartitionRingDesc {
					t.Helper()
					d := draining(t)
					for _, instanceID := range []string{"a", "b"} {
						require.NoError(t, d.RemoveMember("p-0", instanceID, partitionTestZones, later))
					}
					require.NoError(t, d.DeletePartition("p-0", later))
					return d
				},
				member: partitionTestMember("c", "z2"),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d := tc.build(t)
				before := d.Clone().(*PartitionRingDesc)

				require.Error(t, d.AddMember("p-0", tc.member, partitionTestZones, later))
				require.Equal(t, before, d, "a refused member must not be written")
			})
		}
	})
}

// A claim passes over a draining partition even when it holds a free slot.
func TestClaimPartition_SkipsReadOnlyPartition(t *testing.T) {
	for _, state := range []InstanceState{PENDING, JOINING} {
		t.Run(state.String(), func(t *testing.T) {
			d := partitionTestDesc(t, partitionTestZones,
				[]PartitionMember{partitionTestMember("a", "z0")},
				[]PartitionMember{partitionTestMember("b", "z0")},
			)
			require.NoError(t, d.SetMemberState("p-0", "a", READONLY, partitionTestZones, partitionTestBase))
			require.Equal(t, PARTITION_READONLY, d.Partitions["p-0"].State)

			claimer := partitionTestMember("new", "z1")
			claimer.State = state

			// The partition would take the claimer, so the skip sends it to p-1.
			require.NoError(t, d.validateMemberInPartition(d.Partitions["p-0"], claimer, partitionTestZones))

			id, created, err := d.ClaimPartition(claimer, partitionTestZones, partitionTestBase.Add(time.Hour))
			require.NoError(t, err)
			require.Equal(t, "p-1", id)
			require.False(t, created)
			require.NotContains(t, d.Partitions["p-0"].Instances, "new")
		})
	}
}

// RemoveMember tombstones a member once, dropping its tokens.
func TestPartitionRingDesc_RemoveMember(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
	p := d.Partitions["p-0"]
	p.Instances["a"] = InstanceDesc{Addr: "a:1", Zone: "z0", State: ACTIVE, Tokens: []uint32{1, 2, 3}, Timestamp: partitionTestBase.Unix()}
	d.Partitions["p-0"] = p

	require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase))
	tombstone := d.Partitions["p-0"].Instances["a"]
	require.Equal(t, LEFT, tombstone.State)
	require.Empty(t, tombstone.Tokens)
	require.Greater(t, tombstone.Timestamp, partitionTestBase.Unix())

	// Removing again must not restamp, or the tombstone never ages out.
	require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, partitionTestBase.Add(time.Hour)))
	require.Equal(t, tombstone, d.Partitions["p-0"].Instances["a"])

	require.ErrorIs(t, d.RemoveMember("p-0", "missing", partitionTestZones, partitionTestBase), ErrPartitionMemberNotFound)
	require.ErrorIs(t, d.RemoveMember("p-9", "a", partitionTestZones, partitionTestBase), ErrPartitionNotFound)
}

// The registered timestamp survives a re-write, not a rejoin or a stored zero.
func TestPartitionRingDesc_AddMember_RegisteredTimestamp(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
	registered := d.Partitions["p-0"].Instances["a"].RegisteredTimestamp
	require.Equal(t, partitionTestBase.Unix(), registered)

	t.Run("a re-write keeps it", func(t *testing.T) {
		later := partitionTestBase.Add(time.Hour)
		require.NoError(t, d.AddMember("p-0", partitionTestMember("a", "z0"), partitionTestZones, later))

		inst := d.Partitions["p-0"].Instances["a"]
		require.Equal(t, registered, inst.RegisteredTimestamp)
		require.Equal(t, later.Unix(), inst.Timestamp, "the heartbeat timestamp still moves")
	})

	t.Run("a rejoin after LEFT starts it again", func(t *testing.T) {
		later := partitionTestBase.Add(2 * time.Hour)
		require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, later))
		require.NoError(t, d.AddMember("p-0", partitionTestMember("a", "z0"), partitionTestZones, later))

		require.Equal(t, later.Unix(), d.Partitions["p-0"].Instances["a"].RegisteredTimestamp)
	})

	t.Run("a stored zero is replaced rather than kept", func(t *testing.T) {
		p := d.Partitions["p-0"]
		inst := p.Instances["a"]
		inst.RegisteredTimestamp = 0
		p.Instances["a"] = inst
		d.Partitions["p-0"] = p

		// A write that changes nothing writes nothing, so the member has to move.
		promoted := partitionTestMember("a", "z0")
		promoted.State = ACTIVE
		require.NotEqual(t, promoted.State, inst.State)

		later := partitionTestBase.Add(3 * time.Hour)
		require.NoError(t, d.AddMember("p-0", promoted, partitionTestZones, later))
		require.Equal(t, later.Unix(), d.Partitions["p-0"].Instances["a"].RegisteredTimestamp)
	})
}

// A live member cannot change zone without leaving the partition first.
func TestPartitionRingDesc_AddMember_LiveMemberCannotChangeZone(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
	later := partitionTestBase.Add(time.Hour)
	before := d.Clone().(*PartitionRingDesc)

	require.Error(t, d.AddMember("p-0", partitionTestMember("a", "z1"), partitionTestZones, later))
	require.Equal(t, before, d, "a refused zone move must not write")

	// Re-writing the member in the zone it already holds stays allowed.
	require.NoError(t, d.AddMember("p-0", partitionTestMember("a", "z0"), partitionTestZones, later))

	// Leaving first is how a zone move is done.
	require.NoError(t, d.RemoveMember("p-0", "a", partitionTestZones, later))
	require.NoError(t, d.AddMember("p-0", partitionTestMember("a", "z1"), partitionTestZones, later))
	require.Equal(t, "z1", d.Partitions["p-0"].Instances["a"].Zone)
}

// Every partition state change moves the partition timestamp strictly forward.
func TestPartitionStateTimestamp_AdvancesStrictlyOnEveryStateChange(t *testing.T) {
	d := partitionTestDesc(t, partitionTestZones, []PartitionMember{})
	require.NoError(t, d.AddMember("p-0", partitionTestMember("a", "z0"), 1, partitionTestBase))
	previous := d.Partitions["p-0"].StateTimestamp

	// Every step below changes the partition state, and each is applied at a
	// time that is not after the last one.
	steps := []func() error{
		func() error {
			return d.SetMemberState("p-0", "a", ACTIVE, 1, partitionTestBase)
		},
		func() error {
			return d.SetMemberState("p-0", "a", READONLY, 1, partitionTestBase.Add(-time.Hour))
		},
		func() error {
			return d.SetMemberState("p-0", "a", ACTIVE, 1, partitionTestBase.Add(-time.Hour))
		},
		func() error {
			return d.RemoveMember("p-0", "a", 1, partitionTestBase.Add(-time.Hour))
		},
		func() error { return d.DeletePartition("p-0", partitionTestBase.Add(-time.Hour)) },
	}
	for i, step := range steps {
		require.NoError(t, step(), "step %d", i)

		got := d.Partitions["p-0"].StateTimestamp
		require.Greater(t, got, previous, "step %d did not advance the partition timestamp", i)
		previous = got
	}
}

// A write that leaves the partition state alone leaves its timestamp alone.
func TestPartitionStateTimestamp_UnchangedWithoutAStateChange(t *testing.T) {
	later := partitionTestBase.Add(time.Hour)

	t.Run("while the partition stays NON_READY", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones, []PartitionMember{partitionTestMember("a", "z0")})
		require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State)
		before := d.Partitions["p-0"].StateTimestamp

		for _, step := range []struct {
			name string
			run  func() error
		}{
			{
				name: "a re-write of a live member",
				run: func() error {
					return d.AddMember("p-0", partitionTestMember("a", "z0"), partitionTestZones, later)
				},
			},
			{
				name: "a join that does not complete the zones",
				run: func() error {
					return d.AddMember("p-0", partitionTestMember("b", "z1"), partitionTestZones, later)
				},
			},
			{
				name: "a member state change the partition does not follow",
				run: func() error {
					return d.SetMemberState("p-0", "b", PENDING, partitionTestZones, later)
				},
			},
			{
				name: "a removal that costs no zone the partition was counting",
				run: func() error {
					return d.RemoveMember("p-0", "b", partitionTestZones, later)
				},
			},
		} {
			require.NoError(t, step.run(), step.name)
			require.Equal(t, PARTITION_NON_READY, d.Partitions["p-0"].State, step.name)
			require.Equal(t, before, d.Partitions["p-0"].StateTimestamp, step.name)
		}
	})

	t.Run("while an ACTIVE partition rides out a member restart", func(t *testing.T) {
		d := partitionTestDesc(t, partitionTestZones,
			[]PartitionMember{partitionTestMember("a", "z0"), partitionTestMember("b", "z1"), partitionTestMember("c", "z2")},
		)
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
		before := d.Partitions["p-0"].StateTimestamp

		require.NoError(t, d.SetMemberState("p-0", "c", JOINING, partitionTestZones, later))
		require.Equal(t, PARTITION_ACTIVE, d.Partitions["p-0"].State)
		require.Equal(t, before, d.Partitions["p-0"].StateTimestamp)
	})
}

// partitionTestInvariants holds the state a run carries between checks.
type partitionTestInvariants struct {
	stateTimestamps map[string]int64
	states          map[string]PartitionState
	tokenOwner      map[uint32]string
	seen            map[PartitionState]int
	heldThroughLoss int
	drainsOverwrote int
}

func newPartitionTestInvariants() *partitionTestInvariants {
	return &partitionTestInvariants{
		stateTimestamps: map[string]int64{},
		states:          map[string]PartitionState{},
		seen:            map[PartitionState]int{},
	}
}

func (inv *partitionTestInvariants) check(t *testing.T, d *PartitionRingDesc, requiredZones int, deletesUsed bool) {
	t.Helper()

	states := partitionTestStates(d)

	for id, p := range d.Partitions {
		inv.seen[p.State]++

		// A partition is READONLY for exactly as long as a live member is.
		if p.State != PARTITION_DELETED {
			draining := partitionHasReadOnlyMember(p)
			require.Equal(t, draining, p.State == PARTITION_READONLY,
				"partition %s is %s with a live READONLY member=%v", id, p.State, draining)
		}

		// One member per zone.
		zones := map[string]string{}
		for instanceID, inst := range p.Instances {
			if inst.State == LEFT {
				continue
			}
			if other, taken := zones[inst.Zone]; taken {
				t.Fatalf("partition %s has %s and %s both in zone %s", id, other, instanceID, inst.Zone)
			}
			zones[inst.Zone] = instanceID
		}

		// Turning ACTIVE needs every required zone ACTIVE, while staying ACTIVE
		// needs only the zones covered, so these are two one-way implications.
		activeZones := partitionActiveZones(p)
		if p.State == PARTITION_ACTIVE {
			require.GreaterOrEqual(t, len(zones), requiredZones, "ACTIVE partition %s covers only %d zone(s)", id, len(zones))
			if activeZones < requiredZones {
				inv.heldThroughLoss++
			}
		}
		if p.State == PARTITION_NON_READY {
			require.Less(t, activeZones, requiredZones, "partition %s is NON_READY with %d ACTIVE zone(s)", id, activeZones)
		}

		// The partition timestamp never goes backwards.
		if previous, seen := inv.stateTimestamps[id]; seen {
			require.GreaterOrEqual(t, p.StateTimestamp, previous, "partition %s timestamp went backwards", id)
		}
		inv.stateTimestamps[id] = p.StateTimestamp
	}

	// Tokens are unique across non-DELETED partitions. Only a state change can
	// move tokens, so the scan is redone only when some state changed.
	if inv.tokenOwner == nil || !maps.Equal(inv.states, states) {
		owner := map[uint32]string{}
		for id, p := range d.Partitions {
			if p.State == PARTITION_DELETED {
				require.Empty(t, p.Tokens, "DELETED partition %s still owns tokens", id)
				continue
			}
			require.Len(t, p.Tokens, partitionTokenCount, "partition %s owns the wrong number of tokens", id)
			for _, token := range p.Tokens {
				if other, taken := owner[token]; taken {
					t.Fatalf("token %d owned by both %s and %s", token, other, id)
				}
				owner[token] = id
			}
		}
		inv.tokenOwner = owner
		inv.states = states
	}

	// Indexes stay dense while nothing has been deleted.
	if !deletesUsed {
		indexes, unplaceable := d.partitionIndexes()
		require.Empty(t, unplaceable)
		for i, index := range indexes {
			require.Equal(t, i, index, "partition indexes are not dense: %v", indexes)
		}
	}
}

// A long random sequence of ring operations holds every invariant above.
func TestPartitionRingDesc_RandomSequences(t *testing.T) {
	for _, withDeletes := range []bool{false, true} {
		t.Run(fmt.Sprintf("withDeletes=%v", withDeletes), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(partitionTestSeed))

			zones := make([]string, partitionTestZones)
			for i := range zones {
				zones[i] = fmt.Sprintf("z%d", i)
			}

			// A fixed fleet of instances, each pinned to one zone.
			type instance struct {
				id   string
				zone string
			}
			instances := make([]instance, 0, partitionTestZones*4)
			for _, zone := range zones {
				for i := range 4 {
					instances = append(instances, instance{id: fmt.Sprintf("ingester-%s-%d", zone, i), zone: zone})
				}
			}

			d := NewPartitionRingDesc()
			inv := newPartitionTestInvariants()
			now := partitionTestBase
			deletesUsed := false

			for i := range partitionTestIters {
				now = now.Add(time.Duration(rnd.Intn(3)) * time.Second)
				if rnd.Intn(20) == 0 {
					// The wall clock can step backwards, and a merge breaks
					// ties on the stored timestamps, so they must not follow.
					now = now.Add(-time.Duration(1+rnd.Intn(3)) * time.Second)
				}
				inst := instances[rnd.Intn(len(instances))]

				// One READONLY member drains the whole partition, so it has to
				// stay rare or nothing is ever ACTIVE.
				switch roll := rnd.Intn(1000); {
				case roll < 240:
					m := partitionTestMember(inst.id, inst.zone)
					if _, _, err := d.ClaimPartition(m, partitionTestZones, now); err != nil {
						t.Fatalf("iteration %d: claim for %s: %v", i, inst.id, err)
					}

				case roll < 360:
					if id, err := d.PartitionForMember(inst.id); err == nil {
						require.NoError(t, d.HeartbeatMember(id, inst.id, now))
					}

				case roll < 600:
					// A joined member has to be taken ACTIVE to serve.
					if id, err := d.PartitionForMember(inst.id); err == nil {
						require.NoError(t, d.SetMemberState(id, inst.id, ACTIVE, partitionTestZones, now))
					}

				case roll < 700:
					if id, err := d.PartitionForMember(inst.id); err == nil {
						state := partitionTestMemberStates[rnd.Intn(len(partitionTestMemberStates))]
						require.NoError(t, d.SetMemberState(id, inst.id, state, partitionTestZones, now))
					}

				case roll < 702:
					if id, err := d.PartitionForMember(inst.id); err == nil {
						require.NoError(t, d.SetMemberState(id, inst.id, READONLY, partitionTestZones, now))
					}

				case roll < 902:
					// A live member re-write carries its own state, so it can
					// start or end a drain without SetMemberState.
					id, err := d.PartitionForMember(inst.id)
					if err != nil {
						break
					}
					m := partitionTestMember(inst.id, inst.zone)
					m.State = partitionTestOverwriteStates[rnd.Intn(len(partitionTestOverwriteStates))]
					was := d.Partitions[id].Instances[inst.id].State

					if rnd.Intn(2) == 0 {
						if _, _, err := d.ClaimPartition(m, partitionTestZones, now); err != nil {
							t.Fatalf("iteration %d: re-claim for %s: %v", i, inst.id, err)
						}
					} else {
						require.NoError(t, d.AddMember(id, m, partitionTestZones, now))
					}
					if was == READONLY && m.State != READONLY {
						inv.drainsOverwrote++
					}

				default:
					id, err := d.PartitionForMember(inst.id)
					if err != nil {
						break
					}
					require.NoError(t, d.RemoveMember(id, inst.id, partitionTestZones, now))

					if withDeletes && partitionLiveMembers(d.Partitions[id]) == 0 {
						require.NoError(t, d.DeletePartition(id, now))
						deletesUsed = true
					}
				}

				inv.check(t, d, partitionTestZones, deletesUsed)
			}

			require.NotEmpty(t, d.Partitions, "the run never created a partition")

			// A run that never reaches a state proves nothing about it.
			wantStates := []PartitionState{PARTITION_NON_READY, PARTITION_ACTIVE, PARTITION_READONLY}
			if withDeletes {
				wantStates = append(wantStates, PARTITION_DELETED)
				require.True(t, deletesUsed, "the run never deleted a partition")
			}
			for _, state := range wantStates {
				require.NotZero(t, inv.seen[state], "the run never produced a %s partition", state)
			}

			// Only tested if the run reached an ACTIVE partition with a member
			// outside ACTIVE.
			require.NotZero(t, inv.heldThroughLoss, "no ACTIVE partition ever had a member outside ACTIVE")

			// Likewise for a drain ended by a member write.
			require.NotZero(t, inv.drainsOverwrote, "no member write ever took a READONLY member out of READONLY")
		})
	}
}

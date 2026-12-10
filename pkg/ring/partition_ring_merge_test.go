package ring

import (
	"bytes"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fixedNow is an arbitrary but stable wall clock used throughout the unit tests
// so timestamps can be expressed relative to it.
var fixedNow = time.Unix(1_700_000_000, 0)

func ts(offsetSeconds int64) int64 { return fixedNow.Unix() + offsetSeconds }

func partitionOf(state PartitionState, stateTS int64, tokens []uint32, instances map[string]InstanceDesc) PartitionDesc {
	return PartitionDesc{
		State:          state,
		Tokens:         tokens,
		Instances:      instances,
		StateTimestamp: stateTS,
	}
}

func ringOf(partitions map[string]PartitionDesc) *PartitionRingDesc {
	return &PartitionRingDesc{Partitions: partitions}
}

// mustMarshal returns a canonical, map-order-independent byte representation of
// the ring. The gogo-generated Marshal iterates maps in random order, so its
// raw output cannot be compared directly; this sorts partition and instance IDs
// and marshals each partition individually to get a stable encoding.
func mustMarshal(t *testing.T, d *PartitionRingDesc) []byte {
	t.Helper()
	var buf bytes.Buffer
	pids := make([]string, 0, len(d.Partitions))
	for id := range d.Partitions {
		pids = append(pids, id)
	}
	slices.Sort(pids)
	for _, pid := range pids {
		buf.WriteString(pid)
		buf.WriteByte(0)
		p := d.Partitions[pid]
		// Marshal metadata (instances excluded) deterministically.
		buf.Write(partitionMetadataBytes(p))
		iids := make([]string, 0, len(p.Instances))
		for iid := range p.Instances {
			iids = append(iids, iid)
		}
		slices.Sort(iids)
		for _, iid := range iids {
			buf.WriteString(iid)
			buf.WriteByte(0)
			inst := p.Instances[iid]
			buf.Write(mustMarshalInstance(inst))
		}
	}
	return buf.Bytes()
}

func mergeFixed(t *testing.T, recv, other *PartitionRingDesc, localCAS bool) (*PartitionRingDesc, error) {
	t.Helper()
	change, err := recv.mergeWithTime(other, localCAS, fixedNow)
	if err != nil {
		return nil, err
	}
	if change == nil {
		return nil, nil
	}
	c, ok := change.(*PartitionRingDesc)
	require.True(t, ok, "change must be *PartitionRingDesc")
	return c, nil
}

func TestPartitionRingMerge_MetadataRegister(t *testing.T) {
	tests := []struct {
		name        string
		recv        PartitionDesc
		other       PartitionDesc
		wantState   PartitionState
		wantStateTS int64
		wantChanged bool
	}{
		{
			name:        "newer state_timestamp wins",
			recv:        partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
			other:       partitionOf(PARTITION_READONLY, ts(10), nil, nil),
			wantState:   PARTITION_READONLY,
			wantStateTS: ts(10),
			wantChanged: true,
		},
		{
			name:        "older state_timestamp ignored",
			recv:        partitionOf(PARTITION_READONLY, ts(10), nil, nil),
			other:       partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
			wantState:   PARTITION_READONLY,
			wantStateTS: ts(10),
			wantChanged: false,
		},
		{
			name:        "tie precedence DELETED beats NON_READY",
			recv:        partitionOf(PARTITION_NON_READY, ts(5), nil, nil),
			other:       partitionOf(PARTITION_DELETED, ts(5), nil, nil),
			wantState:   PARTITION_DELETED,
			wantStateTS: ts(5),
			wantChanged: true,
		},
		{
			name:        "tie precedence NON_READY beats READONLY",
			recv:        partitionOf(PARTITION_READONLY, ts(5), nil, nil),
			other:       partitionOf(PARTITION_NON_READY, ts(5), nil, nil),
			wantState:   PARTITION_NON_READY,
			wantStateTS: ts(5),
			wantChanged: true,
		},
		{
			name:        "tie precedence READONLY beats ACTIVE",
			recv:        partitionOf(PARTITION_ACTIVE, ts(5), nil, nil),
			other:       partitionOf(PARTITION_READONLY, ts(5), nil, nil),
			wantState:   PARTITION_READONLY,
			wantStateTS: ts(5),
			wantChanged: true,
		},
		{
			name:        "conservative state does not lose a tie",
			recv:        partitionOf(PARTITION_DELETED, ts(5), nil, nil),
			other:       partitionOf(PARTITION_ACTIVE, ts(5), nil, nil),
			wantState:   PARTITION_DELETED,
			wantStateTS: ts(5),
			wantChanged: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recv := ringOf(map[string]PartitionDesc{"p": tc.recv})
			other := ringOf(map[string]PartitionDesc{"p": tc.other})

			change, err := mergeFixed(t, recv, other, false)
			require.NoError(t, err)

			got := recv.Partitions["p"]
			require.Equal(t, tc.wantState, got.State)
			require.Equal(t, tc.wantStateTS, got.StateTimestamp)

			if tc.wantChanged {
				require.NotNil(t, change)
				require.Contains(t, change.Partitions, "p")
			} else {
				require.Nil(t, change)
			}
		})
	}
}

func TestPartitionRingMerge_MetadataByteTiebreak(t *testing.T) {
	// Same state and timestamp, different tokens: the greater marshalled
	// metadata wins deterministically. Whichever side wins, both orderings must
	// converge to the same partition.
	a := partitionOf(PARTITION_ACTIVE, ts(0), []uint32{1, 2, 3}, nil)
	b := partitionOf(PARTITION_ACTIVE, ts(0), []uint32{9, 8, 7}, nil)

	ab := ringOf(map[string]PartitionDesc{"p": clonePartitionDesc(a)})
	_, err := mergeFixed(t, ab, ringOf(map[string]PartitionDesc{"p": clonePartitionDesc(b)}), false)
	require.NoError(t, err)

	ba := ringOf(map[string]PartitionDesc{"p": clonePartitionDesc(b)})
	_, err = mergeFixed(t, ba, ringOf(map[string]PartitionDesc{"p": clonePartitionDesc(a)}), false)
	require.NoError(t, err)

	require.Equal(t, mustMarshal(t, ab), mustMarshal(t, ba), "byte tiebreak must converge")
}

func TestPartitionRingMerge_IdenticalIsNoChange(t *testing.T) {
	p := partitionOf(PARTITION_ACTIVE, ts(0), []uint32{1, 2, 3}, map[string]InstanceDesc{
		"i": {Timestamp: ts(0), State: ACTIVE, Tokens: []uint32{1, 2}},
	})
	recv := ringOf(map[string]PartitionDesc{"p": clonePartitionDesc(p)})
	other := ringOf(map[string]PartitionDesc{"p": clonePartitionDesc(p)})

	change, err := mergeFixed(t, recv, other, false)
	require.NoError(t, err)
	require.Nil(t, change)
}

func TestPartitionRingMerge_InstanceRegister(t *testing.T) {
	tests := []struct {
		name          string
		recv          InstanceDesc
		other         InstanceDesc
		wantTimestamp int64
		wantState     InstanceState
		wantChanged   bool
	}{
		{
			name:          "newer instance wins",
			recv:          InstanceDesc{Timestamp: ts(0), State: ACTIVE},
			other:         InstanceDesc{Timestamp: ts(10), State: ACTIVE},
			wantTimestamp: ts(10),
			wantState:     ACTIVE,
			wantChanged:   true,
		},
		{
			name:          "older instance ignored",
			recv:          InstanceDesc{Timestamp: ts(10), State: ACTIVE},
			other:         InstanceDesc{Timestamp: ts(0), State: ACTIVE},
			wantTimestamp: ts(10),
			wantState:     ACTIVE,
			wantChanged:   false,
		},
		{
			name:          "LEFT wins equal timestamp",
			recv:          InstanceDesc{Timestamp: ts(5), State: ACTIVE},
			other:         InstanceDesc{Timestamp: ts(5), State: LEFT},
			wantTimestamp: ts(5),
			wantState:     LEFT,
			wantChanged:   true,
		},
		{
			name:          "non-LEFT does not displace LEFT at equal timestamp",
			recv:          InstanceDesc{Timestamp: ts(5), State: LEFT},
			other:         InstanceDesc{Timestamp: ts(5), State: ACTIVE},
			wantTimestamp: ts(5),
			wantState:     LEFT,
			wantChanged:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recv := ringOf(map[string]PartitionDesc{
				"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{"i": tc.recv}),
			})
			other := ringOf(map[string]PartitionDesc{
				"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{"i": tc.other}),
			})

			change, err := mergeFixed(t, recv, other, false)
			require.NoError(t, err)

			got := recv.Partitions["p"].Instances["i"]
			require.Equal(t, tc.wantTimestamp, got.Timestamp)
			require.Equal(t, tc.wantState, got.State)

			if tc.wantChanged {
				require.NotNil(t, change)
			} else {
				require.Nil(t, change)
			}
		})
	}
}

func TestPartitionRingMerge_InstanceByteTiebreak(t *testing.T) {
	a := InstanceDesc{Timestamp: ts(0), State: ACTIVE, Addr: "a"}
	b := InstanceDesc{Timestamp: ts(0), State: ACTIVE, Addr: "z"}

	ab := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{"i": a})})
	_, err := mergeFixed(t, ab, ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{"i": b})}), false)
	require.NoError(t, err)

	ba := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{"i": b})})
	_, err = mergeFixed(t, ba, ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{"i": a})}), false)
	require.NoError(t, err)

	require.Equal(t, mustMarshal(t, ab), mustMarshal(t, ba))
}

func TestPartitionRingMerge_PartitionOnlyInOtherAdopted(t *testing.T) {
	recv := ringOf(map[string]PartitionDesc{})
	other := ringOf(map[string]PartitionDesc{
		"p": partitionOf(PARTITION_ACTIVE, ts(0), []uint32{3, 1, 2}, map[string]InstanceDesc{
			"i": {Timestamp: ts(0), State: ACTIVE, Tokens: []uint32{5}},
		}),
	})

	change, err := mergeFixed(t, recv, other, false)
	require.NoError(t, err)
	require.NotNil(t, change)
	require.Contains(t, recv.Partitions, "p")

	// Deep copy: mutating other must not reach the receiver.
	op := other.Partitions["p"]
	op.Tokens[0] = 999
	require.NotEqual(t, uint32(999), recv.Partitions["p"].Tokens[0])
}

func TestPartitionRingMerge_PartitionOnlyInReceiverUntouched(t *testing.T) {
	recv := ringOf(map[string]PartitionDesc{
		"p": partitionOf(PARTITION_ACTIVE, ts(0), []uint32{1}, nil),
	})
	before := mustMarshal(t, recv)
	other := ringOf(map[string]PartitionDesc{})

	change, err := mergeFixed(t, recv, other, false)
	require.NoError(t, err)
	require.Nil(t, change)
	require.Equal(t, before, mustMarshal(t, recv))
}

func TestPartitionRingMerge_ReceiverModifiedInPlace(t *testing.T) {
	// memberlist stores the receiver of Merge as the merged value and ignores the
	// returned change for local state, so a Merge that builds its result
	// elsewhere and leaves the receiver untouched drops every update.
	recv := ringOf(map[string]PartitionDesc{
		"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
	})
	other := ringOf(map[string]PartitionDesc{
		"p": partitionOf(PARTITION_READONLY, ts(10), nil, nil),
	})

	_, err := mergeFixed(t, recv, other, false)
	require.NoError(t, err)
	require.Equal(t, PARTITION_READONLY, recv.Partitions["p"].State)
	require.Equal(t, ts(10), recv.Partitions["p"].StateTimestamp)
}

func TestPartitionRingMerge_ChangeIsFullSnapshotAndIsolated(t *testing.T) {
	recv := ringOf(map[string]PartitionDesc{
		"p": partitionOf(PARTITION_ACTIVE, ts(0), []uint32{1}, map[string]InstanceDesc{
			"untouched": {Timestamp: ts(0), State: ACTIVE, Tokens: []uint32{7}},
			"i":         {Timestamp: ts(0), State: ACTIVE},
		}),
		"other-partition": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
	})
	other := ringOf(map[string]PartitionDesc{
		"p": partitionOf(PARTITION_ACTIVE, ts(0), []uint32{1}, map[string]InstanceDesc{
			"i": {Timestamp: ts(10), State: ACTIVE},
		}),
	})

	change, err := mergeFixed(t, recv, other, false)
	require.NoError(t, err)
	require.NotNil(t, change)

	// Only the touched partition is in the change.
	require.Contains(t, change.Partitions, "p")
	require.NotContains(t, change.Partitions, "other-partition")

	// Full snapshot: the untouched sibling instance is carried too.
	require.Contains(t, change.Partitions["p"].Instances, "untouched")
	require.Equal(t, int64(ts(10)), change.Partitions["p"].Instances["i"].Timestamp)

	// Mutating the change must not affect the receiver.
	cp := change.Partitions["p"]
	cp.Instances["i"] = InstanceDesc{Timestamp: ts(999)}
	require.Equal(t, int64(ts(10)), recv.Partitions["p"].Instances["i"].Timestamp)
}

func TestPartitionRingMerge_SecondIdenticalMergeIsNil(t *testing.T) {
	recv := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil)})
	other := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_READONLY, ts(10), nil, nil)})

	change, err := mergeFixed(t, recv, other, false)
	require.NoError(t, err)
	require.NotNil(t, change)

	again, err := mergeFixed(t, recv, ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_READONLY, ts(10), nil, nil)}), false)
	require.NoError(t, err)
	require.Nil(t, again)
}

func TestPartitionRingMerge_FutureTimestampRejected(t *testing.T) {
	future := fixedNow.Add(31 * time.Minute).Unix()

	t.Run("partition", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil)})
		before := mustMarshal(t, recv)
		other := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_READONLY, future, nil, nil)})

		_, err := recv.mergeWithTime(other, false, fixedNow)
		require.Error(t, err)
		require.Equal(t, before, mustMarshal(t, recv))
	})

	t.Run("instance", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil)})
		before := mustMarshal(t, recv)
		other := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
			"i": {Timestamp: future, State: ACTIVE},
		})})

		_, err := recv.mergeWithTime(other, false, fixedNow)
		require.Error(t, err)
		require.Equal(t, before, mustMarshal(t, recv))
	})
}

func TestPartitionRingMerge_TypeAndNilHandling(t *testing.T) {
	recv := NewPartitionRingDesc()

	t.Run("wrong type", func(t *testing.T) {
		_, err := recv.mergeWithTime(&Desc{}, false, fixedNow)
		require.Error(t, err)
	})

	t.Run("nil interface", func(t *testing.T) {
		change, err := recv.mergeWithTime(nil, false, fixedNow)
		require.NoError(t, err)
		require.Nil(t, change)
	})

	t.Run("typed nil", func(t *testing.T) {
		var typedNil *PartitionRingDesc
		change, err := recv.mergeWithTime(typedNil, false, fixedNow)
		require.NoError(t, err)
		require.Nil(t, change)
	})

	t.Run("nil partitions map on receiver", func(t *testing.T) {
		r := &PartitionRingDesc{} // Partitions is nil
		other := ringOf(map[string]PartitionDesc{"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil)})
		change, err := r.mergeWithTime(other, false, fixedNow)
		require.NoError(t, err)
		require.NotNil(t, change)
		require.Contains(t, r.Partitions, "p")
	})
}

func TestPartitionRingMerge_Normalisation(t *testing.T) {
	t.Run("unsorted duplicate tokens on both sides", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), []uint32{3, 1, 1, 2}, nil),
		})
		other := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), []uint32{2, 3, 1}, nil),
		})
		_, err := mergeFixed(t, recv, other, false)
		require.NoError(t, err)
		require.Equal(t, []uint32{1, 2, 3}, recv.Partitions["p"].Tokens)
	})

	t.Run("DELETED partition tokens dropped", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_DELETED, ts(0), []uint32{1, 2, 3}, nil),
		})
		_, err := mergeFixed(t, recv, NewPartitionRingDesc(), false)
		require.NoError(t, err)
		require.Nil(t, recv.Partitions["p"].Tokens)
	})

	t.Run("LEFT instance tokens dropped", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"i": {Timestamp: ts(0), State: LEFT, Tokens: []uint32{1, 2}},
			}),
		})
		_, err := mergeFixed(t, recv, NewPartitionRingDesc(), false)
		require.NoError(t, err)
		require.Nil(t, recv.Partitions["p"].Instances["i"].Tokens)
	})
}

func TestPartitionRingMerge_LocalCAS(t *testing.T) {
	t.Run("missing partition becomes DELETED stamped max(now, old)", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(-100), []uint32{1, 2}, nil),
		})
		change, err := mergeFixed(t, recv, NewPartitionRingDesc(), true)
		require.NoError(t, err)
		require.NotNil(t, change)
		got := recv.Partitions["p"]
		require.Equal(t, PARTITION_DELETED, got.State)
		require.Nil(t, got.Tokens)
		require.Equal(t, fixedNow.Unix(), got.StateTimestamp)
		require.Contains(t, change.Partitions, "p")
	})

	t.Run("missing partition with future old timestamp keeps the future stamp", func(t *testing.T) {
		future := ts(600) // within the skew bound
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, future, nil, nil),
		})
		_, err := mergeFixed(t, recv, NewPartitionRingDesc(), true)
		require.NoError(t, err)
		require.Equal(t, future, recv.Partitions["p"].StateTimestamp)
		require.Equal(t, PARTITION_DELETED, recv.Partitions["p"].State)
	})

	t.Run("already-DELETED missing partition untouched and not restamped", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_DELETED, ts(-100), nil, nil),
		})
		before := mustMarshal(t, recv)
		change, err := mergeFixed(t, recv, NewPartitionRingDesc(), true)
		require.NoError(t, err)
		require.Nil(t, change)
		require.Equal(t, before, mustMarshal(t, recv))
	})

	t.Run("missing instance becomes LEFT", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"keep": {Timestamp: ts(0), State: ACTIVE},
				"gone": {Timestamp: ts(-100), State: ACTIVE, Tokens: []uint32{1}},
			}),
		})
		other := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"keep": {Timestamp: ts(0), State: ACTIVE},
			}),
		})
		change, err := mergeFixed(t, recv, other, true)
		require.NoError(t, err)
		require.NotNil(t, change)
		gone := recv.Partitions["p"].Instances["gone"]
		require.Equal(t, LEFT, gone.State)
		require.Nil(t, gone.Tokens)
		require.Equal(t, fixedNow.Unix(), gone.Timestamp)
	})

	t.Run("already-LEFT missing instance untouched", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"keep": {Timestamp: ts(0), State: ACTIVE},
				"gone": {Timestamp: ts(-100), State: LEFT},
			}),
		})
		other := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"keep": {Timestamp: ts(0), State: ACTIVE},
			}),
		})
		change, err := mergeFixed(t, recv, other, true)
		require.NoError(t, err)
		require.Nil(t, change)
	})

	t.Run("without localCAS missing entries left alone", func(t *testing.T) {
		recv := ringOf(map[string]PartitionDesc{
			"p": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"gone": {Timestamp: ts(0), State: ACTIVE},
			}),
			"q": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
		})
		before := mustMarshal(t, recv)
		change, err := mergeFixed(t, recv, NewPartitionRingDesc(), false)
		require.NoError(t, err)
		require.Nil(t, change)
		require.Equal(t, before, mustMarshal(t, recv))
	})
}

func TestPartitionRingRemoveTombstones(t *testing.T) {
	limit := fixedNow

	build := func() *PartitionRingDesc {
		return ringOf(map[string]PartitionDesc{
			"old-deleted":   partitionOf(PARTITION_DELETED, limit.Add(-time.Hour).Unix(), nil, nil),
			"new-deleted":   partitionOf(PARTITION_DELETED, limit.Add(time.Hour).Unix(), nil, nil),
			"old-non-ready": partitionOf(PARTITION_NON_READY, limit.Add(-time.Hour).Unix(), nil, nil),
			"old-active":    partitionOf(PARTITION_ACTIVE, limit.Add(-time.Hour).Unix(), nil, nil),
			"old-readonly":  partitionOf(PARTITION_READONLY, limit.Add(-time.Hour).Unix(), nil, nil),
			"live": partitionOf(PARTITION_ACTIVE, ts(0), nil, map[string]InstanceDesc{
				"old-left": {Timestamp: limit.Add(-time.Hour).Unix(), State: LEFT},
				"new-left": {Timestamp: limit.Add(time.Hour).Unix(), State: LEFT},
				"active":   {Timestamp: limit.Add(-time.Hour).Unix(), State: ACTIVE},
			}),
		})
	}

	t.Run("counts partitions and instances together", func(t *testing.T) {
		d := build()
		total, removed := d.RemoveTombstones(limit)
		// removed: old-deleted partition, old-left instance = 2
		// total remaining: new-deleted partition, new-left instance = 2
		require.Equal(t, 2, removed)
		require.Equal(t, 2, total)

		require.NotContains(t, d.Partitions, "old-deleted")
		require.Contains(t, d.Partitions, "new-deleted")
		require.Contains(t, d.Partitions, "old-non-ready")
		require.Contains(t, d.Partitions, "old-active")
		require.Contains(t, d.Partitions, "old-readonly")
		require.NotContains(t, d.Partitions["live"].Instances, "old-left")
		require.Contains(t, d.Partitions["live"].Instances, "new-left")
		require.Contains(t, d.Partitions["live"].Instances, "active")
	})

	t.Run("zero limit removes all tombstones", func(t *testing.T) {
		d := build()
		total, removed := d.RemoveTombstones(time.Time{})
		require.Equal(t, 0, total)
		require.Equal(t, 4, removed) // old-deleted and new-deleted partitions + old-left and new-left instances
	})

	t.Run("non-tombstones never removed however old", func(t *testing.T) {
		d := ringOf(map[string]PartitionDesc{
			"nr": partitionOf(PARTITION_NON_READY, 1, nil, nil),
			"ac": partitionOf(PARTITION_ACTIVE, 1, nil, nil),
			"ro": partitionOf(PARTITION_READONLY, 1, nil, nil),
		})
		total, removed := d.RemoveTombstones(time.Time{})
		require.Equal(t, 0, removed)
		require.Equal(t, 0, total)
		require.Len(t, d.Partitions, 3)
	})

	t.Run("second call with same limit is a no-op", func(t *testing.T) {
		d := build()
		d.RemoveTombstones(limit)
		total, removed := d.RemoveTombstones(limit)
		require.Equal(t, 0, removed)
		require.Equal(t, 2, total)
	})
}

func TestPartitionRingMergeContent(t *testing.T) {
	require.Nil(t, NewPartitionRingDesc().MergeContent())

	d := ringOf(map[string]PartitionDesc{
		"a": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
		"b": partitionOf(PARTITION_ACTIVE, ts(0), nil, nil),
	})
	require.ElementsMatch(t, []string{"a", "b"}, d.MergeContent())
}

// ---------------------------------------------------------------------------
// Property tests
// ---------------------------------------------------------------------------

const (
	propIterations   = 2000
	propDefaultSeed  = 1
	propPartitionIDs = 3
	propInstanceIDs  = 3
)

// normalizedClone returns a normalised deep copy, so two rings that are
// logically equal but differ only in token order or tombstone token residue
// compare equal via the generated Equal (which is independent of map key
// order, unlike Marshal on this generated code).
func normalizedClone(d *PartitionRingDesc) *PartitionRingDesc {
	c := d.Clone().(*PartitionRingDesc)
	normalizePartitionRing(c)
	return c
}

func requireRingEqual(t *testing.T, want, got *PartitionRingDesc, msgAndArgs ...any) {
	t.Helper()
	w := normalizedClone(want)
	g := normalizedClone(got)
	require.True(t, w.Equal(g), msgAndArgs...)
}

var (
	propPartitionStates = []PartitionState{PARTITION_NON_READY, PARTITION_ACTIVE, PARTITION_READONLY, PARTITION_DELETED}
	propInstanceStates  = []InstanceState{ACTIVE, READONLY, JOINING, LEFT}
)

func randomRing(rnd *rand.Rand, baseTS int64) *PartitionRingDesc {
	d := NewPartitionRingDesc()
	for p := range propPartitionIDs { // Some partitions absent.
		if rnd.Intn(4) == 0 {
			continue
		}
		pid := string(rune('a' + p))
		state := propPartitionStates[rnd.Intn(len(propPartitionStates))]
		pd := PartitionDesc{
			State:          state,
			StateTimestamp: baseTS + int64(rnd.Intn(3)),
			Tokens:         randomTokens(rnd),
			Instances:      map[string]InstanceDesc{},
		}
		for i := range propInstanceIDs {
			if rnd.Intn(3) == 0 {
				continue
			}
			iid := string(rune('A' + i))
			pd.Instances[iid] = InstanceDesc{
				Timestamp: baseTS + int64(rnd.Intn(3)),
				State:     propInstanceStates[rnd.Intn(len(propInstanceStates))],
				Tokens:    randomTokens(rnd),
				Addr:      iid,
			}
		}
		d.Partitions[pid] = pd
	}
	return d
}

func randomTokens(rnd *rand.Rand) []uint32 {
	n := rnd.Intn(3)
	if n == 0 {
		return nil
	}
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(rnd.Intn(5))
	}
	return out
}

func mustMergeClone(t *testing.T, a, b *PartitionRingDesc) *PartitionRingDesc {
	t.Helper()
	ac := a.Clone().(*PartitionRingDesc)
	bc := b.Clone().(*PartitionRingDesc)
	_, err := ac.mergeWithTime(bc, false, fixedNow)
	require.NoError(t, err)
	return ac
}

func TestPartitionRingMerge_PropertyIdempotence(t *testing.T) {
	seed := int64(propDefaultSeed)
	t.Logf("property seed: %d", seed)
	rnd := rand.New(rand.NewSource(seed))

	baseTS := fixedNow.Unix()
	for iter := range propIterations {
		a := randomRing(rnd, baseTS)
		b := randomRing(rnd, baseTS)

		merged := a.Clone().(*PartitionRingDesc)
		_, err := merged.mergeWithTime(b.Clone().(*PartitionRingDesc), false, fixedNow)
		require.NoError(t, err)
		afterFirst := normalizedClone(merged)

		change, err := merged.mergeWithTime(b.Clone().(*PartitionRingDesc), false, fixedNow)
		require.NoError(t, err)
		require.Nil(t, change, "iter %d: second merge of same value must be nil", iter)
		requireRingEqual(t, afterFirst, merged, "iter %d: idempotent end state", iter)
	}
}

func TestPartitionRingMerge_PropertyCommutativity(t *testing.T) {
	seed := int64(propDefaultSeed)
	t.Logf("property seed: %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	baseTS := fixedNow.Unix()

	for iter := range propIterations {
		a := randomRing(rnd, baseTS)
		b := randomRing(rnd, baseTS)

		ab := mustMergeClone(t, a, b)
		ba := mustMergeClone(t, b, a)

		requireRingEqual(t, ab, ba, "iter %d: commutativity", iter)
	}
}

func TestPartitionRingMerge_PropertyAssociativity(t *testing.T) {
	seed := int64(propDefaultSeed)
	t.Logf("property seed: %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	baseTS := fixedNow.Unix()

	for iter := range propIterations {
		a := randomRing(rnd, baseTS)
		b := randomRing(rnd, baseTS)
		c := randomRing(rnd, baseTS)

		// (A merge B) merge C
		left := mustMergeClone(t, mustMergeClone(t, a, b), c)
		// A merge (B merge C)
		right := mustMergeClone(t, a, mustMergeClone(t, b, c))

		requireRingEqual(t, left, right, "iter %d: associativity", iter)
	}
}

func TestPartitionRingMerge_PropertyDeltaCorrectness(t *testing.T) {
	seed := int64(propDefaultSeed)
	t.Logf("property seed: %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	baseTS := fixedNow.Unix()

	for iter := range propIterations {
		a := randomRing(rnd, baseTS)
		b := randomRing(rnd, baseTS)

		preA := a.Clone().(*PartitionRingDesc)

		postA := a.Clone().(*PartitionRingDesc)
		change, err := postA.mergeWithTime(b.Clone().(*PartitionRingDesc), false, fixedNow)
		require.NoError(t, err)

		if change == nil {
			// Nothing changed: pre-merge A already equals post-merge A.
			requireRingEqual(t, preA, postA, "iter %d: nil delta means no change", iter)
			continue
		}

		// Applying the delta to a copy of pre-merge A reproduces post-merge A.
		replay := preA.Clone().(*PartitionRingDesc)
		_, err = replay.mergeWithTime(change.(*PartitionRingDesc), false, fixedNow)
		require.NoError(t, err)
		requireRingEqual(t, postA, replay, "iter %d: delta replay", iter)
	}
}

func TestPartitionRingMerge_PropertyConvergenceUnderAnyOrder(t *testing.T) {
	seed := int64(propDefaultSeed)
	t.Logf("property seed: %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	baseTS := fixedNow.Unix()

	for iter := range propIterations / 4 { // A set of states that every replica will see, each in its own order.
		const numStates = 4
		states := make([]*PartitionRingDesc, numStates)
		for i := range states {
			states[i] = randomRing(rnd, baseTS)
		}

		const numReplicas = 3
		ends := make([]*PartitionRingDesc, numReplicas)
		for r := range numReplicas {
			order := rnd.Perm(numStates)
			replica := NewPartitionRingDesc()
			for _, idx := range order {
				_, err := replica.mergeWithTime(states[idx].Clone().(*PartitionRingDesc), false, fixedNow)
				require.NoError(t, err)
			}
			ends[r] = replica
		}

		for r := 1; r < numReplicas; r++ {
			requireRingEqual(t, ends[0], ends[r], "iter %d: replica %d diverged", iter, r)
		}
	}
}

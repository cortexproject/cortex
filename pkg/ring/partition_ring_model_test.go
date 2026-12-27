package ring

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv/codec"
)

func TestPartitionRingDesc_SplitById_JoinIds(t *testing.T) {
	tests := map[string]struct {
		ring  *PartitionRingDesc
		split map[string]any
	}{
		"empty ring": {
			ring:  &PartitionRingDesc{Partitions: map[string]PartitionDesc{}},
			split: map[string]any{},
		},
		"single partition": {
			ring: &PartitionRingDesc{Partitions: map[string]PartitionDesc{
				"0": {State: PARTITION_ACTIVE, Tokens: []uint32{1, 2, 3}, RegisteredTimestamp: 100, StateTimestamp: 200, Instances: map[string]InstanceDesc{
					"ing1": {Addr: "addr1", Timestamp: 123456, State: ACTIVE, Zone: "zone-a"},
				}},
			}},
			split: map[string]any{
				"0": &PartitionDesc{State: PARTITION_ACTIVE, Tokens: []uint32{1, 2, 3}, RegisteredTimestamp: 100, StateTimestamp: 200, Instances: map[string]InstanceDesc{
					"ing1": {Addr: "addr1", Timestamp: 123456, State: ACTIVE, Zone: "zone-a"},
				}},
			},
		},
		"two partitions": {
			ring: &PartitionRingDesc{Partitions: map[string]PartitionDesc{
				"0": {State: PARTITION_ACTIVE, Tokens: []uint32{1}, Instances: map[string]InstanceDesc{"ing1": {Addr: "addr1"}}},
				"1": {State: PARTITION_READONLY, Tokens: []uint32{2}, Instances: map[string]InstanceDesc{"ing2": {Addr: "addr2"}}},
			}},
			split: map[string]any{
				"0": &PartitionDesc{State: PARTITION_ACTIVE, Tokens: []uint32{1}, Instances: map[string]InstanceDesc{"ing1": {Addr: "addr1"}}},
				"1": &PartitionDesc{State: PARTITION_READONLY, Tokens: []uint32{2}, Instances: map[string]InstanceDesc{"ing2": {Addr: "addr2"}}},
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.split, testData.ring.SplitByID(), "Error on SplitById")

			r := NewPartitionRingDesc()
			r.JoinIds(testData.split)
			assert.Equal(t, testData.ring, r, "Error on JoinIds")
		})
	}
}

// SplitByID returns copies: changing one leaves the ring as it was.
func TestPartitionRingDesc_SplitByIDReturnsCopies(t *testing.T) {
	d := &PartitionRingDesc{Partitions: map[string]PartitionDesc{
		"p-0": {Tokens: []uint32{1, 2}, Instances: map[string]InstanceDesc{
			"a": {Zone: "zone-a", Tokens: []uint32{3}},
		}},
	}}
	before := d.Clone()

	p := d.SplitByID()["p-0"].(*PartitionDesc)
	p.Tokens[0] = 9
	p.Instances["a"].Tokens[0] = 9
	p.Instances["b"] = InstanceDesc{Zone: "zone-b"}

	assert.Equal(t, before, d.Clone())
}

func TestPartitionRingDesc_EncodingMultikey(t *testing.T) {
	c := GetPartitionRingCodec()
	ring := &PartitionRingDesc{Partitions: map[string]PartitionDesc{
		// Every PartitionDesc field populated, including multiple instances.
		"0": {
			State:               PARTITION_ACTIVE,
			Tokens:              []uint32{10, 20, 30},
			RegisteredTimestamp: 1000,
			StateTimestamp:      2000,
			Instances: map[string]InstanceDesc{
				"ing-a": {Addr: "addr-a", Timestamp: 111, State: ACTIVE, Tokens: []uint32{1}, Zone: "zone-a", RegisteredTimestamp: 50},
				"ing-b": {Addr: "addr-b", Timestamp: 222, State: READONLY, Zone: "zone-b", RegisteredTimestamp: 60},
			},
		},
		// Partition with no instances. An empty map marshals to nothing and
		// decodes back as a nil map under proto3, so expect nil here.
		"1": {
			State:               PARTITION_NON_READY,
			Tokens:              []uint32{40},
			RegisteredTimestamp: 3000,
			StateTimestamp:      4000,
			Instances:           nil,
		},
	}}

	encoded, err := c.EncodeMultiKey(ring)
	require.NoError(t, err)
	decoded, err := c.DecodeMultiKey(encoded)
	require.NoError(t, err)

	assert.Equal(t, ring, decoded)
}

func TestPartitionRingDesc_DecodeEmptyMap(t *testing.T) {
	c := GetPartitionRingCodec()
	decoded, err := c.DecodeMultiKey(map[string][]byte{})
	require.NoError(t, err)

	ring, ok := decoded.(*PartitionRingDesc)
	require.True(t, ok)
	assert.NotNil(t, ring.Partitions)
	assert.Empty(t, ring.Partitions)
}

func TestPartitionRingDesc_Clone(t *testing.T) {
	ring := &PartitionRingDesc{Partitions: map[string]PartitionDesc{
		"0": {State: PARTITION_ACTIVE, Tokens: []uint32{1, 2, 3}, Instances: map[string]InstanceDesc{
			"ing1": {Addr: "addr1", Timestamp: 100, Tokens: []uint32{7, 8}},
		}},
	}}

	clone := ring.Clone().(*PartitionRingDesc)
	assert.Equal(t, ring, clone)

	// Mutating the clone must not affect the original.
	p := clone.Partitions["0"]
	p.Tokens[0] = 999
	inst := p.Instances["ing1"]
	inst.Timestamp = 555
	inst.Tokens[0] = 888
	p.Instances["ing1"] = inst
	p.Instances["ing2"] = InstanceDesc{Addr: "addr2"}
	clone.Partitions["0"] = p

	assert.Equal(t, uint32(1), ring.Partitions["0"].Tokens[0])
	assert.Equal(t, int64(100), ring.Partitions["0"].Instances["ing1"].Timestamp)
	assert.Equal(t, uint32(7), ring.Partitions["0"].Instances["ing1"].Tokens[0])
	_, hasIng2 := ring.Partitions["0"].Instances["ing2"]
	assert.False(t, hasIng2)
}

func TestPartitionRingDesc_FindDifference(t *testing.T) {
	tests := map[string]struct {
		r1       *PartitionRingDesc
		r2       *PartitionRingDesc
		toUpdate any
		toDelete []string
	}{
		"nil rings": {
			r1:       nil,
			r2:       nil,
			toUpdate: NewPartitionRingDesc(),
			toDelete: []string{},
		},
		"no change": {
			r1:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE, Tokens: []uint32{1}}}},
			r2:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE, Tokens: []uint32{1}}}},
			toUpdate: NewPartitionRingDesc(),
			toDelete: []string{},
		},
		"add partition": {
			r1: &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE}}},
			r2: &PartitionRingDesc{Partitions: map[string]PartitionDesc{
				"0": {State: PARTITION_ACTIVE},
				"1": {State: PARTITION_NON_READY, Tokens: []uint32{5}},
			}},
			toUpdate: &PartitionRingDesc{Partitions: map[string]PartitionDesc{"1": {State: PARTITION_NON_READY, Tokens: []uint32{5}}}},
			toDelete: []string{},
		},
		"delete partition": {
			r1: &PartitionRingDesc{Partitions: map[string]PartitionDesc{
				"0": {State: PARTITION_ACTIVE},
				"1": {State: PARTITION_ACTIVE},
			}},
			r2:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE}}},
			toUpdate: NewPartitionRingDesc(),
			toDelete: []string{"1"},
		},
		"nil old, one partition": {
			r1:       nil,
			r2:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE}}},
			toUpdate: &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE}}},
			toDelete: []string{},
		},
		"one partition, nil new": {
			r1:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE}}},
			r2:       nil,
			toUpdate: NewPartitionRingDesc(),
			toDelete: []string{"0"},
		},
		"state-only change": {
			r1:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_ACTIVE, RegisteredTimestamp: 10, StateTimestamp: 20}}},
			r2:       &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_READONLY, RegisteredTimestamp: 10, StateTimestamp: 30}}},
			toUpdate: &PartitionRingDesc{Partitions: map[string]PartitionDesc{"0": {State: PARTITION_READONLY, RegisteredTimestamp: 10, StateTimestamp: 30}}},
			toDelete: []string{},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			toUpdate, toDelete, err := testData.r1.FindDifference(testData.r2)
			require.NoError(t, err)
			assert.Equal(t, testData.toUpdate, toUpdate)
			assert.ElementsMatch(t, testData.toDelete, toDelete)
		})
	}
}

func TestPartitionRingDesc_FindDifference_HeartbeatChange(t *testing.T) {
	// One instance's heartbeat changes inside partition "0", so only that partition is
	// written, and whole.
	r1 := &PartitionRingDesc{Partitions: map[string]PartitionDesc{
		"0": {
			State:               PARTITION_ACTIVE,
			Tokens:              []uint32{1, 2},
			RegisteredTimestamp: 100,
			StateTimestamp:      200,
			Instances: map[string]InstanceDesc{
				"ing-a": {Addr: "addr-a", Timestamp: 1000, Zone: "zone-a"},
				"ing-b": {Addr: "addr-b", Timestamp: 1000, Zone: "zone-b"},
			},
		},
		"1": {State: PARTITION_ACTIVE, Tokens: []uint32{3}, Instances: map[string]InstanceDesc{
			"ing-c": {Addr: "addr-c", Timestamp: 1000, Zone: "zone-a"},
		}},
	}}

	r2 := r1.Clone().(*PartitionRingDesc)
	p0 := r2.Partitions["0"]
	ingA := p0.Instances["ing-a"]
	ingA.Timestamp = 2000
	p0.Instances["ing-a"] = ingA
	r2.Partitions["0"] = p0

	toUpdate, toDelete, err := r1.FindDifference(r2)
	require.NoError(t, err)
	assert.Empty(t, toDelete)

	written := toUpdate.(*PartitionRingDesc)
	// Only partition "0" is written.
	require.Len(t, written.Partitions, 1)
	w0, ok := written.Partitions["0"]
	require.True(t, ok)
	// Changed instance carries the new heartbeat.
	assert.Equal(t, int64(2000), w0.Instances["ing-a"].Timestamp)
	// Untouched sibling instance carried over unchanged.
	assert.Equal(t, int64(1000), w0.Instances["ing-b"].Timestamp)
	// Non-heartbeat fields intact.
	assert.Equal(t, int64(100), w0.RegisteredTimestamp)
	assert.Equal(t, int64(200), w0.StateTimestamp)
	assert.Equal(t, []uint32{1, 2}, w0.Tokens)
}

func TestPartitionRingDesc_FindDifference_WrongType(t *testing.T) {
	ring := NewPartitionRingDesc()
	_, _, err := ring.FindDifference(NewDesc())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "*ring.Desc")
}

// versionedStore is an in-memory stand-in for the DynamoDB KV backend: a reader snapshots
// the child items with their versions, mutates a clone, and commits the per-partition diff.
// As in the backend, a put needs the item absent or its version unchanged, and a delete is
// unconditional and removes the version with the item.
type versionedStore struct {
	mu    sync.Mutex
	codec codec.Codec
	items map[string][]byte
	vers  map[string]int64
}

func newVersionedStore() *versionedStore {
	return &versionedStore{
		codec: GetPartitionRingCodec(),
		items: map[string][]byte{},
		vers:  map[string]int64{},
	}
}

// snapshot returns a copy of the stored child items and the versions they were read at.
func (s *versionedStore) snapshot() (map[string][]byte, map[string]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	items := make(map[string][]byte, len(s.items))
	vers := make(map[string]int64, len(s.items))
	for k, v := range s.items {
		b := make([]byte, len(v))
		copy(b, v)
		items[k] = b
		vers[k] = s.vers[k]
	}
	return items, vers
}

// commit applies the diff produced by FindDifference, rejecting it if any written child
// item exists and its version has moved since readVers was taken.
func (s *versionedStore) commit(toUpdate map[string][]byte, toDelete []string, readVers map[string]int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key := range toUpdate {
		if stored, exists := s.vers[key]; exists && stored != readVers[key] {
			return false
		}
	}

	for key, bytes := range toUpdate {
		b := make([]byte, len(bytes))
		copy(b, bytes)
		s.items[key] = b
		s.vers[key] = readVers[key] + 1
	}
	for _, key := range toDelete {
		delete(s.items, key)
		delete(s.vers, key)
	}
	return true
}

// cas runs one read-modify-write attempt and reports whether it committed.
func (s *versionedStore) cas(t *testing.T, mutate func(*PartitionRingDesc)) bool {
	t.Helper()

	items, readVers := s.snapshot()
	current, err := s.codec.DecodeMultiKey(items)
	require.NoError(t, err)
	cur := current.(*PartitionRingDesc)

	next := cur.Clone().(*PartitionRingDesc)
	mutate(next)

	toUpdateDesc, toDelete, err := cur.FindDifference(next)
	require.NoError(t, err)
	toUpdate, err := s.codec.EncodeMultiKey(toUpdateDesc)
	require.NoError(t, err)

	return s.commit(toUpdate, toDelete, readVers)
}

// read returns the current decoded ring.
func (s *versionedStore) read(t *testing.T) *PartitionRingDesc {
	t.Helper()
	items, _ := s.snapshot()
	current, err := s.codec.DecodeMultiKey(items)
	require.NoError(t, err)
	return current.(*PartitionRingDesc)
}

func TestPartitionRingDesc_CAS_MembershipVsStateDoNotRace(t *testing.T) {
	store := newVersionedStore()
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		r.Partitions["0"] = PartitionDesc{State: PARTITION_ACTIVE, Instances: map[string]InstanceDesc{
			"ing-a": {Addr: "addr-a", Zone: "zone-a"},
		}}
	}))

	// Both writers read the same snapshot.
	itemsA, versA := store.snapshot()
	itemsB, versB := store.snapshot()

	// Writer A adds an instance to partition "0".
	curA, err := store.codec.DecodeMultiKey(itemsA)
	require.NoError(t, err)
	ringA := curA.(*PartitionRingDesc)
	nextA := ringA.Clone().(*PartitionRingDesc)
	pA := nextA.Partitions["0"]
	pA.Instances["ing-b"] = InstanceDesc{Addr: "addr-b", Zone: "zone-b"}
	nextA.Partitions["0"] = pA
	updA, delA, err := ringA.FindDifference(nextA)
	require.NoError(t, err)
	encA, err := store.codec.EncodeMultiKey(updA)
	require.NoError(t, err)

	// Writer B changes partition "0"'s state.
	curB, err := store.codec.DecodeMultiKey(itemsB)
	require.NoError(t, err)
	ringB := curB.(*PartitionRingDesc)
	nextB := ringB.Clone().(*PartitionRingDesc)
	pB := nextB.Partitions["0"]
	pB.State = PARTITION_READONLY
	nextB.Partitions["0"] = pB
	updB, delB, err := ringB.FindDifference(nextB)
	require.NoError(t, err)
	encB, err := store.codec.EncodeMultiKey(updB)
	require.NoError(t, err)

	// A commits first and wins.
	require.True(t, store.commit(encA, delA, versA))
	// B is rejected because partition "0"'s version moved.
	require.False(t, store.commit(encB, delB, versB))

	// B retries from a fresh snapshot and succeeds.
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		p := r.Partitions["0"]
		p.State = PARTITION_READONLY
		r.Partitions["0"] = p
	}))

	final := store.read(t)
	p := final.Partitions["0"]
	assert.Equal(t, PARTITION_READONLY, p.State)
	_, hasA := p.Instances["ing-a"]
	_, hasB := p.Instances["ing-b"]
	assert.True(t, hasA, "A's original instance survived")
	assert.True(t, hasB, "A's added instance survived B's retry")
}

func TestPartitionRingDesc_CAS_CoMemberHeartbeatsBothSurvive(t *testing.T) {
	store := newVersionedStore()
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		r.Partitions["0"] = PartitionDesc{State: PARTITION_ACTIVE, Instances: map[string]InstanceDesc{
			"ing-a": {Addr: "addr-a", Zone: "zone-a", Timestamp: 1},
			"ing-b": {Addr: "addr-b", Zone: "zone-b", Timestamp: 1},
		}}
	}))

	itemsA, versA := store.snapshot()
	itemsB, versB := store.snapshot()

	// ing-a heartbeats.
	curA, err := store.codec.DecodeMultiKey(itemsA)
	require.NoError(t, err)
	ringA := curA.(*PartitionRingDesc)
	nextA := ringA.Clone().(*PartitionRingDesc)
	pA := nextA.Partitions["0"]
	ia := pA.Instances["ing-a"]
	ia.Timestamp = 100
	pA.Instances["ing-a"] = ia
	nextA.Partitions["0"] = pA
	updA, delA, err := ringA.FindDifference(nextA)
	require.NoError(t, err)
	encA, err := store.codec.EncodeMultiKey(updA)
	require.NoError(t, err)

	// ing-b heartbeats from the same snapshot.
	curB, err := store.codec.DecodeMultiKey(itemsB)
	require.NoError(t, err)
	ringB := curB.(*PartitionRingDesc)
	nextB := ringB.Clone().(*PartitionRingDesc)
	pB := nextB.Partitions["0"]
	ib := pB.Instances["ing-b"]
	ib.Timestamp = 200
	pB.Instances["ing-b"] = ib
	nextB.Partitions["0"] = pB
	updB, delB, err := ringB.FindDifference(nextB)
	require.NoError(t, err)
	encB, err := store.codec.EncodeMultiKey(updB)
	require.NoError(t, err)

	require.True(t, store.commit(encA, delA, versA))
	require.False(t, store.commit(encB, delB, versB))

	// ing-b retries and both heartbeats survive.
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		p := r.Partitions["0"]
		ib := p.Instances["ing-b"]
		ib.Timestamp = 200
		p.Instances["ing-b"] = ib
		r.Partitions["0"] = p
	}))

	final := store.read(t)
	p := final.Partitions["0"]
	assert.Equal(t, int64(100), p.Instances["ing-a"].Timestamp)
	assert.Equal(t, int64(200), p.Instances["ing-b"].Timestamp)
}

func TestPartitionRingDesc_CAS_ConcurrentHeartbeatsNoLostUpdate(t *testing.T) {
	store := newVersionedStore()
	zones := []string{"zone-a", "zone-b", "zone-c"}
	instances := map[string]InstanceDesc{}
	for i, z := range zones {
		instances["ing-"+z] = InstanceDesc{Addr: "addr-" + z, Zone: z, Timestamp: int64(i)}
	}
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		r.Partitions["0"] = PartitionDesc{State: PARTITION_ACTIVE, Instances: instances}
	}))

	const iterations = 50
	var wg sync.WaitGroup
	for _, z := range zones {
		id := "ing-" + z
		wg.Go(func() {
			for i := 1; i <= iterations; i++ {
				ts := int64(i)
				// Retry until this heartbeat commits.
				for !store.cas(t, func(r *PartitionRingDesc) {
					p := r.Partitions["0"]
					inst := p.Instances[id]
					inst.Timestamp = ts
					p.Instances[id] = inst
					r.Partitions["0"] = p
				}) {
				}
			}
		})
	}
	wg.Wait()

	final := store.read(t)
	p := final.Partitions["0"]
	for _, z := range zones {
		assert.Equal(t, int64(iterations), p.Instances["ing-"+z].Timestamp, "no lost update for %s", z)
	}
}

// Once a partition item is deleted, a put computed from an earlier snapshot writes it back.
func TestPartitionRingDesc_CAS_StaleWriteRecreatesDeletedPartition(t *testing.T) {
	store := newVersionedStore()
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		r.Partitions["0"] = PartitionDesc{State: PARTITION_ACTIVE, Instances: map[string]InstanceDesc{
			"ing-a": {Addr: "addr-a", Zone: "zone-a", Timestamp: 1},
		}}
	}))

	// ing-a computes a heartbeat from a snapshot where partition "0" is ACTIVE.
	items, vers := store.snapshot()
	cur, err := store.codec.DecodeMultiKey(items)
	require.NoError(t, err)
	stale := cur.(*PartitionRingDesc)
	next := stale.Clone().(*PartitionRingDesc)
	p := next.Partitions["0"]
	inst := p.Instances["ing-a"]
	inst.Timestamp = 100
	p.Instances["ing-a"] = inst
	next.Partitions["0"] = p
	upd, del, err := stale.FindDifference(next)
	require.NoError(t, err)
	enc, err := store.codec.EncodeMultiKey(upd)
	require.NoError(t, err)

	// Before ing-a commits, the partition is tombstoned.
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		p := r.Partitions["0"]
		p.State = PARTITION_DELETED
		r.Partitions["0"] = p
	}))

	// While the item exists, its version has moved, so the stale heartbeat is rejected.
	require.False(t, store.commit(enc, del, vers))

	// The tombstone is reaped, which deletes the item and its version.
	require.True(t, store.cas(t, func(r *PartitionRingDesc) {
		delete(r.Partitions, "0")
	}))
	require.NotContains(t, store.read(t).Partitions, "0")

	// With the item and its version gone, the attribute_not_exists(version) half of the
	// condition passes, so the same stale heartbeat brings the partition back ACTIVE.
	require.True(t, store.commit(enc, del, vers))

	final := store.read(t)
	require.Contains(t, final.Partitions, "0")
	assert.Equal(t, PARTITION_ACTIVE, final.Partitions["0"].State)
	assert.Equal(t, int64(100), final.Partitions["0"].Instances["ing-a"].Timestamp)
}

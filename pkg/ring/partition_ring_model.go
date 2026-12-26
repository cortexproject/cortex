package ring

import (
	"fmt"
	"maps"

	"github.com/gogo/protobuf/proto"

	"github.com/cortexproject/cortex/pkg/ring/kv/codec"
)

// ProtoPartitionRingDescFactory makes new PartitionRingDescs.
func ProtoPartitionRingDescFactory() proto.Message {
	return NewPartitionRingDesc()
}

// GetPartitionRingCodec returns the codec used to encode and decode the partition ring.
func GetPartitionRingCodec() codec.Codec {
	return codec.NewProtoCodec("partitionRingDesc", ProtoPartitionRingDescFactory)
}

// NewPartitionRingDesc returns an empty PartitionRingDesc.
func NewPartitionRingDesc() *PartitionRingDesc {
	return &PartitionRingDesc{
		Partitions: map[string]PartitionDesc{},
	}
}

// The partition ring is stored in a KV backend as one child item per partition,
// so PartitionRingDesc must implement MultiKey to be split, joined and diffed by
// child key.
var _ codec.MultiKey = &PartitionRingDesc{}

// Clone returns a deep copy of the partition ring. A marshal/unmarshal round
// trip is used rather than proto.Clone: Partitions is a map of PartitionDesc
// values (not pointers), and proto.Clone copies those entries shallowly, leaving
// each partition's Tokens slice and Instances map shared with the original. A
// shared clone would let a CAS mutation leak back into the stored ring.
func (d *PartitionRingDesc) Clone() any {
	out := &PartitionRingDesc{}
	b, err := d.Marshal()
	if err != nil {
		panic(err)
	}
	if err := proto.Unmarshal(b, out); err != nil {
		panic(err)
	}
	if out.Partitions == nil {
		out.Partitions = map[string]PartitionDesc{}
	}
	return out
}

// SplitByID returns one entry per partition, keyed by partition ID. Each value
// is a pointer to a copy of the partition so callers cannot mutate the ring
// through the returned map.
func (d *PartitionRingDesc) SplitByID() map[string]any {
	out := make(map[string]any, len(d.Partitions))
	for id := range d.Partitions {
		p := clonePartitionDesc(d.Partitions[id])
		out[id] = &p
	}
	return out
}

// JoinIds merges the given per-partition entries into the ring, keyed by
// partition ID.
func (d *PartitionRingDesc) JoinIds(in map[string]any) {
	if d.Partitions == nil {
		d.Partitions = make(map[string]PartitionDesc, len(in))
	}
	for id, value := range in {
		d.Partitions[id] = *(value.(*PartitionDesc))
	}
}

// GetItemFactory returns a new child item for deserialisation.
func (d *PartitionRingDesc) GetItemFactory() proto.Message {
	return &PartitionDesc{}
}

// FindDifference returns the partitions to write and the partition IDs to delete
// to bring the stored ring to the state of o. The returned MultiKey holds only
// the partitions that changed.
func (d *PartitionRingDesc) FindDifference(o codec.MultiKey) (any, []string, error) {
	out, ok := o.(*PartitionRingDesc)
	if !ok {
		// o is the value that failed the assertion; format it so the error names
		// the type actually passed in.
		return nil, nil, fmt.Errorf("expected *ring.PartitionRingDesc, got %T", o)
	}

	toUpdate := NewPartitionRingDesc()
	toDelete := make([]string, 0)

	// Both nil: nothing to do.
	if d == nil && out == nil {
		return toUpdate, toDelete, nil
	}

	// New value nil: delete every partition currently stored.
	if out == nil {
		for id := range d.Partitions {
			toDelete = append(toDelete, id)
		}
		return toUpdate, toDelete, nil
	}

	// Existing value nil: write every partition in the new value.
	if d == nil {
		maps.Copy(toUpdate.Partitions, out.Partitions)
		return toUpdate, toDelete, nil
	}

	// Partitions only in the new value are written.
	for id, p := range out.Partitions {
		if _, ok := d.Partitions[id]; !ok {
			toUpdate.Partitions[id] = p
		}
	}

	// Partitions removed or changed.
	for id, cur := range d.Partitions {
		nw, ok := out.Partitions[id]
		if !ok {
			toDelete = append(toDelete, id)
			continue
		}
		if !cur.Equal(nw) {
			// Write the whole partition item as-is. Unlike the instance ring, there
			// is no per-item timestamp to filter on: one partition item carries the
			// heartbeat timestamp of every replicating instance plus its own
			// state_timestamp, so no single field can decide which side wins. Lost
			// updates are prevented instead by the per-item version condition the KV
			// backend applies when writing each child key. Writing the full
			// partition keeps every field, including registered_timestamp,
			// state_timestamp and all sibling instances, consistent.
			toUpdate.Partitions[id] = nw
		}
	}

	return toUpdate, toDelete, nil
}

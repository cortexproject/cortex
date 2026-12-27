package ring

import (
	"bytes"
	"fmt"
	"slices"
	"time"

	"github.com/cortexproject/cortex/pkg/ring/kv/memberlist"
)

var _ memberlist.Mergeable = &PartitionRingDesc{}

// partitionRingMaxFutureClockSkew is how far ahead of local time a peer's
// timestamp may be before the merge is rejected. A far-future timestamp would
// otherwise win every later merge and never age out.
const partitionRingMaxFutureClockSkew = 30 * time.Minute

// Merge implements memberlist.Mergeable.
func (d *PartitionRingDesc) Merge(other memberlist.Mergeable, localCAS bool) (memberlist.Mergeable, error) {
	return d.mergeWithTime(other, localCAS, time.Now())
}

// mergeWithTime merges other into d in place and returns the partitions that
// changed, or nil if nothing changed. now is a parameter so tests can fix it.
//
// A partition's metadata (state, tokens, registered_timestamp, state_timestamp)
// merges as one unit: the higher state_timestamp wins, and on a tie the more
// conservative state wins (see partitionStateRank), so a removal is never lost
// to a concurrent activation. Instances merge one at a time, whatever the
// partition's state: the higher timestamp wins, and on a tie LEFT wins.
// Remaining ties go to the greater marshalled bytes so every node picks the
// same winner.
//
// Any write that changes tokens, state or registered_timestamp must advance
// state_timestamp, or it can lose the tie and vanish.
//
// The delta carries each changed partition in full. memberlist drops a queued
// broadcast when a newer one covers the same partitions, so a per-instance
// delta would let one heartbeat discard a sibling's update.
//
// With localCAS, a partition missing from other becomes DELETED and a missing
// instance becomes LEFT.
//
// d is left normalised, so repeated merges are valid. other may be modified.
func (d *PartitionRingDesc) mergeWithTime(mergeable memberlist.Mergeable, localCAS bool, now time.Time) (memberlist.Mergeable, error) {
	if mergeable == nil {
		return nil, nil
	}

	other, ok := mergeable.(*PartitionRingDesc)
	if !ok {
		return nil, fmt.Errorf("expected *ring.PartitionRingDesc, got %T", mergeable)
	}

	if other == nil {
		return nil, nil
	}

	// Check every timestamp before mutating anything, so a rejected merge
	// leaves d unchanged.
	maxFutureUnix := now.Add(partitionRingMaxFutureClockSkew).Unix()
	for id, op := range other.Partitions {
		if op.StateTimestamp > maxFutureUnix {
			return nil, fmt.Errorf("partition %s state_timestamp in the future, expected max of %d, got %d", id, maxFutureUnix, op.StateTimestamp)
		}
		for iid, oi := range op.Instances {
			if oi.Timestamp > maxFutureUnix {
				return nil, fmt.Errorf("instance %s in partition %s timestamp in the future, expected max of %d, got %d", iid, id, maxFutureUnix, oi.Timestamp)
			}
		}
	}

	// Normalise both sides. memberlist stores the first value it sees as is, so
	// normalising only other would leave nodes with different bytes for the
	// same ring, and the byte tiebreaks would stop converging.
	normalizePartitionRing(d)
	normalizePartitionRing(other)

	if d.Partitions == nil {
		d.Partitions = map[string]PartitionDesc{}
	}

	changed := map[string]struct{}{}

	for id, op := range other.Partitions {
		tp, exists := d.Partitions[id]
		if !exists {
			// Deep copy so neither d nor the delta aliases other.
			d.Partitions[id] = clonePartitionDesc(op)
			changed[id] = struct{}{}
			continue
		}

		partitionChanged := false

		if partitionMetadataLess(tp, op) {
			tp.State = op.State
			tp.Tokens = append([]uint32(nil), op.Tokens...)
			tp.RegisteredTimestamp = op.RegisteredTimestamp
			tp.StateTimestamp = op.StateTimestamp
			partitionChanged = true
		}

		if len(op.Instances) > 0 && tp.Instances == nil {
			tp.Instances = map[string]InstanceDesc{}
		}
		for iid, oi := range op.Instances {
			ti, iExists := tp.Instances[iid]
			if !iExists || instanceLess(ti, oi) {
				oi.Tokens = append([]uint32(nil), oi.Tokens...)
				tp.Instances[iid] = oi
				partitionChanged = true
			}
		}

		d.Partitions[id] = tp
		if partitionChanged {
			changed[id] = struct{}{}
		}
	}

	if localCAS {
		for id, tp := range d.Partitions {
			if _, ok := other.Partitions[id]; ok {
				continue
			}
			// Readers never see DELETED partitions, so they're always missing
			// from other. Restamping them would stop them ever being reaped.
			if tp.State != PARTITION_DELETED {
				tp.State = PARTITION_DELETED
				tp.Tokens = nil
				// max, not now: a skewed peer may have written a future
				// state_timestamp, and a tombstone stamped below it would lose.
				tp.StateTimestamp = max(now.Unix(), tp.StateTimestamp)
				d.Partitions[id] = tp
				changed[id] = struct{}{}
			}
		}

		for id, op := range other.Partitions {
			tp, exists := d.Partitions[id]
			if !exists {
				continue
			}
			partitionChanged := false
			for iid, ti := range tp.Instances {
				if _, ok := op.Instances[iid]; ok {
					continue
				}
				if ti.State != LEFT {
					ti.State = LEFT
					ti.Tokens = nil
					ti.Timestamp = max(now.Unix(), ti.Timestamp)
					tp.Instances[iid] = ti
					partitionChanged = true
				}
			}
			if partitionChanged {
				d.Partitions[id] = tp
				changed[id] = struct{}{}
			}
		}
	}

	if len(changed) == 0 {
		return nil, nil
	}

	out := NewPartitionRingDesc()
	for id := range changed {
		out.Partitions[id] = clonePartitionDesc(d.Partitions[id])
	}

	return out, nil
}

// MergeContent implements memberlist.Mergeable. It returns the partition IDs
// in d.
func (d *PartitionRingDesc) MergeContent() []string {
	if len(d.Partitions) == 0 {
		return nil
	}
	result := make([]string, 0, len(d.Partitions))
	for id := range d.Partitions {
		result = append(result, id)
	}
	return result
}

// RemoveTombstones implements memberlist.Mergeable. Tombstones are DELETED
// partitions and LEFT instances. NON_READY partitions are never removed,
// because that's the normal state of a partition waiting for a zone to join.
//
// Once a tombstone is removed, a message still in flight with the older state
// can bring it back, so left_ingesters_timeout must exceed the time gossip
// takes to reach every peer.
func (d *PartitionRingDesc) RemoveTombstones(limit time.Time) (total, removed int) {
	for id, p := range d.Partitions {
		if p.State == PARTITION_DELETED {
			if limit.IsZero() || time.Unix(p.StateTimestamp, 0).Before(limit) {
				delete(d.Partitions, id)
				removed++
			} else {
				total++
			}
			// A DELETED partition's instances go with it, never separately.
			continue
		}

		for iid, inst := range p.Instances {
			if inst.State != LEFT {
				continue
			}
			if limit.IsZero() || time.Unix(inst.Timestamp, 0).Before(limit) {
				delete(p.Instances, iid)
				removed++
			} else {
				total++
			}
		}
	}
	return total, removed
}

// partitionMetadataLess reports whether b's metadata should replace a's.
func partitionMetadataLess(a, b PartitionDesc) bool {
	if a.StateTimestamp != b.StateTimestamp {
		return a.StateTimestamp < b.StateTimestamp
	}
	if ra, rb := partitionStateRank(a.State), partitionStateRank(b.State); ra != rb {
		return ra < rb
	}
	return bytes.Compare(partitionMetadataBytes(a), partitionMetadataBytes(b)) < 0
}

// partitionStateRank orders states for a state_timestamp tie, most
// conservative highest: DELETED, NON_READY, READONLY, ACTIVE.
func partitionStateRank(s PartitionState) int {
	switch s {
	case PARTITION_DELETED:
		return 4
	case PARTITION_NON_READY:
		return 3
	case PARTITION_READONLY:
		return 2
	case PARTITION_ACTIVE:
		return 1
	default:
		// An unknown value from a newer binary ranks below ACTIVE.
		return int(s) - 1000
	}
}

// partitionMetadataBytes marshals p without its instances. Instances merge
// separately, and Marshal iterates maps in random order.
func partitionMetadataBytes(p PartitionDesc) []byte {
	meta := PartitionDesc{
		State:               p.State,
		Tokens:              p.Tokens,
		RegisteredTimestamp: p.RegisteredTimestamp,
		StateTimestamp:      p.StateTimestamp,
	}
	b, err := meta.Marshal()
	if err != nil {
		panic(err)
	}
	return b
}

// instanceLess reports whether b should replace a.
func instanceLess(a, b InstanceDesc) bool {
	if a.Timestamp != b.Timestamp {
		return a.Timestamp < b.Timestamp
	}
	if al, bl := a.State == LEFT, b.State == LEFT; al != bl {
		return !al
	}
	return bytes.Compare(mustMarshalInstance(a), mustMarshalInstance(b)) < 0
}

func mustMarshalInstance(i InstanceDesc) []byte {
	b, err := i.Marshal()
	if err != nil {
		panic(err)
	}
	return b
}

// normalizePartitionRing sorts and de-duplicates every token set in place, and
// drops the tokens of DELETED partitions and LEFT instances.
func normalizePartitionRing(ring *PartitionRingDesc) {
	for id, p := range ring.Partitions {
		if p.State == PARTITION_DELETED {
			p.Tokens = nil
		} else {
			p.Tokens = normalizeTokens(p.Tokens)
		}

		for iid, inst := range p.Instances {
			if inst.State == LEFT {
				inst.Tokens = nil
			} else {
				inst.Tokens = normalizeTokens(inst.Tokens)
			}
			p.Instances[iid] = inst
		}

		ring.Partitions[id] = p
	}
}

// normalizeTokens returns the tokens sorted ascending with duplicates removed.
func normalizeTokens(tokens []uint32) []uint32 {
	if len(tokens) == 0 {
		return tokens
	}
	slices.Sort(tokens)
	return slices.Compact(tokens)
}

// clonePartitionDesc returns a deep copy of p.
func clonePartitionDesc(p PartitionDesc) PartitionDesc {
	out := PartitionDesc{
		State:               p.State,
		RegisteredTimestamp: p.RegisteredTimestamp,
		StateTimestamp:      p.StateTimestamp,
	}
	if p.Tokens != nil {
		out.Tokens = append([]uint32(nil), p.Tokens...)
	}
	if p.Instances != nil {
		out.Instances = make(map[string]InstanceDesc, len(p.Instances))
		for iid, inst := range p.Instances {
			inst.Tokens = append([]uint32(nil), inst.Tokens...)
			out.Instances[iid] = inst
		}
	}
	return out
}

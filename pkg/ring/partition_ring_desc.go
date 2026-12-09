package ring

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// partitionIDPrefix precedes the decimal partition index, unpadded.
const partitionIDPrefix = "p-"

var (
	// ErrPartitionNotFound is returned when a partition ID is not in the ring.
	ErrPartitionNotFound = errors.New("partition not found in the partition ring")

	// ErrPartitionMemberNotFound is returned when an instance is not a member of
	// the given partition.
	ErrPartitionMemberNotFound = errors.New("instance not found in the partition")

	// ErrPartitionHasMembers is returned when a partition cannot be deleted
	// because it still has a live member. A caller tells it apart from
	// ErrPartitionNotFound to report a refusal rather than a missing partition.
	ErrPartitionHasMembers = errors.New("partition still has a live member")
)

// PartitionMember is the part of a partition's membership an instance supplies.
// Tokens belong to the partition, and timestamps to the call that writes it.
type PartitionMember struct {
	ID    string
	Addr  string
	Zone  string
	State InstanceState
}

func (m PartitionMember) validate() error {
	switch {
	case m.ID == "":
		return errors.New("partition member has no instance ID")
	case m.Addr == "":
		return fmt.Errorf("partition member %s has no address", m.ID)
	case m.Zone == "":
		return fmt.Errorf("partition member %s has no zone", m.ID)
	case m.State == LEFT:
		return fmt.Errorf("partition member %s cannot be added as %s", m.ID, m.State)
	}
	return nil
}

// FormatPartitionID returns the ring ID of the partition with the given index.
func FormatPartitionID(index int) string {
	return partitionIDPrefix + strconv.Itoa(index)
}

// ParsePartitionID returns the index of the given partition ID. Only the form
// FormatPartitionID produces is accepted, so a zero-padded or signed index is
// never mapped onto a partition that owns a different token range.
func ParsePartitionID(id string) (int, error) {
	suffix, ok := strings.CutPrefix(id, partitionIDPrefix)
	if !ok {
		return 0, fmt.Errorf("partition ID %q has no %q prefix", id, partitionIDPrefix)
	}

	index, err := strconv.Atoi(suffix)
	if err != nil {
		return 0, fmt.Errorf("partition ID %q has no valid index: %w", id, err)
	}
	if index < 0 || index > maxPartitionIndex {
		return 0, fmt.Errorf("partition ID %q index out of range", id)
	}
	if FormatPartitionID(index) != id {
		return 0, fmt.Errorf("partition ID %q is not the canonical form of index %d", id, index)
	}
	return index, nil
}

// PartitionForMember returns the ID of the partition the given instance is a
// live member of. A member of a DELETED partition, and a LEFT tombstone, count
// as not a member. An instance in two partitions resolves as PartitionRing
// does, on the greater instance timestamp and then the lower partition ID.
func (d *PartitionRingDesc) PartitionForMember(instanceID string) (string, error) {
	// A separate flag rather than an empty winner: the empty string is itself a
	// map key a merge can leave behind, so it cannot serve as the sentinel.
	winner := ""
	found := false
	timestamp := int64(0)

	for id, p := range d.Partitions {
		if p.State == PARTITION_DELETED {
			continue
		}
		inst, ok := p.Instances[instanceID]
		if !ok || inst.State == LEFT {
			continue
		}
		if !found || inst.Timestamp > timestamp || (inst.Timestamp == timestamp && id < winner) {
			winner, timestamp, found = id, inst.Timestamp, true
		}
	}

	if !found {
		return "", ErrPartitionMemberNotFound
	}
	return winner, nil
}

// ClaimPartition gives the instance a partition to own, and reports the
// partition ID and whether the partition had to be created. An instance already
// a live member keeps that partition, with the given address and state written
// through, so the caller passes the state the ring should hold. requiredZones
// is how many distinct zones a partition needs before it is writable.
func (d *PartitionRingDesc) ClaimPartition(m PartitionMember, requiredZones int, now time.Time) (string, bool, error) {
	if err := m.validate(); err != nil {
		return "", false, err
	}
	if requiredZones <= 0 {
		return "", false, fmt.Errorf("required zones must be positive, got %d", requiredZones)
	}

	switch id, err := d.PartitionForMember(m.ID); {
	case err == nil:
		if err := d.refreshMember(id, m, requiredZones, now); err != nil {
			return "", false, err
		}
		return id, false, nil
	case !errors.Is(err, ErrPartitionMemberNotFound):
		return "", false, err
	}

	// An ID that cannot be placed by index is passed over when joining, and fails
	// creation, where the lowest free index is not sound without the whole ring.
	indexes, unplaceable := d.partitionIndexes()

	for _, index := range indexes {
		id := FormatPartitionID(index)
		p := d.Partitions[id]
		// A claim is a new owner arriving, and a drained partition takes no
		// writes, so the new owner could not serve the token range handed to it.
		if partitionHasReadOnlyMember(p) {
			continue
		}
		if d.validateMemberInPartition(p, m, requiredZones) == nil {
			d.putMember(id, p, m, requiredZones, now)
			return id, false, nil
		}
	}

	if len(unplaceable) > 0 {
		slices.Sort(unplaceable)
		return "", false, fmt.Errorf("cannot create a partition: %d partition ID(s) are not canonical, including %q", len(unplaceable), unplaceable[0])
	}

	// Creating is only worth trying if the member could join the new partition.
	if err := d.validateMemberInPartition(PartitionDesc{State: PARTITION_NON_READY}, m, requiredZones); err != nil {
		return "", false, err
	}

	id, err := d.createPartition(lowestFreePartitionIndex(d.Partitions, indexes), now)
	if err != nil {
		return "", false, err
	}
	d.putMember(id, d.Partitions[id], m, requiredZones, now)
	return id, true, nil
}

// AddMember adds the instance to an existing partition, and moves the partition
// to ACTIVE if that completes its required zones. An instance rejoins the
// partition it owns this way, a READONLY one included; a new one gets its
// partition from ClaimPartition. Nothing here checks whether the instance is
// live in another partition: the caller resolves its own with
// PartitionForMember, and removes a stray entry elsewhere in a separate write.
func (d *PartitionRingDesc) AddMember(partitionID string, m PartitionMember, requiredZones int, now time.Time) error {
	if err := m.validate(); err != nil {
		return err
	}
	if requiredZones <= 0 {
		return fmt.Errorf("required zones must be positive, got %d", requiredZones)
	}

	p, ok := d.Partitions[partitionID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrPartitionNotFound, partitionID)
	}
	if err := d.validateMemberInPartition(p, m, requiredZones); err != nil {
		return fmt.Errorf("partition %s does not take member %s: %w", partitionID, m.ID, err)
	}

	if memberIsUnchanged(p, m) {
		d.reconcilePartition(partitionID, p, requiredZones, now)
		return nil
	}

	d.putMember(partitionID, p, m, requiredZones, now)
	return nil
}

// HeartbeatMember records that the instance is alive. It leaves the partition's
// own timestamp alone, because a heartbeat changes no partition state.
func (d *PartitionRingDesc) HeartbeatMember(partitionID, instanceID string, now time.Time) error {
	p, inst, err := d.member(partitionID, instanceID)
	if err != nil {
		return err
	}
	if p.State == PARTITION_DELETED {
		return fmt.Errorf("partition %s is %s", partitionID, p.State)
	}
	if inst.State == LEFT {
		// Restamping a tombstone would make it outlive its reaping window.
		return fmt.Errorf("instance %s in partition %s is %s", instanceID, partitionID, inst.State)
	}

	// Monotonic rather than strictly increasing: a heartbeat must not push the
	// timestamp past a state change made in the same second.
	inst.Timestamp = max(now.Unix(), inst.Timestamp)
	p.Instances[instanceID] = inst
	d.Partitions[partitionID] = p
	return nil
}

// SetMemberState changes the state of one member. A member going READONLY makes
// the whole partition READONLY, and the partition stays READONLY while any live
// member is. LEFT is not settable here; RemoveMember writes the tombstone. Only
// the instance's own lifecycler should set its state.
func (d *PartitionRingDesc) SetMemberState(partitionID, instanceID string, state InstanceState, requiredZones int, now time.Time) error {
	if state == LEFT {
		return fmt.Errorf("instance %s cannot be set to %s directly", instanceID, state)
	}
	if requiredZones <= 0 {
		return fmt.Errorf("required zones must be positive, got %d", requiredZones)
	}

	p, inst, err := d.member(partitionID, instanceID)
	if err != nil {
		return err
	}
	if p.State == PARTITION_DELETED {
		return fmt.Errorf("partition %s is %s", partitionID, p.State)
	}
	if inst.State == LEFT {
		return fmt.Errorf("instance %s in partition %s is %s", instanceID, partitionID, inst.State)
	}

	if inst.State != state {
		inst.State = state
		// Strictly increasing, so the change beats a same-second heartbeat.
		inst.Timestamp = nextPartitionTimestamp(inst.Timestamp, now)
		p.Instances[instanceID] = inst
	}

	d.reconcilePartition(partitionID, p, requiredZones, now)
	return nil
}

// partitionHasReadOnlyMember reports whether a live member is draining the
// partition. A tombstone's state is LEFT, so a member that left holds nothing.
func partitionHasReadOnlyMember(p PartitionDesc) bool {
	for _, inst := range p.Instances {
		if inst.State == READONLY {
			return true
		}
	}
	return false
}

// RemoveMember turns the instance into a LEFT tombstone and reconciles the
// partition. A gossip merge is additive, so a removal has to propagate as a
// state rather than as a deleted key. Removing a LEFT instance does nothing and
// does not restamp it.
func (d *PartitionRingDesc) RemoveMember(partitionID, instanceID string, requiredZones int, now time.Time) error {
	if requiredZones <= 0 {
		return fmt.Errorf("required zones must be positive, got %d", requiredZones)
	}

	p, inst, err := d.member(partitionID, instanceID)
	if err != nil {
		return err
	}
	// A DELETED partition's members go with the partition, never separately.
	if p.State == PARTITION_DELETED || inst.State == LEFT {
		return nil
	}

	p.Instances[instanceID] = leftInstance(inst, now)
	d.reconcilePartition(partitionID, p, requiredZones, now)
	return nil
}

// DeletePartition tombstones the partition and gives up its tokens. It refuses
// while any member is live, so none is left holding a partition with no tokens.
func (d *PartitionRingDesc) DeletePartition(partitionID string, now time.Time) error {
	p, ok := d.Partitions[partitionID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrPartitionNotFound, partitionID)
	}
	if p.State == PARTITION_DELETED {
		return nil
	}
	if live := partitionLiveMembers(p); live > 0 {
		return fmt.Errorf("%w: partition %s still has %d member(s)", ErrPartitionHasMembers, partitionID, live)
	}

	p.Tokens = nil
	setPartitionState(&p, PARTITION_DELETED, now)
	d.Partitions[partitionID] = p
	return nil
}

// createPartition writes a new NON_READY partition at the given index, with the
// tokens that index owns. Reusing a DELETED index keeps the old members as
// tombstones, or a peer still holding them would merge them back as live.
func (d *PartitionRingDesc) createPartition(index int, now time.Time) (string, error) {
	tokens, err := GeneratePartitionTokens(index)
	if err != nil {
		return "", err
	}

	id := FormatPartitionID(index)
	previous := d.Partitions[id]

	p := PartitionDesc{
		State:               PARTITION_NON_READY,
		Tokens:              tokens,
		RegisteredTimestamp: now.Unix(),
		StateTimestamp:      nextPartitionTimestamp(previous.StateTimestamp, now),
	}
	if len(previous.Instances) > 0 {
		p.Instances = make(map[string]InstanceDesc, len(previous.Instances))
		for instanceID, inst := range previous.Instances {
			// Restamping a tombstone would make it outlive its reaping window.
			if inst.State != LEFT {
				inst = leftInstance(inst, now)
			}
			p.Instances[instanceID] = inst
		}
	}

	if d.Partitions == nil {
		d.Partitions = map[string]PartitionDesc{}
	}
	d.Partitions[id] = p
	return id, nil
}

// validateMemberInPartition reports why the member cannot join the partition,
// or nil if it can. A partition holds at most requiredZones live members, one
// per zone.
func (d *PartitionRingDesc) validateMemberInPartition(p PartitionDesc, m PartitionMember, requiredZones int) error {
	if p.State == PARTITION_DELETED {
		return fmt.Errorf("partition is %s", p.State)
	}

	live := 0
	selfLive := false
	for id, inst := range p.Instances {
		if inst.State == LEFT {
			continue
		}
		live++
		if id == m.ID {
			selfLive = true
			// Moving zone would leave the instance replicating for a zone it is
			// no longer in, so it has to leave and rejoin instead.
			if inst.Zone != m.Zone {
				return errMemberZone(m.ID, inst.Zone, m.Zone)
			}
			continue
		}
		if inst.Zone == m.Zone {
			return fmt.Errorf("zone %s is held by member %s", m.Zone, id)
		}
	}

	// Arriving is only ever the start of joining: ACTIVE is the zero value of
	// InstanceState, and READONLY would drain a partition nobody asked to retire.
	if !selfLive && m.State != PENDING && m.State != JOINING {
		return fmt.Errorf("member %s cannot join as %s", m.ID, m.State)
	}

	// A live member already holds its slot, so only a new one needs room.
	if !selfLive && live >= requiredZones {
		return fmt.Errorf("partition holds %d live member(s) for %d required zone(s)", live, requiredZones)
	}
	return nil
}

// errMemberZone reports a live member being written with a zone it does not hold.
func errMemberZone(instanceID, live, want string) error {
	return fmt.Errorf("member %s is live in zone %s, not %s", instanceID, live, want)
}

// refreshMember writes the live member's address and state into the partition it
// already holds.
func (d *PartitionRingDesc) refreshMember(partitionID string, m PartitionMember, requiredZones int, now time.Time) error {
	p := d.Partitions[partitionID]
	inst := p.Instances[m.ID]

	if inst.Zone != m.Zone {
		return fmt.Errorf("partition %s does not take member %s: %w", partitionID, m.ID, errMemberZone(m.ID, inst.Zone, m.Zone))
	}
	if memberIsUnchanged(p, m) {
		d.reconcilePartition(partitionID, p, requiredZones, now)
		return nil
	}

	d.putMember(partitionID, p, m, requiredZones, now)
	return nil
}

// memberIsUnchanged reports whether the partition already holds the member live
// and exactly as given. Rewriting it would advance the timestamp a merge
// resolves member conflicts on for a write that says nothing new.
func memberIsUnchanged(p PartitionDesc, m PartitionMember) bool {
	inst, ok := p.Instances[m.ID]
	return ok && inst.State != LEFT && inst.Addr == m.Addr && inst.Zone == m.Zone && inst.State == m.State
}

// reconcilePartition brings the partition's own state back in line with its
// members, writing none of them.
func (d *PartitionRingDesc) reconcilePartition(partitionID string, p PartitionDesc, requiredZones int, now time.Time) {
	setPartitionState(&p, partitionTargetState(p, requiredZones), now)
	d.Partitions[partitionID] = p
}

// putMember writes the member into the partition and reconciles the partition
// state. The caller has already checked the partition takes it.
func (d *PartitionRingDesc) putMember(partitionID string, p PartitionDesc, m PartitionMember, requiredZones int, now time.Time) {
	if p.Instances == nil {
		p.Instances = map[string]InstanceDesc{}
	}

	timestamp := now.Unix()
	registered := now.Unix()
	if previous, ok := p.Instances[m.ID]; ok {
		// Strictly past any tombstone, or the merge keeps the instance LEFT.
		timestamp = nextPartitionTimestamp(previous.Timestamp, now)

		// Only a first join, or a rejoin after LEFT, starts the clock. A stored
		// zero is absent, not the epoch, which proto3 cannot tell apart.
		if previous.State != LEFT && previous.RegisteredTimestamp > 0 {
			registered = previous.RegisteredTimestamp
		}
	}

	p.Instances[m.ID] = InstanceDesc{
		Addr:                m.Addr,
		Zone:                m.Zone,
		State:               m.State,
		Timestamp:           timestamp,
		RegisteredTimestamp: registered,
	}

	d.reconcilePartition(partitionID, p, requiredZones, now)
}

// member returns the partition and one of its instances.
func (d *PartitionRingDesc) member(partitionID, instanceID string) (PartitionDesc, InstanceDesc, error) {
	p, ok := d.Partitions[partitionID]
	if !ok {
		return PartitionDesc{}, InstanceDesc{}, fmt.Errorf("%w: %s", ErrPartitionNotFound, partitionID)
	}

	inst, ok := p.Instances[instanceID]
	if !ok {
		return PartitionDesc{}, InstanceDesc{}, fmt.Errorf("%w: %s in partition %s", ErrPartitionMemberNotFound, instanceID, partitionID)
	}
	return p, inst, nil
}

// partitionIndexes returns the indexes of every partition whose ID is in
// canonical form, ascending, along with the IDs that are not.
func (d *PartitionRingDesc) partitionIndexes() ([]int, []string) {
	indexes := make([]int, 0, len(d.Partitions))
	var unplaceable []string

	for id := range d.Partitions {
		index, err := ParsePartitionID(id)
		if err != nil {
			unplaceable = append(unplaceable, id)
			continue
		}
		indexes = append(indexes, index)
	}

	slices.Sort(indexes)
	return indexes, unplaceable
}

// lowestFreePartitionIndex returns the lowest index that is absent from the ring
// or holds a DELETED partition. Indexes are kept dense because the token scheme
// only spreads evenly when every lower index exists.
func lowestFreePartitionIndex(partitions map[string]PartitionDesc, sortedIndexes []int) int {
	next := 0
	for _, index := range sortedIndexes {
		if index > next {
			break
		}
		if partitions[FormatPartitionID(index)].State == PARTITION_DELETED {
			return index
		}
		next = index + 1
	}
	return next
}

// partitionTargetState returns the state the partition belongs in. DELETED is
// terminal; READONLY holds for exactly as long as one live member is READONLY;
// ACTIVE needs an ACTIVE member in every required zone to enter, and those zones
// covered in any state to stay, so a rolling restart does not move the writes.
func partitionTargetState(p PartitionDesc, requiredZones int) PartitionState {
	if p.State == PARTITION_DELETED {
		return p.State
	}
	if partitionHasReadOnlyMember(p) {
		return PARTITION_READONLY
	}

	zones := partitionActiveZones(p)
	if p.State == PARTITION_ACTIVE {
		zones = partitionLiveZones(p)
	}
	if zones >= requiredZones {
		return PARTITION_ACTIVE
	}
	return PARTITION_NON_READY
}

// setPartitionState applies the state, advancing the partition timestamp only on
// a state change, because a merge breaks partition ties on that timestamp. The
// rest of the partition's own metadata changes only along with the state.
func setPartitionState(p *PartitionDesc, state PartitionState, now time.Time) {
	if p.State == state {
		return
	}
	p.State = state
	p.StateTimestamp = nextPartitionTimestamp(p.StateTimestamp, now)
}

// nextPartitionTimestamp returns a timestamp strictly later than the one given.
func nextPartitionTimestamp(previous int64, now time.Time) int64 {
	return max(now.Unix(), previous+1)
}

// leftInstance returns inst as a tombstone, with its tokens dropped and its
// timestamp strictly advanced past the live entry it replaces.
func leftInstance(inst InstanceDesc, now time.Time) InstanceDesc {
	inst.State = LEFT
	inst.Tokens = nil
	inst.Timestamp = nextPartitionTimestamp(inst.Timestamp, now)
	return inst
}

// partitionZones counts the distinct zones of the members the predicate accepts.
// Counting zones stops two replicas sharing a zone making a partition look ready.
func partitionZones(p PartitionDesc, accept func(InstanceState) bool) int {
	zones := make(map[string]struct{}, len(p.Instances))
	for _, inst := range p.Instances {
		if accept(inst.State) {
			zones[inst.Zone] = struct{}{}
		}
	}
	return len(zones)
}

// partitionLiveZones counts the zones holding a member that is not a tombstone.
func partitionLiveZones(p PartitionDesc) int {
	return partitionZones(p, func(s InstanceState) bool { return s != LEFT })
}

// partitionActiveZones counts the zones holding a member that is itself ACTIVE,
// which is the only state a write counts.
func partitionActiveZones(p PartitionDesc) int {
	return partitionZones(p, func(s InstanceState) bool { return s == ACTIVE })
}

// partitionLiveMembers counts the partition's members, ignoring tombstones.
func partitionLiveMembers(p PartitionDesc) int {
	live := 0
	for _, inst := range p.Instances {
		if inst.State != LEFT {
			live++
		}
	}
	return live
}

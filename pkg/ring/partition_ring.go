package ring

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	shardUtil "github.com/cortexproject/cortex/pkg/ring/shard"
	"github.com/cortexproject/cortex/pkg/util/services"
)

// ErrNoActivePartitions is returned by Get for a write when no partition
// clockwise from the key is ACTIVE, so the write has nowhere to land.
var ErrNoActivePartitions = errors.New("no ACTIVE partition in the partition ring")

// memberEntry is an instance together with its ID and the ID of the partition it
// was taken from, so members can be sorted and de-duplicated by those IDs.
type memberEntry struct {
	instance    InstanceDesc
	instanceID  string
	partitionID string
}

// partition is the derived, read-only view of a single partition held by the
// ring between KV updates. A value is never mutated in place, so a subring can
// share its parent's.
type partition struct {
	state PartitionState

	// stateTimestamp is the unix second at which the partition entered state.
	stateTimestamp int64

	// tokens are the partition's own tokens, sorted.
	tokens []uint32

	// members are the partition's instances sorted by (zone, instance ID).
	members []memberEntry
}

// partitionSubringCacheKey identifies a cached shuffle-shard subring.
type partitionSubringCacheKey struct {
	identifier     string
	shardSize      int
	lookbackPeriod time.Duration
}

// cachedPartitionSubring is a cached shuffle-shard subring and its expiry.
type cachedPartitionSubring struct {
	ring *PartitionRing

	// shuffleShardExpiry is when the subring's membership would next change
	// because a partition leaves the lookback window. Zero means no expiry.
	shuffleShardExpiry time.Time
}

// PartitionRing is a read-only client of the partition ring. It watches the
// partition ring KV key and answers routing queries. It never writes to the KV
// store.
type PartitionRing struct {
	services.Service

	key      string
	cfg      Config
	KVClient kv.Client
	strategy ReplicationStrategy

	mtx sync.RWMutex

	// tokens is the sorted, de-duplicated list of all tokens across the
	// non-DELETED partitions.
	tokens []uint32

	// partitionByToken maps a token to the ID of the partition that owns it.
	partitionByToken map[uint32]string

	// partitions holds the derived view of every non-DELETED partition, keyed by
	// partition ID.
	partitions map[string]partition

	// instancesByID is the instance-level view: one entry per instance ID across
	// all non-DELETED partitions.
	instancesByID map[string]InstanceDesc

	// partitionIDByInstance holds, for every instance in instancesByID, the ID of
	// the partition its entry was taken from.
	partitionIDByInstance map[string]string

	// instanceIDByAddr maps an instance address to its ID.
	instanceIDByAddr map[string]string

	// zones is the sorted list of zones that have at least one instance.
	zones []string

	// generation counts the KV updates that changed something a shuffle-shard
	// selection reads. A cached subring computed from an older generation is stale.
	generation uint64

	// updates counts every KV update, so a cached subring can tell whether its
	// members may have changed since it last took them from this ring.
	updates uint64

	// refreshedAt is the parent's updates count when a subring last took its
	// members from it. Unused on a ring that isn't a subring.
	refreshedAt atomic.Uint64

	// shuffledSubringCache holds the shuffle-sharded subrings per key. Nil on a
	// subring, which caches nothing.
	shuffledSubringCache map[partitionSubringCacheKey]*cachedPartitionSubring

	// metrics are the ring's reported gauges. Nil on a subring, which reports none.
	metrics *partitionRingMetrics

	logger log.Logger
}

// PartitionRing can stand in for the instance ring wherever a ReadRing is taken.
var _ ReadRing = (*PartitionRing)(nil)

// partitionRingKVConfig returns cfg with the DynamoDB item expiry turned off, so
// a DELETED partition and a LEFT member, never rewritten, stay as the ring's
// record of a retirement. cfg is passed by value, so the caller's is left alone.
func partitionRingKVConfig(cfg kv.Config) kv.Config {
	cfg.DynamoDB.TTL = 0
	return cfg
}

// NewPartitionRing creates a new PartitionRing. Being a service, it needs to be
// started to do anything.
func NewPartitionRing(cfg Config, name, key string, logger log.Logger, reg prometheus.Registerer) (*PartitionRing, error) {
	codec := GetPartitionRingCodec()
	// Suffix the client name with "-partition-ring" so a process running both the
	// instance ring and the partition ring registers two distinct KV clients.
	store, err := kv.NewClient(
		partitionRingKVConfig(cfg.KVStore),
		codec,
		kv.RegistererWithKVName(reg, name+"-partition-ring"),
		logger,
	)
	if err != nil {
		return nil, err
	}

	return NewPartitionRingWithStoreClientAndStrategy(cfg, name, key, store, NewDefaultReplicationStrategy(), reg, logger)
}

func NewPartitionRingWithStoreClientAndStrategy(cfg Config, name, key string, store kv.Client, strategy ReplicationStrategy, reg prometheus.Registerer, logger log.Logger) (*PartitionRing, error) {
	if cfg.ReplicationFactor <= 0 {
		return nil, fmt.Errorf("ReplicationFactor must be greater than zero: %d", cfg.ReplicationFactor)
	}

	r := &PartitionRing{
		key:                   key,
		cfg:                   cfg,
		KVClient:              store,
		strategy:              strategy,
		partitionByToken:      map[uint32]string{},
		partitions:            map[string]partition{},
		instancesByID:         map[string]InstanceDesc{},
		partitionIDByInstance: map[string]string{},
		instanceIDByAddr:      map[string]string{},

		shuffledSubringCache: map[partitionSubringCacheKey]*cachedPartitionSubring{},

		metrics: newPartitionRingMetrics(name, reg),

		logger: logger,
	}

	r.Service = services.NewBasicService(r.starting, r.loop, nil).WithName(fmt.Sprintf("%s partition ring client", name))
	return r, nil
}

func (r *PartitionRing) starting(ctx context.Context) error {
	// Get the initial ring state so that, as soon as the service is running, the
	// in-memory ring is already populated and there's no race between the service
	// running and the first WatchKey() callback.
	value, err := r.KVClient.Get(ctx, r.key)
	if err != nil {
		return errors.Wrap(err, "unable to initialise partition ring state")
	}
	if value != nil {
		r.updateRingState(value.(*PartitionRingDesc))
	} else {
		level.Info(r.logger).Log("msg", "partition ring doesn't exist in KV store yet")

		// Report zeros, so an alert on an empty ring has series to evaluate.
		r.mtx.Lock()
		r.updateRingMetrics(NewPartitionRingDesc())
		r.mtx.Unlock()
	}
	return nil
}

func (r *PartitionRing) loop(ctx context.Context) error {
	r.KVClient.WatchKey(ctx, r.key, func(value any) bool {
		if value == nil {
			level.Info(r.logger).Log("msg", "partition ring doesn't exist in KV store yet")
			return true
		}

		r.updateRingState(value.(*PartitionRingDesc))
		return true
	})
	return nil
}

// derivePartition builds the read-only view of a single partition.
func derivePartition(id string, p PartitionDesc, excludedZones []string) partition {
	// Copied so the view never aliases the desc, and sorted so the same tokens
	// always compare equal.
	tokens := slices.Clone(p.Tokens)
	slices.Sort(tokens)

	members := make([]memberEntry, 0, len(p.Instances))
	for instanceID, instance := range p.Instances {
		// A LEFT instance is a gossip tombstone, and either it or an excluded-zone
		// instance would count as unhealthy in a fan-out read and fail its zone.
		if instance.State == LEFT {
			continue
		}
		if len(excludedZones) > 0 && slices.Contains(excludedZones, instance.Zone) {
			continue
		}

		members = append(members, memberEntry{instance: instance, instanceID: instanceID, partitionID: id})
	}

	// Sort by (zone, instance ID) so Get returns a stable order for the same ring.
	slices.SortFunc(members, func(a, b memberEntry) int {
		if a.instance.Zone != b.instance.Zone {
			return strings.Compare(a.instance.Zone, b.instance.Zone)
		}
		return strings.Compare(a.instanceID, b.instanceID)
	})

	return partition{
		state:          p.State,
		stateTimestamp: p.StateTimestamp,
		tokens:         tokens,
		members:        members,
	}
}

// derivePartitionTokenViews returns the sorted, de-duplicated tokens of the given
// partitions, whatever their state, and the ID of the partition owning each
// token. A duplicate token goes to the smaller partition ID in every process.
func derivePartitionTokenViews(partitions map[string]partition) ([]uint32, map[uint32]string) {
	partitionByToken := map[uint32]string{}
	tokenSet := map[uint32]struct{}{}

	for id, p := range partitions {
		for _, token := range p.tokens {
			tokenSet[token] = struct{}{}
			if owner, ok := partitionByToken[token]; !ok || id < owner {
				partitionByToken[token] = id
			}
		}
	}

	tokens := make([]uint32, 0, len(tokenSet))
	for token := range tokenSet {
		tokens = append(tokens, token)
	}
	slices.Sort(tokens)

	return tokens, partitionByToken
}

// derivePartitionInstanceViews returns the instance-level views of the given
// partitions: one instance per ID, the partition each entry came from, the ID
// holding each address, and the sorted zones. An ID in two partitions resolves
// on the greater Timestamp, then the smaller partition ID, and only the winner
// contributes a zone, a partition and an address.
func derivePartitionInstanceViews(partitions map[string]partition) (map[string]InstanceDesc, map[string]string, map[string]string, []string) {
	instanceByID := map[string]memberEntry{}
	for _, p := range partitions {
		for _, m := range p.members {
			if existing, ok := instanceByID[m.instanceID]; ok {
				if m.instance.Timestamp < existing.instance.Timestamp {
					continue
				}
				if m.instance.Timestamp == existing.instance.Timestamp && m.partitionID >= existing.partitionID {
					continue
				}
			}
			instanceByID[m.instanceID] = m
		}
	}

	instancesByID := make(map[string]InstanceDesc, len(instanceByID))
	partitionIDByInstance := make(map[string]string, len(instanceByID))
	instanceIDByAddr := make(map[string]string, len(instanceByID))
	zoneSet := map[string]struct{}{}
	for instanceID, entry := range instanceByID {
		instancesByID[instanceID] = entry.instance
		partitionIDByInstance[instanceID] = entry.partitionID
		zoneSet[entry.instance.Zone] = struct{}{}
		instanceIDByAddr[entry.instance.Addr] = instanceID
	}

	zones := make([]string, 0, len(zoneSet))
	for zone := range zoneSet {
		zones = append(zones, zone)
	}
	sort.Strings(zones)

	return instancesByID, partitionIDByInstance, instanceIDByAddr, zones
}

// partitionSelectionChanged reports whether anything a shuffle-shard selection
// reads differs between two derived partition sets: which partitions there are,
// and each one's state, state timestamp and tokens.
func partitionSelectionChanged(before, after map[string]partition) bool {
	if len(before) != len(after) {
		return true
	}
	for id, b := range before {
		a, ok := after[id]
		if !ok || a.state != b.state || a.stateTimestamp != b.stateTimestamp || !slices.Equal(a.tokens, b.tokens) {
			return true
		}
	}
	return false
}

// updateRingState rebuilds all derived state from desc outside the lock and
// swaps it in under the write lock. desc is never mutated: the KV client may
// share it, and no slice or map that aliases it is retained.
func (r *PartitionRing) updateRingState(desc *PartitionRingDesc) {
	partitions := make(map[string]partition, len(desc.Partitions))
	for id, p := range desc.Partitions {
		// A DELETED partition owns no tokens, has no instances and is counted
		// nowhere.
		if p.State == PARTITION_DELETED {
			continue
		}

		partitions[id] = derivePartition(id, p, r.cfg.ExcludedZones)
	}

	tokens, partitionByToken := derivePartitionTokenViews(partitions)
	instancesByID, partitionIDByInstance, instanceIDByAddr, zones := derivePartitionInstanceViews(partitions)

	r.mtx.Lock()
	defer r.mtx.Unlock()

	r.updates++

	// Drop the cached subrings only when the selection could change. Dropping them
	// on every heartbeat would mean the cache never hits.
	if partitionSelectionChanged(r.partitions, partitions) {
		r.generation++
		if r.shuffledSubringCache != nil {
			r.shuffledSubringCache = map[partitionSubringCacheKey]*cachedPartitionSubring{}
		}
	}

	r.tokens = tokens
	r.partitionByToken = partitionByToken
	r.partitions = partitions
	r.instancesByID = instancesByID
	r.partitionIDByInstance = partitionIDByInstance
	r.instanceIDByAddr = instanceIDByAddr
	r.zones = zones

	r.updateRingMetrics(desc)
}

// isWrite reports whether op is a write operation. Writes are exactly Write and
// WriteNoExtend; every other operation routes as a read.
func isWrite(op Operation) bool {
	return op == Write || op == WriteNoExtend
}

// Get returns the replicas for the given key. For a write the key routes to the
// first ACTIVE partition clockwise from the key's token; for a read it routes to
// the partition owning the key's token directly, whatever that partition's
// state.
func (r *PartitionRing) Get(key uint32, op Operation, bufDescs []InstanceDesc, _ []string, _ map[string]int) (ReplicationSet, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	if len(r.tokens) == 0 {
		return ReplicationSet{}, ErrEmptyRing
	}

	i := searchToken(r.tokens, key)

	var part partition
	if isWrite(op) {
		// Walk clockwise from i and take the first ACTIVE partition. We never walk
		// past one that fails quorum: that would scatter a series across partitions.
		found := false
		for n := 0; n < len(r.tokens); n++ {
			idx := (i + n) % len(r.tokens)
			candidate := r.partitions[r.partitionByToken[r.tokens[idx]]]
			if candidate.state == PARTITION_ACTIVE {
				part = candidate
				found = true
				break
			}
		}
		if !found {
			// A partition needs a member in every zone before it takes writes, so
			// with too few zones none ever will.
			if len(r.zones) < r.cfg.ReplicationFactor {
				return ReplicationSet{}, fmt.Errorf("%w: ingesters are registered in %d of the %d zones a partition needs", ErrNoActivePartitions, len(r.zones), r.cfg.ReplicationFactor)
			}
			return ReplicationSet{}, ErrNoActivePartitions
		}
	} else {
		part = r.partitions[r.partitionByToken[r.tokens[i]]]
	}

	// Copy the partition's members into bufDescs: Filter mutates its input, so we
	// never hand out internal storage. A partition's members are fixed, so there
	// is no replica-set extension.
	instances := bufDescs[:0]
	for _, m := range part.members {
		instances = append(instances, m.instance)
	}

	healthy, maxFailure, err := r.strategy.Filter(instances, op, r.cfg.ReplicationFactor, r.cfg.HeartbeatTimeout, r.cfg.ZoneAwarenessEnabled, r.KVClient.LastUpdateTime(r.key))
	if err != nil {
		return ReplicationSet{}, err
	}

	return ReplicationSet{
		Instances: healthy,
		MaxErrors: maxFailure,
	}, nil
}

// GetReplicationSetForOperation returns all instances where the input operation
// should be executed over the instance-level view.
func (r *PartitionRing) GetReplicationSetForOperation(op Operation) (ReplicationSet, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	if len(r.instancesByID) == 0 {
		return ReplicationSet{}, ErrEmptyRing
	}

	healthyInstances := make([]InstanceDesc, 0, len(r.instancesByID))
	zoneFailures := make(map[string]struct{})
	storageLastUpdate := r.KVClient.LastUpdateTime(r.key)

	for _, instance := range r.instancesByID {
		if instance.IsHealthy(op, r.cfg.HeartbeatTimeout, storageLastUpdate) {
			healthyInstances = append(healthyInstances, instance)
		} else {
			zoneFailures[instance.Zone] = struct{}{}
		}
	}

	// Max errors and max unavailable zones are mutually exclusive. We initialise
	// both to 0 and then update them whether zone-awareness is enabled or not.
	maxErrors := 0
	maxUnavailableZones := 0

	if r.cfg.ZoneAwarenessEnabled {
		// Given data is replicated to RF different zones we can tolerate RF/2
		// failing zones, protecting from the case the ring contains instances in a
		// number of zones < RF.
		numReplicatedZones := min(len(r.zones), r.cfg.ReplicationFactor)
		minSuccessZones := (numReplicatedZones / 2) + 1
		maxUnavailableZones = minSuccessZones - 1

		if len(zoneFailures) > maxUnavailableZones {
			return ReplicationSet{}, ErrTooManyUnhealthyInstances
		}

		if len(zoneFailures) > 0 {
			// Remove every instance, even healthy ones, from zones with at least one
			// failing instance. A zone is considered failed on a single error.
			filteredInstances := make([]InstanceDesc, 0, len(r.instancesByID))
			for _, instance := range healthyInstances {
				if _, ok := zoneFailures[instance.Zone]; !ok {
					filteredInstances = append(filteredInstances, instance)
				}
			}
			healthyInstances = filteredInstances
		}

		maxUnavailableZones -= len(zoneFailures)
	} else {
		numRequired := max(len(r.instancesByID), r.cfg.ReplicationFactor)
		numRequired -= r.cfg.ReplicationFactor / 2

		if len(healthyInstances) < numRequired {
			return ReplicationSet{}, ErrTooManyUnhealthyInstances
		}

		maxErrors = len(healthyInstances) - numRequired
	}

	return ReplicationSet{
		Instances:           healthyInstances,
		MaxErrors:           maxErrors,
		MaxUnavailableZones: maxUnavailableZones,
	}, nil
}

// GetAllHealthy returns all healthy instances in the ring for the given
// operation, without checking quorum.
func (r *PartitionRing) GetAllHealthy(op Operation) (ReplicationSet, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	if len(r.instancesByID) == 0 {
		return ReplicationSet{}, ErrEmptyRing
	}

	storageLastUpdate := r.KVClient.LastUpdateTime(r.key)
	instances := make([]InstanceDesc, 0, len(r.instancesByID))
	for _, instance := range r.instancesByID {
		if instance.IsHealthy(op, r.cfg.HeartbeatTimeout, storageLastUpdate) {
			instances = append(instances, instance)
		}
	}

	return ReplicationSet{
		Instances: instances,
		MaxErrors: 0,
	}, nil
}

// GetAllInstanceDescs returns the healthy and unhealthy instances in the ring.
func (r *PartitionRing) GetAllInstanceDescs(op Operation) ([]InstanceDesc, []InstanceDesc, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	if len(r.instancesByID) == 0 {
		return nil, nil, ErrEmptyRing
	}

	storageLastUpdate := r.KVClient.LastUpdateTime(r.key)
	healthyInstances := make([]InstanceDesc, 0, len(r.instancesByID))
	unhealthyInstances := make([]InstanceDesc, 0, len(r.instancesByID))
	for _, instance := range r.instancesByID {
		if instance.IsHealthy(op, r.cfg.HeartbeatTimeout, storageLastUpdate) {
			healthyInstances = append(healthyInstances, instance)
		} else {
			unhealthyInstances = append(unhealthyInstances, instance)
		}
	}

	return healthyInstances, unhealthyInstances, nil
}

// GetInstanceDescsForOperation returns a map of healthy InstanceDesc keyed by
// instance ID.
func (r *PartitionRing) GetInstanceDescsForOperation(op Operation) (map[string]InstanceDesc, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	if len(r.instancesByID) == 0 {
		return map[string]InstanceDesc{}, ErrEmptyRing
	}

	storageLastUpdate := r.KVClient.LastUpdateTime(r.key)
	instanceDescs := make(map[string]InstanceDesc, len(r.instancesByID))
	for id, instance := range r.instancesByID {
		if instance.IsHealthy(op, r.cfg.HeartbeatTimeout, storageLastUpdate) {
			instanceDescs[id] = instance
		}
	}

	return instanceDescs, nil
}

// GetInstanceState returns the current state of an instance or an error if the
// instance does not exist in the ring.
func (r *PartitionRing) GetInstanceState(instanceID string) (InstanceState, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	instance, ok := r.instancesByID[instanceID]
	if !ok {
		return PENDING, ErrInstanceNotFound
	}

	return instance.GetState(), nil
}

// GetInstanceIdByAddr returns the instance ID from its address or an error if
// the instance does not exist in the ring.
func (r *PartitionRing) GetInstanceIdByAddr(addr string) (string, error) {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	if id, ok := r.instanceIDByAddr[addr]; ok {
		return id, nil
	}

	return "notFound", ErrInstanceNotFound
}

// ReplicationFactor of the ring.
func (r *PartitionRing) ReplicationFactor() int {
	return r.cfg.ReplicationFactor
}

// InstancesCount returns the number of instances in the ring.
func (r *PartitionRing) InstancesCount() int {
	r.mtx.RLock()
	c := len(r.instancesByID)
	r.mtx.RUnlock()
	return c
}

// HasInstance returns whether the ring contains an instance matching the
// provided instanceID.
func (r *PartitionRing) HasInstance(instanceID string) bool {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	_, ok := r.instancesByID[instanceID]
	return ok
}

// ShuffleShard returns a subring for the given identifier (eg. a tenant ID) and
// size (number of instances). The subring holds whole partitions, so it holds
// the same number of instances in every zone the ring does.
//
// The algorithm is a shuffle sharder based on probabilistic hashing: it walks the
// ring from random but predictable tokens, with a random generator seeded from
// the identifier. A partition spans every zone, so there is one walk over the
// whole ring rather than one per zone.
//
// This implementation guarantees:
//
// - Stability: given the same ring, two invocations return the same result.
//
// - Consistency: adding or removing one partition changes no more than one of the
// partitions that count towards the shard size.
//
// - Shuffling: probabilistically, for a large enough ring each identifier gets a
// different set of partitions.
func (r *PartitionRing) ShuffleShard(identifier string, size int) ReadRing {
	return r.shuffleShardWithCache(identifier, size, 0, time.Now())
}

// ShuffleShardWithZoneStability returns ShuffleShard's subring, which already
// holds the same number of instances in every zone.
func (r *PartitionRing) ShuffleShardWithZoneStability(identifier string, size int) ReadRing {
	return r.ShuffleShard(identifier, size)
}

// ShuffleShardWithLookback is like ShuffleShard but the returned subring also
// holds every partition that has been part of the identifier's shard since
// "now - lookbackPeriod". It may hold more partitions than ShuffleShard and
// should only be used for reads.
func (r *PartitionRing) ShuffleShardWithLookback(identifier string, size int, lookbackPeriod time.Duration, now time.Time) ReadRing {
	return r.shuffleShardWithCache(identifier, size, lookbackPeriod, now)
}

func (r *PartitionRing) shuffleShardWithCache(identifier string, size int, lookbackPeriod time.Duration, now time.Time) ReadRing {
	if size <= 0 {
		return r
	}

	// A partition holds one instance per zone, so the shard is size / RF
	// partitions, rounded up the way the instance ring rounds per zone.
	numPartitions := shardUtil.ShuffleShardExpectedInstancesPerZone(size, r.cfg.ReplicationFactor)

	r.mtx.RLock()
	ringPartitions := len(r.partitions)
	r.mtx.RUnlock()

	// Nothing to do if the shard isn't smaller than the ring.
	if numPartitions >= ringPartitions {
		return r
	}

	if cached := r.getCachedShuffledSubring(identifier, size, lookbackPeriod, now); cached != nil {
		return cached
	}

	subring, expiry := r.shuffleShard(identifier, numPartitions, lookbackPeriod, now)
	r.setCachedShuffledSubring(identifier, size, lookbackPeriod, subring, expiry)
	return subring
}

// shuffleShard selects numPartitions partitions that count for the identifier and
// returns them as a subring, together with the time at which the subring's
// membership would change because a partition leaves the lookback window.
func (r *PartitionRing) shuffleShard(identifier string, numPartitions int, lookbackPeriod time.Duration, now time.Time) (*PartitionRing, time.Time) {
	lookbackUntil := now.Add(-lookbackPeriod).Unix()
	lookbackInSeconds := int64(lookbackPeriod / time.Second)

	// Earliest time (unix seconds) at which a partition the lookback kept out of
	// the count leaves the window. Zero means no time-based expiry.
	var minLookbackExpiry int64

	r.mtx.RLock()
	defer r.mtx.RUnlock()

	// A partition covers every zone, so one walk with one generator, seeded from
	// the identifier alone.
	random := rand.New(rand.NewSource(shardUtil.ShuffleShardSeed(identifier, "")))

	shard := make(map[string]partition, numPartitions)

	// To select one more partition while keeping the consistency property, pick a
	// random value from the generator and resolve collisions, and partitions that
	// don't count, by continuing to walk the ring.
	for counted := 0; counted < numPartitions; {
		start := searchToken(r.tokens, random.Uint32())
		found := false

		for p, iterations := start, 0; iterations < len(r.tokens); p++ {
			iterations++

			// Wrap p around in the ring.
			p %= len(r.tokens)

			id := r.partitionByToken[r.tokens[p]]
			if _, ok := shard[id]; ok {
				continue
			}

			part := r.partitions[id]
			shard[id] = part

			withinLookback := lookbackPeriod > 0 && part.stateTimestamp >= lookbackUntil
			if withinLookback {
				// Track when this partition leaves the lookback window.
				if expiry := part.stateTimestamp + lookbackInSeconds; minLookbackExpiry == 0 || expiry < minLookbackExpiry {
					minLookbackExpiry = expiry
				}
			}

			// A partition that isn't taking the shard's writes stays in the shard but
			// doesn't count towards its size: counting it could leave the shard with
			// nowhere to write, and keeping it lets reads reach the data already on it.
			if part.state != PARTITION_ACTIVE || withinLookback {
				continue
			}

			counted++
			found = true
			break
		}

		// No partition left that counts.
		if !found {
			break
		}
	}

	tokens, partitionByToken := derivePartitionTokenViews(shard)
	instancesByID, partitionIDByInstance, instanceIDByAddr, zones := derivePartitionInstanceViews(shard)

	var shuffleShardExpiry time.Time
	if minLookbackExpiry > 0 {
		shuffleShardExpiry = time.Unix(minLookbackExpiry, 0)
	}

	// The subring isn't a running service and has no cache. It shares KVClient and
	// key because Get reads their last update time.
	subring := &PartitionRing{
		key:      r.key,
		cfg:      r.cfg,
		KVClient: r.KVClient,
		strategy: r.strategy,

		tokens:                tokens,
		partitionByToken:      partitionByToken,
		partitions:            shard,
		instancesByID:         instancesByID,
		partitionIDByInstance: partitionIDByInstance,
		instanceIDByAddr:      instanceIDByAddr,
		zones:                 zones,

		// For caching to work, remember the generation this was computed from.
		generation: r.generation,

		logger: r.logger,
	}
	subring.refreshedAt.Store(r.updates)
	return subring, shuffleShardExpiry
}

func (r *PartitionRing) getCachedShuffledSubring(identifier string, size int, lookbackPeriod time.Duration, now time.Time) *PartitionRing {
	if r.cfg.SubringCacheDisabled {
		return nil
	}

	r.mtx.RLock()
	defer r.mtx.RUnlock()

	// If shuffledSubringCache is nil, reading it returns the zero value, which is
	// how a subring, holding no cache, always misses.
	cached := r.shuffledSubringCache[partitionSubringCacheKey{identifier: identifier, shardSize: size, lookbackPeriod: lookbackPeriod}]
	if cached == nil {
		return nil
	}

	// Past the expiry the membership no longer holds, so treat it as a miss and
	// let the caller recompute.
	if !cached.shuffleShardExpiry.IsZero() && !now.Before(cached.shuffleShardExpiry) {
		return nil
	}

	// Members only change with a KV update, so skip the rebuild if none has
	// arrived since the last refresh.
	subring := cached.ring
	if subring.refreshedAt.Load() == r.updates {
		return subring
	}

	subring.mtx.Lock()
	defer subring.mtx.Unlock()

	// Another caller may have refreshed it while this one waited for the lock.
	if subring.refreshedAt.Load() == r.updates {
		return subring
	}

	// The tokens still hold, since any partition change drops the cache. Members are
	// taken again, or a stale heartbeat would fail a healthy member.
	selected := make(map[string]partition, len(subring.partitions))
	for id := range subring.partitions {
		selected[id] = r.partitions[id]
	}
	subring.partitions = selected
	subring.instancesByID, subring.partitionIDByInstance, subring.instanceIDByAddr, subring.zones = derivePartitionInstanceViews(selected)
	subring.refreshedAt.Store(r.updates)

	return subring
}

func (r *PartitionRing) setCachedShuffledSubring(identifier string, size int, lookbackPeriod time.Duration, subring *PartitionRing, shuffleShardExpiry time.Time) {
	if subring == nil || r.cfg.SubringCacheDisabled {
		return
	}

	r.mtx.Lock()
	defer r.mtx.Unlock()

	// Only cache if this ring hasn't changed since computing the subring, which can
	// happen between releasing the read lock and taking the write lock.
	if r.shuffledSubringCache != nil && r.generation == subring.generation {
		r.shuffledSubringCache[partitionSubringCacheKey{identifier: identifier, shardSize: size, lookbackPeriod: lookbackPeriod}] = &cachedPartitionSubring{ring: subring, shuffleShardExpiry: shuffleShardExpiry}
	}
}

// CleanupShuffleShardCache deletes the cached shuffle-shard subrings of the given
// identifier.
func (r *PartitionRing) CleanupShuffleShardCache(identifier string) {
	if r.cfg.SubringCacheDisabled {
		return
	}

	r.mtx.Lock()
	defer r.mtx.Unlock()

	for k := range r.shuffledSubringCache {
		if k.identifier == identifier {
			delete(r.shuffledSubringCache, k)
		}
	}
}

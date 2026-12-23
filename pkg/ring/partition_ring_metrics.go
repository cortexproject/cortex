package ring

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// partitionRingMemberStates are the member states the metrics always report, so
// a state that empties reads 0. Same set as the instance ring's metrics.
var partitionRingMemberStates = []string{unhealthy, ACTIVE.String(), LEAVING.String(), PENDING.String(), JOINING.String(), READONLY.String()}

// partitionRingPartitionStates are the partition states the metrics always
// report, DELETED included.
var partitionRingPartitionStates = []PartitionState{PARTITION_NON_READY, PARTITION_ACTIVE, PARTITION_READONLY, PARTITION_DELETED}

// partitionRingMetrics holds the gauges a partition ring reports. The label sets
// match the instance ring's equivalents.
type partitionRingMetrics struct {
	numPartitionsGaugeVec   *prometheus.GaugeVec
	numMembersGaugeVec      *prometheus.GaugeVec
	oldestTimestampGaugeVec *prometheus.GaugeVec
	totalTokensGauge        prometheus.Gauge
	duplicateTokensGauge    prometheus.Gauge
	healthyMembersGaugeVec  *prometheus.GaugeVec

	// reportedZones are all the zones reported since the process started. A zone
	// the ring no longer has is re-reported as 0 rather than going missing.
	reportedZones map[string]struct{}

	// reportedPartitions are the partitions that currently have a
	// healthyMembersGaugeVec series, so reportHealthyMembers can delete the rest.
	reportedPartitions map[string]struct{}
}

func newPartitionRingMetrics(name string, reg prometheus.Registerer) *partitionRingMetrics {
	constLabels := map[string]string{"name": name}

	return &partitionRingMetrics{
		numPartitionsGaugeVec: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name:        "partition_ring_partitions",
			Help:        "Number of partitions in the partition ring",
			ConstLabels: constLabels},
			[]string{"state"}),
		numMembersGaugeVec: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name:        "partition_ring_members",
			Help:        "Number of members in the partition ring",
			ConstLabels: constLabels},
			[]string{"state", "zone"}),
		oldestTimestampGaugeVec: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name:        "partition_ring_oldest_member_timestamp",
			Help:        "Timestamp of the oldest member in the partition ring.",
			ConstLabels: constLabels},
			[]string{"state"}),
		totalTokensGauge: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name:        "partition_ring_tokens_total",
			Help:        "Number of tokens in the partition ring",
			ConstLabels: constLabels}),
		duplicateTokensGauge: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name:        "partition_ring_duplicate_tokens",
			Help:        "Number of duplicate tokens in the partition ring (tokens owned by more than one partition).",
			ConstLabels: constLabels}),
		healthyMembersGaugeVec: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name:        "partition_ring_partition_healthy_members",
			Help:        "Number of members of a partition that can take a write: ACTIVE, and heartbeating within the timeout.",
			ConstLabels: constLabels},
			[]string{"partition"}),

		reportedZones:      map[string]struct{}{},
		reportedPartitions: map[string]struct{}{},
	}
}

// reportHealthyMembers sets each routed partition's healthy member count. A
// partition the ring no longer routes to has its series deleted rather than set
// to 0, unlike an emptied zone, because a scale-down deletes it on purpose.
func (m *partitionRingMetrics) reportHealthyMembers(healthyByPartition map[string]int) {
	for id := range m.reportedPartitions {
		if _, ok := healthyByPartition[id]; ok {
			continue
		}
		m.healthyMembersGaugeVec.DeleteLabelValues(id)
		delete(m.reportedPartitions, id)
	}

	for id, healthy := range healthyByPartition {
		m.healthyMembersGaugeVec.WithLabelValues(id).Set(float64(healthy))
		m.reportedPartitions[id] = struct{}{}
	}
}

// updateRingMetrics reports the ring's metrics: partitions from desc, so a DELETED
// partition is counted even though the ring routes nothing to it, members from
// the de-duplicated instance view, and healthy members per partition. Caller
// must be holding the write lock!
func (r *PartitionRing) updateRingMetrics(desc *PartitionRingDesc) {
	// A subring has no metrics: it views a tenant's shard, not the process's ring.
	if r.metrics == nil {
		return
	}

	numByPartitionState := map[string]int{}
	for _, state := range partitionRingPartitionStates {
		numByPartitionState[state.String()] = 0
	}
	for _, p := range desc.Partitions {
		numByPartitionState[p.State.String()]++
	}

	numByStateByZone := map[string]map[string]int{}
	oldestTimestampByState := map[string]int64{}
	for _, zone := range r.zones {
		r.metrics.reportedZones[zone] = struct{}{}
	}
	for _, state := range partitionRingMemberStates {
		numByStateByZone[state] = map[string]int{}
		for zone := range r.metrics.reportedZones {
			numByStateByZone[state][zone] = 0
		}
		oldestTimestampByState[state] = 0
	}

	storageLastUpdate := r.KVClient.LastUpdateTime(r.key)

	// Healthy is what the write path accepts: ACTIVE, heartbeat inside the timeout.
	// Counted over the partition's own members, because quorum is counted within it.
	healthyByPartition := make(map[string]int, len(r.partitions))
	for id, p := range r.partitions {
		healthy := 0
		for _, m := range p.members {
			if m.instance.IsHealthy(Write, r.cfg.HeartbeatTimeout, storageLastUpdate) {
				healthy++
			}
		}
		healthyByPartition[id] = healthy
	}

	for _, instance := range r.instancesByID {
		state := r.memberState(instance, storageLastUpdate)
		if _, ok := numByStateByZone[state]; !ok {
			numByStateByZone[state] = map[string]int{}
		}
		numByStateByZone[state][instance.Zone]++
		if oldestTimestampByState[state] == 0 || instance.Timestamp < oldestTimestampByState[state] {
			oldestTimestampByState[state] = instance.Timestamp
		}
	}

	for state, count := range numByPartitionState {
		r.metrics.numPartitionsGaugeVec.WithLabelValues(state).Set(float64(count))
	}
	for state, zones := range numByStateByZone {
		for zone, count := range zones {
			r.metrics.numMembersGaugeVec.WithLabelValues(state, zone).Set(float64(count))
		}
	}
	for state, timestamp := range oldestTimestampByState {
		r.metrics.oldestTimestampGaugeVec.WithLabelValues(state).Set(float64(timestamp))
	}
	r.metrics.reportHealthyMembers(healthyByPartition)
	r.metrics.totalTokensGauge.Set(float64(len(r.tokens)))

	// A token listed by more than one partition routes to the lexicographically
	// smallest partition ID, so this counts the extra partitions listing a token.
	listedTokens := 0
	for _, p := range r.partitions {
		for i, token := range p.tokens {
			if i == 0 || token != p.tokens[i-1] {
				listedTokens++
			}
		}
	}
	r.metrics.duplicateTokensGauge.Set(float64(listedTokens - len(r.tokens)))
}

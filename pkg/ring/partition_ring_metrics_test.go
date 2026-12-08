package ring

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/services"
)

// partitionRingHealthyMembersMetric is the per-partition gauge, named once
// because the tests below select on it.
const partitionRingHealthyMembersMetric = "partition_ring_partition_healthy_members"

// partitionRingMetricNames are the metrics the ring reports, gathered together so
// a metric that should have gone to zero can't instead go missing unnoticed.
var partitionRingMetricNames = []string{
	"partition_ring_duplicate_tokens",
	"partition_ring_members",
	"partition_ring_oldest_member_timestamp",
	partitionRingHealthyMembersMetric,
	"partition_ring_partitions",
	"partition_ring_tokens_total",
}

// partitionRingWithRegistry builds a ring reporting to reg, without starting the
// service. The caller drives it with updateRingState.
func partitionRingWithRegistry(t *testing.T, cfg Config, reg prometheus.Registerer) *PartitionRing {
	t.Helper()

	inmem, closer := consul.NewInMemoryClient(GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })

	r, err := NewPartitionRingWithStoreClientAndStrategy(cfg, partitionRingName, partitionRingKey, inmem, NewDefaultReplicationStrategy(), reg, log.NewNopLogger())
	require.NoError(t, err)
	return r
}

// A heartbeat timeout of zero disables the heartbeat check, so a fixed timestamp
// stays healthy and the oldest-member gauges are comparable.
func TestPartitionRingMetrics_TwoPartitionsThreeZones(t *testing.T) {
	oldest := time.Unix(1700000000, 0)

	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{
			id:     "p-0",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100, 200},
			members: []partitionRingMember{
				{id: "ing-0-a", zone: "zone-a", state: ACTIVE, heartbeat: oldest},
				{id: "ing-0-b", zone: "zone-b", state: ACTIVE, heartbeat: oldest.Add(time.Minute)},
				{id: "ing-0-c", zone: "zone-c", state: ACTIVE, heartbeat: oldest.Add(time.Minute)},
			},
		},
		partitionRingSpec{
			id:     "p-1",
			state:  PARTITION_READONLY,
			tokens: []uint32{300},
			members: []partitionRingMember{
				{id: "ing-1-a", zone: "zone-a", state: READONLY, heartbeat: oldest.Add(2 * time.Minute)},
				{id: "ing-1-b", zone: "zone-b", state: LEAVING, heartbeat: oldest.Add(3 * time.Minute)},
				{id: "ing-1-c", zone: "zone-c", state: JOINING, heartbeat: oldest.Add(4 * time.Minute)},
			},
		},
	))

	expected := `
		# HELP partition_ring_duplicate_tokens Number of duplicate tokens in the partition ring (tokens owned by more than one partition).
		# TYPE partition_ring_duplicate_tokens gauge
		partition_ring_duplicate_tokens{name="test"} 0
		# HELP partition_ring_members Number of members in the partition ring
		# TYPE partition_ring_members gauge
		partition_ring_members{name="test",state="ACTIVE",zone="zone-a"} 1
		partition_ring_members{name="test",state="ACTIVE",zone="zone-b"} 1
		partition_ring_members{name="test",state="ACTIVE",zone="zone-c"} 1
		partition_ring_members{name="test",state="JOINING",zone="zone-a"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-b"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-c"} 1
		partition_ring_members{name="test",state="LEAVING",zone="zone-a"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-b"} 1
		partition_ring_members{name="test",state="LEAVING",zone="zone-c"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-a"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-b"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-c"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-a"} 1
		partition_ring_members{name="test",state="READONLY",zone="zone-b"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-c"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-a"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-b"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-c"} 0
		# HELP partition_ring_oldest_member_timestamp Timestamp of the oldest member in the partition ring.
		# TYPE partition_ring_oldest_member_timestamp gauge
		partition_ring_oldest_member_timestamp{name="test",state="ACTIVE"} 1.7e+09
		partition_ring_oldest_member_timestamp{name="test",state="JOINING"} 1.70000024e+09
		partition_ring_oldest_member_timestamp{name="test",state="LEAVING"} 1.70000018e+09
		partition_ring_oldest_member_timestamp{name="test",state="PENDING"} 0
		partition_ring_oldest_member_timestamp{name="test",state="READONLY"} 1.70000012e+09
		partition_ring_oldest_member_timestamp{name="test",state="Unhealthy"} 0
		# HELP partition_ring_partition_healthy_members Number of members of a partition that can take a write: ACTIVE, and heartbeating within the timeout.
		# TYPE partition_ring_partition_healthy_members gauge
		partition_ring_partition_healthy_members{name="test",partition="p-0"} 3
		partition_ring_partition_healthy_members{name="test",partition="p-1"} 0
		# HELP partition_ring_partitions Number of partitions in the partition ring
		# TYPE partition_ring_partitions gauge
		partition_ring_partitions{name="test",state="PARTITION_ACTIVE"} 1
		partition_ring_partitions{name="test",state="PARTITION_DELETED"} 0
		partition_ring_partitions{name="test",state="PARTITION_NON_READY"} 0
		partition_ring_partitions{name="test",state="PARTITION_READONLY"} 1
		# HELP partition_ring_tokens_total Number of tokens in the partition ring
		# TYPE partition_ring_tokens_total gauge
		partition_ring_tokens_total{name="test"} 3
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), partitionRingMetricNames...))
}

// A member past the heartbeat timeout counts under Unhealthy, not under its own
// state, as it does on the page.
func TestPartitionRingMetrics_UnhealthyMember(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}, reg)

	r.updateRingState(partitionRingMakeDesc(partitionRingSpec{
		id:     "p-0",
		state:  PARTITION_ACTIVE,
		tokens: []uint32{100},
		members: []partitionRingMember{
			partitionRingActiveMember("ing-0-a", "zone-a"),
			{id: "ing-0-b", zone: "zone-a", state: ACTIVE, heartbeat: time.Now().Add(-time.Hour)},
		},
	}))

	expected := `
		# HELP partition_ring_members Number of members in the partition ring
		# TYPE partition_ring_members gauge
		partition_ring_members{name="test",state="ACTIVE",zone="zone-a"} 1
		partition_ring_members{name="test",state="JOINING",zone="zone-a"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-a"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-a"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-a"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-a"} 1
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "partition_ring_members"))
}

// A zone that loses its last member reads 0 rather than disappearing, so an
// alert on it keeps firing instead of going stale.
func TestPartitionRingMetrics_EmptiedZoneReadsZero(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

	r.updateRingState(partitionRingMakeDesc(partitionRingSpec{
		id:      "p-0",
		state:   PARTITION_ACTIVE,
		tokens:  []uint32{100},
		members: partitionRingThreeZoneMembers("ing"),
	}))

	// zone-b and zone-c lose their members.
	r.updateRingState(partitionRingMakeDesc(partitionRingSpec{
		id:      "p-0",
		state:   PARTITION_ACTIVE,
		tokens:  []uint32{100},
		members: []partitionRingMember{partitionRingActiveMember("ing-a", "zone-a")},
	}))

	expected := `
		# HELP partition_ring_members Number of members in the partition ring
		# TYPE partition_ring_members gauge
		partition_ring_members{name="test",state="ACTIVE",zone="zone-a"} 1
		partition_ring_members{name="test",state="ACTIVE",zone="zone-b"} 0
		partition_ring_members{name="test",state="ACTIVE",zone="zone-c"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-a"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-b"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-c"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-a"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-b"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-c"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-a"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-b"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-c"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-a"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-b"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-c"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-a"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-b"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-c"} 0
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "partition_ring_members"))
}

// Healthy per partition is what the write path accepts, so a member past the
// heartbeat timeout and a member that is not ACTIVE both drop out of the count.
func TestPartitionRingMetrics_HealthyMembersPerPartition(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}, reg)

	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{
			id:      "p-0",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: partitionRingThreeZoneMembers("ing-0"),
		},
		partitionRingSpec{
			id:     "p-1",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{200},
			members: []partitionRingMember{
				partitionRingActiveMember("ing-1-a", "zone-a"),
				{id: "ing-1-b", zone: "zone-b", state: ACTIVE, heartbeat: time.Now().Add(-time.Hour)},
				partitionRingActiveMember("ing-1-c", "zone-c"),
			},
		},
		partitionRingSpec{
			id:     "p-2",
			state:  PARTITION_READONLY,
			tokens: []uint32{300},
			members: []partitionRingMember{
				{id: "ing-2-a", zone: "zone-a", state: READONLY},
				{id: "ing-2-b", zone: "zone-b", state: READONLY},
				{id: "ing-2-c", zone: "zone-c", state: LEAVING},
			},
		},
	))

	expected := `
		# HELP partition_ring_partition_healthy_members Number of members of a partition that can take a write: ACTIVE, and heartbeating within the timeout.
		# TYPE partition_ring_partition_healthy_members gauge
		partition_ring_partition_healthy_members{name="test",partition="p-0"} 3
		partition_ring_partition_healthy_members{name="test",partition="p-1"} 2
		partition_ring_partition_healthy_members{name="test",partition="p-2"} 0
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), partitionRingHealthyMembersMetric))

	// The member the count drops is the one the members gauge calls Unhealthy, so
	// the two views of the same ring cannot drift apart.
	require.Equal(t, float64(1), testutil.ToFloat64(r.metrics.numMembersGaugeVec.WithLabelValues(unhealthy, "zone-b")))
}

// A partition the ring stops routing to has its series deleted rather than left
// at 0, so a scale-down does not leave a partition reading as permanently short
// of healthy members.
func TestPartitionRingMetrics_PartitionLeavingTheRingDropsItsSeries(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{id: "p-0", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("ing-0")},
		partitionRingSpec{id: "p-1", state: PARTITION_ACTIVE, tokens: []uint32{200}, members: partitionRingThreeZoneMembers("ing-1")},
		partitionRingSpec{id: "p-2", state: PARTITION_ACTIVE, tokens: []uint32{300}, members: partitionRingThreeZoneMembers("ing-2")},
	))

	before := `
		# HELP partition_ring_partition_healthy_members Number of members of a partition that can take a write: ACTIVE, and heartbeating within the timeout.
		# TYPE partition_ring_partition_healthy_members gauge
		partition_ring_partition_healthy_members{name="test",partition="p-0"} 3
		partition_ring_partition_healthy_members{name="test",partition="p-1"} 3
		partition_ring_partition_healthy_members{name="test",partition="p-2"} 3
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(before), partitionRingHealthyMembersMetric))

	// p-1 is deleted, which the ring stops routing to, and p-2 is gone from the
	// KV value altogether. Both leave the metric.
	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{id: "p-0", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("ing-0")},
		partitionRingSpec{id: "p-1", state: PARTITION_DELETED, tokens: []uint32{200}, members: partitionRingThreeZoneMembers("ing-1")},
	))

	after := `
		# HELP partition_ring_partition_healthy_members Number of members of a partition that can take a write: ACTIVE, and heartbeating within the timeout.
		# TYPE partition_ring_partition_healthy_members gauge
		partition_ring_partition_healthy_members{name="test",partition="p-0"} 3
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(after), partitionRingHealthyMembersMetric))

	// An empty ring leaves no series at all, rather than one per partition it
	// used to hold.
	r.updateRingState(partitionRingMakeDesc())
	require.Zero(t, testutil.CollectAndCount(r.metrics.healthyMembersGaugeVec))
}

// A DELETED partition routes nothing, so it holds no tokens and no members here,
// but it is still in the KV value and is counted.
func TestPartitionRingMetrics_DeletedPartitionCounted(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{
			id:      "p-0",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: partitionRingThreeZoneMembers("ing-0"),
		},
		partitionRingSpec{
			id:      "p-1",
			state:   PARTITION_DELETED,
			tokens:  []uint32{200},
			members: partitionRingThreeZoneMembers("ing-1"),
		},
	))

	expected := `
		# HELP partition_ring_partitions Number of partitions in the partition ring
		# TYPE partition_ring_partitions gauge
		partition_ring_partitions{name="test",state="PARTITION_ACTIVE"} 1
		partition_ring_partitions{name="test",state="PARTITION_DELETED"} 1
		partition_ring_partitions{name="test",state="PARTITION_NON_READY"} 0
		partition_ring_partitions{name="test",state="PARTITION_READONLY"} 0
		# HELP partition_ring_tokens_total Number of tokens in the partition ring
		# TYPE partition_ring_tokens_total gauge
		partition_ring_tokens_total{name="test"} 1
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "partition_ring_partitions", "partition_ring_tokens_total"))
}

// The duplicate count is the number of extra partitions listing a token: a
// token two partitions list counts once, and one three partitions list counts
// twice. A token repeated inside one partition still has one owner, and a
// DELETED partition routes nothing, so neither is a duplicate. The token total
// counts each distinct token once.
func TestPartitionRingMetrics_DuplicateTokensCounted(t *testing.T) {
	for name, tc := range map[string]struct {
		partitions         []partitionRingSpec
		expectedDuplicates int
		expectedTokens     int
	}{
		"two partitions list a token": {
			partitions: []partitionRingSpec{
				{id: "p-0", state: PARTITION_ACTIVE, tokens: []uint32{100, 200}, members: partitionRingThreeZoneMembers("ing-0")},
				{id: "p-1", state: PARTITION_ACTIVE, tokens: []uint32{200, 300}, members: partitionRingThreeZoneMembers("ing-1")},
			},
			expectedDuplicates: 1,
			expectedTokens:     3,
		},
		"three partitions list a token": {
			partitions: []partitionRingSpec{
				{id: "p-0", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("ing-0")},
				{id: "p-1", state: PARTITION_ACTIVE, tokens: []uint32{100}, members: partitionRingThreeZoneMembers("ing-1")},
				{id: "p-2", state: PARTITION_NON_READY, tokens: []uint32{100, 200}, members: partitionRingThreeZoneMembers("ing-2")},
			},
			expectedDuplicates: 2,
			expectedTokens:     2,
		},
		"one partition repeats a token": {
			partitions: []partitionRingSpec{
				{id: "p-0", state: PARTITION_ACTIVE, tokens: []uint32{100, 100, 200}, members: partitionRingThreeZoneMembers("ing-0")},
			},
			expectedDuplicates: 0,
			expectedTokens:     2,
		},
		"a DELETED partition lists a live partition's token": {
			partitions: []partitionRingSpec{
				{id: "p-0", state: PARTITION_ACTIVE, tokens: []uint32{100, 200}, members: partitionRingThreeZoneMembers("ing-0")},
				{id: "p-1", state: PARTITION_DELETED, tokens: []uint32{200}, members: partitionRingThreeZoneMembers("ing-1")},
			},
			expectedDuplicates: 0,
			expectedTokens:     2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

			r.updateRingState(partitionRingMakeDesc(tc.partitions...))

			expected := fmt.Sprintf(`
				# HELP partition_ring_duplicate_tokens Number of duplicate tokens in the partition ring (tokens owned by more than one partition).
				# TYPE partition_ring_duplicate_tokens gauge
				partition_ring_duplicate_tokens{name="test"} %d
				# HELP partition_ring_tokens_total Number of tokens in the partition ring
				# TYPE partition_ring_tokens_total gauge
				partition_ring_tokens_total{name="test"} %d
			`, tc.expectedDuplicates, tc.expectedTokens)
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "partition_ring_duplicate_tokens", "partition_ring_tokens_total"))
		})
	}
}

// A subring is one tenant's view of the ring, so it must not report the ring's
// metrics as if they were the whole ring's.
func TestPartitionRingMetrics_SubringReportsNothing(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{
			id:      "p-0",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: partitionRingThreeZoneMembers("ing-0"),
		},
		partitionRingSpec{
			id:      "p-1",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{200},
			members: partitionRingThreeZoneMembers("ing-1"),
		},
	))

	before := testutil.ToFloat64(r.metrics.totalTokensGauge)

	subring := partitionRingSubring(t, r.ShuffleShard("tenant", 3))
	require.Less(t, len(subring.partitions), 2, "the shard must be smaller than the ring for this to test anything")
	require.Nil(t, subring.metrics)

	expected := `
		# HELP partition_ring_partitions Number of partitions in the partition ring
		# TYPE partition_ring_partitions gauge
		partition_ring_partitions{name="test",state="PARTITION_ACTIVE"} 2
		partition_ring_partitions{name="test",state="PARTITION_DELETED"} 0
		partition_ring_partitions{name="test",state="PARTITION_NON_READY"} 0
		partition_ring_partitions{name="test",state="PARTITION_READONLY"} 0
		# HELP partition_ring_tokens_total Number of tokens in the partition ring
		# TYPE partition_ring_tokens_total gauge
		partition_ring_tokens_total{name="test"} 2
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "partition_ring_partitions", "partition_ring_tokens_total"))
	require.Equal(t, before, testutil.ToFloat64(r.metrics.totalTokensGauge))
}

// Members are counted from the routing view: a LEFT tombstone, an excluded zone
// and a DELETED partition's members are left out, and an instance listed in two
// partitions counts once.
func TestPartitionRingMetrics_MembersFollowTheRoutingView(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3, ExcludedZones: []string{"zone-x"}}, reg)

	r.updateRingState(partitionRingMakeDesc(
		partitionRingSpec{
			id:     "p-0",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("ing-0-a", "zone-a"),
				partitionRingActiveMember("ing-0-b", "zone-b"),
				{id: "ing-0-c", zone: "zone-c", state: LEFT},
				partitionRingActiveMember("ing-0-x", "zone-x"),
				partitionRingActiveMember("ing-dup", "zone-c"),
			},
		},
		partitionRingSpec{
			id:      "p-1",
			state:   PARTITION_DELETED,
			tokens:  []uint32{200},
			members: partitionRingThreeZoneMembers("ing-1"),
		},
		partitionRingSpec{
			id:      "p-2",
			state:   PARTITION_NON_READY,
			tokens:  []uint32{300},
			members: []partitionRingMember{partitionRingActiveMember("ing-dup", "zone-c")},
		},
	))

	expected := `
		# HELP partition_ring_members Number of members in the partition ring
		# TYPE partition_ring_members gauge
		partition_ring_members{name="test",state="ACTIVE",zone="zone-a"} 1
		partition_ring_members{name="test",state="ACTIVE",zone="zone-b"} 1
		partition_ring_members{name="test",state="ACTIVE",zone="zone-c"} 1
		partition_ring_members{name="test",state="JOINING",zone="zone-a"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-b"} 0
		partition_ring_members{name="test",state="JOINING",zone="zone-c"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-a"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-b"} 0
		partition_ring_members{name="test",state="LEAVING",zone="zone-c"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-a"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-b"} 0
		partition_ring_members{name="test",state="PENDING",zone="zone-c"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-a"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-b"} 0
		partition_ring_members{name="test",state="READONLY",zone="zone-c"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-a"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-b"} 0
		partition_ring_members{name="test",state="Unhealthy",zone="zone-c"} 0
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "partition_ring_members"))
}

// Before the ring key exists the gauges read 0, so an alert on an empty ring has
// series to evaluate.
func TestPartitionRingMetrics_ReportedBeforeTheRingExists(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	r := partitionRingWithRegistry(t, Config{ReplicationFactor: 3}, reg)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), r)) })

	expected := `
		# HELP partition_ring_duplicate_tokens Number of duplicate tokens in the partition ring (tokens owned by more than one partition).
		# TYPE partition_ring_duplicate_tokens gauge
		partition_ring_duplicate_tokens{name="test"} 0
		# HELP partition_ring_oldest_member_timestamp Timestamp of the oldest member in the partition ring.
		# TYPE partition_ring_oldest_member_timestamp gauge
		partition_ring_oldest_member_timestamp{name="test",state="ACTIVE"} 0
		partition_ring_oldest_member_timestamp{name="test",state="JOINING"} 0
		partition_ring_oldest_member_timestamp{name="test",state="LEAVING"} 0
		partition_ring_oldest_member_timestamp{name="test",state="PENDING"} 0
		partition_ring_oldest_member_timestamp{name="test",state="READONLY"} 0
		partition_ring_oldest_member_timestamp{name="test",state="Unhealthy"} 0
		# HELP partition_ring_partitions Number of partitions in the partition ring
		# TYPE partition_ring_partitions gauge
		partition_ring_partitions{name="test",state="PARTITION_ACTIVE"} 0
		partition_ring_partitions{name="test",state="PARTITION_DELETED"} 0
		partition_ring_partitions{name="test",state="PARTITION_NON_READY"} 0
		partition_ring_partitions{name="test",state="PARTITION_READONLY"} 0
		# HELP partition_ring_tokens_total Number of tokens in the partition ring
		# TYPE partition_ring_tokens_total gauge
		partition_ring_tokens_total{name="test"} 0
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), partitionRingMetricNames...))
}

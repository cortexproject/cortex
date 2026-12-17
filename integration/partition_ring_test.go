//go:build requires_docker

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/integration/e2e"
	e2edb "github.com/cortexproject/cortex/integration/e2e/db"
	"github.com/cortexproject/cortex/integration/e2ecortex"
	"github.com/cortexproject/cortex/pkg/ingester"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
)

const (
	// partitionRingKVPrefix is the ring KV prefix the Cortex containers default to.
	partitionRingKVPrefix = "collectors/"

	// partitionRingTokensFile is where an ingester records which partition it owns, in
	// its own container.
	partitionRingTokensFile = "/tmp/cortex-tokens.json"

	// partitionRingZones is how many zones the ingesters spread over, which is also the
	// replication factor.
	partitionRingZones = 3

	// partitionRingPartitions is how many partitions the ingesters below fill.
	partitionRingPartitions = 2
)

// TestPartitionRingReplication tests the write and read paths over the partition ring,
// and that both survive killing one of a partition's ingesters.
func TestPartitionRingReplication(t *testing.T) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	flags := mergeFlags(BlocksStorageFlags(), map[string]string{
		"-ingester.partition-ring.enabled":    "true",
		"-distributor.shard-by-all-labels":    "true",
		"-distributor.zone-awareness-enabled": "true",
		"-distributor.replication-factor":     fmt.Sprintf("%d", partitionRingZones),
	})

	// Start dependencies.
	consulSvc := e2edb.NewConsul()
	minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
	require.NoError(t, s.StartAndWaitReady(consulSvc, minio))

	newIngester := func(name, zone string) *e2ecortex.CortexService {
		return e2ecortex.NewIngester(name, e2ecortex.RingStoreConsul, consulSvc.NetworkHTTPEndpoint(), mergeFlags(flags, map[string]string{
			"-ingester.availability-zone":      zone,
			"-ingester.tokens-file-path":       partitionRingTokensFile,
			"-ingester.unregister-on-shutdown": "false",
		}), "")
	}

	// The pods of one StatefulSet per zone, so pod N of each zone joins p-N.
	ingesterA0 := newIngester("ingester-zone-a-0", "zone-a")
	ingesterA1 := newIngester("ingester-zone-a-1", "zone-a")
	ingesterB0 := newIngester("ingester-zone-b-0", "zone-b")
	ingesterB1 := newIngester("ingester-zone-b-1", "zone-b")
	ingesterC0 := newIngester("ingester-zone-c-0", "zone-c")
	ingesterC1 := newIngester("ingester-zone-c-1", "zone-c")
	require.NoError(t, s.StartAndWaitReady(ingesterA0, ingesterA1, ingesterB0, ingesterB1, ingesterC0, ingesterC1))

	distributor := e2ecortex.NewDistributor("distributor", e2ecortex.RingStoreConsul, consulSvc.NetworkHTTPEndpoint(), flags, "")
	querier := e2ecortex.NewQuerier("querier", e2ecortex.RingStoreConsul, consulSvc.NetworkHTTPEndpoint(), flags, "")
	require.NoError(t, s.StartAndWaitReady(distributor, querier))

	client, err := e2ecortex.NewClient(distributor.HTTPEndpoint(), querier.HTTPEndpoint(), "", "", userID)
	require.NoError(t, err)

	now := time.Now()

	// The distributor reports the partition ring's members only once it has read
	// the ring, so a landed write is what says the write path is ready.
	warmUp, _ := generateSeries("series_warm_up", now)
	require.Eventually(t, func() bool {
		res, err := client.Push(warmUp)
		return err == nil && res.StatusCode == 200
	}, time.Minute, time.Second, "the distributor never accepted a write")

	// Every ingester is an ACTIVE member of the ring the distributor routes on.
	require.NoError(t, distributor.WaitSumMetricsWithOptions(
		e2e.Equals(partitionRingPartitions*partitionRingZones),
		[]string{"cortex_partition_ring_members"},
		e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE")),
		e2e.WaitMissingMetrics,
	))

	// The distributor's status page reports the same ring.
	status := partitionRingStatusPage(t, distributor)
	assert.Len(t, status.Shards, partitionRingPartitions*partitionRingZones)
	require.Len(t, status.Partitions, partitionRingPartitions)
	for _, p := range status.Partitions {
		assert.Lenf(t, p.Members, partitionRingZones, "partition %s", p.ID)
	}

	// Every partition took pod N of each zone, and is taking writes.
	desc := partitionRingFromConsul(t, consulSvc.HTTPEndpoint())
	require.Len(t, desc.Partitions, partitionRingPartitions)
	for id, p := range desc.Partitions {
		assert.Equalf(t, ring.PARTITION_ACTIVE, p.State, "partition %s", id)
		assert.Lenf(t, p.Instances, partitionRingZones, "partition %s", id)
	}
	for id, members := range map[string][]string{
		"p-0": {"ingester-zone-a-0", "ingester-zone-b-0", "ingester-zone-c-0"},
		"p-1": {"ingester-zone-a-1", "ingester-zone-b-1", "ingester-zone-c-1"},
	} {
		assert.ElementsMatchf(t, members, partitionRingLiveMembers(desc.Partitions[id]), "members of %s", id)
	}

	// Push some series and query them back.
	expectedVectors := map[string]model.Vector{}
	for i := 1; i <= 100; i++ {
		metricName := fmt.Sprintf("series_%d", i)
		series, expectedVector := generateSeries(metricName, now)
		res, err := client.Push(series)
		require.NoError(t, err)
		require.Equal(t, 200, res.StatusCode)

		expectedVectors[metricName] = expectedVector
	}
	assertPartitionRingQueryable(t, client, now, expectedVectors)

	// SIGKILL one of a partition's ingesters: a write and a read both still reach a
	// quorum of the partition.
	require.NoError(t, ingesterA0.Kill())

	metricName := "series_after_kill"
	series, expectedVector := generateSeries(metricName, now)
	res, err := client.Push(series)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	expectedVectors[metricName] = expectedVector
	assertPartitionRingQueryable(t, client, now, expectedVectors)

	// Forgetting the killed ingester would take its partition out of writes, so it needs force.
	forgetPartitionRingMember(t, distributor, "ingester-zone-a-0", false, http.StatusConflict)
	forgetPartitionRingMember(t, distributor, "ingester-zone-a-0", true, http.StatusOK)

	// The member is a tombstone, and the partition keeps the two members that are left.
	desc = partitionRingFromConsul(t, consulSvc.HTTPEndpoint())
	require.Len(t, desc.Partitions, partitionRingPartitions)
	forgottenPartition := ""
	for id, p := range desc.Partitions {
		if instance, found := p.Instances["ingester-zone-a-0"]; found {
			forgottenPartition = id
			assert.Equalf(t, ring.LEFT, instance.State, "partition %s", id)
		}
	}
	require.NotEmpty(t, forgottenPartition, "the ring no longer lists the forgotten ingester")
	assert.Equal(t, "p-0", forgottenPartition)
	assert.NotEqual(t, ring.PARTITION_DELETED, desc.Partitions[forgottenPartition].State)
	assert.Len(t, partitionRingLiveMembers(desc.Partitions[forgottenPartition]), partitionRingZones-1)

	// A write goes to the partition still covering every zone, and every series is still queryable.
	metricName = "series_after_forget"
	series, expectedVector = generateSeries(metricName, now)
	res, err = client.Push(series)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	expectedVectors[metricName] = expectedVector
	assertPartitionRingQueryable(t, client, now, expectedVectors)
}

// forgetPartitionRingMember posts the forget a scale-down sends to the ring status
// page, and checks the status it ends on after following any redirect.
func forgetPartitionRingMember(t *testing.T, svc *e2ecortex.CortexService, instanceID string, force bool, expectedStatus int) {
	t.Helper()

	target := "http://" + svc.HTTPEndpoint() + "/ingester/ring?forget=" + instanceID + "&csrf_token=%24__CSRF_TOKEN_PLACEHOLDER__"
	if force {
		target += "&force=true"
	}
	req, err := http.NewRequest(http.MethodPost, target, nil)
	require.NoError(t, err)

	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, expectedStatus, res.StatusCode)
}

// partitionRingLiveMembers returns the partition's members that are not tombstones.
func partitionRingLiveMembers(p ring.PartitionDesc) []string {
	var ids []string
	for id, instance := range p.Instances {
		if instance.State != ring.LEFT {
			ids = append(ids, id)
		}
	}
	return ids
}

// assertPartitionRingQueryable queries every series back and compares it.
func assertPartitionRingQueryable(t *testing.T, client *e2ecortex.Client, ts time.Time, expectedVectors map[string]model.Vector) {
	t.Helper()

	for metricName, expectedVector := range expectedVectors {
		result, err := client.Query(metricName, ts)
		require.NoError(t, err)
		require.Equal(t, model.ValVector, result.Type())
		assert.Equal(t, expectedVector, result.(model.Vector))
	}
}

// partitionRingStatus is the part of a ring status page this test reads.
type partitionRingStatus struct {
	Shards []struct {
		ID        string `json:"id"`
		State     string `json:"state"`
		Partition string `json:"partition"`
	} `json:"shards"`
	Partitions []struct {
		ID      string   `json:"id"`
		Members []string `json:"members"`
	} `json:"partitions"`
}

// partitionRingStatusPage returns the ring status page the given service serves.
func partitionRingStatusPage(t *testing.T, svc *e2ecortex.CortexService) partitionRingStatus {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, "http://"+svc.HTTPEndpoint()+"/ingester/ring", nil)
	require.NoError(t, err)
	req.Header.Set("Accept", "application/json")

	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)

	var status partitionRingStatus
	require.NoError(t, json.NewDecoder(res.Body).Decode(&status))
	return status
}

// partitionRingFromConsul returns the partition ring the ingesters registered in.
func partitionRingFromConsul(t *testing.T, consulAddress string) *ring.PartitionRingDesc {
	t.Helper()

	client, err := kv.NewClient(kv.Config{
		Store:  "consul",
		Prefix: partitionRingKVPrefix,
		Consul: consul.Config{
			Host:              consulAddress,
			HTTPClientTimeout: time.Minute,
			WatchKeyBurstSize: 1,
			WatchKeyRateLimit: 1,
		},
	}, ring.GetPartitionRingCodec(), prometheus.NewRegistry(), log.NewNopLogger())
	require.NoError(t, err)

	value, err := client.Get(context.Background(), ingester.PartitionRingKey)
	require.NoError(t, err)
	require.NotNil(t, value, "the partition ring is not in the KV store")
	return value.(*ring.PartitionRingDesc)
}

//go:build requires_docker

package integration

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/integration/e2e"
	e2edb "github.com/cortexproject/cortex/integration/e2e/db"
	"github.com/cortexproject/cortex/integration/e2ecortex"
	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/test"
)

const (
	ownedSeriesUser            = "owned-series"
	ownedSeriesGlobalLimit     = 4000
	ownedSeriesMetricName      = "ownership_limits"
	ownedSeriesLabelName       = "cardinality"
	ownedSeriesMetricWait      = 60 * time.Second
	ownedSeriesCreatedTotal    = "cortex_ingester_memory_series_created_total"
	ownedSeriesIngesterAppends = "cortex_distributor_ingester_appends_total"
	ownedSeriesOwnedGauge      = "cortex_ingester_owned_series"
	ownedSeriesShareGauge      = "cortex_ingester_ring_ownership_share"

	// Pushed before the scale-up. Low enough that every ingester stays under
	// its limit, high enough that ingester -3 still holds more series than
	// its limit after it loses half of its range.
	ownedSeriesBefore = 2400

	// Pushed after the scale-up: the series pushed before, then new ones up
	// to this index, well past the global limit.
	ownedSeriesTotal = 6000
)

type ownedSeriesInstance struct {
	id     string
	zone   string
	tokens ring.Tokens
}

// ownedSeriesInstances returns the ingesters of every zone. Before the
// scale-up a zone has -1 and -3, each owning 1/2 of it. The scale-up adds -2,
// which takes (0x80000000, 0xC0000000] from -3, so -3 drops to 1/4 and -1
// keeps 1/2.
func ownedSeriesInstances(withScaleUp bool) []ownedSeriesInstance {
	var out []ownedSeriesInstance
	for i, zone := range ownershipLimitsZones {
		offset := uint32(i)
		suffix := zone[len(zone)-1:]
		out = append(out,
			ownedSeriesInstance{id: "ingester-" + suffix + "-1", zone: zone, tokens: ring.Tokens{0x80000000 + offset}},
			ownedSeriesInstance{id: "ingester-" + suffix + "-3", zone: zone, tokens: ring.Tokens{0xFFFFFFFF - offset}},
		)
		if withScaleUp {
			out = append(out, ownedSeriesInstance{id: "ingester-" + suffix + "-2", zone: zone, tokens: ring.Tokens{0xC0000000 + offset}})
		}
	}
	return out
}

// ownedSeriesRing is a ring holding the instances the cluster runs, used to
// work out where each series goes and what each ingester's share is.
func ownedSeriesRing(t *testing.T, instances []ownedSeriesInstance) *ring.Ring {
	t.Helper()

	desc := ring.NewDesc()
	for _, instance := range instances {
		desc.AddIngester(instance.id, instance.id, instance.zone, instance.tokens, ring.ACTIVE, time.Time{})
	}

	kvClient, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })

	r, err := ring.NewDescFedRing(ring.Config{
		HeartbeatTimeout:     time.Hour,
		ReplicationFactor:    len(ownershipLimitsZones),
		ZoneAwarenessEnabled: true,
	}, "owned-series", "ring", kvClient, log.NewNopLogger())
	require.NoError(t, err)
	r.UpdateDesc(desc)
	return r
}

// ownedSeriesLabels returns the distinguishing label value of each series.
// Random rather than sequential, for the reason given on
// ownershipLimitsSeriesLabels.
func ownedSeriesLabels() []string {
	rnd := rand.New(rand.NewSource(1))
	values := make([]string, ownedSeriesTotal)
	for i := range values {
		values[i] = strconv.Itoa(rnd.Int())
	}
	return values
}

// ownedSeriesOwners returns, for each series, the ingesters that own it: one
// per zone. The labels are the ones pushOwnershipLimitsSeriesRejected sends.
func ownedSeriesOwners(t *testing.T, r *ring.Ring, seriesLabels []string) [][]string {
	t.Helper()

	owners := make([][]string, len(seriesLabels))
	for i, value := range seriesLabels {
		token := client.ShardByAllLabelAdapters(ownedSeriesUser, []cortexpb.LabelAdapter{
			{Name: labels.MetricName, Value: ownedSeriesMetricName},
			{Name: ownedSeriesLabelName, Value: value},
		})
		set, err := r.Get(token, ring.WriteNoExtend, nil, nil, nil)
		require.NoError(t, err)
		require.Len(t, set.Instances, len(ownershipLimitsZones))
		for _, instance := range set.Instances {
			owners[i] = append(owners[i], instance.Addr)
		}
	}
	return owners
}

// ownedSeriesCount counts the series in [from, to) that each ingester owns.
func ownedSeriesCount(owners [][]string, from, to int) map[string]int {
	counts := map[string]int{}
	for _, ids := range owners[from:to] {
		for _, id := range ids {
			counts[id]++
		}
	}
	return counts
}

// TestIngesterOwnedSeriesLimit scales up a zone-aware ring under a tenant
// that keeps pushing, and asserts that -ingester.owned-series-limit-enabled
// lets the ingester that lost half of its range keep accepting series in the
// range it still owns, while every ingester still stops at its own limit.
// With the flag off, that ingester rejects every new series until head
// compaction, because the series that moved away still count.
func TestIngesterOwnedSeriesLimit(t *testing.T) {
	before := ownedSeriesInstances(false)
	after := ownedSeriesInstances(true)
	seriesLabels := ownedSeriesLabels()

	ownersBefore := ownedSeriesOwners(t, ownedSeriesRing(t, before), seriesLabels)
	afterRing := ownedSeriesRing(t, after)
	ownersAfter := ownedSeriesOwners(t, afterRing, seriesLabels)

	// Each ingester's local limit after the scale-up, computed as the limiter
	// does from the share it owns of its zone.
	limits := map[string]int{}
	shares := afterRing.ZonalOwnership()
	for _, instance := range after {
		limits[instance.id] = int(float64(ownedSeriesGlobalLimit) * shares[instance.id])
	}

	heldBefore := ownedSeriesCount(ownersBefore, 0, ownedSeriesBefore)
	ownedAfterScaleUp := ownedSeriesCount(ownersAfter, 0, ownedSeriesBefore)
	inRangeAtEnd := ownedSeriesCount(ownersAfter, 0, ownedSeriesTotal)

	// The layout must produce the case under test on every zone's -3: under
	// its limit before the scale-up, over its new limit with every series it
	// holds, under it with only the ones it still owns, and with enough new
	// series in its range to reach the limit.
	for _, zone := range ownershipLimitsZones {
		id := "ingester-" + zone[len(zone)-1:] + "-3"
		limitBefore := ownedSeriesGlobalLimit / 2
		require.Less(t, heldBefore[id], limitBefore, "%s is over its limit before the scale-up", id)
		require.Greater(t, heldBefore[id], limits[id], "%s does not hold more series than its new limit", id)
		require.Less(t, ownedAfterScaleUp[id], limits[id], "%s owns more series than its new limit", id)
		require.Greater(t, inRangeAtEnd[id], limits[id], "too few series reach %s to fill its limit", id)
	}

	for _, ownedSeriesEnabled := range []bool{false, true} {
		name := "owned series off"
		if ownedSeriesEnabled {
			name = "owned series on"
		}

		t.Run(name, func(t *testing.T) {
			s, err := e2e.NewScenario(networkName)
			require.NoError(t, err)
			defer s.Close()

			flags := BlocksStorageFlags()
			flags["-distributor.replication-factor"] = "3"
			flags["-distributor.zone-awareness-enabled"] = "true"
			flags["-distributor.shard-by-all-labels"] = "true"
			flags["-ingester.max-series-per-user"] = "0"
			flags["-ingester.max-series-per-metric"] = "0"
			flags["-ingester.max-global-series-per-user"] = strconv.Itoa(ownedSeriesGlobalLimit)
			flags["-ingester.max-global-series-per-metric"] = "0"
			flags["-ingester.heartbeat-period"] = "1s"
			flags["-ingester.use-ring-ownership-for-limits"] = "true"
			flags["-ingester.owned-series-limit-enabled"] = strconv.FormatBool(ownedSeriesEnabled)

			consul := e2edb.NewConsul()
			minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
			require.NoError(t, s.StartAndWaitReady(consul, minio))

			ingesters := map[string]*e2ecortex.CortexService{}
			newIngester := func(instance ownedSeriesInstance) *e2ecortex.CortexService {
				tokensPath := fmt.Sprintf("tokens-%s.json", instance.id)
				content, err := json.Marshal(ring.TokenFile{Tokens: instance.tokens})
				require.NoError(t, err)
				require.NoError(t, writeFileToSharedDir(s, tokensPath, content))

				ingester := e2ecortex.NewIngester(instance.id, e2ecortex.RingStoreConsul, consul.NetworkHTTPEndpoint(), mergeFlags(flags, map[string]string{
					"-ingester.availability-zone": instance.zone,
					"-ingester.tokens-file-path":  e2e.ContainerSharedDir + "/" + tokensPath,
					"-ingester.num-tokens":        "1",
				}), "")
				ingesters[instance.id] = ingester
				return ingester
			}

			toStart := []e2e.Service{}
			for _, instance := range before {
				toStart = append(toStart, newIngester(instance))
			}
			distributor := e2ecortex.NewDistributor("distributor", e2ecortex.RingStoreConsul, consul.NetworkHTTPEndpoint(), flags, "")
			require.NoError(t, s.StartAndWaitReady(append(toStart, distributor)...))
			waitForActiveIngesters(t, distributor, len(before))

			c, err := e2ecortex.NewClient(distributor.HTTPEndpoint(), "", "", "", ownedSeriesUser)
			require.NoError(t, err)

			// 1. Before the scale-up, every series is accepted.
			require.Zero(t, pushOwnedSeries(t, c, distributor, seriesLabels, ownersBefore, 0, ownedSeriesBefore), "pushes before the scale-up are under every limit")
			assertCreatedSeries(t, ingesters, heldBefore)

			// 2. Scale up: add -2 to every zone and wait until -3 sees its
			// smaller share.
			toStart = toStart[:0]
			for _, instance := range after {
				if _, ok := ingesters[instance.id]; !ok {
					toStart = append(toStart, newIngester(instance))
				}
			}
			require.NoError(t, s.StartAndWaitReady(toStart...))
			waitForActiveIngesters(t, distributor, len(after))
			for _, instance := range before {
				waitForUserGauge(t, ingesters[instance.id], ownedSeriesShareGauge, shares[instance.id], 0.001)
			}
			if ownedSeriesEnabled {
				// The series that moved to -2 stop counting on -3.
				for _, instance := range before {
					waitForUserGauge(t, ingesters[instance.id], ownedSeriesOwnedGauge, float64(ownedAfterScaleUp[instance.id]), 0)
				}
			}

			// 3. The tenant keeps pushing the same series. The ones that moved
			// are created on -2, under every limit. Wait until -2 has its own
			// share, so its limit is no longer the equal split.
			require.Zero(t, pushOwnedSeries(t, c, distributor, seriesLabels, ownersAfter, 0, ownedSeriesBefore), "re-pushing the same series is under every limit")
			for _, instance := range after {
				if _, ok := heldBefore[instance.id]; !ok {
					waitForUserGauge(t, ingesters[instance.id], ownedSeriesShareGauge, shares[instance.id], 0.001)
				}
			}

			// 4. The tenant grows well past its global limit.
			rejected := pushOwnedSeries(t, c, distributor, seriesLabels, ownersAfter, ownedSeriesBefore, ownedSeriesTotal)
			assert.Positive(t, rejected, "pushing past the global limit is rejected")

			created := createdSeries(t, ingesters)
			t.Logf("created per ingester=%v, limits=%v, in range at the end=%v, rejected requests=%d", created, limits, inRangeAtEnd, rejected)

			for _, instance := range after {
				id := instance.id
				limit := limits[id]
				switch {
				case heldBefore[id] == 0:
					// -2 holds only series it owns, so both arms stop it at its limit.
					assert.Equal(t, min(limit, inRangeAtEnd[id]), created[id], "%s", id)

				case heldBefore[id] == ownedAfterScaleUp[id]:
					// -1 kept its whole range, so both arms stop it at its limit.
					assert.Equal(t, min(limit, inRangeAtEnd[id]), created[id], "%s", id)

				case ownedSeriesEnabled:
					// -3 keeps accepting series in the range it still owns, up
					// to its limit, and the series that moved stay in its head.
					moved := heldBefore[id] - ownedAfterScaleUp[id]
					assert.Equal(t, moved+min(limit, inRangeAtEnd[id]), created[id], "%s", id)
					waitForUserGauge(t, ingesters[id], ownedSeriesOwnedGauge, float64(min(limit, inRangeAtEnd[id])), 0)

				default:
					// The series that moved still count, so -3 is over its limit
					// and rejects every new series.
					assert.Equal(t, heldBefore[id], created[id], "%s accepted new series over its limit", id)
				}
			}

			if ownedSeriesEnabled {
				// Each zone stores what the tenant is allowed, give or take
				// the truncation of each ingester's limit.
				for _, zone := range ownershipLimitsZones {
					stored := 0
					for _, instance := range after {
						if instance.zone == zone {
							stored += min(limits[instance.id], inRangeAtEnd[instance.id])
						}
					}
					assert.InDelta(t, ownedSeriesGlobalLimit, stored, 3, "series owned in %s", zone)
				}
			}
		})
	}
}

// pushOwnedSeries pushes series [from, to) of seriesLabels and returns how many
// requests were rejected.
func pushOwnedSeries(t *testing.T, c *e2ecortex.Client, distributor *e2ecortex.CortexService, seriesLabels []string, owners [][]string, from, to int) (rejected int) {
	t.Helper()
	now := time.Now()

	for start := from; start < to; start += ownershipLimitsSeriesPerRequest {
		size := min(ownershipLimitsSeriesPerRequest, to-start)
		batch := make([]prompb.TimeSeries, 0, size)
		ingesters := map[string]struct{}{}
		for i := start; i < start+size; i++ {
			series, _ := generateSeries(ownedSeriesMetricName, now, prompb.Label{
				Name:  ownedSeriesLabelName,
				Value: seriesLabels[i],
			})
			batch = append(batch, series...)
			for _, id := range owners[i] {
				ingesters[id] = struct{}{}
			}
		}

		appends := ingesterAppends(t, distributor)
		res, err := c.Push(batch)
		require.NoError(t, err)

		switch res.StatusCode {
		case 200:
		case 400:
			// A partial write: the series that fit were written and the rest
			// rejected.
			rejected++
		default:
			require.Failf(t, "unexpected status code pushing series", "got %d", res.StatusCode)
		}

		// The distributor answers once a quorum of zones has written the push,
		// so wait until every ingester it was sent to has answered. Otherwise
		// the next push can reach an ingester that is still handling this one,
		// and the counters can be read before the last zone is done.
		require.NoError(t, distributor.WaitSumMetricsWithOptions(e2e.GreaterOrEqual(appends+float64(len(ingesters))), []string{ownedSeriesIngesterAppends},
			e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "type", "samples"))))
	}
	return rejected
}

// ingesterAppends returns how many sample pushes the distributor has sent to
// ingesters and got an answer for.
func ingesterAppends(t *testing.T, distributor *e2ecortex.CortexService) float64 {
	t.Helper()
	values, err := distributor.SumMetrics([]string{ownedSeriesIngesterAppends},
		e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "type", "samples")),
		e2e.SkipMissingMetrics)
	require.NoError(t, err)
	if len(values) == 0 {
		return 0
	}
	return values[0]
}

func waitForActiveIngesters(t *testing.T, distributor *e2ecortex.CortexService, n int) {
	t.Helper()
	require.NoError(t, distributor.WaitSumMetricsWithOptions(e2e.Equals(float64(n)), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "name", "ingester"),
		labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"))))
}

// waitForUserGauge waits until the ingester reports the tenant's gauge within
// delta of expected.
func waitForUserGauge(t *testing.T, ingester *e2ecortex.CortexService, metric string, expected, delta float64) {
	t.Helper()
	var last []float64
	test.Poll(t, ownedSeriesMetricWait, true, func() any {
		values, err := ingester.SumMetrics([]string{metric},
			e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "user", ownedSeriesUser)),
			e2e.SkipMissingMetrics)
		last = values
		if err != nil || len(values) != 1 {
			return false
		}
		return values[0] >= expected-delta && values[0] <= expected+delta
	})
	t.Logf("%s %s=%v", ingester.Name(), metric, last)
}

// createdSeries returns how many of the tenant's series each ingester created.
// Nothing is removed during the test, so it is also the number in the head.
func createdSeries(t *testing.T, ingesters map[string]*e2ecortex.CortexService) map[string]int {
	t.Helper()
	created := map[string]int{}
	for id, ingester := range ingesters {
		values, err := ingester.SumMetrics([]string{ownedSeriesCreatedTotal},
			e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "user", ownedSeriesUser)),
			e2e.SkipMissingMetrics)
		require.NoError(t, err)
		if len(values) == 1 {
			created[id] = int(values[0])
		}
	}
	return created
}

func assertCreatedSeries(t *testing.T, ingesters map[string]*e2ecortex.CortexService, expected map[string]int) {
	t.Helper()
	created := createdSeries(t, ingesters)
	for id := range ingesters {
		assert.Equal(t, expected[id], created[id], "%s", id)
	}
}

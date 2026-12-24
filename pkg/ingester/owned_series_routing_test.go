package ingester

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

// newRoutingTestRing returns a ring with the heartbeat check off, so routing
// depends only on instance states and tokens.
func newRoutingTestRing(t *testing.T, desc *ring.Desc) *ring.Ring {
	t.Helper()
	kvClient, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { _ = closer.Close() })
	cfg := ring.Config{ReplicationFactor: ownedTestZones, ZoneAwarenessEnabled: true}
	r, err := ring.NewDescFedRing(cfg, "ingester-routing", ownershipTestRingKey, kvClient, log.NewNopLogger())
	require.NoError(t, err)
	r.UpdateDesc(desc)
	return r
}

// The owned ranges of every instance must match where the distributor sends
// writes: a series counts as owned exactly where it is written. Checked for
// the whole ring and a shard, with and without a READONLY member, for the
// distributor's default write operation.
func TestOwnedSeries_OwnedRangesMatchWriteRouting(t *testing.T) {
	const tokens = 5000
	base := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), ownedTestLayout)
	readOnly := cloneOwnershipTestDesc(base)
	setOwnershipTestState(ownershipTestInstanceID(1, 2), ring.READONLY)(readOnly)

	for _, tc := range []struct {
		name      string
		desc      *ring.Desc
		shardSize int
	}{
		{"whole ring", base, 0},
		{"shard", base, ownedTestLargeShard},
		{"whole ring with a READONLY member", readOnly, 0},
		{"shard with a READONLY member", readOnly, ownedTestLargeShard},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRoutingTestRing(t, tc.desc)
			readOnlyInShard := 0
			for n := range 20 {
				tenant := fmt.Sprintf("tenant-%d", n)
				var sub ring.ReadRing = r
				if tc.shardSize > 0 {
					sub = r.ShuffleShard(tenant, tc.shardSize)
				}
				if sub.HasInstance(ownershipTestInstanceID(1, 2)) {
					readOnlyInShard++
				}
				zonal := sub.(ring.ZonalOwnershipRing)
				ranges := map[string][]ring.TokenRange{}
				addrs := map[string]string{}
				for id, instance := range tc.desc.Ingesters {
					ranges[id] = zonal.ZonalOwnedRanges(id)
					addrs[id] = instance.Addr
				}
				rnd := rand.New(rand.NewSource(int64(n)))
				for range tokens {
					token := rnd.Uint32()
					rs, err := sub.Get(token, ring.WriteNoExtend, nil, nil, nil)
					require.NoError(t, err)
					for id := range tc.desc.Ingesters {
						require.Equal(t, rs.Includes(addrs[id]), inRanges(ranges[id], token),
							"tenant %s token %d instance %s: written there != owned there", tenant, token, id)
					}
				}
			}
			if tc.desc == readOnly {
				require.Positive(t, readOnlyInShard, "no tenant's shard included the READONLY member")
			}
		})
	}
}

// With extend_writes on, a write skips a member that is not ACTIVE, such as a
// LEAVING one, and lands on the next instance of its zone. Zonal ownership
// still gives those tokens to the LEAVING member, so the instance that gets
// the write counts the series as not owned: the per-user limit is more
// permissive for them, never stricter.
func TestOwnedSeries_ExtendedWritesAreNotOwnedByTheInstanceTheyReach(t *testing.T) {
	desc := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), ownedTestLayout)
	leaving := ownershipTestInstanceID(0, 1)
	setOwnershipTestState(leaving, ring.LEAVING)(desc)
	r := newRoutingTestRing(t, desc)
	zonal := ring.ReadRing(r).(ring.ZonalOwnershipRing)

	leavingRanges := zonal.ZonalOwnedRanges(leaving)
	require.NotEmpty(t, leavingRanges)
	rnd := rand.New(rand.NewSource(1))
	extended := 0
	for range 5000 {
		token := rnd.Uint32()
		if !inRanges(leavingRanges, token) {
			continue
		}
		rs, err := r.Get(token, ring.Write, nil, nil, nil)
		require.NoError(t, err)
		for _, instance := range rs.Instances {
			if instance.Zone != "zone-0" || instance.Addr == desc.Ingesters[leaving].Addr {
				continue
			}
			// The zone-0 instance that took the write does not own the token.
			var id string
			for candidate, d := range desc.Ingesters {
				if d.Addr == instance.Addr {
					id = candidate
				}
			}
			assert.False(t, inRanges(zonal.ZonalOwnedRanges(id), token), "token %d reached %s", token, id)
			extended++
		}
	}
	require.Positive(t, extended, "no write was extended past the LEAVING member")
}

// When a zone is missing from the ring, Get puts a second copy in another
// zone, so per-zone shares do not describe the writes. Ownership is dropped:
// every series counts and the limit falls back to the even split.
func TestOwnedSeries_MissingZoneCountsEverySeries(t *testing.T) {
	full := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), ownedTestLayout)
	me := ownershipTestInstanceID(0, 0)
	r := newOwnershipTestRing(t, ownedTestZones, nil)
	r.UpdateDesc(full)
	tenant := pickOwnedTestTenant(t, r, me)

	tenantLimits := &staticTenantLimits{limits: map[string]*validation.Limits{tenant: {IngestionTenantShardSize: ownedTestLargeShard}}}
	desc := full
	i := newOwnedSeriesTestIngester(t, "", tenantLimits, &desc)
	t.Cleanup(i.closeAllTSDB)
	db, err := i.getOrCreateTSDB(tenant, true)
	require.NoError(t, err)
	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	for n := range ownedTestSeries {
		require.NoError(t, appendOwnedTestSeries(db, ownedTestSeriesLabels(n)))
	}
	owned := db.ownedSeries.owned()
	require.Less(t, owned, int64(ownedTestSeries), "the shard leaves some series to other instances")

	missing := cloneOwnershipTestDesc(full)
	for id, instance := range missing.Ingesters {
		if instance.Zone == "zone-2" {
			delete(missing.Ingesters, id)
		}
	}
	desc = missing
	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	_, ok := i.ownershipRefresher.ownership.share(tenant)
	assert.False(t, ok, "no share while a zone is missing")
	assert.Equal(t, int64(ownedTestSeries), db.ownedSeries.owned(), "every series counts while a zone is missing")

	desc = full
	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	assert.Equal(t, owned, db.ownedSeries.owned(), "ownership is back with the zone")
}

// The ingester's instance series limit protects its memory, so it keeps
// counting every series in memory, leftovers included, even when the per-user
// limit counts owned series only.
func TestOwnedSeries_InstanceSeriesLimitCountsSeriesInMemory(t *testing.T) {
	desc := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), ownedTestLayout)
	me := ownershipTestInstanceID(0, 0)
	r := newOwnershipTestRing(t, ownedTestZones, nil)
	r.UpdateDesc(desc)
	tenant := ""
	for n := range ownedTestMaxTenants {
		candidate := fmt.Sprintf("tenant-%d", n)
		if r.ShuffleShard(candidate, ownedTestLargeShard).HasInstance(me) && !r.ShuffleShard(candidate, ownedTestSmallShard).HasInstance(me) {
			tenant = candidate
			break
		}
	}
	require.NotEmpty(t, tenant)

	tenantLimit := &validation.Limits{IngestionTenantShardSize: ownedTestLargeShard}
	tenantLimits := &staticTenantLimits{limits: map[string]*validation.Limits{tenant: tenantLimit}}
	i := newOwnedScenarioIngester(t, me, "", tenantLimits, &desc, func(cfg *Config) {
		cfg.DefaultLimits.MaxInMemorySeries = ownedTestSeries
	})
	t.Cleanup(i.closeAllTSDB)
	db, err := i.getOrCreateTSDB(tenant, true)
	require.NoError(t, err)
	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	for n := range ownedTestSeries {
		require.NoError(t, appendOwnedTestSeries(db, ownedTestSeriesLabels(n)))
	}

	// Every series becomes a leftover, but memory is full.
	tenantLimit.IngestionTenantShardSize = ownedTestSmallShard
	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	err = appendOwnedTestSeries(db, ownedTestSeriesLabels(ownedTestSeries))
	require.ErrorIs(t, err, errMaxSeriesLimitReached)
}

// A tenant's TSDB closed for being idle and opened again starts with an empty
// tracker. Until the next refresh its ownership is unknown and every series
// counts; the refresh restores it without waiting for a ring change.
func TestOwnedSeries_ReopenedTenantIsJudgedOnTheNextRefresh(t *testing.T) {
	desc := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), ownedTestLayout)
	me := ownershipTestInstanceID(0, 0)
	r := newOwnershipTestRing(t, ownedTestZones, nil)
	r.UpdateDesc(desc)
	tenant := pickOwnedTestTenant(t, r, me)
	ranges := r.ShuffleShard(tenant, ownedTestLargeShard).(ring.ZonalOwnershipRing).ZonalOwnedRanges(me)

	tenantLimits := &staticTenantLimits{limits: map[string]*validation.Limits{tenant: {IngestionTenantShardSize: ownedTestLargeShard}}}
	i := newOwnedSeriesTestIngester(t, "", tenantLimits, &desc)
	t.Cleanup(i.closeAllTSDB)
	db, err := i.getOrCreateTSDB(tenant, true)
	require.NoError(t, err)
	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	require.NoError(t, appendOwnedTestSeries(db, ownedTestSeriesLabels(0)))

	// Close and reopen the tenant, with no ring change in between.
	i.closeAllTSDB()
	db, err = i.getOrCreateTSDB(tenant, true)
	require.NoError(t, err)
	expected := 0
	for n := range ownedTestSeries {
		require.NoError(t, appendOwnedTestSeries(db, ownedTestSeriesLabels(n)))
		if inRanges(ranges, client.ShardByAllLabels(tenant, ownedTestSeriesLabels(n))) {
			expected++
		}
	}
	require.Less(t, expected, ownedTestSeries)
	assert.Equal(t, int64(ownedTestSeries), db.ownedSeries.owned(), "unknown until the next refresh")

	i.ownershipRefresher.refresh(context.Background(), []string{tenant})
	assert.Equal(t, int64(expected), db.ownedSeries.owned())
}

package ring

import (
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// renewTokensForTest mimics Lifecycler.RenewTokens: it replaces the given ratio of the
// instance's tokens with random new ones and sets its renewed timestamp.
func renewTokensForTest(rnd *rand.Rand, desc *Desc, id string, ratio float64, now time.Time) {
	instance := desc.Ingesters[id]
	taken := map[uint32]struct{}{}
	for _, ing := range desc.Ingesters {
		for _, t := range ing.Tokens {
			taken[t] = struct{}{}
		}
	}

	tokens := slices.Clone(instance.Tokens)
	rnd.Shuffle(len(tokens), func(i, j int) { tokens[i], tokens[j] = tokens[j], tokens[i] })
	kept := tokens[int(float64(len(tokens))*ratio):]
	for len(kept) < len(instance.Tokens) {
		t := rnd.Uint32()
		if _, ok := taken[t]; ok {
			continue
		}
		taken[t] = struct{}{}
		kept = append(kept, t)
	}
	sort.Sort(Tokens(kept))

	instance.Tokens = kept
	instance.RenewedTimestamp = now.Unix()
	desc.Ingesters[id] = instance
}

func newRingForRenewedTest(t *testing.T, desc *Desc) *Ring {
	cfg := Config{
		HeartbeatTimeout:     time.Hour,
		ReplicationFactor:    3,
		ZoneAwarenessEnabled: true,
		SubringCacheDisabled: true,
	}
	r, err := NewWithStoreClientAndStrategy(cfg, testRingName, testRingKey, &MockClient{}, NewDefaultReplicationStrategy(), prometheus.NewRegistry(), log.NewNopLogger())
	require.NoError(t, err)
	r.updateRingState(desc.Clone().(*Desc))
	return r
}

func shardInstances(t *testing.T, r ReadRing) map[string]struct{} {
	rs, err := r.GetReplicationSetForOperation(Read)
	require.NoError(t, err)
	out := make(map[string]struct{}, len(rs.Instances))
	for _, ing := range rs.Instances {
		out[ing.Addr] = struct{}{}
	}
	return out
}

func newRenewedTestDesc(numZones, perZone int, registeredAt time.Time) *Desc {
	g := NewRandomTokenGenerator()
	desc := NewDesc()
	for z := range numZones {
		for i := range perZone {
			id := fmt.Sprintf("instance-%d-%d", z, i)
			zone := fmt.Sprintf("zone-%d", z)
			desc.Ingesters[id] = generateRingInstanceWithInfo(id, zone, g.GenerateTokens(desc, id, zone, 128, true, false), registeredAt)
		}
	}
	return desc
}

// After renewing the tokens of instances in every zone at once, each tenant's read subring
// must include every instance that holds its data: its write subring before the renewal
// and after it.
func TestRing_ShuffleShardWithLookback_RenewTokensInAllZones(t *testing.T) {
	const (
		numZones   = 3
		perZone    = 10
		shardSize  = 6
		numTenants = 500
		lookback   = time.Hour
	)

	for _, renewedPerZone := range []int{1, 3, perZone} {
		t.Run(fmt.Sprintf("renewed per zone = %d", renewedPerZone), func(t *testing.T) {
			seed := time.Now().UnixNano()
			t.Log("random generator seed:", seed)
			rnd := rand.New(rand.NewSource(seed))

			now := time.Now()
			desc := newRenewedTestDesc(numZones, perZone, now.Add(-2*lookback))

			tenants := make([]string, numTenants)
			for i := range tenants {
				tenants[i] = fmt.Sprintf("tenant-%d", i)
			}

			before := newRingForRenewedTest(t, desc)
			oldWrite := map[string]map[string]struct{}{}
			for _, tenant := range tenants {
				oldWrite[tenant] = shardInstances(t, before.ShuffleShard(tenant, shardSize))
			}

			var renewed []string
			for z := range numZones {
				for i := range renewedPerZone {
					id := fmt.Sprintf("instance-%d-%d", z, i)
					renewTokensForTest(rnd, desc, id, 0.5, now)
					renewed = append(renewed, id)
				}
			}
			after := newRingForRenewedTest(t, desc)

			withoutRenewed := desc.Clone().(*Desc)
			for id, ing := range withoutRenewed.Ingesters {
				ing.RenewedTimestamp = 0
				withoutRenewed.Ingesters[id] = ing
			}
			notRenewed := newRingForRenewedTest(t, withoutRenewed)
			missedWithoutRenewed := 0

			for _, tenant := range tenants {
				readWithoutRenewed := shardInstances(t, notRenewed.ShuffleShardWithLookback(tenant, shardSize, lookback, now))
				for id := range oldWrite[tenant] {
					if _, ok := readWithoutRenewed[id]; !ok {
						missedWithoutRenewed++
						break
					}
				}

				read := shardInstances(t, after.ShuffleShardWithLookback(tenant, shardSize, lookback, now))
				for id := range oldWrite[tenant] {
					assert.Contains(t, read, id, "tenant %s: instance holding data before the renewal", tenant)
				}
				for id := range shardInstances(t, after.ShuffleShard(tenant, shardSize)) {
					assert.Contains(t, read, id, "tenant %s: instance in the current write subring", tenant)
				}
				for _, id := range renewed {
					assert.Contains(t, read, id, "tenant %s: renewed instance", tenant)
				}
			}

			// Without the renewed timestamp, some tenants miss an instance holding their data,
			// so the assertions above depend on it.
			assert.Positive(t, missedWithoutRenewed)
		})
	}
}

func TestRing_ShuffleShardWithLookback_RenewedInstance(t *testing.T) {
	const (
		shardSize = 3
		lookback  = time.Hour
	)
	now := time.Now()
	desc := newRenewedTestDesc(3, 10, now.Add(-2*lookback))

	// instance-0-0 renewed within the lookback period. Only its renewed timestamp is set,
	// so it's the only reason for it to be in a subring it isn't picked for.
	ing := desc.Ingesters["instance-0-0"]
	ing.RenewedTimestamp = now.Add(-30 * time.Minute).Unix()
	desc.Ingesters["instance-0-0"] = ing

	r := newRingForRenewedTest(t, desc)
	unpicked := 0
	for i := range 200 {
		tenant := fmt.Sprintf("tenant-%d", i)
		assert.Contains(t, shardInstances(t, r.ShuffleShardWithLookback(tenant, shardSize, lookback, now)), "instance-0-0", tenant)

		// The write path ignores it.
		if _, ok := shardInstances(t, r.ShuffleShard(tenant, shardSize))["instance-0-0"]; !ok {
			unpicked++

			// Once the renewal is older than the lookback period, it's no longer included.
			assert.NotContains(t, shardInstances(t, r.ShuffleShardWithLookback(tenant, shardSize, lookback, now.Add(31*time.Minute))), "instance-0-0", tenant)
		}

		// The subring expires when the renewal leaves the lookback period.
		_, expiry := r.shuffleShard(tenant, shardSize, lookback, now, false)
		assert.Equal(t, now.Add(30*time.Minute).Unix(), expiry.Unix(), tenant)
	}
	assert.Positive(t, unpicked)
}

func TestDesc_RingCompare_RenewedTimestamp(t *testing.T) {
	a := &Desc{Ingesters: map[string]InstanceDesc{
		"ing1": {Addr: "addr1", Tokens: []uint32{1, 2, 3}},
	}}
	b := a.Clone().(*Desc)
	assert.Equal(t, Equal, a.RingCompare(b))

	ing := b.Ingesters["ing1"]
	ing.RenewedTimestamp = 10
	b.Ingesters["ing1"] = ing
	assert.Equal(t, Different, a.RingCompare(b))
}

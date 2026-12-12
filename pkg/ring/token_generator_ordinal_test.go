package ring

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const ordinalNumTokens = 512

var ordinalZones = []string{"zone-a", "zone-b", "zone-c"}

func ordinalID(zone string, n int) string {
	return fmt.Sprintf("ingester-%s-%d", zone, n)
}

func ordinalZone(id string) string {
	prefix, _, _ := instanceOrdinal(id)
	return strings.TrimSuffix(strings.TrimPrefix(prefix, "ingester-"), "-")
}

// ordinalIDs returns the IDs of the ordinals from first to last-1 of every zone.
func ordinalIDs(first, last int) []string {
	var ids []string
	for _, zone := range ordinalZones {
		for n := first; n < last; n++ {
			ids = append(ids, ordinalID(zone, n))
		}
	}
	return ids
}

// ordinalRing returns a ring with old instances per zone that joined one at a time.
func ordinalRing(t *testing.T, old int) *Desc {
	d := NewDesc()
	joinAll(t, d, ordinalIDs(0, old))
	return d
}

// joinAll lets the instances take their tokens in the given order and returns the tokens of each. An
// instance that is not in the ring registers when it takes its tokens.
func joinAll(t *testing.T, d *Desc, ids []string) map[string][]uint32 {
	g := NewMinimizeSpreadOrdinalTokenGenerator()
	tokens := map[string][]uint32{}
	for _, id := range ids {
		zone := ordinalZone(id)
		tokens[id] = g.GenerateTokens(d, id, zone, ordinalNumTokens, false, false)
		require.Len(t, tokens[id], ordinalNumTokens, id)
		d.AddIngester(id, id, zone, tokens[id], ACTIVE, time.Now())
	}
	requireUniqueTokens(t, d)
	return tokens
}

func requireUniqueTokens(t *testing.T, d *Desc) {
	all := d.GetTokens()
	require.Len(t, slices.Compact(slices.Clone(all)), len(all), "a token has two owners")
}

// maxShareError returns the largest relative difference between the part of its zone that an instance
// owns and an equal share.
func maxShareError(d *Desc) float64 {
	zones := map[string]*Desc{}
	for id, instance := range d.Ingesters {
		if zones[instance.Zone] == nil {
			zones[instance.Zone] = NewDesc()
		}
		zones[instance.Zone].Ingesters[id] = instance
	}
	maxErr := 0.0
	for _, zone := range zones {
		maxErr = max(maxErr, maxWriteOwnershipError(zone))
	}
	return maxErr
}

// joinOneByOne returns the tokens that the stock generator gives when each instance registers and takes
// its tokens after the ordinal below it.
func joinOneByOne(d *Desc, ids []string) map[string][]uint32 {
	serial := copyDescForRing(d)
	tokens := map[string][]uint32{}
	for _, id := range ids {
		zone := ordinalZone(id)
		serial.AddIngester(id, id, zone, []uint32{}, PENDING, time.Now())
		tokens[id] = NewMinimizeSpreadTokenGenerator().GenerateTokens(serial, id, zone, ordinalNumTokens, false, false)
		serial.AddIngester(id, id, zone, tokens[id], ACTIVE, time.Now())
	}
	return tokens
}

// A batch that joins in any order gets the tokens that the stock generator gives when the instances join
// one after the other in the order of the ordinals. Half of the batch is not in the ring yet when the
// first instance takes its tokens. In an empty zone the stock generator takes the first tokens at random,
// so there the test only checks that the batch gets the same tokens in any order.
func TestMinimizeSpreadOrdinalTokenGenerator_SameTokensAsJoiningOneByOne(t *testing.T) {
	for _, old := range []int{0, 10} {
		var expected map[string][]uint32
		for seed := range int64(4) {
			d, ids := ordinalRing(t, old), ordinalIDs(old, old+6)
			if expected == nil && old > 0 {
				expected = joinOneByOne(d, ids)
			}
			rnd := rand.New(rand.NewSource(seed))
			rnd.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			for _, id := range ids[:len(ids)/2] {
				d.AddIngester(id, id, ordinalZone(id), []uint32{}, PENDING, time.Now())
			}
			rnd.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			got := joinAll(t, d, ids)
			require.Less(t, maxShareError(d), 0.01)
			if expected == nil {
				expected = got
			}
			require.Equal(t, expected, got, "old %d, seed %d", old, seed)
		}
	}
}

// A scale-down that removes the highest ordinals leaves an even ring. The ordinals that come back take the
// tokens that they had, also when higher ordinals take theirs first.
func TestMinimizeSpreadOrdinalTokenGenerator_ScaleDownAndUp(t *testing.T) {
	const old, kept, added = 26, 20, 32
	d := ordinalRing(t, old)
	before := map[string][]uint32{}
	for _, id := range ordinalIDs(kept, old) {
		before[id] = d.Ingesters[id].Tokens
		delete(d.Ingesters, id)
	}
	require.Less(t, maxShareError(d), 0.01)

	ids := ordinalIDs(kept, added)
	slices.Reverse(ids)
	after := joinAll(t, d, ids)
	require.Less(t, maxShareError(d), 0.01)
	for id, tokens := range before {
		require.Equal(t, tokens, after[id], id)
	}
}

// An instance that lost some of its tokens takes new ones against every instance of its zone that has
// tokens. It does not wait for an instance that has none, where the stock generator takes random tokens.
func TestMinimizeSpreadOrdinalTokenGenerator_TakesMoreTokens(t *testing.T) {
	const old, zone = 10, "zone-a"
	d := ordinalRing(t, old)
	me, pending := ordinalID(zone, old/2), ordinalID(zone, old) // There are lower and higher ordinals with tokens.
	d.AddIngester(pending, pending, zone, []uint32{}, PENDING, time.Unix(0, 0))

	instance := d.Ingesters[me]
	instance.Tokens = slices.DeleteFunc(instance.Tokens, func(token uint32) bool { return token%2 == 0 })
	d.Ingesters[me] = instance
	tokens := NewMinimizeSpreadOrdinalTokenGenerator().GenerateTokens(d, me, zone, ordinalNumTokens-len(instance.Tokens), true, false)
	instance.Tokens = append(instance.Tokens, tokens...)
	slices.Sort(instance.Tokens)
	d.Ingesters[me] = instance

	require.Len(t, instance.Tokens, ordinalNumTokens)
	requireUniqueTokens(t, d)
	require.Less(t, maxShareError(d), 0.01)
}

// A renewal is not a join. An instance that renews some or all of its tokens does not get back the tokens
// that it gave up, and it places the new ones against every instance of its zone.
func TestMinimizeSpreadOrdinalTokenGenerator_RenewalTakesNewTokens(t *testing.T) {
	const id, zone = "ingester-0", "zone-a"
	g := NewMinimizeSpreadOrdinalTokenGenerator()
	d := NewDesc()
	d.AddIngester(id, id, zone, []uint32{}, ACTIVE, time.Now())
	tokens := g.GenerateTokens(d, id, zone, 8, true, false)
	for _, kept := range []int{4, 0} {
		d.AddIngester(id, id, zone, tokens[:kept], ACTIVE, time.Now())
		for _, token := range g.GenerateTokens(d, id, zone, 8-kept, true, true) {
			require.NotContains(t, tokens, token)
		}
	}

	d = ordinalRing(t, 3)
	lowest := ordinalID(zone, 0) // Every other instance of the zone is a higher ordinal.
	d.AddIngester(lowest, lowest, zone, []uint32{}, ACTIVE, time.Now())
	d.AddIngester(lowest, lowest, zone, g.GenerateTokens(d, lowest, zone, ordinalNumTokens, true, true), ACTIVE, time.Now())
	require.Less(t, maxShareError(d), 0.01)
}

func TestInstanceOrdinal(t *testing.T) {
	for id, expected := range map[string]int{"ingester-zone-a-12": 12, "ingester-0": 0} {
		prefix, n, ok := instanceOrdinal(id)
		require.True(t, ok, id)
		require.Equal(t, expected, n, id)
		require.Equal(t, id, fmt.Sprintf("%s%d", prefix, n))
	}
	for _, id := range []string{"", "12", "ingester12", "ingester-", "ingester-zone-a", "ingester-012", "ingester-+1", "ingester-1a", "ingester-12-p"} {
		_, _, ok := instanceOrdinal(id)
		require.False(t, ok, id)
	}
}

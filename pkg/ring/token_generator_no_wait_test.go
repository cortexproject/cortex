package ring

import (
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const noWaitNumTokens = 512

// The join-after period of the generators in these tests. With the order of the instance IDs, an
// instance is late when it registers lateRegistration seconds or more after a higher ordinal: half of
// the join-after period, rounded down.
const (
	noWaitJoinAfter  = 75 * time.Second
	lateRegistration = int64(37)
)

var noWaitZones = []string{"zone-a", "zone-b", "zone-c"}

func noWaitID(zone string, n int) string {
	return fmt.Sprintf("ingester-%s-%d", zone, n)
}

// noWaitRing returns a ring with old instances per zone that joined one at a time, and the IDs of a batch
// of instances per zone that registered and have no tokens. The batch registers two instances a second in
// a shuffled order, so the order of registration has ties and is not the order of the ordinals.
func noWaitRing(old, batch int, seed int64) (*Desc, []string) {
	d := NewDesc()
	g := NewMinimizeSpreadNoWaitTokenGenerator(false, noWaitJoinAfter)
	registered := time.Unix(1_700_000_000, 0)
	for n := range old {
		for _, zone := range noWaitZones {
			id := noWaitID(zone, n)
			registered = registered.Add(time.Second)
			d.AddIngester(id, id, zone, []uint32{}, ACTIVE, registered)
			d.AddIngester(id, id, zone, g.GenerateTokens(d, id, zone, noWaitNumTokens, true, false), ACTIVE, registered)
		}
	}
	registered = registered.Add(time.Hour)
	rnd := rand.New(rand.NewSource(seed))
	var ids []string
	for _, zone := range noWaitZones {
		for n, slot := range rnd.Perm(batch) {
			id := noWaitID(zone, old+n)
			d.AddIngester(id, id, zone, []uint32{}, PENDING, registered.Add(time.Duration(1+slot/2)*time.Second))
			ids = append(ids, id)
		}
	}
	return d, ids
}

// joinAll lets the instances take their tokens in the given order and returns the tokens of each.
func joinAll(t *testing.T, d *Desc, ids []string, order []int, byInstanceID bool) map[string][]uint32 {
	g := NewMinimizeSpreadNoWaitTokenGenerator(byInstanceID, noWaitJoinAfter)
	tokens := map[string][]uint32{}
	for _, n := range order {
		id := ids[n]
		instance := d.Ingesters[id]
		instance.Tokens = g.GenerateTokens(d, id, instance.Zone, noWaitNumTokens, false, false)
		require.Len(t, instance.Tokens, noWaitNumTokens, id)
		instance.State = ACTIVE
		d.Ingesters[id] = instance
		tokens[id] = instance.Tokens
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
// its tokens after the one before it in the join order.
func joinOneByOne(d *Desc, ids []string, byInstanceID bool) map[string][]uint32 {
	serial := copyDescForRing(d)
	for _, id := range ids {
		delete(serial.Ingesters, id)
	}
	tokens := map[string][]uint32{}
	for _, zone := range noWaitZones {
		inZone := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return d.Ingesters[id].Zone != zone })
		slices.SortFunc(inZone, newJoinOrder(d, zone, byInstanceID, lateRegistration).compare)
		for _, id := range inZone {
			instance := d.Ingesters[id]
			serial.Ingesters[id] = instance
			instance.Tokens = NewMinimizeSpreadTokenGenerator().GenerateTokens(serial, id, zone, noWaitNumTokens, false, false)
			serial.Ingesters[id] = instance
			tokens[id] = instance.Tokens
		}
	}
	return tokens
}

// A batch that joins in any order gets the tokens that the stock generator gives when the instances join
// one after the other. In an empty zone the stock generator takes the first tokens at random, so there the
// test only checks that the batch gets the same tokens in any order.
func TestMinimizeSpreadNoWaitTokenGenerator_SameTokensAsJoiningOneByOne(t *testing.T) {
	for _, old := range []int{0, 10} {
		for _, byInstanceID := range []bool{false, true} {
			var expected map[string][]uint32
			for seed := range int64(4) {
				d, ids := noWaitRing(old, 6, 7)
				if expected == nil && old > 0 {
					expected = joinOneByOne(d, ids, byInstanceID)
				}
				got := joinAll(t, d, ids, rand.New(rand.NewSource(seed)).Perm(len(ids)), byInstanceID)
				require.Less(t, maxShareError(d), 0.01)
				if expected == nil {
					expected = got
				}
				require.Equal(t, expected, got, "old %d, by instance ID %t, seed %d", old, byInstanceID, seed)
			}
		}
	}
}

// An instance that lost some of its tokens, as in a partial renewal, takes new ones without waiting, as if
// the instance ahead of it had all of its tokens.
func TestMinimizeSpreadNoWaitTokenGenerator_TakesMoreTokens(t *testing.T) {
	const old, zone = 10, "zone-a"
	d, _ := noWaitRing(old, 0, 1)
	g := NewMinimizeSpreadNoWaitTokenGenerator(true, noWaitJoinAfter)
	ahead, me, behind := noWaitID(zone, old), noWaitID(zone, old+1), noWaitID(zone, old+2)
	registered := time.Unix(1_700_001_000, 0)
	d.AddIngester(ahead, ahead, zone, []uint32{}, PENDING, registered)
	d.AddIngester(behind, behind, zone, []uint32{}, PENDING, registered) // The stock generator would wait for it.
	d.AddIngester(me, me, zone, []uint32{}, PENDING, registered.Add(time.Second))

	take := func(id string, numTokens int, renewal bool) {
		instance := d.Ingesters[id]
		tokens := g.GenerateTokens(d, id, zone, numTokens, renewal, renewal)
		require.Len(t, tokens, numTokens)
		instance.Tokens = append(instance.Tokens, tokens...)
		slices.Sort(instance.Tokens)
		instance.State = ACTIVE
		d.Ingesters[id] = instance
	}
	take(me, noWaitNumTokens, false)
	instance := d.Ingesters[me]
	instance.Tokens = slices.DeleteFunc(instance.Tokens, func(token uint32) bool { return token%2 == 0 })
	d.Ingesters[me] = instance
	take(me, noWaitNumTokens-len(instance.Tokens), true)
	take(ahead, noWaitNumTokens, false)
	take(behind, noWaitNumTokens, false)
	requireUniqueTokens(t, d)
	require.Less(t, maxShareError(d), 0.01)
}

// A renewal is not a join. An instance that renews some or all of its tokens does not get back the tokens
// that it gave up, and it places the new ones against every instance of its zone.
func TestMinimizeSpreadNoWaitTokenGenerator_RenewalTakesNewTokens(t *testing.T) {
	const id, zone = "ingester-0", "zone-a"
	g := NewMinimizeSpreadNoWaitTokenGenerator(false, noWaitJoinAfter)
	d := NewDesc()
	d.AddIngester(id, id, zone, []uint32{}, ACTIVE, time.Now())
	tokens := g.GenerateTokens(d, id, zone, 8, true, false)
	for _, kept := range []int{4, 0} {
		d.AddIngester(id, id, zone, tokens[:kept], ACTIVE, time.Now())
		for _, token := range g.GenerateTokens(d, id, zone, 8-kept, true, true) {
			require.NotContains(t, tokens, token)
		}
	}

	d, _ = noWaitRing(3, 0, 1)
	oldest := noWaitID(zone, 0) // Every other instance of the zone is behind it.
	d.AddIngester(oldest, oldest, zone, []uint32{}, ACTIVE, time.Unix(0, 0))
	d.AddIngester(oldest, oldest, zone, g.GenerateTokens(d, oldest, zone, noWaitNumTokens, true, true), ACTIVE, time.Unix(0, 0))
	require.Less(t, maxShareError(d), 0.01)
}

// An instance that is not in the ring, as when it starts with some of its tokens in a file, takes tokens
// as with the stock generator: against every instance of its zone, and at random in an empty zone.
func TestMinimizeSpreadNoWaitTokenGenerator_InstanceNotInRing(t *testing.T) {
	const zone = "zone-a"
	d, _ := noWaitRing(5, 0, 1)
	id := noWaitID(zone, 5)
	g := NewMinimizeSpreadNoWaitTokenGenerator(true, noWaitJoinAfter)
	require.NotEqual(t, g.GenerateTokens(NewDesc(), id, zone, 4, false, false), g.GenerateTokens(NewDesc(), id, zone, 4, false, false))

	d.AddIngester(id, id, zone, g.GenerateTokens(d, id, zone, noWaitNumTokens, false, false), ACTIVE, time.Now())
	require.Less(t, maxShareError(d), 0.01)
}

// A scale-down that removes the highest ordinals leaves an even ring with the order of the instance IDs,
// and a less even ring with the order of registration.
func TestMinimizeSpreadNoWaitTokenGenerator_OrderByInstanceIDKeepsBalanceAfterScaleDown(t *testing.T) {
	const old, batch, removed = 20, 12, 6
	errAfterScaleDown := func(byInstanceID bool) float64 {
		d, ids := noWaitRing(old, batch, 1)
		joinAll(t, d, ids, rand.New(rand.NewSource(1)).Perm(len(ids)), byInstanceID)
		for _, zone := range noWaitZones {
			for n := old + batch - removed; n < old+batch; n++ {
				delete(d.Ingesters, noWaitID(zone, n))
			}
		}
		return maxShareError(d)
	}
	byInstanceID := errAfterScaleDown(true)
	require.Less(t, byInstanceID, 0.02)
	require.Less(t, byInstanceID, errAfterScaleDown(false))
}

// A change from READONLY to ACTIVE gives an old instance a new registration time while the batch joins.
// With the order of the instance IDs, the old instance stays in front of the batch if that happens less
// than lateRegistration seconds after the batch registered, so the batch gets the same tokens.
func TestMinimizeSpreadNoWaitTokenGenerator_OrderByInstanceIDKeepsOrderAfterPromotion(t *testing.T) {
	const old, batch = 10, 8
	start, ids := noWaitRing(old, batch, 3)
	order := rand.New(rand.NewSource(3)).Perm(len(ids))
	expected := joinAll(t, copyDescForRing(start), ids, order, true)

	d := copyDescForRing(start)
	got := joinAll(t, d, ids, order[:len(order)/2], true)
	for _, zone := range noWaitZones {
		id := noWaitID(zone, old/2)
		promoted := d.Ingesters[id]
		promoted.RegisteredTimestamp = d.Ingesters[ids[0]].RegisteredTimestamp + lateRegistration/2
		d.Ingesters[id] = promoted
	}
	maps.Copy(got, joinAll(t, d, ids, order[len(order)/2:], true))
	require.Equal(t, expected, got)
}

// An instance that registers lateRegistration seconds after the higher ordinals goes behind them, because
// they took their tokens without seeing it. They get the same tokens with it and without it.
func TestMinimizeSpreadNoWaitTokenGenerator_OrderByInstanceIDLateInstance(t *testing.T) {
	const old, batch = 10, 6
	d, ids := noWaitRing(old, batch, 5)
	late := func(n int) bool { return n%batch == 0 } // The lowest ordinal of the batch in each zone.
	onTime := slices.DeleteFunc(rand.New(rand.NewSource(5)).Perm(len(ids)), late)

	withoutLate := copyDescForRing(d)
	for n, id := range ids {
		if late(n) {
			delete(withoutLate.Ingesters, id)
			instance := d.Ingesters[id]
			instance.RegisteredTimestamp += lateRegistration + batch
			d.Ingesters[id] = instance
		}
	}
	// With twice the join-after period the instance is not late, so the next ordinal takes other tokens.
	next := ids[1]
	longer := NewMinimizeSpreadNoWaitTokenGenerator(true, 2*noWaitJoinAfter).GenerateTokens(d, next, d.Ingesters[next].Zone, noWaitNumTokens, false, false)

	got := joinAll(t, d, ids, onTime, true)
	require.Equal(t, joinAll(t, withoutLate, ids, onTime, true), got)
	require.NotEqual(t, got[next], longer)
	joinAll(t, d, ids, []int{0, batch, 2 * batch}, true)
	require.Less(t, maxShareError(d), 0.01)
}

func TestJoinOrder(t *testing.T) {
	d := NewDesc()
	add := func(id string, after int64) {
		d.AddIngester(id, id, "zone-a", []uint32{}, PENDING, time.Unix(1_700_000_000+after, 0))
	}
	add("other-9", 0) // Another prefix, so its ordinal does not count for the others.
	add("ingester-7", 1)
	add("ingester-06", 2) // Padded, so it has no ordinal.
	add("ingester-5", 3)
	add("ingester-10", 3)                 // The same second as ingester-5: the ID breaks the tie in the order of registration.
	add("ingester-4", 2+lateRegistration) // One second short of late for ingester-5 and ingester-10.
	add("ingester-3", 3+lateRegistration) // Late for ingester-5, ingester-7 and ingester-10.
	add("ingester-2", 4+lateRegistration) // Late for them too, but not for ingester-3 and ingester-4.

	// The generator works out the late period from the join-after period.
	late := NewMinimizeSpreadNoWaitTokenGenerator(true, noWaitJoinAfter).(*MinimizeSpreadTokenGenerator).late
	sorted := func(byInstanceID bool) []string {
		ids := slices.Collect(maps.Keys(d.Ingesters))
		slices.SortFunc(ids, newJoinOrder(d, "zone-a", byInstanceID, late).compare)
		return ids
	}
	require.Equal(t, []string{"other-9", "ingester-7", "ingester-06", "ingester-10", "ingester-5", "ingester-4", "ingester-3", "ingester-2"}, sorted(false))
	require.Equal(t, []string{"other-9", "ingester-5", "ingester-7", "ingester-06", "ingester-4", "ingester-10", "ingester-2", "ingester-3"}, sorted(true))

	// With a join-after period of 3.9s the late period is 1s: only ingester-5 and ingester-10, in the same
	// second, go in the order of the ordinal.
	late = NewMinimizeSpreadNoWaitTokenGenerator(true, 3900*time.Millisecond).(*MinimizeSpreadTokenGenerator).late
	require.Equal(t, []string{"other-9", "ingester-7", "ingester-06", "ingester-5", "ingester-10", "ingester-4", "ingester-3", "ingester-2"}, sorted(true))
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

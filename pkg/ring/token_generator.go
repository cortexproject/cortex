package ring

import (
	"cmp"
	"container/heap"
	"hash/fnv"
	"maps"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	maxTokenValue = math.MaxUint32

	minimizeSpreadTokenStrategy = "minimize-spread"
	randomTokenStrategy         = "random"
)

var (
	supportedTokenStrategy = []string{strings.ToLower(randomTokenStrategy), strings.ToLower(minimizeSpreadTokenStrategy)}
)

type TokenGenerator interface {
	// GenerateTokens make numTokens unique random tokens, none of which clash
	// with takenTokens. Generated tokens are sorted.
	// GenerateTokens can return any number of token between 0 and numTokens if force is set to false.
	// If force is set to true, all tokens needs to be generated
	GenerateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool) []uint32
}

type RandomTokenGenerator struct {
	// seedFromID makes the tokens of a registered instance a function of its ID and the tokens in the
	// ring, so every instance works out the same tokens for it. A renewal (ignoreReadOnly) stays random.
	seedFromID bool
}

func NewRandomTokenGenerator() TokenGenerator {
	return &RandomTokenGenerator{}
}

func (g *RandomTokenGenerator) GenerateTokens(ring *Desc, id, _ string, numTokens int, _ bool, ignoreReadOnly bool) []uint32 {
	if numTokens <= 0 {
		return []uint32{}
	}

	takenTokens := ring.GetTokens()
	seed := time.Now().UnixNano()
	if _, registered := ring.Ingesters[id]; g.seedFromID && registered && !ignoreReadOnly {
		h := fnv.New64a()
		_, _ = h.Write([]byte(id))
		seed = int64(h.Sum64())
	}
	r := rand.New(rand.NewSource(seed))

	used := make(map[uint32]bool, len(takenTokens))
	for _, v := range takenTokens {
		used[v] = true
	}

	tokens := make([]uint32, 0, numTokens)
	for i := 0; i < numTokens; {
		candidate := r.Uint32()
		if used[candidate] {
			continue
		}
		used[candidate] = true
		tokens = append(tokens, candidate)
		i++
	}

	// Ensure returned tokens are sorted.
	slices.Sort(tokens)

	return tokens
}

type MinimizeSpreadTokenGenerator struct {
	innerGenerator TokenGenerator

	// See NewMinimizeSpreadNoWaitTokenGenerator.
	noWait            bool
	orderByInstanceID bool
	late              int64
}

func NewMinimizeSpreadTokenGenerator() TokenGenerator {
	return &MinimizeSpreadTokenGenerator{
		innerGenerator: NewRandomTokenGenerator(),
	}
}

// NewMinimizeSpreadNoWaitTokenGenerator returns a minimize spread generator that never asks an instance
// to wait. An instance first works out the tokens of the instances of its zone that are ahead of it and
// have none, and then its own, so taking tokens costs one generation for each of those instances. Every
// instance works out the same tokens for the same instance, so the instances get the tokens that they
// would get by joining one after the other, unless another zone takes one of those tokens in between.
// With orderByInstanceID, the order is by ordinal instead of by registration (see newJoinOrder).
//
// An instance takes its tokens joinAfter after it registers, or later. With orderByInstanceID, an
// instance whose registration time is half of joinAfter or more after that of a higher ordinal goes
// behind it, because the higher ordinal may take its tokens before it sees that registration. The half
// is in whole seconds, rounded down, as the registration times are. The registration of a lower ordinal
// then has the other half of joinAfter or more to reach the higher one. With a joinAfter under 4s, only
// the instances of the same second go in the order of the ordinal, and under 2s a registration has
// joinAfter less 1s, as without orderByInstanceID.
//
// This needs three things. The instances that join together use this generator with the same order, the
// same joinAfter and the same number of tokens. An instance sees every instance ahead of it when it
// takes its tokens, for which LifecyclerConfig.Validate requires a join-after period. And the instances
// of the zone that have tokens are ahead of the ones that join and stay as they are until those have
// their tokens: none leaves the ring, changes its tokens, or gets a new registration time, as a change
// from READONLY to ACTIVE gives it.
func NewMinimizeSpreadNoWaitTokenGenerator(orderByInstanceID bool, joinAfter time.Duration) TokenGenerator {
	return &MinimizeSpreadTokenGenerator{
		innerGenerator:    &RandomTokenGenerator{seedFromID: true},
		noWait:            true,
		orderByInstanceID: orderByInstanceID,
		late:              int64(joinAfter / (2 * time.Second)),
	}
}

// GenerateTokens try to place nearly generated tokens on the optimal position given the existing ingesters in the ring.
// In order to do so, order all the existing ingester on the ring based on its ownership (by az), and start to create
// new tokens in order to balance out the ownership amongst all ingesters.
func (g *MinimizeSpreadTokenGenerator) GenerateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool) []uint32 {
	if numTokens <= 0 {
		return []uint32{}
	}
	if !g.noWait {
		return g.generateTokens(ring, id, zone, numTokens, force, ignoreReadOnly, nil)
	}

	// With noWait, first work out the tokens of the instances ahead of id that have none, in the join
	// order. Each one takes all its tokens in one call, as it does when it joins.
	order := newJoinOrder(ring, zone, g.orderByInstanceID, g.late)
	var tokenless []string
	for i, instance := range ring.Ingesters {
		if instance.Zone == zone && len(instance.Tokens) == 0 && order.before(i, id) {
			tokenless = append(tokenless, i)
		}
	}
	slices.SortFunc(tokenless, order.compare)
	total := numTokens + len(ring.Ingesters[id].Tokens)
	ring = &Desc{Ingesters: maps.Clone(ring.Ingesters)}
	for _, a := range tokenless {
		ahead := ring.Ingesters[a]
		ahead.Tokens = g.generateTokens(ring, a, zone, total, false, false, order)
		ring.Ingesters[a] = ahead
	}
	return g.generateTokens(ring, id, zone, numTokens, force, ignoreReadOnly, order)
}

// generateTokens takes the tokens of id from the ring as it is. With noWait, an instance that joins
// places its tokens against the instances ahead of it only, so its tokens do not depend on when it reads
// the ring. The tokens of the instances behind it still count as used. A renewal (ignoreReadOnly) is not
// a join.
func (g *MinimizeSpreadTokenGenerator) generateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool, order joinOrder) []uint32 {
	me, registered := ring.Ingesters[id]
	first := g.noWait && !ignoreReadOnly && registered && len(me.Tokens) == 0

	r := make([]uint32, 0, numTokens)
	usedTokens := map[uint32]string{}
	instanceTokens := make([][]uint32, 0, len(ring.Ingesters))
	tokensPerInstanceWithDistance := map[string]*totalTokenPerInstance{}

	for i, instance := range ring.GetIngesters() {
		for _, token := range instance.Tokens {
			usedTokens[token] = i
		}

		// Only take in consideration tokens from instances in the same AZ
		if instance.Zone != zone {
			continue
		}

		// When renewing (ignoreReadOnly) skip READONLY instances so the active instances rebalance; keep the current instance. Initial assignment passes false so READONLY warm-start instances still balance against each other.
		if ignoreReadOnly && instance.State == READONLY && i != id {
			continue
		}

		if first && !order.before(i, id) {
			continue
		}

		instanceTokens = append(instanceTokens, instance.Tokens)

		// Do not add the current instance on the tokensPerInstanceWithDistance map as it will be used to create the heap
		// to calculate from what instance we should take ownership
		if i != id {
			// With noWait, the instances ahead have their tokens, so one without tokens is behind.
			if g.noWait && len(instance.Tokens) == 0 {
				continue
			}

			tokensPerInstanceWithDistance[i] = &totalTokenPerInstance{id: i, zone: instance.Zone}

			if len(instance.Tokens) == 0 {
				// If there is more than one ingester with no tokens, use MinimizeSpread only for the first registered ingester.
				// In case of a tie, use the ingester ID as a tiebreaker.
				if instance.RegisteredTimestamp < ring.Ingesters[id].RegisteredTimestamp ||
					(instance.RegisteredTimestamp == ring.Ingesters[id].RegisteredTimestamp && i < id) {
					if force {
						return g.innerGenerator.GenerateTokens(ring, id, zone, numTokens, true, ignoreReadOnly)
					} else {
						return make([]uint32, 0)
					}
				}

				continue
			}
		}
	}

	zonalTokens := MergeTokens(instanceTokens)
	currentInstance := &totalTokenPerInstance{id: id, zone: zone}

	// If we don't have tokens to split, lets create the tokens randomly
	if len(zonalTokens) == 0 {
		return g.innerGenerator.GenerateTokens(ring, id, zone, numTokens, true, ignoreReadOnly)
	}

	// Populate the map tokensPerInstanceWithDistance with the tokens and total distance of each ingester.
	// This map will be later on used to create the heap in order to take tokens from the ingesters with most distance
	for i := 1; i <= len(zonalTokens); i++ {
		index := i % len(zonalTokens)
		if tokenInstanceId, ok := usedTokens[zonalTokens[index]]; ok && tokenInstanceId != id {
			instanceDistance, ok := tokensPerInstanceWithDistance[tokenInstanceId]
			if !ok {
				continue // Same token is shared to an ingester in different zone, skip
			}

			instanceDistance.tokens = append(instanceDistance.tokens, &tokenDistanceEntry{
				token:    zonalTokens[index],
				prev:     zonalTokens[i-1],
				distance: tokenDistance(zonalTokens[i-1], zonalTokens[index]),
			})
			instanceDistance.totalDistance += tokenDistance(zonalTokens[i-1], zonalTokens[index])
		} else if tokenInstanceId == id {
			// If the token is owned by the current instance, lets calculate the current distance
			currentInstance.tokens = append(currentInstance.tokens, &tokenDistanceEntry{
				token:    zonalTokens[index],
				prev:     zonalTokens[i-1],
				distance: tokenDistance(zonalTokens[i-1], zonalTokens[index]),
			})
			currentInstance.totalDistance += tokenDistance(zonalTokens[i-1], zonalTokens[index])
		}
	}

	distancesHeap := &tokenDistanceHeap{}

	for _, perInstance := range tokensPerInstanceWithDistance {
		// Don't add ingesters with no tokens to the heap
		if len(perInstance.tokens) == 0 {
			continue
		}
		sort.Slice(perInstance.tokens, func(i, j int) bool {
			return perInstance.tokens[i].distance > perInstance.tokens[j].distance
		})
		*distancesHeap = append(*distancesHeap, perInstance)
	}

	heap.Init(distancesHeap)

	expectedOwnership := float64(1) / (float64(len(tokensPerInstanceWithDistance) + 1))
	expectedOwnershipDistance := int64(expectedOwnership * maxTokenValue)

	for len(r) < numTokens {
		// If we don't have ingesters to take ownership or if the ownership was already completed we should fallback to
		// back fill the remaining tokens using the random algorithm
		if len(*distancesHeap) == 0 || currentInstance.totalDistance > expectedOwnershipDistance {
			r = append(r, g.innerGenerator.GenerateTokens(ring, id, zone, numTokens-len(r), true, ignoreReadOnly)...)
			break
		}

		// Calculating the expected distance per step taking in consideration the tokens already created
		expectedDistanceStep := (expectedOwnershipDistance - currentInstance.totalDistance) / int64(numTokens-len(r))

		m := heap.Pop(distancesHeap).(*totalTokenPerInstance)

		i := findFirst(len(m.tokens), func(x int) bool {
			return m.tokens[x].distance > expectedDistanceStep
		})

		if i >= len(m.tokens) {
			i = 0
		}
		tokenToSplit := m.tokens[i]
		m.tokens = append(m.tokens[:i], m.tokens[i+1:]...)

		if tokenToSplit.distance < expectedDistanceStep {
			expectedDistanceStep = tokenToSplit.distance - 1
		}

		var newToken uint32
		if int64(tokenToSplit.prev)+expectedDistanceStep > maxTokenValue {
			newToken = uint32(int64(tokenToSplit.prev) + expectedDistanceStep - maxTokenValue)
		} else {
			newToken = uint32(int64(tokenToSplit.prev) + expectedDistanceStep)
		}

		// If we hit a token we don't expect (e.g. readonly ingester), find the next available slot
		for _, taken := usedTokens[newToken]; taken && newToken != tokenToSplit.token; _, taken = usedTokens[newToken] {
			newToken++
		}

		if _, ok := usedTokens[newToken]; !ok {
			usedTokens[newToken] = id
			r = append(r, newToken)

			m.totalDistance -= tokenDistance(tokenToSplit.prev, newToken)
			tokenToSplit.distance -= tokenDistance(tokenToSplit.prev, newToken)

			currentInstance.tokens = append(currentInstance.tokens, &tokenDistanceEntry{
				token:    newToken,
				prev:     tokenToSplit.prev,
				distance: tokenDistance(tokenToSplit.prev, newToken),
			})

			if m.id != id {
				currentInstance.totalDistance += tokenDistance(tokenToSplit.prev, newToken)
			}

			// We can split this token more times
			if tokenToSplit.distance > expectedDistanceStep {
				tokenToSplit.prev = newToken
				m.tokens = append(m.tokens, tokenToSplit)
			}
		}

		if len(m.tokens) > 0 {
			heap.Push(distancesHeap, m)
		}
	}

	slices.Sort(r)

	return r
}

type tokenDistanceEntry struct {
	token, prev uint32
	distance    int64
}

type totalTokenPerInstance struct {
	id            string
	zone          string
	tokens        []*tokenDistanceEntry
	totalDistance int64
}

type tokenDistanceHeap []*totalTokenPerInstance

func (t tokenDistanceHeap) Len() int {
	return len(t)
}

func (t tokenDistanceHeap) Less(i, j int) bool {
	if t[i].totalDistance != t[j].totalDistance {
		return t[i].totalDistance > t[j].totalDistance
	}
	// The instance ID breaks a tie, so the result does not depend on the order of a map iteration.
	return t[i].id < t[j].id
}

func (t tokenDistanceHeap) Swap(i, j int) {
	t[i], t[j] = t[j], t[i]
}

func (t *tokenDistanceHeap) Push(x any) {
	*t = append(*t, x.(*totalTokenPerInstance))
}

func (t *tokenDistanceHeap) Pop() any {
	old := *t
	n := len(old)
	x := old[n-1]
	*t = old[0 : n-1]
	return x
}

// tokenDistance returns the distance between the given tokens from and to.
// The distance between a token and itself is the whole ring, i.e., math.MaxUint32 + 1.
func tokenDistance(from, to uint32) int64 {
	if from < to {
		return int64(to - from)
	}
	// the trailing +1 is needed to ensure that token 0 is counted
	return maxTokenValue - int64(from) + int64(to) + 1
}

func findFirst(n int, f func(int) bool) int {
	for i := range n {
		if f(i) {
			return i
		}
	}
	return n
}

// joinOrder holds the sort key of each instance of a zone. The instances take their tokens in key order.
type joinOrder map[string]orderKey

type orderKey struct {
	time  int64
	group string
	num   int
}

// newJoinOrder orders the instances of a zone by their registration, and the instance ID breaks a tie.
//
// With byInstanceID, the instances whose IDs share a prefix and end in an ordinal, such as the pods of a
// StatefulSet, go in the order of the ordinal. The time of an instance is the earliest registration among
// its own and those of the higher ordinals that registered less than late seconds before it. The
// instances go in the order of this time, and of the ordinal within the same time.
func newJoinOrder(ring *Desc, zone string, byInstanceID bool, late int64) joinOrder {
	order := joinOrder{}
	for id, instance := range ring.Ingesters {
		if instance.Zone != zone {
			continue
		}
		key := orderKey{time: instance.RegisteredTimestamp, group: id, num: -1}
		if prefix, num, ok := instanceOrdinal(id); byInstanceID && ok {
			key.group, key.num = prefix, num
		}
		order[id] = key
	}
	if !byInstanceID {
		return order
	}
	for id, key := range order {
		registered := ring.Ingesters[id].RegisteredTimestamp
		for other, higher := range order {
			earlier := ring.Ingesters[other].RegisteredTimestamp
			if higher.group == key.group && higher.num > key.num && registered-earlier < late {
				key.time = min(key.time, earlier)
			}
		}
		order[id] = key
	}
	return order
}

func (o joinOrder) compare(a, b string) int {
	ka, kb := o[a], o[b]
	return cmp.Or(cmp.Compare(ka.time, kb.time), cmp.Compare(ka.group, kb.group), cmp.Compare(ka.num, kb.num))
}

// before returns true if the instance a takes its tokens before the instance b.
func (o joinOrder) before(a, b string) bool {
	return o.compare(a, b) < 0
}

// instanceOrdinal splits an ID such as "ingester-zone-a-12" into the prefix "ingester-zone-a-" and the
// ordinal 12. The ordinal is the digits after the last "-", without a sign or padding.
func instanceOrdinal(id string) (string, int, bool) {
	i := strings.LastIndexByte(id, '-')
	text := id[i+1:]
	n, err := strconv.Atoi(text)
	// Atoi also accepts a sign and padding, which Itoa does not write back.
	if i < 0 || err != nil || strconv.Itoa(n) != text {
		return "", 0, false
	}
	return id[:i+1], n, true
}

package ring

import (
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

	minimizeSpreadTokenStrategy        = "minimize-spread"
	minimizeSpreadOrdinalTokenStrategy = "minimize-spread-ordinal"
	randomTokenStrategy                = "random"

	// zoneStride is the distance between two tokens that a zone may take, see zoneOffset. It is small against
	// the distance between two tokens that a zone has (8,192 with 1,024 instances of 512 tokens), so the
	// spread stays even.
	zoneStride = 256
)

var (
	supportedTokenStrategy = []string{strings.ToLower(randomTokenStrategy), strings.ToLower(minimizeSpreadTokenStrategy), strings.ToLower(minimizeSpreadOrdinalTokenStrategy)}
)

type TokenGenerator interface {
	// GenerateTokens make numTokens unique random tokens, none of which clash
	// with takenTokens. Generated tokens are sorted.
	// GenerateTokens can return any number of token between 0 and numTokens if force is set to false.
	// If force is set to true, all tokens needs to be generated
	GenerateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool) []uint32
}

type RandomTokenGenerator struct {
	// seedFromID makes the tokens of an instance a function of its ID and the tokens in the ring, so
	// every instance works out the same tokens for it. A renewal (ignoreReadOnly) stays random. Both take
	// only tokens of the zone, see zoneOffset.
	seedFromID bool
}

func NewRandomTokenGenerator() TokenGenerator {
	return &RandomTokenGenerator{}
}

func (g *RandomTokenGenerator) GenerateTokens(ring *Desc, id, zone string, numTokens int, _ bool, ignoreReadOnly bool) []uint32 {
	if numTokens <= 0 {
		return []uint32{}
	}

	takenTokens := ring.GetTokens()
	seed := time.Now().UnixNano()
	if g.seedFromID && !ignoreReadOnly {
		h := fnv.New64a()
		_, _ = h.Write([]byte(id))
		seed = int64(h.Sum64())
	}
	r := rand.New(rand.NewSource(seed))

	used := make(map[uint32]bool, len(takenTokens))
	for _, v := range takenTokens {
		used[v] = true
	}

	stride, offset := uint32(1), uint32(0)
	if g.seedFromID {
		stride, offset = zoneStride, zoneOffset(zone)
	}

	tokens := make([]uint32, 0, numTokens)
	for i := 0; i < numTokens; {
		candidate := r.Uint32()
		candidate -= (candidate - offset) % stride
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

// zoneOffset returns the offset of a zone. An instance that joins with the ordinal strategy takes only every
// zoneStride-th token, from the offset of its zone. Instances of two zones that join at the same time do not
// see each other, and with different offsets they still cannot take the same token. Names of the same length
// that differ in one character, such as us-east-1a and us-east-1b, always have different offsets. Two other
// names have the same one in about 1 of zoneStride cases, and their zones can then share tokens and be uneven.
func zoneOffset(zone string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(zone))
	return h.Sum32() % zoneStride
}

type MinimizeSpreadTokenGenerator struct {
	innerGenerator TokenGenerator

	// See NewMinimizeSpreadOrdinalTokenGenerator.
	byOrdinal bool
}

func NewMinimizeSpreadTokenGenerator() TokenGenerator {
	return &MinimizeSpreadTokenGenerator{
		innerGenerator: NewRandomTokenGenerator(),
	}
}

// NewMinimizeSpreadOrdinalTokenGenerator returns a minimize spread generator that never asks an instance
// to wait. It is for instances whose IDs differ only in the ordinal at the end, such as the pods of a
// StatefulSet. An instance that joins first works out the tokens of every lower ordinal that has none,
// whether that instance is in the ring or not, and then its own. It places each of them against the
// lower ordinals only. The tokens of an instance then do not depend on when it joins, and every instance
// works out the same tokens for it. The instances can join at the same time and in any order, and they
// get the tokens that they would get by joining one after the other in the order of the ordinals.
// Taking tokens costs one generation for each lower ordinal without tokens. Each zone takes tokens of its
// own, so instances of different zones can join at the same time too, see zoneOffset.
//
// This needs three things. The instances of a zone differ only in the ordinal, and the ordinals start at
// 0 and have no gaps: the others leave room for a lower ordinal that never joins. They all use this
// generator with the same number of tokens. And an instance that has tokens keeps them while others join.
func NewMinimizeSpreadOrdinalTokenGenerator() TokenGenerator {
	return &MinimizeSpreadTokenGenerator{
		innerGenerator: &RandomTokenGenerator{seedFromID: true},
		byOrdinal:      true,
	}
}

// GenerateTokens try to place nearly generated tokens on the optimal position given the existing ingesters in the ring.
// In order to do so, order all the existing ingester on the ring based on its ownership (by az), and start to create
// new tokens in order to balance out the ownership amongst all ingesters.
func (g *MinimizeSpreadTokenGenerator) GenerateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool) []uint32 {
	if numTokens <= 0 {
		return []uint32{}
	}

	// With byOrdinal, an instance without tokens joins. A renewal (ignoreReadOnly) and an instance that
	// takes more tokens use the ring as it is.
	join := g.byOrdinal && !ignoreReadOnly && len(ring.Ingesters[id].Tokens) == 0
	if prefix, ordinal, ok := instanceOrdinal(id); join && ok {
		// Work out the tokens of each lower ordinal that has none, lowest first, on a copy of the ring.
		ingesters := make(map[string]InstanceDesc, len(ring.Ingesters))
		maps.Copy(ingesters, ring.Ingesters)
		ring = &Desc{Ingesters: ingesters}
		for n := range ordinal {
			lower := prefix + strconv.Itoa(n)
			instance := ingesters[lower]
			if len(instance.Tokens) > 0 {
				continue
			}
			instance.Zone = zone
			instance.Tokens = g.generateTokens(ring, lower, zone, numTokens, false, false, true)
			ingesters[lower] = instance
		}
	}
	return g.generateTokens(ring, id, zone, numTokens, force, ignoreReadOnly, join)
}

// generateTokens takes the tokens of id from the ring as it is. An instance that joins (see
// NewMinimizeSpreadOrdinalTokenGenerator) places its tokens against the lower ordinals only, so its tokens
// do not depend on which higher ordinals have theirs already. Those tokens still count as used.
func (g *MinimizeSpreadTokenGenerator) generateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool, join bool) []uint32 {
	prefix, ordinal, _ := instanceOrdinal(id)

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

		if p, n, ok := instanceOrdinal(i); join && ok && p == prefix && n > ordinal {
			continue
		}

		instanceTokens = append(instanceTokens, instance.Tokens)

		// Do not add the current instance on the tokensPerInstanceWithDistance map as it will be used to create the heap
		// to calculate from what instance we should take ownership
		if i != id {
			// With byOrdinal, no instance waits for one without tokens.
			if g.byOrdinal && len(instance.Tokens) == 0 {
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

	offset := uint32(0)
	if g.byOrdinal {
		offset = zoneOffset(zone)
	}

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

		// With byOrdinal, move down to a token of the zone. A smaller step has no room for that: an instance
		// that renews a few tokens can be that close to its share.
		stride := uint32(1)
		if g.byOrdinal && expectedDistanceStep >= zoneStride {
			stride = zoneStride
			newToken -= (newToken - offset) % stride
		}

		// If we hit a token we don't expect (e.g. readonly ingester), find the next available slot
		for _, taken := usedTokens[newToken]; taken && newToken != tokenToSplit.token; _, taken = usedTokens[newToken] {
			newToken += stride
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

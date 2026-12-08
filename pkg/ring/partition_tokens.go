// Some of the code in this file was adapted from github.com/grafana/dskit, files
// ring/spread_minimizing_token_generator.go and ring/ownership_priority_queue.go
// at module version v0.0.0-20261028011436-73f7c7c8d3ac (Apache-2.0), reduced to
// the single-zone path a partition needs.

package ring

import (
	"container/heap"
	"fmt"
	"math"
	"slices"
)

const (
	// Tokens owned by each partition. A partition's tokens are placed by
	// replaying every lower index at this count, so it is fixed once partitions
	// exist.
	partitionTokenCount = 512

	// Size of the token space.
	partitionTokenSpace = math.MaxUint32 + 1

	// Every partition token is a multiple of this value: the placement
	// arithmetic needs both bounds of a range congruent modulo it. Changing it
	// would move every token, so it is fixed once shipped.
	partitionTokenAlignment = 8

	// Highest index a partition may have. An index's tokens are found by
	// replaying every lower index, so this bounds the time and memory one call
	// can take. Raising it changes no tokens.
	maxPartitionIndex = 9_999
)

// GeneratePartitionTokens returns the tokens owned by the partition with the
// given index, sorted ascending.
//
// The result is a pure function of the index: it does not depend on how many
// partitions exist, so it is computed once when a partition is created and
// stored from then on. Each index spreads its tokens so that partitions 0 to
// index all own a near-equal share of the space.
//
// Changing this algorithm would place new partitions without knowing where the
// stored tokens of existing ones came from, so it is fixed once shipped.
func GeneratePartitionTokens(index int) (Tokens, error) {
	if index < 0 || index > maxPartitionIndex {
		return nil, fmt.Errorf("partition index out of range: %d", index)
	}

	tokensByIndex, err := partitionTokensByIndex(index)
	if err != nil {
		return nil, err
	}

	tokens := tokensByIndex[index]
	slices.Sort(tokens)
	return tokens, nil
}

// partitionFirstTokens returns the tokens of partition 0, evenly spaced across
// the token space at a multiple of partitionTokenAlignment.
func partitionFirstTokens() Tokens {
	distance := (partitionTokenSpace / partitionTokenCount / partitionTokenAlignment) * partitionTokenAlignment

	tokens := make(Tokens, 0, partitionTokenCount)
	for i := range partitionTokenCount {
		tokens = append(tokens, uint32(i*distance))
	}
	return tokens
}

// partitionTokensByIndex returns the tokens of every partition from 0 to index,
// unsorted. Each partition after the first takes tokens from whichever existing
// partition owns the most, which is what keeps every share near-equal.
func partitionTokensByIndex(index int) (map[int]Tokens, error) {
	firstTokens := partitionFirstTokens()

	tokensByIndex := make(map[int]Tokens, index+1)
	tokensByIndex[0] = firstTokens
	if index == 0 {
		return tokensByIndex, nil
	}

	// One queue of ranges per partition, highest ownership first.
	rangeQueues := make([]partitionTokenHeap[partitionTokenRange], index)

	firstQueue := newPartitionTokenHeap[partitionTokenRange](partitionTokenCount)
	prev := len(firstTokens) - 1
	firstOwnership := 0.0
	for i, token := range firstTokens {
		firstOwnership += float64(tokenDistance(firstTokens[prev], token))
		heap.Push(&firstQueue, newPartitionTokenRangeOwnership(token, firstTokens[prev]))
		prev = i
	}
	rangeQueues[0] = firstQueue

	// Queue of partitions, highest ownership first.
	partitionQueue := newPartitionTokenHeap[partitionTokenOwner](index)
	heap.Push(&partitionQueue, newPartitionTokenOwnerOwnership(0, firstOwnership))

	// Partitions whose widest range is too narrow to split again at the current
	// target. They go back on the queue each round.
	skipped := make([]partitionTokenOwnership[partitionTokenOwner], 0, index)

	for i := 1; i <= index; i++ {
		optimalOwnership := float64(partitionTokenSpace) / float64(i+1)
		currentOwnership := 0.0
		added := 0
		skipped = skipped[:0]

		tokens := make(Tokens, 0, partitionTokenCount)
		newQueue := newPartitionTokenHeap[partitionTokenRange](partitionTokenCount)

		for added < partitionTokenCount {
			targetOwnership := partitionOptimalTokenOwnership(optimalOwnership, currentOwnership, uint32(partitionTokenCount-added))

			widestPartition := partitionQueue.Peek()
			if widestPartition == nil || widestPartition.ownership <= float64(targetOwnership) {
				return nil, fmt.Errorf("unable to add token %d of partition %d: no partition can give up ownership %d", added+1, i, targetOwnership)
			}

			rangeQueue := &rangeQueues[widestPartition.item.index]
			widestRange := rangeQueue.Peek()
			if widestRange.ownership <= float64(targetOwnership) {
				skipped = append(skipped, heap.Pop(&partitionQueue).(partitionTokenOwnership[partitionTokenOwner]))
				continue
			}

			newToken, err := partitionCalculateNewToken(widestRange.item, targetOwnership)
			if err != nil {
				return nil, fmt.Errorf("unable to add token %d of partition %d: %w", added+1, i, err)
			}
			tokens = append(tokens, newToken)
			heap.Push(&newQueue, newPartitionTokenRangeOwnership(newToken, widestRange.item.prevToken))

			// The new token splits the widest range, so both the range and the
			// partition that owned it lose the part now owned here.
			oldOwnership := widestRange.ownership
			newOwnership := float64(tokenDistance(newToken, widestRange.item.token))
			currentOwnership += oldOwnership - newOwnership

			widestRange.item.prevToken = newToken
			widestRange.ownership = newOwnership
			heap.Fix(rangeQueue, 0)

			widestPartition.ownership = widestPartition.ownership - oldOwnership + newOwnership
			heap.Fix(&partitionQueue, 0)

			added++
		}

		tokensByIndex[i] = tokens
		if i == index {
			return tokensByIndex, nil
		}

		for _, s := range skipped {
			heap.Push(&partitionQueue, s)
		}
		rangeQueues[i] = newQueue
		heap.Push(&partitionQueue, newPartitionTokenOwnerOwnership(i, currentOwnership))
	}

	return tokensByIndex, nil
}

// partitionCalculateNewToken returns the token that splits the given range so
// that the new token owns targetOwnership of it. It assumes both bounds of the
// range are congruent modulo partitionTokenAlignment.
func partitionCalculateNewToken(rng partitionTokenRange, targetOwnership uint32) (uint32, error) {
	if targetOwnership < partitionTokenAlignment || targetOwnership%partitionTokenAlignment != 0 {
		return 0, fmt.Errorf("ownership %d must be a positive multiple of %d", targetOwnership, partitionTokenAlignment)
	}
	if rng.prevToken%partitionTokenAlignment != rng.token%partitionTokenAlignment {
		return 0, fmt.Errorf("bounds %d and %d must be congruent modulo %d", rng.prevToken, rng.token, partitionTokenAlignment)
	}
	if ownership := tokenDistance(rng.prevToken, rng.token); ownership <= int64(targetOwnership) {
		return 0, fmt.Errorf("range %d to %d spans %d, too narrow for ownership %d", rng.prevToken, rng.token, ownership, targetOwnership)
	}

	highestToken := uint32((partitionTokenSpace/partitionTokenAlignment - 1) * partitionTokenAlignment)
	if offset := highestToken - rng.prevToken; offset < targetOwnership {
		// The new token wraps past the end of the token space. Defensive: no
		// range crosses the end while partition 0 holds token 0.
		return targetOwnership - offset, nil
	}
	return rng.prevToken + targetOwnership, nil
}

// partitionOptimalTokenOwnership returns how much of the token space the next
// token should own, given how much the partition owns so far and how many of its
// tokens are still to be placed.
func partitionOptimalTokenOwnership(optimalOwnership, currentOwnership float64, remainingTokens uint32) uint32 {
	target := uint32(optimalOwnership-currentOwnership) / remainingTokens
	return (target / partitionTokenAlignment) * partitionTokenAlignment
}

// partitionTokenItem is an entry in a partitionTokenHeap. key breaks ownership
// ties so equal inputs always give equal output.
type partitionTokenItem interface {
	key() int
}

// partitionTokenOwner is a partition, identified by its index.
type partitionTokenOwner struct {
	index int
}

func (o partitionTokenOwner) key() int {
	return o.index
}

// partitionTokenRange is the span a token owns: everything above prevToken up to
// and including token.
type partitionTokenRange struct {
	token     uint32
	prevToken uint32
}

func (r partitionTokenRange) key() int {
	return int(r.token)
}

type partitionTokenOwnership[T partitionTokenItem] struct {
	item      T
	ownership float64
}

func newPartitionTokenRangeOwnership(token, prevToken uint32) partitionTokenOwnership[partitionTokenRange] {
	return partitionTokenOwnership[partitionTokenRange]{
		ownership: float64(tokenDistance(prevToken, token)),
		item: partitionTokenRange{
			token:     token,
			prevToken: prevToken,
		},
	}
}

func newPartitionTokenOwnerOwnership(index int, ownership float64) partitionTokenOwnership[partitionTokenOwner] {
	return partitionTokenOwnership[partitionTokenOwner]{
		ownership: ownership,
		item:      partitionTokenOwner{index: index},
	}
}

// partitionTokenHeap is a max-heap ordered by ownership, with the item key as
// tiebreak.
type partitionTokenHeap[T partitionTokenItem] struct {
	items []partitionTokenOwnership[T]
}

func newPartitionTokenHeap[T partitionTokenItem](capacity int) partitionTokenHeap[T] {
	return partitionTokenHeap[T]{
		items: make([]partitionTokenOwnership[T], 0, capacity),
	}
}

func (h *partitionTokenHeap[T]) Len() int {
	return len(h.items)
}

func (h *partitionTokenHeap[T]) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

func (h *partitionTokenHeap[T]) Less(i, j int) bool {
	if h.items[i].ownership == h.items[j].ownership {
		return h.items[i].item.key() > h.items[j].item.key()
	}
	// NaN sorts last so it can never be picked as the widest. Defensive:
	// ownership comes from integer distances, so NaN doesn't occur.
	return h.items[i].ownership > h.items[j].ownership || (math.IsNaN(h.items[j].ownership) && !math.IsNaN(h.items[i].ownership))
}

func (h *partitionTokenHeap[T]) Push(item any) {
	h.items = append(h.items, item.(partitionTokenOwnership[T]))
}

func (h *partitionTokenHeap[T]) Pop() any {
	n := len(h.items)
	item := h.items[n-1]
	h.items = h.items[:n-1]
	return item
}

// Peek returns the item with the highest ownership without removing it.
func (h *partitionTokenHeap[T]) Peek() *partitionTokenOwnership[T] {
	if len(h.items) == 0 {
		return nil
	}
	return &h.items[0]
}

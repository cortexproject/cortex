// This file is an external test package so it can use the partition ring codec
// from pkg/ring, which imports pkg/ring/kv and cannot be imported back.
package dynamodb_test

import (
	"context"
	"sync"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv/dynamodb"
)

// Concurrent compare-and-swaps on one ring key do not lose updates.
func TestInMemoryClient_ConcurrentCASDoesNotLoseUpdates(t *testing.T) {
	const (
		ringKey            = "partition-ring"
		writers            = 16
		incrementsPerWrite = 4
	)

	store, closer := dynamodb.NewInMemoryClient(ring.GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	ctx := context.Background()
	partitionID := ring.FormatPartitionID(0)

	require.NoError(t, store.CAS(ctx, ringKey, func(any) (any, bool, error) {
		desc := ring.NewPartitionRingDesc()
		desc.Partitions[partitionID] = ring.PartitionDesc{State: ring.PARTITION_ACTIVE}
		return desc, true, nil
	}))

	// Collected rather than asserted inside the goroutines, because a failed
	// assertion may only stop the goroutine it runs in.
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for writer := range writers {
		wg.Go(func() {
			for range incrementsPerWrite {
				err := store.CAS(ctx, ringKey, func(in any) (any, bool, error) {
					desc := in.(*ring.PartitionRingDesc)
					p := desc.Partitions[partitionID]
					p.StateTimestamp++
					desc.Partitions[partitionID] = p
					return desc, true, nil
				})
				if err != nil {
					errs[writer] = err
					return
				}
			}
		})
	}
	wg.Wait()
	for writer, err := range errs {
		require.NoErrorf(t, err, "writer %d", writer)
	}

	value, err := store.Get(ctx, ringKey)
	require.NoError(t, err)
	desc, ok := value.(*ring.PartitionRingDesc)
	require.True(t, ok, "got %T", value)
	require.Equal(t, int64(writers*incrementsPerWrite), desc.Partitions[partitionID].StateTimestamp)
}

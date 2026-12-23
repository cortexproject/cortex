package ring

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

// partitionOrdinalInstanceID returns the pod name one StatefulSet per zone gives that ordinal.
func partitionOrdinalInstanceID(zone string, ordinal int) string {
	return fmt.Sprintf("ingester-%s-%d", zone, ordinal)
}

// partitionOrdinalTestConfig returns a config for that pod.
func partitionOrdinalTestConfig(store kv.Client, zone string, ordinal int) LifecyclerConfig {
	cfg := partitionLifecyclerTestConfig(store, partitionOrdinalInstanceID(zone, ordinal), zone)
	cfg.UnregisterOnShutdown = false
	return cfg
}

// startPartitionOrdinalSet starts one lifecycler per zone for each ordinal, in the order given, and
// waits until every member is ACTIVE. The result is keyed by ordinal, each group ordered by zone.
func startPartitionOrdinalSet(t *testing.T, store kv.Client, ordinals []int, tokenDir string) map[int][]*PartitionLifecycler {
	t.Helper()

	ls := map[int][]*PartitionLifecycler{}
	for _, ordinal := range ordinals {
		for _, zone := range partitionLifecyclerZones {
			cfg := partitionOrdinalTestConfig(store, zone, ordinal)
			if tokenDir != "" {
				cfg.TokensFilePath = filepath.Join(tokenDir, cfg.ID+".json")
			}
			ls[ordinal] = append(ls[ordinal], startTestPartitionLifecycler(t, cfg, joinOnRequest, ACTIVE))
		}
	}
	return ls
}

// startPartitionOrdinalSetAtOnce starts the ordinal's lifecycler in every zone at the same moment,
// with heartbeats off so nothing puts back a member one of the starts took out.
func startPartitionOrdinalSetAtOnce(t *testing.T, store kv.Client, ordinal int) {
	t.Helper()

	ls := make([]*PartitionLifecycler, 0, len(partitionLifecyclerZones))
	for _, zone := range partitionLifecyclerZones {
		cfg := partitionOrdinalTestConfig(store, zone, ordinal)
		cfg.HeartbeatPeriod = 0
		ls = append(ls, newTestPartitionLifecycler(t, cfg, joinOnStartup))
	}

	// Collected here: a failed assertion inside a goroutine may stop only that goroutine.
	errs := make([]error, len(ls))
	var wg sync.WaitGroup
	for idx, l := range ls {
		wg.Go(func() {
			errs[idx] = services.StartAndAwaitRunning(context.Background(), l)
		})
	}
	wg.Wait()

	t.Cleanup(func() {
		for _, l := range ls {
			_ = services.StopAndAwaitTerminated(context.Background(), l)
		}
	})

	for idx, err := range errs {
		require.NoErrorf(t, err, "starting %s", ls[idx].ID)
	}
	for _, l := range ls {
		awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	}
}

// assertPartitionsAreActive fails unless every named partition is taking writes.
func assertPartitionsAreActive(t *testing.T, store kv.Client, partitionIDs []string) {
	t.Helper()

	desc := readPartitionRing(t, store)
	for _, id := range partitionIDs {
		assert.Equalf(t, PARTITION_ACTIVE, desc.Partitions[id].State, "state of %s", id)
	}
}

// assertPartitionTokens fails unless the partition owns the tokens of its index.
func assertPartitionTokens(t *testing.T, store kv.Client, index int) {
	t.Helper()

	tokens, err := GeneratePartitionTokens(index)
	require.NoError(t, err)
	assert.Equal(t, []uint32(tokens), readPartitionRing(t, store).Partitions[FormatPartitionID(index)].Tokens)
}

// assertPartitionHoldsOnlyATombstone fails unless the partition is still
// deleted, owning no tokens, with the instance's member a tombstone in it.
func assertPartitionHoldsOnlyATombstone(t *testing.T, store kv.Client, partitionID, instanceID string) {
	t.Helper()

	p := readPartitionRing(t, store).Partitions[partitionID]
	assert.Equal(t, PARTITION_DELETED, p.State)
	assert.Empty(t, p.Tokens)
	assert.Equal(t, LEFT, p.Instances[instanceID].State)
}

// Written out rather than taken from the production constants, so a change to either fails here.
const (
	partitionMismatchText              = "it cannot start while the partition ring or its token file places it in another partition"
	partitionPodNameText               = "the partition ring requires the instance ID to be a StatefulSet pod name, <statefulset>-<ordinal>"
	partitionOneStatefulSetPerZoneText = "the partition ring needs one StatefulSet per zone"
)

// partitionOrdinalText is how a refusal names the partition an instance's ordinal gives it.
func partitionOrdinalText(id string, ordinal int) string {
	return fmt.Sprintf("instance %s takes partition p-%d from its ordinal", id, ordinal)
}

// TestParseStatefulSetPodName checks which instance IDs read as <statefulset>-<ordinal>.
func TestParseStatefulSetPodName(t *testing.T) {
	for _, tc := range []struct {
		id          string
		statefulSet string
		ordinal     int
	}{
		{id: "ingester-zone-a-0", statefulSet: "ingester-zone-a", ordinal: 0},
		{id: "a-10", statefulSet: "a", ordinal: 10},
		{id: "x-0", statefulSet: "x", ordinal: 0},
		{id: "ingester-1-2", statefulSet: "ingester-1", ordinal: 2},
	} {
		t.Run(tc.id, func(t *testing.T) {
			statefulSet, ordinal, err := parseStatefulSetPodName(tc.id)
			require.NoError(t, err)
			assert.Equal(t, tc.statefulSet, statefulSet)
			assert.Equal(t, tc.ordinal, ordinal)
		})
	}

	for name, id := range map[string]string{
		"no dash":          "ingester",
		"empty prefix":     "-0",
		"dash five alone":  "-5",
		"leading zero":     "x-01",
		"plus sign":        "x-+1",
		"minus sign":       "x--1",
		"no ordinal":       "x-",
		"not a number":     "x-abc",
		"trailing space":   "x-1 ",
		"past an int":      "x-99999999999999999999",
		"decimal point":    "x-1.0",
		"hexadecimal":      "x-0x1",
		"partition name":   "p-",
		"dash at the end":  "ingester-zone-a-",
		"empty instanceID": "",
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := parseStatefulSetPodName(id)
			require.Error(t, err)
			assert.Contains(t, err.Error(), fmt.Sprintf("instance ID %q ", id))
		})
	}
}

// TestNewPartitionLifecycler_RefusesAnInstanceIDThatIsNotAStatefulSetPodName checks the
// constructor refuses such an ID, or an ordinal past the last partition index.
func TestNewPartitionLifecycler_RefusesAnInstanceIDThatIsNotAStatefulSetPodName(t *testing.T) {
	store := partitionLifecyclerStore(t)

	for _, id := range []string{"ingester", "-5", "x-01", "x-+1", "x--1", "x-", "x-abc"} {
		t.Run(id, func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(store, id, partitionLifecyclerZones[0])

			l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
			require.Error(t, err)
			assert.Nil(t, l)
			assert.Contains(t, err.Error(), partitionPodNameText)
			assert.Contains(t, err.Error(), "with the ordinal counted from 0 and written without leading zeros or a sign")
			assert.Contains(t, err.Error(), fmt.Sprintf("%q", id))
		})
	}

	t.Run("ordinal past the last partition", func(t *testing.T) {
		cfg := partitionLifecyclerTestConfig(store, "ingester-10000", partitionLifecyclerZones[0])

		l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
		require.Error(t, err)
		assert.Nil(t, l)
		assert.Equal(t, `the partition ring takes ordinals from 0 to 9999, and instance ID "ingester-10000" has ordinal 10000`, err.Error())
	})

	for _, id := range []string{"ingester-zone-a-0", "a-10", "ingester-9999"} {
		t.Run(id, func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(store, id, partitionLifecyclerZones[0])

			l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
			require.NoError(t, err)
			assert.NotNil(t, l)
		})
	}
}

// TestLifecycler_TakesAnyInstanceIDWithoutThePartitionRing checks the instance ring
// lifecycler does not read the instance ID as a pod name.
func TestLifecycler_TakesAnyInstanceIDWithoutThePartitionRing(t *testing.T) {
	store, closer := consul.NewInMemoryClient(GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	for _, id := range []string{"localhost", "x-01", "x--1", "-5"} {
		t.Run(id, func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(store, id, partitionLifecyclerZones[0])

			l, err := NewLifecycler(cfg, &nopFlushTransferer{}, partitionRingName, ringKey, true, false, log.NewNopLogger(), nil)
			require.NoError(t, err)
			require.NotNil(t, l)
		})
	}
}

func TestPartitionLifecycler_TakesThePartitionItIsAssigned(t *testing.T) {
	// Started highest ordinal first, as a rolling update restarts them, so no pod can wait on a
	// lower ordinal.
	startOrder := []int{2, 1, 0}

	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			store := partitionLifecyclerGuard(t, backend.store(t))

			ls := startPartitionOrdinalSet(t, store, startOrder, "")

			for ordinal, group := range ls {
				for _, l := range group {
					assert.Equalf(t, FormatPartitionID(ordinal), l.PartitionID(), "partition of %s", l.ID)
				}
			}
			for ordinal := range ls {
				awaitPartitionState(t, store, FormatPartitionID(ordinal), PARTITION_ACTIVE)
				assertPartitionTokens(t, store, ordinal)
			}

			desc := readPartitionRing(t, store)
			assert.Len(t, desc.Partitions, len(startOrder))
			assert.Len(t, assertPartitionZonesUnique(t, desc), len(startOrder)*len(partitionLifecyclerZones))
		})
	}
}

// The first switch from the instance ring restarts the highest ordinal first, each pod on an
// instance ring token file, and each pod joins its own partition without the lower ordinals.
func TestPartitionLifecycler_TheFirstSwitchJoinsHighestOrdinalFirst(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	tokenDir := t.TempDir()
	startOrder := []int{2, 1, 0}

	// What the instance ring leaves on disk: tokens, and no partition.
	for _, ordinal := range startOrder {
		for _, zone := range partitionLifecyclerZones {
			path := filepath.Join(tokenDir, partitionOrdinalInstanceID(zone, ordinal)+".json")
			require.NoError(t, TokenFile{Tokens: Tokens{1, 2, 3}}.StoreToFile(path))
		}
	}

	// Each start is bounded, so a pod that waits on a lower ordinal fails the test rather
	// than hanging it.
	for _, ordinal := range startOrder {
		for _, zone := range partitionLifecyclerZones {
			cfg := partitionOrdinalTestConfig(store, zone, ordinal)
			cfg.TokensFilePath = filepath.Join(tokenDir, cfg.ID+".json")
			l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
			require.NoError(t, l.StartAsync(context.Background()))
			t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })

			ctx, cancel := context.WithTimeout(context.Background(), partitionLifecyclerWait)
			require.NoErrorf(t, l.AwaitRunning(ctx), "starting %s before the lower ordinals", cfg.ID)
			cancel()
			awaitPartitionMemberState(t, store, cfg.ID, ACTIVE)

			assert.Equalf(t, FormatPartitionID(ordinal), l.PartitionID(), "partition of %s", cfg.ID)
			stored, err := LoadTokenFile(cfg.TokensFilePath)
			require.NoError(t, err)
			assert.Equalf(t, FormatPartitionID(ordinal), stored.PartitionID, "token file of %s", cfg.ID)
		}
		awaitPartitionState(t, store, FormatPartitionID(ordinal), PARTITION_ACTIVE)
		assertPartitionTokens(t, store, ordinal)
	}
}

// One StatefulSet over several zones would leave pod N alone in p-N, so a pod whose
// StatefulSet is live in another zone is refused.
func TestPartitionLifecycler_RefusesOneStatefulSetOverSeveralZones(t *testing.T) {
	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			testRefusesOneStatefulSetOverSeveralZones(t, partitionLifecyclerGuard(t, backend.store(t)))
		})
	}
}

// testRefusesOneStatefulSetOverSeveralZones runs TestPartitionLifecycler_RefusesOneStatefulSetOverSeveralZones
// on one store.
func testRefusesOneStatefulSetOverSeveralZones(t *testing.T, store kv.Client) {
	zone, otherZone := partitionLifecyclerZones[0], partitionLifecyclerZones[1]

	// More pods of the StatefulSet in its own zone are fine.
	var running []*PartitionLifecycler
	for _, id := range []string{"ingester-0", "ingester-1"} {
		cfg := partitionLifecyclerTestConfig(store, id, zone)
		cfg.UnregisterOnShutdown = false
		running = append(running, startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE))
	}

	before := readPartitionRing(t, store)
	cfg := partitionLifecyclerTestConfig(store, "ingester-2", otherZone)
	cfg.UnregisterOnShutdown = false
	err := services.StartAndAwaitRunning(context.Background(), newTestPartitionLifecycler(t, cfg, joinOnStartup))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "instance ingester-2 cannot register in zone "+otherZone+": instance ingester-0 of the same StatefulSet is live in zone "+zone)
	assert.True(t, strings.HasSuffix(err.Error(), partitionOneStatefulSetPerZoneText), "%q does not end with %q", err.Error(), partitionOneStatefulSetPerZoneText)
	assert.True(t, before.Equal(readPartitionRing(t, store)), "the refused start wrote the ring")

	// Once those pods are stopped and forgotten, their tombstones in the other zone don't count.
	for _, l := range running {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))
		mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
			require.NoError(t, desc.RemoveMember(l.PartitionID(), l.ID, partitionLifecyclerRF, time.Now()))
		})
	}
	startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
}

func TestPartitionLifecycler_CreatesThePartitionItIsAssignedAtThatIndex(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5

	l := startTestPartitionLifecycler(t, partitionOrdinalTestConfig(store, partitionLifecyclerZones[0], ordinal), joinOnStartup, ACTIVE)

	// Nothing fills the indexes below it, and its tokens are its own index's, not the
	// first index's.
	require.Equal(t, FormatPartitionID(ordinal), l.PartitionID())
	assert.Len(t, readPartitionRing(t, store).Partitions, 1)
	assertPartitionTokens(t, store, ordinal)
}

func TestPartitionLifecycler_RestartComesBackInThePartitionItIsAssigned(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)

	cfg := partitionOrdinalTestConfig(store, partitionLifecyclerZones[0], ordinal)
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	require.Equal(t, partition, l.PartitionID())
	require.NoError(t, l.ChangeState(context.Background(), READONLY))
	awaitPartitionMemberState(t, store, l.ID, READONLY)
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))

	// The ring still holds the member, so the restart keeps the drain and takes the pod's
	// new address.
	restartCfg := cfg
	restartCfg.Addr = cfg.ID + "-rescheduled.example"
	restarted := startTestPartitionLifecycler(t, restartCfg, joinAlreadyPromoted, READONLY)

	assert.Equal(t, partition, restarted.PartitionID())
	assert.Equal(t, restarted.Addr, readPartitionRing(t, store).Partitions[partition].Instances[restarted.ID].Addr)
}

func TestPartitionLifecycler_RefusesToStartOutsideThePartitionItIsAssigned(t *testing.T) {
	const ordinal = 5
	zone := partitionLifecyclerZones[0]
	id := partitionOrdinalInstanceID(zone, ordinal)
	other := FormatPartitionID(3)

	// A pod of a second StatefulSet in the same zone, holding the zone in the same partition.
	holder := "ingester-old-5"

	cases := map[string]struct {
		seed     func(t *testing.T, store kv.Client)
		fromFile string
		// expect is what the error has to say about what keeps the instance from starting.
		expect []string
		// endsWith is the clause the error has to end on, so nothing such as a procedure
		// follows it.
		endsWith string
		// afterWrapped is what the text after the last "; " has to say, for an error that
		// wraps another.
		afterWrapped []string
	}{
		"the ring holds it in another partition": {
			seed: func(t *testing.T, store kv.Client) {
				mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
					desc.Partitions[other] = seededPartition(t, 3, PARTITION_NON_READY, map[string]InstanceDesc{
						id: seededMember(id, zone, ACTIVE),
					})
				})
			},
			expect: []string{
				partitionOrdinalText(id, ordinal),
				"the partition ring holds it live in partition " + other + ", whose series its disk may hold",
			},
			endsWith: partitionMismatchText,
		},
		"the token file names another partition": {
			fromFile: other,
			expect: []string{
				partitionOrdinalText(id, ordinal),
				"names partition " + other + ", whose series its disk may hold",
			},
			endsWith: partitionMismatchText,
		},
		"another StatefulSet's pod holds its zone in that partition": {
			seed: func(t *testing.T, store kv.Client) {
				mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
					desc.Partitions[FormatPartitionID(ordinal)] = seededPartition(t, ordinal, PARTITION_NON_READY, map[string]InstanceDesc{
						holder: seededMember(holder, zone, ACTIVE),
					})
				})
			},
			expect: []string{"instance " + holder + " already holds zone " + zone},
			// The wrapped error names the holder, so the text after it names the instance refused.
			afterWrapped: []string{partitionOrdinalText(id, ordinal) + ", so it cannot start while another instance holds its zone there, and " + partitionOneStatefulSetPerZoneText},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerStore(t)
			if tc.seed != nil {
				tc.seed(t, store)
			}

			cfg := partitionOrdinalTestConfig(store, zone, ordinal)
			if tc.fromFile != "" {
				cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
				require.NoError(t, TokenFile{PartitionID: tc.fromFile}.StoreToFile(cfg.TokensFilePath))
			}

			before := readPartitionRing(t, store)
			err := services.StartAndAwaitRunning(context.Background(), newTestPartitionLifecycler(t, cfg, joinOnStartup))
			require.Error(t, err)
			assert.Contains(t, err.Error(), id)
			for _, want := range tc.expect {
				assert.Contains(t, err.Error(), want)
			}
			if tc.fromFile != "" {
				assert.Contains(t, err.Error(), cfg.TokensFilePath)
			}
			if tc.endsWith != "" {
				assert.True(t, strings.HasSuffix(err.Error(), tc.endsWith), "%q does not end with %q", err.Error(), tc.endsWith)
			}
			if len(tc.afterWrapped) > 0 {
				cut := strings.LastIndex(err.Error(), "; ")
				require.GreaterOrEqual(t, cut, 0, "the error says nothing after a %q", "; ")
				for _, want := range tc.afterWrapped {
					assert.Contains(t, err.Error()[cut+2:], want)
				}
			}

			assert.True(t, before.Equal(readPartitionRing(t, store)), "the refused start wrote the ring")
		})
	}
}

// A stray live entry in another partition does not stop the start, and the first
// heartbeat tombstones it.
func TestPartitionLifecycler_StartsOverAStrayEntryAndTheHeartbeatRemovesIt(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)
	stray := FormatPartitionID(3)
	zone := partitionLifecyclerZones[0]
	id := partitionOrdinalInstanceID(zone, ordinal)

	// The stray entry is stamped later, so the ring resolves the instance to it and the
	// start has to settle on the partition it is assigned without consulting that record.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[partition] = seededPartition(t, ordinal, PARTITION_NON_READY, map[string]InstanceDesc{
			id: seededMember(id, zone, ACTIVE),
		})
		later := seededMember(id, zone, ACTIVE)
		later.Timestamp = time.Now().Add(time.Hour).Unix()
		desc.Partitions[stray] = seededPartition(t, 3, PARTITION_NON_READY, map[string]InstanceDesc{
			id: later,
		})
	})
	require.Equal(t, stray, partitionOfMember(t, store, id))

	l := startTestPartitionLifecycler(t, partitionOrdinalTestConfig(store, zone, ordinal), joinAlreadyPromoted, ACTIVE)
	require.Equal(t, partition, l.PartitionID())

	// Nothing else reaps the entry, because a member is only ever written by its own instance.
	test.Poll(t, partitionLifecyclerWait, LEFT.String(), func() any {
		return readPartitionRing(t, store).Partitions[stray].Instances[id].State.String()
	})

	own := readPartitionRing(t, store).Partitions[partition].Instances[id]
	assert.Equal(t, ACTIVE, own.State)
	assert.Equal(t, l.Addr, own.Addr)
	assert.Equal(t, partition, partitionOfMember(t, store, id))
}

func TestPartitionLifecycler_StartRecreatesTheDeletedPartitionItIsAssigned(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)
	zone := partitionLifecyclerZones[0]
	id := partitionOrdinalInstanceID(zone, ordinal)

	// A scale-down drained the partition, forgot its members and deleted it.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		p := seededPartition(t, ordinal, PARTITION_DELETED, map[string]InstanceDesc{
			id: seededMember(id, zone, LEFT),
		})
		p.Tokens = nil
		desc.Partitions[partition] = p
	})

	cfg := partitionOrdinalTestConfig(store, zone, ordinal)
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: partition, PreviousState: READONLY}.StoreToFile(cfg.TokensFilePath))

	// The drain the file saved belonged to the partition that was retired, so the pod comes back
	// owning its own token range and taking writes.
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	assert.Equal(t, partition, l.PartitionID())
	assert.Equal(t, PARTITION_NON_READY, readPartitionRing(t, store).Partitions[partition].State)
	assertPartitionTokens(t, store, ordinal)
}

// A forget that deletes the partition keeps the running instance out of it until it starts again.
func TestPartitionLifecycler_AForgetKeepsItOutOfTheDeletedPartitionUntilItStartsAgain(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)

	cfg := partitionOrdinalTestConfig(store, partitionLifecyclerZones[0], ordinal)
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	require.Equal(t, partition, l.PartitionID())

	// Forgotten while it was still running, which deletes the partition it was the last
	// live member of.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		require.NoError(t, desc.RemoveMember(partition, l.ID, partitionLifecyclerRF, time.Now()))
		require.NoError(t, desc.DeletePartition(partition, time.Now()))
	})

	// Each heartbeat finds no membership and no partition that will take one, so it writes nothing.
	awaitHeartbeats(t, l, 3)
	assertPartitionHoldsOnlyATombstone(t, store, partition, l.ID)
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))
	assertPartitionHoldsOnlyATombstone(t, store, partition, l.ID)

	// Starting the same pod again is the scale-up, and it comes back taking writes.
	restarted := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	assert.Equal(t, partition, restarted.PartitionID())
	assert.Equal(t, PARTITION_NON_READY, readPartitionRing(t, store).Partitions[partition].State)
	assertPartitionTokens(t, store, ordinal)
}

// With no live member in the ring, a token file that cannot be read refuses the start.
func TestPartitionLifecycler_RefusesToStartOnATokenFileItCannotRead(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, os.WriteFile(path, []byte("{"), 0o600))

	cfg := partitionOrdinalTestConfig(store, partitionLifecyclerZones[0], ordinal)
	cfg.TokensFilePath = path

	before := readPartitionRing(t, store)
	err := services.StartAndAwaitRunning(context.Background(), newTestPartitionLifecycler(t, cfg, joinOnStartup))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the partition ring holds no live member for instance "+cfg.ID+", and "+path+" cannot be read")
	assert.Contains(t, err.Error(), path+" cannot be read, so nothing says which partition's series its disk holds")
	assert.Contains(t, err.Error(), "remove "+path+" and start it again")
	assert.True(t, before.Equal(readPartitionRing(t, store)), "the refused start wrote the ring")
}

// A live member in the ring lets the start pass a token file it cannot read, and rewrite it.
func TestPartitionLifecycler_StartsOnATokenFileItCannotReadWhenTheRingHoldsItsMember(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)
	zone := partitionLifecyclerZones[0]
	id := partitionOrdinalInstanceID(zone, ordinal)

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[partition] = seededPartition(t, ordinal, PARTITION_NON_READY, map[string]InstanceDesc{
			id: seededMember(id, zone, ACTIVE),
		})
	})

	// What a node crash can leave behind: StoreToFile renames without an fsync, so the
	// file can be short.
	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, os.WriteFile(path, []byte("{"), 0o600))

	cfg := partitionOrdinalTestConfig(store, zone, ordinal)
	cfg.TokensFilePath = path

	l := startTestPartitionLifecycler(t, cfg, joinAlreadyPromoted, ACTIVE)
	assert.Equal(t, partition, l.PartitionID())

	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, partition, stored.PartitionID)
}

// A drain saved in a token file that names no partition is dropped, and the instance
// joins as a new member.
func TestPartitionLifecycler_DropsASavedDrainFromAFileThatNamesNoPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PreviousState: READONLY, Tokens: Tokens{10, 20, 30}}.StoreToFile(path))

	cfg := partitionOrdinalTestConfig(store, partitionLifecyclerZones[0], ordinal)
	cfg.TokensFilePath = path

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)

	assert.Equal(t, partition, l.PartitionID())
	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, partition, stored.PartitionID)
	assert.Equal(t, ACTIVE, stored.PreviousState)
}

// A partition the ring no longer holds records no retirement, so the saved drain still holds.
func TestPartitionLifecycler_KeepsASavedDrainWhenTheRingLostThePartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: partition, PreviousState: READONLY}.StoreToFile(path))

	cfg := partitionOrdinalTestConfig(store, partitionLifecyclerZones[0], ordinal)
	cfg.TokensFilePath = path

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, READONLY)

	assert.Equal(t, partition, l.PartitionID())
	assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[partition].State)
	assertPartitionTokens(t, store, ordinal)
}

// A restart into a member the ring holds drained keeps the drain in the token file as well.
func TestPartitionLifecycler_KeepsTheSavedDrainOnARestartIntoItsOwnDrainedMember(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)
	zone := partitionLifecyclerZones[0]
	id := partitionOrdinalInstanceID(zone, ordinal)

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		desc.Partitions[partition] = seededPartition(t, ordinal, PARTITION_READONLY, map[string]InstanceDesc{
			id: seededMember(id, zone, READONLY),
		})
	})

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: partition, PreviousState: READONLY}.StoreToFile(path))

	cfg := partitionOrdinalTestConfig(store, zone, ordinal)
	cfg.TokensFilePath = path

	l := startTestPartitionLifecycler(t, cfg, joinAlreadyPromoted, READONLY)
	assert.Equal(t, partition, l.PartitionID())

	stored, err := LoadTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, partition, stored.PartitionID)
	assert.Equal(t, READONLY, stored.PreviousState)
}

// The sequence an operator scaling a zone's StatefulSet down runs moves only the highest partition.
func TestPartitionLifecycler_AScaleDownTakesOnlyTheHighestPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	admin := newTestPartitionRingAdmin(t, store)
	tokenDir := t.TempDir()
	const scaledDown = 5

	// Shuffled, because which partition a pod owns must not depend on the order a rollout
	// starts them.
	startOrder := []int{3, 0, 5, 1, 4, 2}

	kept := make([]string, 0, scaledDown)
	for ordinal := range scaledDown {
		kept = append(kept, FormatPartitionID(ordinal))
	}
	scaledDownID := FormatPartitionID(scaledDown)

	ls := startPartitionOrdinalSet(t, store, startOrder, tokenDir)
	for _, ordinal := range startOrder {
		awaitPartitionState(t, store, FormatPartitionID(ordinal), PARTITION_ACTIVE)
	}

	// The first drained zone takes the partition out of writes, and the two after it find it there.
	for _, l := range ls[scaledDown] {
		require.NoError(t, l.ChangeState(context.Background(), READONLY))
		awaitPartitionState(t, store, scaledDownID, PARTITION_READONLY)
		assertPartitionsAreActive(t, store, kept)
	}

	// Each pass reduces one zone's StatefulSet and forgets the pod it removed. The
	// partition stays out of writes until the forget that removes its last live member
	// deletes it.
	for idx, l := range ls[scaledDown] {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), l))
		assert.Equal(t, PARTITION_READONLY, readPartitionRing(t, store).Partitions[scaledDownID].State)

		assertPartitionRingAdminRedirect(t, partitionRingAdminPostQuery(t, admin, forgetParam+"="+l.ID))
		wantState := PARTITION_READONLY
		if idx == len(ls[scaledDown])-1 {
			wantState = PARTITION_DELETED
		}
		assert.Equal(t, wantState, readPartitionRing(t, store).Partitions[scaledDownID].State)
		assertPartitionsAreActive(t, store, kept)
	}

	// Scaling back up brings the same pod names back into the partition they were serving.
	for _, l := range ls[scaledDown] {
		restarted := startTestPartitionLifecycler(t, l.cfg, joinOnRequest, ACTIVE)
		assert.Equal(t, scaledDownID, restarted.PartitionID())
	}
	awaitPartitionState(t, store, scaledDownID, PARTITION_ACTIVE)
	assertPartitionTokens(t, store, scaledDown)
	assertPartitionsAreActive(t, store, kept)
}

// A pod restarted while its partition is still draining comes back drained.
func TestPartitionLifecycler_ComesBackDrainedIntoItsOwnDrainingPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 5
	partition := FormatPartitionID(ordinal)
	zone := partitionLifecyclerZones[0]
	id := partitionOrdinalInstanceID(zone, ordinal)

	// The other two zones are still draining it, and this instance's member was taken out
	// while stopped.
	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		members := map[string]InstanceDesc{id: seededMember(id, zone, LEFT)}
		for _, peerZone := range partitionLifecyclerZones[1:] {
			peer := partitionOrdinalInstanceID(peerZone, ordinal)
			members[peer] = seededMember(peer, peerZone, READONLY)
		}
		desc.Partitions[partition] = seededPartition(t, ordinal, PARTITION_READONLY, members)
	})

	cfg := partitionOrdinalTestConfig(store, zone, ordinal)
	cfg.TokensFilePath = filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, TokenFile{PartitionID: partition, PreviousState: READONLY}.StoreToFile(cfg.TokensFilePath))

	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, READONLY)

	assert.Equal(t, partition, l.PartitionID())
	p := readPartitionRing(t, store).Partitions[partition]
	assert.Equal(t, PARTITION_READONLY, p.State)

	// The start joins the partition it finds rather than remaking it over the draining members.
	for _, peerZone := range partitionLifecyclerZones[1:] {
		assert.Equalf(t, READONLY, p.Instances[partitionOrdinalInstanceID(peerZone, ordinal)].State, "state of the %s member", peerZone)
	}
}

// A partition's three members starting at the same moment create the partition once.
func TestPartitionLifecycler_ConcurrentStartsCreateTheirPartitionOnce(t *testing.T) {
	const ordinal = 5
	const runs = 3
	partition := FormatPartitionID(ordinal)

	seeds := []struct {
		name string
		seed func(t *testing.T, store kv.Client)
	}{
		{name: "absent", seed: func(*testing.T, kv.Client) {}},
		{name: "deleted", seed: func(t *testing.T, store kv.Client) {
			// A scale-down forgot the three members and deleted the partition.
			mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
				members := map[string]InstanceDesc{}
				for _, zone := range partitionLifecyclerZones {
					id := partitionOrdinalInstanceID(zone, ordinal)
					members[id] = seededMember(id, zone, LEFT)
				}
				p := seededPartition(t, ordinal, PARTITION_DELETED, members)
				p.Tokens = nil
				desc.Partitions[partition] = p
			})
		}},
	}

	for _, backend := range partitionLifecyclerBackends {
		for _, tc := range seeds {
			for run := range runs {
				t.Run(fmt.Sprintf("%s %s %d", backend.name, tc.name, run), func(t *testing.T) {
					store := partitionLifecyclerGuard(t, backend.store(t))
					tc.seed(t, store)

					startPartitionOrdinalSetAtOnce(t, store, ordinal)

					desc := readPartitionRing(t, store)
					assert.Equal(t, PARTITION_ACTIVE, desc.Partitions[partition].State)
					assert.Len(t, desc.Partitions, 1)
					assert.Len(t, assertPartitionZonesUnique(t, desc), len(partitionLifecyclerZones))
					assertPartitionTokens(t, store, ordinal)
				})
			}
		}
	}
}

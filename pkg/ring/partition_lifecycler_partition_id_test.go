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
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

// partitionOrdinalInstanceID returns the pod name a StatefulSet gives that ordinal in the zone.
func partitionOrdinalInstanceID(zone string, ordinal int) string {
	return fmt.Sprintf("ingester-%s-%d", zone, ordinal)
}

// partitionOrdinalTestConfig returns a config for that pod, assigned p-<ordinal> as a
// StatefulSet's pod template would set it from the pod name.
func partitionOrdinalTestConfig(store kv.Client, zone string, ordinal int) LifecyclerConfig {
	cfg := partitionLifecyclerTestConfig(store, partitionOrdinalInstanceID(zone, ordinal), zone)
	cfg.PartitionID = fmt.Sprintf("p-%d", ordinal)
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

// Both written out rather than taken from the production constants, so a change to either
// fails here.
const (
	partitionIDFlagText   = "-ingester.partition-ring.partition-id"
	partitionMismatchText = "it cannot start while the partition ring or its token file places it in another partition"
)

func TestNewPartitionLifecycler_AcceptsOnlyAPartitionIDInCanonicalForm(t *testing.T) {
	store := partitionLifecyclerStore(t)
	id := partitionOrdinalInstanceID(partitionLifecyclerZones[0], 5)

	for _, partitionID := range []string{"p-0", "p-5", "p-9999"} {
		t.Run(partitionID, func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(store, id, partitionLifecyclerZones[0])
			cfg.PartitionID = partitionID

			l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
			require.NoError(t, err)
			assert.NotNil(t, l)
		})
	}

	// Only p-<N> as FormatPartitionID writes it is a partition, so a value that reads as
	// another number, or as an ordinal alone, is refused.
	refused := []string{"5", "p-", "p-x", "p-05", "p-10000", "p--1", "p-+5", "P-5", " p-5", "p-5 ", "ingester-5"}
	for _, partitionID := range refused {
		t.Run(fmt.Sprintf("refused %q", partitionID), func(t *testing.T) {
			cfg := partitionLifecyclerTestConfig(store, id, partitionLifecyclerZones[0])
			cfg.PartitionID = partitionID

			// Refused at construction, so the instance never starts.
			l, err := NewPartitionLifecycler(cfg, nil, partitionRingName, partitionRingKey, true, false, log.NewNopLogger(), nil)
			require.Error(t, err)
			assert.Nil(t, l)
			assert.Contains(t, err.Error(), fmt.Sprintf("%q", partitionID))
			// Followed by a space, so a longer flag name beginning with this one doesn't pass.
			assert.Contains(t, err.Error(), partitionIDFlagText+" ", "the refusal names the setting that refused the start")
		})
	}
}

// An assigned partition doesn't depend on the instance ID, which can end in any
// ordinal or none.
func TestPartitionLifecycler_TakesTheAssignedPartitionWhateverItsInstanceID(t *testing.T) {
	cases := map[string]struct {
		instanceID string
		index      int
	}{
		"no ordinal":         {instanceID: "ingester", index: 2},
		"a different number": {instanceID: partitionOrdinalInstanceID(partitionLifecyclerZones[0], 3), index: 7},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := partitionLifecyclerGuardedStore(t)

			cfg := partitionLifecyclerTestConfig(store, tc.instanceID, partitionLifecyclerZones[0])
			cfg.PartitionID = FormatPartitionID(tc.index)
			cfg.UnregisterOnShutdown = false

			l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
			assert.Equal(t, FormatPartitionID(tc.index), l.PartitionID())
			assert.Equal(t, FormatPartitionID(tc.index), partitionOfMember(t, store, tc.instanceID))
			assert.Len(t, readPartitionRing(t, store).Partitions, 1)
			assertPartitionTokens(t, store, tc.index)
		})
	}
}

func TestPartitionLifecycler_TakesThePartitionItIsAssigned(t *testing.T) {
	// Started highest ordinal first, so a claim would put the first pods in the lowest partitions.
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

	t.Run("mode off", func(t *testing.T) {
		store := partitionLifecyclerStore(t)

		// Without the mode the first group claims the lowest free slot in each zone,
		// which is partition 0.
		for _, ordinal := range startOrder {
			for _, zone := range partitionLifecyclerZones {
				cfg := partitionLifecyclerTestConfig(store, partitionOrdinalInstanceID(zone, ordinal), zone)
				l := startTestPartitionLifecycler(t, cfg, joinOnRequest, ACTIVE)
				if ordinal == startOrder[0] {
					assert.Equal(t, FormatPartitionID(0), l.PartitionID())
				}
			}
		}
	})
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

	// The holder of the zone in the partition the instance is assigned.
	holder := "other-" + zone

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
				partitionIDFlagText + " assigns instance " + id + " partition " + FormatPartitionID(ordinal),
				"the partition ring holds it live in partition " + other + ", whose series its disk may hold",
			},
			endsWith: partitionMismatchText,
		},
		"the token file names another partition": {
			fromFile: other,
			expect: []string{
				partitionIDFlagText + " assigns instance " + id + " partition " + FormatPartitionID(ordinal),
				"names partition " + other + ", whose series its disk may hold",
			},
			endsWith: partitionMismatchText,
		},
		"another instance holds its zone in that partition": {
			seed: func(t *testing.T, store kv.Client) {
				mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
					desc.Partitions[FormatPartitionID(ordinal)] = seededPartition(t, ordinal, PARTITION_NON_READY, map[string]InstanceDesc{
						holder: seededMember(holder, zone, ACTIVE),
					})
				})
			},
			expect: []string{"instance " + holder + " already holds zone " + zone},
			// The wrapped error names the holder, so the text after it names the assigned instance.
			afterWrapped: []string{partitionIDFlagText + " assigns instance " + id + " partition " + FormatPartitionID(ordinal) + ", so it cannot start while another instance holds its zone there"},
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
	assert.Contains(t, err.Error(), partitionIDFlagText+" assigns instance "+cfg.ID+" partition "+FormatPartitionID(ordinal))
	assert.Contains(t, err.Error(), path+" cannot be read, so nothing says which partition's series its disk holds")
	assert.Contains(t, err.Error(), "remove "+path+" and start it again")
	assert.True(t, before.Equal(readPartitionRing(t, store)), "the refused start wrote the ring")

	// Without the mode the ring resolves the partition, so the same file is logged and passed over.
	cfg.PartitionID = ""
	l := startTestPartitionLifecycler(t, cfg, joinOnStartup, ACTIVE)
	assert.Equal(t, FormatPartitionID(0), l.PartitionID())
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

// The zone limit holds in this mode too, so a zone beyond the replication factor is refused.
func TestPartitionLifecycler_RefusesAZoneBeyondTheReplicationFactorWithAnAssignedPartition(t *testing.T) {
	store := partitionLifecyclerGuardedStore(t)
	const ordinal = 0
	const extraZone = "zone-d"

	startPartitionOrdinalSet(t, store, []int{ordinal}, "")

	before := readPartitionRing(t, store)
	extra := newTestPartitionLifecycler(t, partitionOrdinalTestConfig(store, extraZone, ordinal), joinOnStartup)
	err := services.StartAndAwaitRunning(context.Background(), extra)
	require.Error(t, err)
	assert.Contains(t, err.Error(), extraZone)
	for _, zone := range partitionLifecyclerZones {
		assert.Contains(t, err.Error(), zone)
	}

	assert.True(t, before.Equal(readPartitionRing(t, store)), "the refused start wrote the ring")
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

package ring

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/dynamodb"
	"github.com/cortexproject/cortex/pkg/util/backoff"
	"github.com/cortexproject/cortex/pkg/util/services"
)

// partitionRingAdminPage is the status page URL a write is posted to.
const partitionRingAdminPage = "/ingester/ring"

// partitionRingAdminBackends runs fn over both KV backends, against a store that
// fails the test if one compare-and-swap writes more than one partition.
func partitionRingAdminBackends(t *testing.T, fn func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin)) {
	t.Helper()

	for _, backend := range partitionLifecyclerBackends {
		t.Run(backend.name, func(t *testing.T) {
			guard := partitionLifecyclerGuard(t, backend.store(t))
			fn(t, guard, newTestPartitionRingAdmin(t, guard))
		})
	}
}

func newTestPartitionRingAdmin(t *testing.T, store kv.Client) *PartitionRingAdmin {
	t.Helper()

	return newTestPartitionRingAdminWithReplicationFactor(t, store, partitionLifecyclerRF)
}

// newTestPartitionRingAdminWithReplicationFactor returns a handler over the given store.
func newTestPartitionRingAdminWithReplicationFactor(t *testing.T, store kv.Client, replicationFactor int) *PartitionRingAdmin {
	t.Helper()

	cfg := Config{ReplicationFactor: replicationFactor}
	cfg.KVStore.Mock = store

	admin, err := NewPartitionRingAdmin(cfg, partitionRingName, partitionRingKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	return admin
}

// partitionRingAdminSeed writes the given partitions into the ring, under the CAS
// guard rather than through it, so a seed is not counted as a write of the handler's.
func partitionRingAdminSeed(t *testing.T, store kv.Client, partitions map[string]PartitionDesc) {
	t.Helper()

	mutatePartitionRing(t, store, func(desc *PartitionRingDesc) {
		maps.Copy(desc.Partitions, partitions)
	})
}

// partitionRingAdminZoneMembers returns one ACTIVE member per zone, named from prefix.
func partitionRingAdminZoneMembers(prefix string) map[string]InstanceDesc {
	members := map[string]InstanceDesc{}
	for _, zone := range partitionLifecyclerZones {
		id := prefix + "-" + zone
		members[id] = seededMember(id, zone, ACTIVE)
	}
	return members
}

// partitionRingAdminPostForm posts the values in a urlencoded body, as the page's buttons do.
func partitionRingAdminPostForm(t *testing.T, admin *PartitionRingAdmin, form url.Values) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, partitionRingAdminPage, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return partitionRingAdminServe(admin, req)
}

// partitionRingAdminPostQuery posts the raw query string, with no body, as a scale-down tool does.
func partitionRingAdminPostQuery(t *testing.T, admin *PartitionRingAdmin, query string) *httptest.ResponseRecorder {
	t.Helper()

	return partitionRingAdminServe(admin, httptest.NewRequest(http.MethodPost, partitionRingAdminPage+"?"+query, nil))
}

func partitionRingAdminServe(admin *PartitionRingAdmin, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	admin.ServeHTTP(rec, req)
	return rec
}

// assertPartitionRingAdminRedirect fails unless the response is the
// Post/Redirect/Get a successful write answers with.
func assertPartitionRingAdminRedirect(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()

	assert.Equal(t, http.StatusFound, rec.Code)
	assert.Equal(t, "#", rec.Header().Get("Location"))
}

// assertPartitionRingAdminFailed fails unless the response reports the failure
// with the given status and does not redirect.
func assertPartitionRingAdminFailed(t *testing.T, rec *httptest.ResponseRecorder, code int) {
	t.Helper()

	assert.Equal(t, code, rec.Code)
	assert.Empty(t, rec.Header().Get("Location"), "a failed write must not redirect")
	assert.NotEmpty(t, strings.TrimSpace(rec.Body.String()), "a failed write must say what went wrong")
}

// partitionLiveMemberIDs returns the partition's members that are not tombstones.
func partitionLiveMemberIDs(p PartitionDesc) []string {
	var ids []string
	for id, inst := range p.Instances {
		if inst.State != LEFT {
			ids = append(ids, id)
		}
	}

	slices.Sort(ids)
	return ids
}

// partitionRingAdminBrokenStore fails every compare-and-swap, as an unreachable KV store does.
type partitionRingAdminBrokenStore struct {
	kv.Client

	// readFails makes Get fail too, which is a store a write cannot be planned from.
	readFails bool
}

func (s partitionRingAdminBrokenStore) Get(ctx context.Context, key string) (any, error) {
	if s.readFails {
		return nil, errors.New("the key-value store is unavailable")
	}
	return s.Client.Get(ctx, key)
}

func (partitionRingAdminBrokenStore) CAS(_ context.Context, _ string, _ func(any) (any, bool, error)) error {
	return errors.New("the key-value store is unavailable")
}

// partitionRingAdminDrainedPartition returns a partition a scale-down has drained:
// READONLY, with one READONLY member per zone, named from prefix.
func partitionRingAdminDrainedPartition(t *testing.T, index int, prefix string) PartitionDesc {
	t.Helper()

	members := map[string]InstanceDesc{}
	for _, zone := range partitionLifecyclerZones {
		id := prefix + "-" + zone
		members[id] = seededMember(id, zone, READONLY)
	}
	return seededPartition(t, index, PARTITION_READONLY, members)
}

// Forgetting a member of an ACTIVE partition takes it out of writes, so it is refused
// unless forced.
func TestPartitionRingAdmin_ForgetRefusesToStopWritesUnlessForced(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester")),
		})
		forgotten := "ingester-" + partitionLifecyclerZones[0]
		before := readPartitionRing(t, guard)

		rec := partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten}})
		assertPartitionRingAdminFailed(t, rec, http.StatusConflict)
		assert.Contains(t, rec.Body.String(), forceParam+"=true")
		assert.Equal(t, 0, guard.writes())
		assert.Equal(t, before.Partitions, readPartitionRing(t, guard).Partitions)

		rec = partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten}, forceParam: []string{"true"}})
		assertPartitionRingAdminRedirect(t, rec)

		p := readPartitionRing(t, guard).Partitions[FormatPartitionID(0)]
		assert.Equal(t, LEFT, p.Instances[forgotten].State)
		assert.Len(t, partitionLiveMemberIDs(p), len(partitionLifecyclerZones)-1)
		assert.NotEmpty(t, p.Tokens, "the partition keeps the tokens of its own index")
		assert.Equal(t, PARTITION_NON_READY, p.State)
		assert.Equal(t, 1, guard.writes())
	})
}

// A partition that isn't taking writes is forgotten without force.
func TestPartitionRingAdmin_ForgetsADrainedPartitionWithoutForce(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			FormatPartitionID(0): partitionRingAdminDrainedPartition(t, 0, "ingester"),
		})

		for i, zone := range partitionLifecyclerZones {
			rec := partitionRingAdminPostQuery(t, admin, forgetParam+"=ingester-"+zone)
			assertPartitionRingAdminRedirect(t, rec)

			p := readPartitionRing(t, guard).Partitions[FormatPartitionID(0)]
			if i < len(partitionLifecyclerZones)-1 {
				assert.Equal(t, PARTITION_READONLY, p.State)
			} else {
				assert.Equal(t, PARTITION_DELETED, p.State, "the last forget retires the partition")
			}
		}
		assert.Equal(t, len(partitionLifecyclerZones), guard.writes())
	})
}

func TestPartitionRingAdmin_RefusesAForceThatIsNotABoolean(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester")),
		})

		rec := partitionRingAdminPostForm(t, admin, url.Values{
			forgetParam: []string{"ingester-" + partitionLifecyclerZones[0]},
			forceParam:  []string{"yes please"},
		})
		assertPartitionRingAdminFailed(t, rec, http.StatusBadRequest)
		assert.Equal(t, 0, guard.writes())
	})
}

// The swap that removes a partition's last live member deletes the partition.
func TestPartitionRingAdmin_ForgetDeletesAPartitionItEmpties(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		const forgotten = "ingester-only"
		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			FormatPartitionID(0): seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
				forgotten: seededMember(forgotten, partitionLifecyclerZones[0], ACTIVE),
			}),
		})

		rec := partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten}})
		assertPartitionRingAdminRedirect(t, rec)

		p := readPartitionRing(t, guard).Partitions[FormatPartitionID(0)]
		assert.Equal(t, PARTITION_DELETED, p.State)
		assert.Empty(t, p.Tokens, "a deleted partition gives up its tokens")
		assert.Equal(t, LEFT, p.Instances[forgotten].State)
		assert.Equal(t, 1, guard.writes(), "the removal and the deletion are one swap")
	})
}

// An instance left in two partitions is removed from both, one swap per partition.
func TestPartitionRingAdmin_ForgetRemovesTheInstanceFromEveryPartition(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		const forgotten = "ingester-twice"
		zone := partitionLifecyclerZones[0]

		seeded := map[string]PartitionDesc{}
		for index := range 2 {
			members := partitionRingAdminZoneMembers(fmt.Sprintf("ingester-%d", index))
			delete(members, fmt.Sprintf("ingester-%d-%s", index, zone))
			members[forgotten] = seededMember(forgotten, zone, ACTIVE)
			seeded[FormatPartitionID(index)] = seededPartition(t, index, PARTITION_ACTIVE, members)
		}
		partitionRingAdminSeed(t, guard, seeded)

		rec := partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten}, forceParam: []string{"true"}})
		assertPartitionRingAdminRedirect(t, rec)

		desc := readPartitionRing(t, guard)
		for index := range 2 {
			p := desc.Partitions[FormatPartitionID(index)]
			assert.Equalf(t, LEFT, p.Instances[forgotten].State, "partition %s", FormatPartitionID(index))
			assert.Lenf(t, partitionLiveMemberIDs(p), len(partitionLifecyclerZones)-1, "partition %s", FormatPartitionID(index))
			assert.NotEmptyf(t, p.Tokens, "partition %s", FormatPartitionID(index))
		}
		assert.Equal(t, 2, guard.writes(), "one swap per partition")
	})
}

// An instance the ring lists nowhere live is already forgotten, so the write touches nothing.
func TestPartitionRingAdmin_ForgetWritesNothingForAnInstanceThatIsAlreadyGone(t *testing.T) {
	const left = "ingester-left"

	for _, tc := range []struct {
		name    string
		seed    bool
		forget  string
		members map[string]InstanceDesc
	}{
		{
			name:    "an instance the ring never held",
			seed:    true,
			forget:  "ingester-unknown",
			members: partitionRingAdminZoneMembers("ingester"),
		},
		{
			name:   "an instance that has already left",
			seed:   true,
			forget: left,
			members: map[string]InstanceDesc{
				left: seededMember(left, partitionLifecyclerZones[0], LEFT),
			},
		},
		{
			name:   "a ring key that does not exist",
			seed:   false,
			forget: "ingester-unknown",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
				if tc.seed {
					partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
						FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, tc.members),
					})
				}
				before := readPartitionRing(t, guard)

				rec := partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{tc.forget}})
				assertPartitionRingAdminRedirect(t, rec)

				assert.Equal(t, 0, guard.writes())
				// Restamping a tombstone would make it outlive the window that ages it out.
				assert.Equal(t, before.Partitions, readPartitionRing(t, guard).Partitions)
			})
		})
	}
}

// The instance ID is read with FormValue, so the query string and a urlencoded body both work.
func TestPartitionRingAdmin_ForgetReadsTheInstanceFromTheQueryOrTheBody(t *testing.T) {
	const forgotten = "ingester-" + "zone-a"

	for _, tc := range []struct {
		name string
		post func(t *testing.T, admin *PartitionRingAdmin) *httptest.ResponseRecorder
	}{
		{
			name: "a urlencoded body",
			post: func(t *testing.T, admin *PartitionRingAdmin) *httptest.ResponseRecorder {
				return partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten}})
			},
		},
		{
			name: "a query string",
			post: func(t *testing.T, admin *PartitionRingAdmin) *httptest.ResponseRecorder {
				return partitionRingAdminPostQuery(t, admin, forgetParam+"="+forgotten)
			},
		},
		{
			name: "a query string carrying a csrf token",
			post: func(t *testing.T, admin *PartitionRingAdmin) *httptest.ResponseRecorder {
				return partitionRingAdminPostQuery(t, admin, forgetParam+"="+forgotten+"&csrf_token=%24__CSRF_TOKEN_PLACEHOLDER__")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
				partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
					FormatPartitionID(0): partitionRingAdminDrainedPartition(t, 0, "ingester"),
				})

				assertPartitionRingAdminRedirect(t, tc.post(t, admin))

				p := readPartitionRing(t, guard).Partitions[FormatPartitionID(0)]
				assert.Equal(t, LEFT, p.Instances[forgotten].State)
				assert.Equal(t, 1, guard.writes())
			})
		})
	}
}

func TestPartitionRingAdmin_DeletePartition(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		const held = "ingester-held"
		empty := FormatPartitionID(0)
		occupied := FormatPartitionID(1)
		deleted := FormatPartitionID(2)

		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			empty: seededPartition(t, 0, PARTITION_NON_READY, map[string]InstanceDesc{
				"ingester-gone": seededMember("ingester-gone", partitionLifecyclerZones[0], LEFT),
			}),
			occupied: seededPartition(t, 1, PARTITION_NON_READY, map[string]InstanceDesc{
				held: seededMember(held, partitionLifecyclerZones[0], ACTIVE),
			}),
			deleted: func() PartitionDesc {
				p := seededPartition(t, 2, PARTITION_DELETED, nil)
				p.Tokens = nil
				return p
			}(),
		})

		t.Run("a partition with no live member is deleted", func(t *testing.T) {
			rec := partitionRingAdminPostForm(t, admin, url.Values{deletePartitionParam: []string{empty}})
			assertPartitionRingAdminRedirect(t, rec)

			p := readPartitionRing(t, guard).Partitions[empty]
			assert.Equal(t, PARTITION_DELETED, p.State)
			assert.Empty(t, p.Tokens)
			assert.Equal(t, 1, guard.writes())
		})

		t.Run("a partition with a live member is refused", func(t *testing.T) {
			before := readPartitionRing(t, guard).Partitions[occupied]

			rec := partitionRingAdminPostForm(t, admin, url.Values{deletePartitionParam: []string{occupied}})
			assertPartitionRingAdminFailed(t, rec, http.StatusConflict)

			assert.Equal(t, before, readPartitionRing(t, guard).Partitions[occupied])
			assert.Equal(t, 1, guard.writes())
		})

		t.Run("a partition the ring does not hold answers not found", func(t *testing.T) {
			rec := partitionRingAdminPostForm(t, admin, url.Values{deletePartitionParam: []string{FormatPartitionID(9)}})
			assertPartitionRingAdminFailed(t, rec, http.StatusNotFound)

			assert.Equal(t, 1, guard.writes())
		})

		t.Run("a partition that is already deleted writes nothing", func(t *testing.T) {
			before := readPartitionRing(t, guard).Partitions[deleted]

			rec := partitionRingAdminPostForm(t, admin, url.Values{deletePartitionParam: []string{deleted}})
			assertPartitionRingAdminRedirect(t, rec)

			// Rewriting the tombstone would push out the state timestamp that ages it out.
			assert.Equal(t, before, readPartitionRing(t, guard).Partitions[deleted])
			assert.Equal(t, 1, guard.writes())
		})
	})
}

// An absent ring key holds no partition, so a delete against it is not found.
func TestPartitionRingAdmin_DeletePartitionWithNoRingKeyAnswersNotFound(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		rec := partitionRingAdminPostForm(t, admin, url.Values{deletePartitionParam: []string{FormatPartitionID(0)}})
		assertPartitionRingAdminFailed(t, rec, http.StatusNotFound)

		assert.Equal(t, 0, guard.writes())
	})
}

// A request has to name exactly one write, and nothing is guessed from none or both.
func TestPartitionRingAdmin_RefusesARequestThatNamesNoSingleWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		form url.Values
	}{
		{name: "neither parameter", form: url.Values{}},
		{name: "an empty instance ID", form: url.Values{forgetParam: []string{""}}},
		{name: "an empty partition ID", form: url.Values{deletePartitionParam: []string{""}}},
		{
			name: "both parameters",
			form: url.Values{
				forgetParam:          []string{"ingester-" + partitionLifecyclerZones[0]},
				deletePartitionParam: []string{FormatPartitionID(0)},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
				partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
					FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester")),
				})
				before := readPartitionRing(t, guard)

				rec := partitionRingAdminPostForm(t, admin, tc.form)
				assertPartitionRingAdminFailed(t, rec, http.StatusBadRequest)

				assert.Equal(t, 0, guard.writes())
				assert.Equal(t, before.Partitions, readPartitionRing(t, guard).Partitions)
			})
		})
	}
}

// A GET must stay safe to repeat, so it never reaches a write.
func TestPartitionRingAdmin_WritesNothingForAnyMethodButPost(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, admin *PartitionRingAdmin) {
		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester")),
		})

		target := partitionRingAdminPage + "?" + forgetParam + "=ingester-" + partitionLifecyclerZones[0]
		rec := partitionRingAdminServe(admin, httptest.NewRequest(http.MethodGet, target, nil))
		assertPartitionRingAdminFailed(t, rec, http.StatusMethodNotAllowed)

		assert.Equal(t, 0, guard.writes())
	})
}

// A write the KV store refuses is reported as a failure, not as a redirect.
func TestPartitionRingAdmin_AFailedKeyValueWriteIsNotARedirect(t *testing.T) {
	for _, tc := range []struct {
		name      string
		readFails bool
		form      url.Values
	}{
		{name: "forget", form: url.Values{forgetParam: []string{"ingester-" + partitionLifecyclerZones[0]}}},
		{name: "forget with an unreadable ring", readFails: true, form: url.Values{forgetParam: []string{"ingester-" + partitionLifecyclerZones[0]}}},
		{name: "delete_partition", form: url.Values{deletePartitionParam: []string{FormatPartitionID(0)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := partitionLifecyclerStore(t)
			partitionRingAdminSeed(t, store, map[string]PartitionDesc{
				FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester")),
			})
			before := readPartitionRing(t, store)

			broken := partitionRingAdminBrokenStore{Client: store, readFails: tc.readFails}
			rec := partitionRingAdminPostForm(t, newTestPartitionRingAdmin(t, broken), tc.form)
			assertPartitionRingAdminFailed(t, rec, http.StatusInternalServerError)

			assert.Equal(t, before.Partitions, readPartitionRing(t, store).Partitions)
		})
	}
}

// A forgotten member of a partition that has others rejoins the partition it owns.
func TestPartitionRingAdmin_AForgottenRunningMemberRejoinsItsPartition(t *testing.T) {
	store := partitionLifecyclerStore(t)
	admin := newTestPartitionRingAdmin(t, store)

	ls := startTestPartitionLifecyclerSet(t, store, 1, joinOnStartup, false, "")
	forgotten := ls[0]
	partition := forgotten.PartitionID()

	rec := partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten.ID}, forceParam: []string{"true"}})
	assertPartitionRingAdminRedirect(t, rec)
	require.Equal(t, LEFT, readPartitionRing(t, store).Partitions[partition].Instances[forgotten.ID].State)

	awaitPartitionMemberState(t, store, forgotten.ID, ACTIVE)
	assert.Equal(t, partition, partitionOfMember(t, store, forgotten.ID))
	assert.Equal(t, PARTITION_ACTIVE, readPartitionRing(t, store).Partitions[partition].State)
}

// Forgetting a partition's only member deletes it, and the member stays out of the ring.
func TestPartitionRingAdmin_AForgottenLoneMemberStaysOutOfTheRing(t *testing.T) {
	store := partitionLifecyclerStore(t)

	cfg := partitionLifecyclerTestConfig(store, "ingester-a-0", partitionLifecyclerZones[0])
	cfg.RingConfig.ReplicationFactor = 1
	l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
	awaitPartitionMemberState(t, store, l.ID, ACTIVE)
	partition := l.PartitionID()

	// The lifecycler reconciles against one required zone too, so the handler has to agree.
	rec := partitionRingAdminPostForm(t, newTestPartitionRingAdminWithReplicationFactor(t, store, 1),
		url.Values{forgetParam: []string{l.ID}, forceParam: []string{"true"}})
	assertPartitionRingAdminRedirect(t, rec)
	require.Equal(t, PARTITION_DELETED, readPartitionRing(t, store).Partitions[partition].State)

	awaitHeartbeats(t, l, 3)
	p := readPartitionRing(t, store).Partitions[partition]
	assert.Equal(t, PARTITION_DELETED, p.State, "a deleted partition is a tombstone")
	assert.Empty(t, p.Tokens)
	_, err := readPartitionRing(t, store).PartitionForMember(l.ID)
	assert.ErrorIs(t, err, ErrPartitionMemberNotFound)
}

// A member forgotten before it shuts down has nothing to unregister, and still stops cleanly.
func TestPartitionRingAdmin_AForgottenMemberShutsDownCleanly(t *testing.T) {
	const stopTimeout = 10 * time.Second

	for _, backend := range partitionLifecyclerBackends {
		for _, tc := range []struct {
			name              string
			replicationFactor int
			expectedState     PartitionState
		}{
			{name: "its partition keeps the other members", replicationFactor: partitionLifecyclerRF, expectedState: PARTITION_NON_READY},
			{name: "its partition is deleted", replicationFactor: 1, expectedState: PARTITION_DELETED},
		} {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				store := backend.store(t)

				zones := partitionLifecyclerZones[:tc.replicationFactor]
				ls := make([]*PartitionLifecycler, 0, len(zones))
				for _, zone := range zones {
					cfg := partitionLifecyclerTestConfig(store, "ingester-"+zone+"-0", zone)
					cfg.RingConfig.ReplicationFactor = tc.replicationFactor
					cfg.HeartbeatPeriod = time.Hour
					l := newTestPartitionLifecycler(t, cfg, joinOnStartup)
					require.NoError(t, services.StartAndAwaitRunning(context.Background(), l))
					t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), l) })
					ls = append(ls, l)
				}
				for _, l := range ls {
					awaitPartitionMemberState(t, store, l.ID, ACTIVE)
				}
				forgotten := ls[0]
				partition := forgotten.PartitionID()

				admin := newTestPartitionRingAdminWithReplicationFactor(t, store, tc.replicationFactor)
				rec := partitionRingAdminPostForm(t, admin, url.Values{forgetParam: []string{forgotten.ID}, forceParam: []string{"true"}})
				assertPartitionRingAdminRedirect(t, rec)
				require.Equal(t, tc.expectedState, readPartitionRing(t, store).Partitions[partition].State)

				// As the /shutdown endpoint does.
				forgotten.SetUnregisterOnShutdown(true)
				ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
				defer cancel()
				require.NoError(t, services.StopAndAwaitTerminated(ctx, forgotten))

				p := readPartitionRing(t, store).Partitions[partition]
				assert.Equal(t, tc.expectedState, p.State)
				assert.Equal(t, LEFT, p.Instances[forgotten.ID].State)
			})
		}
	}
}

// partitionRingAdminChangingStore applies change to the ring before the first
// compare-and-swap, which is another writer landing between the read and the swap.
type partitionRingAdminChangingStore struct {
	kv.Client
	t       *testing.T
	changed bool
	change  func(*PartitionRingDesc)
}

func (s *partitionRingAdminChangingStore) CAS(ctx context.Context, key string, f func(any) (any, bool, error)) error {
	if !s.changed {
		s.changed = true
		mutatePartitionRing(s.t, partitionRingWriter(s.Client), s.change)
	}
	return s.Client.CAS(ctx, key, f)
}

// The guard decides on the ring the swap reads, not the one the forget was planned from.
func TestPartitionRingAdmin_ForgetDecidesOnTheRingTheSwapReads(t *testing.T) {
	partitionRingAdminBackends(t, func(t *testing.T, guard *partitionCASGuard, _ *PartitionRingAdmin) {
		partitionRingAdminSeed(t, guard, map[string]PartitionDesc{
			FormatPartitionID(0): partitionRingAdminDrainedPartition(t, 0, "ingester"),
		})
		undrain := func(desc *PartitionRingDesc) {
			desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester"))
		}
		store := &partitionRingAdminChangingStore{Client: guard, t: t, change: undrain}

		rec := partitionRingAdminPostForm(t, newTestPartitionRingAdmin(t, store), url.Values{forgetParam: []string{"ingester-" + partitionLifecyclerZones[0]}})
		assertPartitionRingAdminFailed(t, rec, http.StatusConflict)

		p := readPartitionRing(t, guard).Partitions[FormatPartitionID(0)]
		assert.Equal(t, PARTITION_ACTIVE, p.State)
		assert.Len(t, partitionLiveMemberIDs(p), len(partitionLifecyclerZones))
		assert.Equal(t, 0, guard.writes())
	})
}

// A refused write aborts its swap, so the KV metrics count it as a success, not an error.
func TestPartitionRingAdmin_RefusalsAbortTheSwap(t *testing.T) {
	var aborted interface{ IsOperationAborted() bool }

	store := partitionLifecyclerStore(t)
	partitionRingAdminSeed(t, store, map[string]PartitionDesc{
		FormatPartitionID(0): seededPartition(t, 0, PARTITION_ACTIVE, partitionRingAdminZoneMembers("ingester")),
	})
	admin := newTestPartitionRingAdmin(t, store)

	_, _, _, err := admin.removeMember(context.Background(), FormatPartitionID(0), "ingester-"+partitionLifecyclerZones[0], false)
	require.ErrorIs(t, err, errForgetStopsWrites)
	require.ErrorAs(t, err, &aborted)
	assert.True(t, aborted.IsOperationAborted())

	for _, tc := range []struct {
		partitionID string
		code        int
	}{
		{partitionID: FormatPartitionID(0), code: http.StatusConflict},
		{partitionID: FormatPartitionID(7), code: http.StatusNotFound},
	} {
		store := &partitionRingAdminErrorRecorder{Client: store}
		rec := partitionRingAdminPostForm(t, newTestPartitionRingAdmin(t, store), url.Values{deletePartitionParam: []string{tc.partitionID}})
		assertPartitionRingAdminFailed(t, rec, tc.code)
		require.ErrorAsf(t, store.err, &aborted, "partition %s", tc.partitionID)
		assert.True(t, aborted.IsOperationAborted())
	}
}

// partitionRingAdminErrorRecorder keeps the error the last compare-and-swap returned.
type partitionRingAdminErrorRecorder struct {
	kv.Client
	err error
}

func (s *partitionRingAdminErrorRecorder) CAS(ctx context.Context, key string, f func(any) (any, bool, error)) error {
	s.err = s.Client.CAS(ctx, key, f)
	return s.err
}

// The handler's KV client is not the ring's, which the kv_name on its metrics tells apart.
func TestPartitionRingAdmin_RegistersItsKeyValueClientUnderItsOwnName(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	// A backend the client factory builds a new client for, not the mock the tests above share.
	cfg := Config{ReplicationFactor: partitionLifecyclerRF}
	cfg.KVStore.Store = "mock"

	r, err := NewPartitionRing(cfg, partitionRingName, partitionRingKey, log.NewNopLogger(), reg)
	require.NoError(t, err)

	admin, err := NewPartitionRingAdmin(cfg, partitionRingName, partitionRingKey, log.NewNopLogger(), reg)
	require.NoError(t, err)

	// One read per client, because a client reports nothing until it has served a request.
	_, err = r.KVClient.Get(context.Background(), partitionRingKey)
	require.NoError(t, err)
	_, err = admin.store.Get(context.Background(), partitionRingKey)
	require.NoError(t, err)

	assert.Equal(t, []string{partitionRingName + "-partition-ring", partitionRingName + partitionRingAdminKVName}, partitionRingAdminKVClientNames(t, reg))
}

// partitionRingAdminKVClientNames returns the kv_name labels on the KV request
// metrics gathered from reg, one per client that has made a request, sorted.
func partitionRingAdminKVClientNames(t *testing.T, reg prometheus.Gatherer) []string {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)

	var names []string
	for _, family := range families {
		if family.GetName() != "kv_request_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "kv_name" {
					names = append(names, label.GetValue())
				}
			}
		}
	}

	slices.Sort(names)
	return slices.Compact(names)
}

// A request the handler serves leaves the ring's view of its members' health alone.
func TestPartitionRingAdmin_ARefusedForgetLeavesTheRingHealthy(t *testing.T) {
	const (
		heartbeatTimeout = 3 * time.Second

		// pullerSyncTime is DynamoDB's default, long enough that the ring's cache is not refreshed.
		pullerSyncTime = time.Minute

		// elapsed takes the cached heartbeats past the timeout measured from a later
		// read, while they are still inside it measured from the ring's own last read.
		elapsed = 2500 * time.Millisecond
	)

	ctx := context.Background()
	clients, closer := dynamodb.NewInMemoryClientsWithConfig(2, GetPartitionRingCodec(), dynamodb.Config{
		TableName:      "partition-ring",
		PullerSyncTime: pullerSyncTime,
		MaxCasRetries:  10,
		Timeout:        time.Minute,
	}, backoff.Config{MinBackoff: time.Millisecond, MaxBackoff: 10 * time.Millisecond, MaxRetries: 10},
		log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })
	ringStore, adminStore := clients[0], clients[1]

	// One ACTIVE partition covering every zone, whose members heartbeated a second ago.
	members := partitionRingAdminZoneMembers("ingester")
	for id, member := range members {
		member.Timestamp = time.Now().Unix() - 1
		members[id] = member
	}
	mutatePartitionRing(t, ringStore, func(desc *PartitionRingDesc) {
		desc.Partitions[FormatPartitionID(0)] = seededPartition(t, 0, PARTITION_ACTIVE, members)
	})

	cfg := Config{
		ReplicationFactor:    partitionLifecyclerRF,
		ZoneAwarenessEnabled: true,
		HeartbeatTimeout:     heartbeatTimeout,
	}
	r, err := NewPartitionRingWithStoreClientAndStrategy(cfg, partitionRingName, partitionRingKey, ringStore,
		NewDefaultReplicationStrategy(), nil, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, r))
	t.Cleanup(func() { assert.NoError(t, services.StopAndAwaitTerminated(ctx, r)) })

	time.Sleep(elapsed)

	_, err = r.Get(0, Write, nil, nil, nil)
	require.NoError(t, err, "before the request")

	// A forget of a member of a partition taking writes, which the handler refuses.
	rec := partitionRingAdminPostQuery(t, newTestPartitionRingAdmin(t, adminStore),
		forgetParam+"=ingester-"+partitionLifecyclerZones[0])
	assertPartitionRingAdminFailed(t, rec, http.StatusConflict)

	_, err = r.Get(0, Write, nil, nil, nil)
	require.NoError(t, err, "after the request")
}

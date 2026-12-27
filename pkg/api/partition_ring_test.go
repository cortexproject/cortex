package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/server"

	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/services"
)

const (
	// testPartitionRingKey is ingester.PartitionRingKey, restated so this test does
	// not pull pkg/ingester into pkg/api.
	testPartitionRingKey = "partitionRing"

	partitionRingRoute       = "/ingester/ring"
	legacyPartitionRingRoute = "/ring"
)

// newPartitionRingTestAPI returns an API whose server registers its metrics in a
// registry of its own, so a test can build one on every run.
func newPartitionRingTestAPI(t *testing.T) *API {
	t.Helper()

	serverCfg := server.Config{
		HTTPListenNetwork: server.DefaultNetwork,
		Registerer:        prometheus.NewRegistry(),
	}
	s, err := server.New(serverCfg)
	require.NoError(t, err)
	t.Cleanup(s.Shutdown)

	a, err := New(Config{}, serverCfg, s, &FakeLogger{})
	require.NoError(t, err)
	return a
}

// partitionRingRequest sends a request through the API's router, asking for JSON.
func partitionRingRequest(t *testing.T, a *API, method, path string, form url.Values) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	req.Header.Set("Accept", "application/json")
	rec := httptest.NewRecorder()
	a.server.HTTP.ServeHTTP(rec, req)
	return rec
}

// partitionRingPageMemberIDs returns the member IDs a ring page's JSON lists.
func partitionRingPageMemberIDs(t *testing.T, body []byte) []string {
	t.Helper()

	var resp struct {
		Shards []struct {
			ID string `json:"id"`
		} `json:"shards"`
	}
	require.NoError(t, json.Unmarshal(body, &resp))

	ids := make([]string, 0, len(resp.Shards))
	for _, s := range resp.Shards {
		ids = append(ids, s.ID)
	}
	return ids
}

// newStartedPartitionRing builds a real *ring.PartitionRing holding one partition
// with one member, and returns the store it reads so a test can check the store
// is left alone. A drained partition is READONLY, as a scale-down leaves it, and
// otherwise it is ACTIVE.
func newStartedPartitionRing(t *testing.T, instanceID, addr string, drained bool) (*ring.PartitionRing, kv.Client) {
	t.Helper()

	kvStore, closer := consul.NewInMemoryClient(ring.GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { require.NoError(t, closer.Close()) })

	partitionState, memberState := ring.PARTITION_ACTIVE, ring.ACTIVE
	if drained {
		partitionState, memberState = ring.PARTITION_READONLY, ring.READONLY
	}

	require.NoError(t, kvStore.CAS(context.Background(), testPartitionRingKey, func(any) (any, bool, error) {
		desc := ring.NewPartitionRingDesc()
		desc.Partitions[ring.FormatPartitionID(0)] = ring.PartitionDesc{
			State:          partitionState,
			Tokens:         []uint32{1},
			StateTimestamp: time.Now().Unix(),
			Instances: map[string]ring.InstanceDesc{
				instanceID: {Addr: addr, Zone: "zone-a", State: memberState, Timestamp: time.Now().Unix()},
			},
		}
		return desc, true, nil
	}))

	r, err := ring.NewPartitionRing(ring.Config{
		KVStore:           kv.Config{Mock: kvStore},
		HeartbeatTimeout:  time.Hour,
		ReplicationFactor: 1,
	}, instanceID, testPartitionRingKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), r))
	// Cleanup is LIFO, so this runs before the KV client closes above: await
	// termination so the watch goroutine cannot outlive its store.
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), r))
	})

	return r, kvStore
}

// partitionRingMemberIDs returns the member IDs the store holds, tombstones
// included.
func partitionRingMemberIDs(t *testing.T, kvStore kv.Client) []string {
	t.Helper()

	var ids []string
	for _, p := range partitionRingDesc(t, kvStore).Partitions {
		for id := range p.Instances {
			ids = append(ids, id)
		}
	}
	return ids
}

// partitionRingLiveMemberIDs returns the member IDs the store holds that are not
// tombstones, which is what a forget takes an instance out of.
func partitionRingLiveMemberIDs(t *testing.T, kvStore kv.Client) []string {
	t.Helper()

	var ids []string
	for _, p := range partitionRingDesc(t, kvStore).Partitions {
		for id, instance := range p.Instances {
			if instance.State != ring.LEFT {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

func partitionRingDesc(t *testing.T, kvStore kv.Client) *ring.PartitionRingDesc {
	t.Helper()

	value, err := kvStore.Get(context.Background(), testPartitionRingKey)
	require.NoError(t, err)
	require.NotNil(t, value)

	return value.(*ring.PartitionRingDesc)
}

func TestRegisterPartitionRing_ServesThePartitionRing(t *testing.T) {
	a := newPartitionRingTestAPI(t)

	partitionRing, kvStore := newStartedPartitionRing(t, "ingester-1", "ip-ingester-1", false)
	a.RegisterPartitionRing(partitionRing, newTestPartitionRingAdmin(t, kvStore))

	for _, route := range []string{partitionRingRoute, legacyPartitionRingRoute} {
		rec := partitionRingRequest(t, a, http.MethodGet, route, nil)
		require.Equal(t, http.StatusOK, rec.Code, "route %s", route)
		assert.Equal(t, "application/json", rec.Header().Get("Content-Type"), "route %s", route)
		assert.Equal(t, []string{"ingester-1"}, partitionRingPageMemberIDs(t, rec.Body.Bytes()), "route %s", route)
	}

	content := a.indexPage.GetContent()
	assert.Equal(t, "Ingester Ring Status", content[SectionAdminEndpoints][partitionRingRoute])
}

// A POST on either route reaches the write handler and changes the store, while
// a GET on the same route still serves the status page.
func TestRegisterPartitionRing_PostForgetsAMember(t *testing.T) {
	for _, route := range []string{partitionRingRoute, legacyPartitionRingRoute} {
		t.Run(route, func(t *testing.T) {
			a := newPartitionRingTestAPI(t)

			partitionRing, kvStore := newStartedPartitionRing(t, "ingester-1", "ip-ingester-1", true)
			a.RegisterPartitionRing(partitionRing, newTestPartitionRingAdmin(t, kvStore))

			rec := partitionRingRequest(t, a, http.MethodPost, route, url.Values{"forget": []string{"ingester-1"}})
			require.Equal(t, http.StatusFound, rec.Code)
			assert.Equal(t, "#", rec.Header().Get("Location"))
			assert.Empty(t, partitionRingLiveMemberIDs(t, kvStore))
			// The removal is a tombstone rather than a dropped key, because a
			// gossip merge is additive and a dropped key comes back.
			assert.Equal(t, []string{"ingester-1"}, partitionRingMemberIDs(t, kvStore))

			assert.Equal(t, http.StatusOK, partitionRingRequest(t, a, http.MethodGet, route, nil).Code)
		})
	}
}

// The request a tool that scales ingesters down sends: a POST with the instance
// in the query string, a csrf_token this repo does not check, no body, and a
// client that follows the redirect. It has to end in a 2xx for a write that
// happened and above 299 for one that did not, because that status is all the
// tool reports on.
func TestRegisterPartitionRing_AnswersTheRequestAScaleDownSends(t *testing.T) {
	for _, tc := range []struct {
		name           string
		takingWrites   bool
		refuseWrites   bool
		expectedStatus int
	}{
		{name: "a write that happens", expectedStatus: http.StatusOK},
		{name: "a write the store refuses", refuseWrites: true, expectedStatus: http.StatusInternalServerError},
		{name: "a member of a partition taking writes", takingWrites: true, expectedStatus: http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newPartitionRingTestAPI(t)

			partitionRing, kvStore := newStartedPartitionRing(t, "ingester-1", "ip-ingester-1", !tc.takingWrites)
			store := kvStore
			if tc.refuseWrites {
				store = partitionRingRefusingStore{Client: kvStore}
			}
			a.RegisterPartitionRing(partitionRing, newTestPartitionRingAdmin(t, store))

			server := httptest.NewServer(a.server.HTTP)
			t.Cleanup(server.Close)

			req, err := http.NewRequest(http.MethodPost, server.URL+partitionRingRoute+"?forget=ingester-1&csrf_token=%24__CSRF_TOKEN_PLACEHOLDER__", nil)
			require.NoError(t, err)

			res, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			t.Cleanup(func() { _ = res.Body.Close() })

			assert.Equal(t, tc.expectedStatus, res.StatusCode)
			if tc.refuseWrites || tc.takingWrites {
				assert.Equal(t, []string{"ingester-1"}, partitionRingLiveMemberIDs(t, kvStore))
			} else {
				assert.Empty(t, partitionRingLiveMemberIDs(t, kvStore))
			}
		})
	}
}

// newTestPartitionRingAdmin returns the handler the routes send a POST to, over
// the given store, which it passes in through the KV config's mock. The ring the
// tests build holds one zone per partition, so it reconciles against a
// replication factor of one.
func newTestPartitionRingAdmin(t *testing.T, store kv.Client) *ring.PartitionRingAdmin {
	t.Helper()

	cfg := ring.Config{ReplicationFactor: 1}
	cfg.KVStore.Mock = store

	admin, err := ring.NewPartitionRingAdmin(cfg, "ingester", testPartitionRingKey, log.NewNopLogger(), nil)
	require.NoError(t, err)
	return admin
}

// partitionRingRefusingStore refuses every write, which is a KV store that is
// unreachable or rejecting writes.
type partitionRingRefusingStore struct {
	kv.Client
}

func (partitionRingRefusingStore) CAS(_ context.Context, _ string, _ func(any) (any, bool, error)) error {
	return errors.New("the key-value store is unavailable")
}

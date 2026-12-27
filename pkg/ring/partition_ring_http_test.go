package ring

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ringStatusTimeLayout is the layout time.Time.String() produces, which is what
// the page writes its timestamps in and what tools parse them with.
const ringStatusTimeLayout = "2006-01-02 15:04:05.999999999 -0700 MST"

// ringStatusTime decodes a timestamp the page rendered.
type ringStatusTime struct {
	time.Time
}

func (t *ringStatusTime) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	parsed, err := time.Parse(ringStatusTimeLayout, raw)
	if err != nil {
		return err
	}

	t.Time = parsed
	return nil
}

// ringStatusResponse and ringStatusShard are how a tool that scales ingesters
// down decodes this page, restated here so dropping or reformatting any of these
// keys fails this test. The same types decode the instance ring's page.
type ringStatusResponse struct {
	Shards             []ringStatusShard `json:"shards"`
	Now                time.Time         `json:"now"`
	StorageLastUpdated time.Time         `json:"storageLastUpdated"`
}

type ringStatusShard struct {
	ID            string         `json:"id"`
	State         string         `json:"state"`
	Address       string         `json:"address"`
	Zone          string         `json:"zone"`
	LastHeartbeat ringStatusTime `json:"timestamp"`
}

// partitionRingStatus decodes the whole page, including the keys only the
// partition ring has.
type partitionRingStatus struct {
	Shards     []partitionRingStatusShard     `json:"shards"`
	Partitions []partitionRingStatusPartition `json:"partitions"`
}

type partitionRingStatusShard struct {
	ID                  string `json:"id"`
	State               string `json:"state"`
	Address             string `json:"address"`
	Zone                string `json:"zone"`
	HeartbeatTimestamp  string `json:"timestamp"`
	RegisteredTimestamp string `json:"registered_timestamp"`
	Partition           string `json:"partition"`
	PartitionState      string `json:"partition_state"`
}

type partitionRingStatusPartition struct {
	ID             string   `json:"id"`
	State          string   `json:"state"`
	StateTimestamp string   `json:"state_timestamp"`
	Members        []string `json:"members"`
	ActiveMembers  []string `json:"active_members"`
	Tokens         []uint32 `json:"tokens"`
}

// partitionRingServe renders the page. query is the raw query string, without
// the leading "?".
func partitionRingServe(t *testing.T, r *PartitionRing, accept, query string) *httptest.ResponseRecorder {
	t.Helper()

	target := "/ingester/ring"
	if query != "" {
		target += "?" + query
	}

	req := httptest.NewRequest(http.MethodGet, target, nil)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

// partitionRingServeStatus renders the page as JSON and decodes it.
func partitionRingServeStatus(t *testing.T, r *PartitionRing) partitionRingStatus {
	t.Helper()

	rec := partitionRingServe(t, r, "application/json", "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var status partitionRingStatus
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &status))
	return status
}

// The in-memory KV client reports the current time as its last update time, so a
// member whose heartbeat is older than the timeout is already stale and no write
// to the store is needed to make it so.
func TestPartitionRing_ServeHTTP_DecodesWithTheInstanceRingTypes(t *testing.T) {
	stale := time.Now().Add(-time.Hour)
	fresh := time.Now()

	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute},
		partitionRingSpec{
			id:     "p-0",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				{id: "ing-a", addr: "10.0.0.1:9095", zone: "zone-a", state: ACTIVE, heartbeat: fresh},
				{id: "ing-b", addr: "10.0.0.2:9095", zone: "zone-b", state: READONLY, heartbeat: fresh},
				{id: "ing-c", addr: "10.0.0.3:9095", zone: "zone-c", state: LEAVING, heartbeat: fresh},
			},
		},
		partitionRingSpec{
			id:     "p-1",
			state:  PARTITION_READONLY,
			tokens: []uint32{200},
			members: []partitionRingMember{
				// Past the heartbeat timeout, so it reads as Unhealthy whatever its own state.
				{id: "ing-d", addr: "10.0.0.4:9095", zone: "zone-a", state: ACTIVE, heartbeat: stale},
			},
		},
	)

	rec := partitionRingServe(t, r, "application/json", "")
	require.Equal(t, http.StatusOK, rec.Code)

	var status ringStatusResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &status))
	require.Len(t, status.Shards, 4)
	assert.WithinDuration(t, time.Now(), status.Now, time.Minute)
	assert.WithinDuration(t, time.Now(), status.StorageLastUpdated, time.Minute)

	expected := []ringStatusShard{
		{ID: "ing-a", State: "ACTIVE", Address: "10.0.0.1:9095", Zone: "zone-a"},
		{ID: "ing-b", State: "READONLY", Address: "10.0.0.2:9095", Zone: "zone-b"},
		{ID: "ing-c", State: "LEAVING", Address: "10.0.0.3:9095", Zone: "zone-c"},
		{ID: "ing-d", State: "Unhealthy", Address: "10.0.0.4:9095", Zone: "zone-a"},
	}
	heartbeats := map[string]time.Time{"ing-a": fresh, "ing-b": fresh, "ing-c": fresh, "ing-d": stale}

	for i, want := range expected {
		got := status.Shards[i]
		assert.Equal(t, want.ID, got.ID)
		assert.Equal(t, want.State, got.State, "member %s", want.ID)
		assert.Equal(t, want.Address, got.Address, "member %s", want.ID)
		assert.Equal(t, want.Zone, got.Zone, "member %s", want.ID)
		assert.Equal(t, heartbeats[want.ID].Unix(), got.LastHeartbeat.Unix(), "member %s", want.ID)
	}
}

func TestPartitionRing_ServeHTTP_ShardsHoldTheirPartition(t *testing.T) {
	registeredAt := time.Now().Add(-24 * time.Hour)

	desc := partitionRingMakeDesc(
		partitionRingSpec{
			id:      "p-2",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: partitionRingThreeZoneMembers("ing"),
		},
		partitionRingSpec{
			id:      "p-10",
			state:   PARTITION_NON_READY,
			tokens:  []uint32{200},
			members: []partitionRingMember{partitionRingActiveMember("ing-z", "zone-a")},
		},
	)

	// The helper leaves the registration time unset, which renders as an empty
	// string; set one member's so the rendered form is covered too.
	p := desc.Partitions["p-2"]
	instance := p.Instances["ing-a"]
	instance.RegisteredTimestamp = registeredAt.Unix()
	p.Instances["ing-a"] = instance
	desc.Partitions["p-2"] = p

	r := partitionRingFromDesc(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute}, desc)
	status := partitionRingServeStatus(t, r)

	assert.Equal(t, []partitionRingStatusShard{
		{
			ID: "ing-a", State: "ACTIVE", Address: "ing-a", Zone: "zone-a",
			HeartbeatTimestamp:  status.Shards[0].HeartbeatTimestamp,
			RegisteredTimestamp: registeredAt.Truncate(time.Second).String(),
			Partition:           "p-2", PartitionState: "PARTITION_ACTIVE",
		},
		{
			ID: "ing-b", State: "ACTIVE", Address: "ing-b", Zone: "zone-b",
			HeartbeatTimestamp: status.Shards[1].HeartbeatTimestamp,
			Partition:          "p-2", PartitionState: "PARTITION_ACTIVE",
		},
		{
			ID: "ing-c", State: "ACTIVE", Address: "ing-c", Zone: "zone-c",
			HeartbeatTimestamp: status.Shards[2].HeartbeatTimestamp,
			Partition:          "p-2", PartitionState: "PARTITION_ACTIVE",
		},
		{
			ID: "ing-z", State: "ACTIVE", Address: "ing-z", Zone: "zone-a",
			HeartbeatTimestamp: status.Shards[3].HeartbeatTimestamp,
			Partition:          "p-10", PartitionState: "PARTITION_NON_READY",
		},
	}, status.Shards)
}

// A LEFT tombstone, an instance in an excluded zone and a DELETED partition are
// all out of the routing view, so the page must not report them either.
func TestPartitionRing_ServeHTTP_HidesWhatTheRingDoesNotRoute(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute, ExcludedZones: []string{"zone-excluded"}},
		partitionRingSpec{
			id:     "p-0",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("ing-a", "zone-a"),
				{id: "ing-gone", zone: "zone-b", state: LEFT},
				partitionRingActiveMember("ing-excluded", "zone-excluded"),
			},
		},
		partitionRingSpec{
			id:      "p-1",
			state:   PARTITION_DELETED,
			tokens:  []uint32{200},
			members: []partitionRingMember{partitionRingActiveMember("ing-deleted", "zone-a")},
		},
	)

	status := partitionRingServeStatus(t, r)

	require.Len(t, status.Shards, 1)
	assert.Equal(t, "ing-a", status.Shards[0].ID)
	require.Len(t, status.Partitions, 1)
	assert.Equal(t, "p-0", status.Partitions[0].ID)
	assert.Equal(t, []string{"ing-a"}, status.Partitions[0].Members)
}

func TestPartitionRing_ServeHTTP_PartitionsSortedByIndex(t *testing.T) {
	stateSince := time.Now().Add(-time.Hour)

	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute},
		partitionRingSpec{
			id:             "p-10",
			state:          PARTITION_ACTIVE,
			tokens:         []uint32{300, 100},
			members:        partitionRingThreeZoneMembers("ing-10"),
			stateTimestamp: stateSince,
		},
		partitionRingSpec{
			id:             "p-2",
			state:          PARTITION_READONLY,
			tokens:         []uint32{200},
			members:        partitionRingThreeZoneMembers("ing-2"),
			stateTimestamp: stateSince,
		},
	)

	status := partitionRingServeStatus(t, r)

	assert.Equal(t, []partitionRingStatusPartition{
		{
			ID:             "p-2",
			State:          "PARTITION_READONLY",
			StateTimestamp: stateSince.Truncate(time.Second).String(),
			Members:        []string{"ing-2-a", "ing-2-b", "ing-2-c"},
			ActiveMembers:  []string{"ing-2-a", "ing-2-b", "ing-2-c"},
			Tokens:         []uint32{200},
		},
		{
			ID:             "p-10",
			State:          "PARTITION_ACTIVE",
			StateTimestamp: stateSince.Truncate(time.Second).String(),
			Members:        []string{"ing-10-a", "ing-10-b", "ing-10-c"},
			ActiveMembers:  []string{"ing-10-a", "ing-10-b", "ing-10-c"},
			Tokens:         []uint32{100, 300},
		},
	}, status.Partitions)
}

// active_members are the members a write can use, so a member past its heartbeat
// timeout and a member that isn't ACTIVE both drop out of it while staying in
// members. A partition whose active members fall below a quorum fails writes.
func TestPartitionRing_ServeHTTP_ActiveMembers(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute},
		partitionRingSpec{
			id:     "p-0",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{100},
			members: []partitionRingMember{
				partitionRingActiveMember("ing-a", "zone-a"),
				{id: "ing-b", zone: "zone-b", state: ACTIVE, heartbeat: time.Now().Add(-time.Hour)},
				partitionRingActiveMember("ing-c", "zone-c"),
			},
		},
		partitionRingSpec{
			id:     "p-1",
			state:  PARTITION_ACTIVE,
			tokens: []uint32{200},
			members: []partitionRingMember{
				partitionRingActiveMember("ing-d", "zone-a"),
				{id: "ing-e", zone: "zone-b", state: LEAVING},
				{id: "ing-f", zone: "zone-c", state: PENDING},
			},
		},
	)

	status := partitionRingServeStatus(t, r)

	require.Len(t, status.Partitions, 2)
	assert.Equal(t, []string{"ing-a", "ing-b", "ing-c"}, status.Partitions[0].Members)
	assert.Equal(t, []string{"ing-a", "ing-c"}, status.Partitions[0].ActiveMembers)
	assert.Equal(t, []string{"ing-d", "ing-e", "ing-f"}, status.Partitions[1].Members)
	assert.Equal(t, []string{"ing-d"}, status.Partitions[1].ActiveMembers)

	// The page agrees with the write path: p-1 has one active member of three.
	_, err := r.Get(150, Write, nil, nil, nil)
	assert.Error(t, err)

	require.Len(t, status.Shards, 6)
	assert.Equal(t, "Unhealthy", status.Shards[1].State)
}

// An instance listed in two partitions is one routing target, so shards reports
// it once, under the partition the ring routes it in. Both partitions still list
// it, so the page shows the duplicate.
func TestPartitionRing_ServeHTTP_InstanceInTwoPartitions(t *testing.T) {
	older := time.Now().Add(-30 * time.Second)
	newer := time.Now()

	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute},
		partitionRingSpec{
			id:      "p-0",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{100},
			members: []partitionRingMember{{id: "ing-a", addr: "10.0.0.1:9095", zone: "zone-a", state: ACTIVE, heartbeat: older}},
		},
		partitionRingSpec{
			id:      "p-1",
			state:   PARTITION_READONLY,
			tokens:  []uint32{200},
			members: []partitionRingMember{{id: "ing-a", addr: "10.0.0.2:9095", zone: "zone-a", state: ACTIVE, heartbeat: newer}},
		},
	)

	status := partitionRingServeStatus(t, r)

	require.Len(t, status.Shards, 1)
	assert.Equal(t, "ing-a", status.Shards[0].ID)
	assert.Equal(t, "p-1", status.Shards[0].Partition)
	assert.Equal(t, "PARTITION_READONLY", status.Shards[0].PartitionState)

	// The same entry the ring routes to.
	healthy, _, err := r.GetAllInstanceDescs(Reporting)
	require.NoError(t, err)
	require.Len(t, healthy, 1)
	assert.Equal(t, healthy[0].Addr, status.Shards[0].Address)

	require.Len(t, status.Partitions, 2)
	assert.Equal(t, []string{"ing-a"}, status.Partitions[0].Members)
	assert.Equal(t, []string{"ing-a"}, status.Partitions[1].Members)
}

// An empty ring is a ring with nothing in it, not a missing page, and its lists
// are empty rather than null.
func TestPartitionRing_ServeHTTP_EmptyRing(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute})

	rec := partitionRingServe(t, r, "application/json", "")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), `"shards":[]`)
	assert.Contains(t, rec.Body.String(), `"partitions":[]`)
}

// The page's buttons post to the admin handler, which is registered on the same
// URL: one Forget per member, and a Delete only on a partition with no member,
// because deleting one that still has a live member is refused.
func TestPartitionRing_ServeHTTP_HTML(t *testing.T) {
	r := partitionRingMakeRing(t, Config{ReplicationFactor: 3, HeartbeatTimeout: time.Minute},
		partitionRingSpec{
			id:      "p-0",
			state:   PARTITION_ACTIVE,
			tokens:  []uint32{1234567},
			members: partitionRingThreeZoneMembers("ing"),
		},
		partitionRingSpec{
			id:      "p-1",
			state:   PARTITION_NON_READY,
			tokens:  []uint32{7654321},
			members: []partitionRingMember{{id: "ing-gone", zone: "zone-a", state: LEFT}},
		},
	)

	rec := partitionRingServe(t, r, "", "")
	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	assert.Contains(t, body, "Partition Ring Status")
	assert.Contains(t, body, "p-0")
	assert.Contains(t, body, "ing-a")
	assert.Contains(t, body, "zone-c")
	assert.NotContains(t, body, "1234567")

	assert.Contains(t, body, `<form action="" method="POST">`)
	assert.Contains(t, body, `<input type="hidden" name="csrf_token" value="$__CSRF_TOKEN_PLACEHOLDER__">`)
	for _, member := range []string{"ing-a", "ing-b", "ing-c"} {
		assert.Contains(t, body, `<button name="forget" value="`+member+`" type="submit">Forget</button>`)
	}
	assert.Equal(t, 3, strings.Count(body, `name="forget"`), "one Forget button per member")

	assert.Contains(t, body, `<button name="delete_partition" value="p-1" type="submit">Delete</button>`)
	assert.NotContains(t, body, `name="delete_partition" value="p-0"`)
	assert.Equal(t, 1, strings.Count(body, `name="delete_partition"`), "a Delete button only on a partition with no member")

	withTokens := partitionRingServe(t, r, "", "tokens=true")
	require.Equal(t, http.StatusOK, withTokens.Code)
	assert.Contains(t, withTokens.Body.String(), "1234567")
}

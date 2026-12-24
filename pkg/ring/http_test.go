package ring

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRing_ServeHTTP_RenewedTimestamp(t *testing.T) {
	cfg := Config{HeartbeatTimeout: time.Hour, ReplicationFactor: 1}
	r, err := NewWithStoreClientAndStrategy(cfg, testRingName, testRingKey, &MockClient{}, NewDefaultReplicationStrategy(), prometheus.NewRegistry(), log.NewNopLogger())
	require.NoError(t, err)

	renewedAt := time.Unix(1700000000, 0)
	r.updateRingState(&Desc{Ingesters: map[string]InstanceDesc{
		"renewed":     {Addr: "addr-1", Timestamp: time.Now().Unix(), Tokens: []uint32{1}, RenewedTimestamp: renewedAt.Unix()},
		"not-renewed": {Addr: "addr-2", Timestamp: time.Now().Unix(), Tokens: []uint32{2}},
	}})

	req := httptest.NewRequest(http.MethodGet, "/ring", nil)
	req.Header.Set("Accept", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	var resp struct {
		Shards []struct {
			ID               string `json:"id"`
			RenewedTimestamp string `json:"renewed_timestamp"`
		} `json:"shards"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	renewed := map[string]string{}
	for _, s := range resp.Shards {
		renewed[s.ID] = s.RenewedTimestamp
	}
	assert.Equal(t, map[string]string{"renewed": renewedAt.String(), "not-renewed": ""}, renewed)

	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ring", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "<th>Renewed At</th>")
	// The template escapes "+" in the zone offset, so match the date and time only.
	assert.Contains(t, rec.Body.String(), "<td>"+renewedAt.Format("2006-01-02 15:04:05"))
}

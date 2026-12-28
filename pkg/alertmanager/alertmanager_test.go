package alertmanager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/silence/silencepb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/test"
)

func TestSilencesLimits(t *testing.T) {
	user := "test"

	reg := prometheus.NewPedanticRegistry()
	maxSilencesCount := 3
	maxSilencesSizeBytes := 500
	am, err := New(&Config{
		UserID:          user,
		Logger:          log.NewNopLogger(),
		Limits:          &mockAlertManagerLimits{maxSilencesCount: maxSilencesCount, maxSilencesSizeBytes: maxSilencesSizeBytes},
		TenantDataDir:   t.TempDir(),
		ExternalURL:     &url.URL{Path: "/am"},
		ShardingEnabled: false,
		GCInterval:      30 * time.Minute,
	}, reg)
	require.NoError(t, err)
	defer am.StopAndWait()

	t.Run("Test maxSilencesCount", func(t *testing.T) {
		createSilences := func() *silencepb.Silence {
			return &silencepb.Silence{
				Matchers: []*silencepb.Matcher{{Name: "name", Pattern: "pattern"}},
				StartsAt: timestamppb.New(time.Now()),
				EndsAt:   timestamppb.New(time.Now().Add(time.Minute * 30)),
			}
		}
		ctx := context.Background()

		// create silences up to maxSilencesCount
		for range maxSilencesCount {
			err := am.silences.Set(ctx, createSilences())
			require.NoError(t, err)
		}

		// exceeds limit
		err = am.silences.Set(ctx, createSilences())
		require.Error(t, err)
		require.Equal(t, fmt.Sprintf("exceeded maximum number of silences: %d (limit: %d)", maxSilencesCount, maxSilencesCount), err.Error())

		// expire whole silences
		silences, _, err := am.silences.Query(ctx)
		require.NoError(t, err)
		for _, s := range silences {
			err := am.silences.Expire(ctx, s.Id)
			require.NoError(t, err)
		}

		// check maxSilencesCount includes expired silences
		err = am.silences.Set(ctx, createSilences())
		require.Error(t, err)
		require.Equal(t, fmt.Sprintf("exceeded maximum number of silences: %d (limit: %d)", maxSilencesCount, maxSilencesCount), err.Error())

		// GC
		n, err := am.silences.GC()
		require.NoError(t, err)
		require.Equal(t, maxSilencesCount, n)
	})
	t.Run("Test maxSilencesSizeBytes", func(t *testing.T) {
		bigSilences := &silencepb.Silence{
			Matchers: []*silencepb.Matcher{{Name: strings.Repeat("a", maxSilencesSizeBytes/2+1), Pattern: strings.Repeat("b", maxSilencesSizeBytes/2+1)}},
			StartsAt: timestamppb.New(time.Now()),
			EndsAt:   timestamppb.New(time.Now().Add(time.Minute * 30)),
		}

		err = am.silences.Set(context.Background(), bigSilences)
		require.Error(t, err)
		require.True(t, strings.Contains(err.Error(), "silence exceeded maximum size"))
	})
}

func TestDispatcherGroupLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		groups           int
		groupsLimit      int
		expectedFailures int
	}{
		"no limit":   {groups: 5, groupsLimit: 0, expectedFailures: 0},
		"high limit": {groups: 5, groupsLimit: 10, expectedFailures: 0},
		"low limit":  {groups: 5, groupsLimit: 3, expectedFailures: 4}, // 2 groups that fail, 2 alerts per group = 4 failures
	} {
		t.Run(name, func(t *testing.T) {
			createAlertmanagerAndSendAlerts(t, tc.groups, tc.groupsLimit, tc.expectedFailures)
		})
	}
}

func createAlertmanagerAndSendAlerts(t *testing.T, alertGroups, groupsLimit, expectedFailures int) {
	user := "test"

	reg := prometheus.NewPedanticRegistry()
	am, err := New(&Config{
		UserID:          user,
		Logger:          log.NewNopLogger(),
		Limits:          &mockAlertManagerLimits{maxDispatcherAggregationGroups: groupsLimit},
		TenantDataDir:   t.TempDir(),
		ExternalURL:     &url.URL{Path: "/am"},
		ShardingEnabled: false,
		GCInterval:      30 * time.Minute,
	}, reg)
	require.NoError(t, err)
	defer am.StopAndWait()

	cfgRaw := `receivers:
- name: 'prod'

route:
  group_by: ['alertname']
  group_wait: 10ms
  group_interval: 10ms
  receiver: 'prod'`

	cfg, err := config.Load(cfgRaw)
	require.NoError(t, err)

	now := time.Now()

	for i := range alertGroups {
		alertName := model.LabelValue(fmt.Sprintf("Alert-%d", i))

		inputAlerts := []*alert.Alert{
			{
				Labels: model.LabelSet{
					"alertname": alertName,
					"a":         "b",
				},
				Annotations:  model.LabelSet{"foo": "bar"},
				StartsAt:     now,
				EndsAt:       now.Add(5 * time.Minute),
				GeneratorURL: "http://example.com/prometheus",
				UpdatedAt:    now,
				Timeout:      false,
			},

			{
				Labels: model.LabelSet{
					"alertname": alertName,
					"z":         "y",
				},
				Annotations:  model.LabelSet{"foo": "bar"},
				StartsAt:     now,
				EndsAt:       now.Add(5 * time.Minute),
				GeneratorURL: "http://example.com/prometheus",
				UpdatedAt:    now,
				Timeout:      false,
			},
		}
		require.NoError(t, am.alerts.Put(context.Background(), inputAlerts...))
	}

	// Apply the config after the alerts were put: the dispatcher then routes all
	// of them synchronously, from its initial slurp (a single goroutine), before
	// ApplyConfig returns. Routing them through the concurrent post-loading
	// ingestion workers instead would make the aggregation-group limit
	// accounting - and so the metric asserted below - nondeterministic, because
	// the vendored dispatcher's limit check reads the group counter without
	// synchronization with concurrent group creation.
	require.NoError(t, am.ApplyConfig(user, cfg, cfgRaw))

	// Give it some time, as alerts are sent to dispatcher asynchronously.
	test.Poll(t, 3*time.Second, nil, func() any {
		return testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
		# HELP alertmanager_dispatcher_aggregation_group_limit_reached_total Number of times when dispatcher failed to create new aggregation group due to limit.
		# TYPE alertmanager_dispatcher_aggregation_group_limit_reached_total counter
		alertmanager_dispatcher_aggregation_group_limit_reached_total %d
	`, expectedFailures)), "alertmanager_dispatcher_aggregation_group_limit_reached_total")
	})
}

// TestAlertmanagerStopBeforeDispatcherStart is a regression test for the data
// race between ApplyConfig and Stop (issue #7603): ApplyConfig used to spawn
// the dispatcher and inhibitor Run goroutines without waiting for them to
// start, so a Stop shortly after could run Dispatcher.Stop's finished.Wait()
// concurrently with the WaitGroup's first Add() inside Dispatcher.Run() - a
// WaitGroup contract violation reported under -race - and could be silently
// ignored by an inhibitor whose Run had not yet installed its cancel function.
// The loop intentionally mirrors the supported, serialized lifecycle contract
// (callers of ApplyConfig and Stop are serialized by
// MultitenantAlertmanager.alertmanagersMtx): no concurrency is needed to
// trigger the race because the racing actor is the spawned Run goroutine
// itself.
func TestAlertmanagerStopBeforeDispatcherStart(t *testing.T) {
	const user = "test"

	cfgRaw := `receivers:
- name: 'prod'

route:
  group_by: ['alertname']
  receiver: 'prod'`

	cfg, err := config.Load(cfgRaw)
	require.NoError(t, err)

	for i := range 30 {
		am, err := New(&Config{
			UserID:          user,
			Logger:          log.NewNopLogger(),
			Limits:          &mockAlertManagerLimits{},
			TenantDataDir:   t.TempDir(),
			ExternalURL:     &url.URL{Path: "/am"},
			ShardingEnabled: false,
			GCInterval:      30 * time.Minute,
		}, prometheus.NewPedanticRegistry())
		require.NoError(t, err)

		require.NoError(t, am.ApplyConfig(user, cfg, cfgRaw))

		// One iteration also exercises the reload path: a second ApplyConfig
		// stops the previous generation's dispatcher and inhibitor right after
		// their Run goroutines were spawned.
		if i == 0 {
			require.NoError(t, am.ApplyConfig(user, cfg, cfgRaw))
		}

		am.StopAndWait()
	}
}

var (
	alert1 = model.Alert{
		Labels:       model.LabelSet{"alert": "first", "alertname": "alert1"},
		Annotations:  model.LabelSet{"job": "test"},
		StartsAt:     time.Now(),
		EndsAt:       time.Now(),
		GeneratorURL: "some URL",
	}
	alert1Size = alertSize(alert1)

	alert2 = model.Alert{
		Labels:       model.LabelSet{"alert": "second", "alertname": "alert2"},
		Annotations:  model.LabelSet{"job": "test", "cluster": "prod"},
		StartsAt:     time.Now(),
		EndsAt:       time.Now(),
		GeneratorURL: "some URL",
	}
	alert2Size = alertSize(alert2)
)

type callbackOp struct {
	alert               *alert.Alert
	existing            bool
	delete              bool // true=delete, false=insert.
	expectedInsertError error

	// expected values after operation.
	expectedCount     int
	expectedTotalSize int
}

func TestAlertsLimiterWithNoLimits(t *testing.T) {
	ops := []callbackOp{
		{alert: &alert.Alert{Alert: alert1}, existing: false, expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedCount: 2, expectedTotalSize: alert1Size + alert2Size},
		{alert: &alert.Alert{Alert: alert2}, delete: true, expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert1}, delete: true, expectedCount: 0, expectedTotalSize: 0},
	}

	testLimiter(t, &mockAlertManagerLimits{}, ops)
}

func TestAlertsLimiterWithCountLimit(t *testing.T) {
	alert2WithMoreAnnotations := alert2
	alert2WithMoreAnnotations.Annotations = model.LabelSet{"job": "test", "cluster": "prod", "new": "super-long-annotation"}
	alert2WithMoreAnnotationsSize := alertSize(alert2WithMoreAnnotations)

	ops := []callbackOp{
		{alert: &alert.Alert{Alert: alert1}, existing: false, expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedInsertError: fmt.Errorf(errTooManyAlerts, 1, alert2.Name()), expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert1}, delete: true, expectedCount: 0, expectedTotalSize: 0},

		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedCount: 1, expectedTotalSize: alert2Size},
		// Update of existing alert works -- doesn't change count.
		{alert: &alert.Alert{Alert: alert2WithMoreAnnotations}, existing: true, expectedCount: 1, expectedTotalSize: alert2WithMoreAnnotationsSize},
		{alert: &alert.Alert{Alert: alert2}, delete: true, expectedCount: 0, expectedTotalSize: 0},
	}

	testLimiter(t, &mockAlertManagerLimits{maxAlertsCount: 1}, ops)
}

func TestAlertsLimiterWithSizeLimit(t *testing.T) {
	alert2WithMoreAnnotations := alert2
	alert2WithMoreAnnotations.Annotations = model.LabelSet{"job": "test", "cluster": "prod", "new": "super-long-annotation"}

	ops := []callbackOp{
		{alert: &alert.Alert{Alert: alert1}, existing: false, expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedInsertError: fmt.Errorf(errAlertsTooBig, alert2Size), expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert2WithMoreAnnotations}, existing: false, expectedInsertError: fmt.Errorf(errAlertsTooBig, alert2Size), expectedCount: 1, expectedTotalSize: alert1Size},
		{alert: &alert.Alert{Alert: alert1}, delete: true, expectedCount: 0, expectedTotalSize: 0},

		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedCount: 1, expectedTotalSize: alert2Size},
		{alert: &alert.Alert{Alert: alert2}, delete: true, expectedCount: 0, expectedTotalSize: 0},
	}

	// Prerequisite for this test. We set size limit to alert2Size, but inserting alert1 first will prevent insertion of alert2.
	require.True(t, alert2Size > alert1Size)

	testLimiter(t, &mockAlertManagerLimits{maxAlertsSizeBytes: alert2Size}, ops)
}

func TestAlertsLimiterWithSizeLimitAndAnnotationUpdate(t *testing.T) {
	alert2WithMoreAnnotations := alert2
	alert2WithMoreAnnotations.Annotations = model.LabelSet{"job": "test", "cluster": "prod", "new": "super-long-annotation"}
	alert2WithMoreAnnotationsSize := alertSize(alert2WithMoreAnnotations)

	// Updating alert with larger annotation that goes over the size limit fails.
	testLimiter(t, &mockAlertManagerLimits{maxAlertsSizeBytes: alert2Size}, []callbackOp{
		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedCount: 1, expectedTotalSize: alert2Size},
		{alert: &alert.Alert{Alert: alert2WithMoreAnnotations}, existing: true, expectedInsertError: fmt.Errorf(errAlertsTooBig, alert2Size), expectedCount: 1, expectedTotalSize: alert2Size},
	})

	// Updating alert with larger annotations in the limit works fine.
	testLimiter(t, &mockAlertManagerLimits{maxAlertsSizeBytes: alert2WithMoreAnnotationsSize}, []callbackOp{
		{alert: &alert.Alert{Alert: alert2}, existing: false, expectedCount: 1, expectedTotalSize: alert2Size},
		{alert: &alert.Alert{Alert: alert2WithMoreAnnotations}, existing: true, expectedCount: 1, expectedTotalSize: alert2WithMoreAnnotationsSize},
		{alert: &alert.Alert{Alert: alert2}, existing: true, expectedCount: 1, expectedTotalSize: alert2Size},
	})
}

// testLimiter sends sequence of alerts to limiter, and checks if limiter updated reacted correctly.
func testLimiter(t *testing.T, limits Limits, ops []callbackOp) {
	reg := prometheus.NewPedanticRegistry()

	limiter := newAlertsLimiter("test", limits, reg)

	for ix, op := range ops {
		if op.delete {
			limiter.PostDelete(op.alert)
		} else {
			err := limiter.PreStore(op.alert, op.existing)
			require.Equal(t, op.expectedInsertError, err, "op %d", ix)
			if err == nil {
				limiter.PostStore(op.alert, op.existing)
			}
		}

		count, totalSize := limiter.currentStats()

		assert.Equal(t, op.expectedCount, count, "wrong count, op %d", ix)
		assert.Equal(t, op.expectedTotalSize, totalSize, "wrong total size, op %d", ix)
	}
}

func TestAlertmanagerHTTPHandlerLabels(t *testing.T) {
	am, err := New(&Config{
		UserID:        "test",
		Logger:        log.NewNopLogger(),
		Limits:        &mockAlertManagerLimits{},
		TenantDataDir: t.TempDir(),
		ExternalURL:   &url.URL{Path: "/am"},
		GCInterval:    30 * time.Minute,
	}, prometheus.NewRegistry())
	require.NoError(t, err)
	defer am.StopAndWait()

	for path, status := range map[string]int{
		"silences":  http.StatusOK,
		"unknown-a": http.StatusNotFound,
		"unknown-b": http.StatusNotFound,
	} {
		req := httptest.NewRequest(http.MethodGet, "/am/api/v2/"+path, nil)
		rec := httptest.NewRecorder()
		am.mux.ServeHTTP(rec, req)
		require.Equal(t, status, rec.Code, path)
	}

	metrics := newAlertmanagerMetrics()
	metrics.addUserRegistry("test", am.registry)
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(metrics)
	families, err := reg.Gather()
	require.NoError(t, err)

	const name = "cortex_alertmanager_http_request_duration_seconds"
	require.Equal(t, uint64(1), util.GetSumOfHistogramSampleCount(families, name, labels.Selector{
		labels.MustNewMatcher(labels.MatchEqual, "handler", "/api/v2/silences"),
	}))
	require.Equal(t, uint64(2), util.GetSumOfHistogramSampleCount(families, name, labels.Selector{
		labels.MustNewMatcher(labels.MatchEqual, "handler", "other"),
	}))
}

// TestAlertmanagerAPIReportsAlertStatus verifies that the Alertmanager API
// reports correct alert states (active vs suppressed) rather than falling back
// to the default "unprocessed" state.
func TestAlertmanagerAPIReportsAlertStatus(t *testing.T) {
	const user = "test"

	am, err := New(&Config{
		UserID:          user,
		Logger:          log.NewNopLogger(),
		Limits:          &mockAlertManagerLimits{},
		TenantDataDir:   t.TempDir(),
		ExternalURL:     &url.URL{Path: "/am"},
		ShardingEnabled: false,
		GCInterval:      30 * time.Minute,
	}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	defer am.StopAndWait()

	cfgRaw := `receivers:
- name: 'prod'

route:
  group_by: ['alertname']
  group_wait: 10ms
  group_interval: 10ms
  receiver: 'prod'`
	cfg, err := config.Load(cfgRaw)
	require.NoError(t, err)
	require.NoError(t, am.ApplyConfig(user, cfg, cfgRaw))

	now := time.Now().UTC()
	postJSON := func(path string, payload any) *httptest.ResponseRecorder {
		b, err := json.Marshal(payload)
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, "http://alertmanager"+path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		am.mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Post alerts via HTTP API
	alertsPayload := []map[string]any{
		{
			"labels":   map[string]string{"alertname": "ActiveAlert", "severity": "critical"},
			"startsAt": now.Add(-time.Minute).Format(time.RFC3339),
			"endsAt":   now.Add(time.Hour).Format(time.RFC3339),
		},
		{
			"labels":   map[string]string{"alertname": "SilencedAlert", "severity": "warning"},
			"startsAt": now.Add(-time.Minute).Format(time.RFC3339),
			"endsAt":   now.Add(time.Hour).Format(time.RFC3339),
		},
	}
	recAlerts := postJSON("/am/api/v2/alerts", alertsPayload)
	require.Equal(t, http.StatusOK, recAlerts.Code, recAlerts.Body.String())

	// 2. Post a silence for SilencedAlert
	silencePayload := map[string]any{
		"matchers": []map[string]any{
			{"name": "alertname", "value": "SilencedAlert", "isRegex": false},
		},
		"startsAt":  now.Add(-time.Minute).Format(time.RFC3339),
		"endsAt":    now.Add(time.Hour).Format(time.RFC3339),
		"createdBy": "test-author",
		"comment":   "test silence",
	}
	recSilence := postJSON("/am/api/v2/silences", silencePayload)
	require.Equal(t, http.StatusOK, recSilence.Code, recSilence.Body.String())

	var silResp struct {
		SilenceID string `json:"silenceId"`
	}
	require.NoError(t, json.NewDecoder(recSilence.Body).Decode(&silResp))
	require.NotEmpty(t, silResp.SilenceID)

	type apiAlertResponse struct {
		Labels map[string]string `json:"labels"`
		Status struct {
			State      string   `json:"state"`
			SilencedBy []string `json:"silencedBy"`
		} `json:"status"`
	}

	getAlerts := func(queryPath string) []apiAlertResponse {
		req := httptest.NewRequest(http.MethodGet, "http://alertmanager"+queryPath, nil)
		rec := httptest.NewRecorder()
		am.mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			return nil
		}
		var alerts []apiAlertResponse
		_ = json.NewDecoder(rec.Body).Decode(&alerts)
		return alerts
	}

	// 3. Verify /api/v2/alerts reports active and suppressed (never unprocessed)
	require.Eventually(t, func() bool {
		alerts := getAlerts("/am/api/v2/alerts")
		if len(alerts) != 2 {
			return false
		}
		activeOK := false
		silencedOK := false
		for _, a := range alerts {
			switch a.Labels["alertname"] {
			case "ActiveAlert":
				if a.Status.State == "active" && len(a.Status.SilencedBy) == 0 {
					activeOK = true
				}
			case "SilencedAlert":
				if a.Status.State == "suppressed" && len(a.Status.SilencedBy) == 1 && a.Status.SilencedBy[0] == silResp.SilenceID {
					silencedOK = true
				}
			}
		}
		return activeOK && silencedOK
	}, 3*time.Second, 20*time.Millisecond, "alerts should settle into active and suppressed states")

	// 4. Verify /api/v2/alerts/groups also does not report unprocessed
	type apiAlertGroupResponse struct {
		Alerts []apiAlertResponse `json:"alerts"`
	}
	require.Eventually(t, func() bool {
		reqGroup := httptest.NewRequest(http.MethodGet, "http://alertmanager/am/api/v2/alerts/groups", nil)
		recGroup := httptest.NewRecorder()
		am.mux.ServeHTTP(recGroup, reqGroup)
		if recGroup.Code != http.StatusOK {
			return false
		}
		var groups []apiAlertGroupResponse
		if err := json.NewDecoder(recGroup.Body).Decode(&groups); err != nil || len(groups) == 0 {
			return false
		}
		for _, g := range groups {
			for _, a := range g.Alerts {
				if a.Status.State == "unprocessed" {
					return false
				}
			}
		}
		return true
	}, 3*time.Second, 20*time.Millisecond, "group alert state must not be unprocessed")

	// 5. Verify filtering by silenced=false excludes the suppressed alert
	require.Eventually(t, func() bool {
		unfilteredAlerts := getAlerts("/am/api/v2/alerts?silenced=false")
		return len(unfilteredAlerts) == 1 && unfilteredAlerts[0].Labels["alertname"] == "ActiveAlert"
	}, 3*time.Second, 20*time.Millisecond, "silenced=false should exclude suppressed alerts")
}

package alertmanager

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/alertmanager/template"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/user"

	"github.com/cortexproject/cortex/pkg/alertmanager/alertspb"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
)

const testTenantHeader = "X-Scope-OrgID"

// A webhook whose config tries to set the tenant header itself, plus a Slack receiver.
const tenantHeaderTestConfig = `
receivers:
  - name: hook
    webhook_configs:
      - url: %s
        http_config:
          http_headers:
            x-scope-orgid:
              values: [someone-else]
            X-Canary:
              values: [canary]
  - name: slack
    slack_configs:
      - api_url: http://localhost/slack
        channel: '#alerts'
route:
  receiver: hook
`

func loadTenantHeaderTestConfig(t *testing.T, webhookURL string) *config.Config {
	cfg, err := config.Load(fmt.Sprintf(tenantHeaderTestConfig, webhookURL))
	require.NoError(t, err)
	return cfg
}

// sendWebhook sends one alert through a webhook built from wh and returns the request headers
// the receiving server saw.
func sendWebhook(t *testing.T, wh *webhook.WebhookConfig, srv *httptest.Server, got *http.Header) {
	tmpl, err := template.FromGlobs(nil)
	require.NoError(t, err)
	tmpl.ExternalURL, err = url.Parse("http://localhost/alertmanager")
	require.NoError(t, err)
	n, err := webhook.New(wh, tmpl, util_log.GoKitLogToSlog(log.NewNopLogger()))
	require.NoError(t, err)
	ctx := notify.WithGroupKey(context.Background(), "1")
	_, err = n.Notify(ctx, &alert.Alert{Labels: model.LabelSet{"alertname": "a"}})
	require.NoError(t, err)
	require.NotNil(t, *got, "the webhook server got no request (%s)", srv.URL)
}

func newHeaderRecorder(got *http.Header) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
}

func TestWithTenantHeader_WebhookCarriesTheTenant(t *testing.T) {
	var got http.Header
	srv := newHeaderRecorder(&got)
	defer srv.Close()
	cfg := loadTenantHeaderTestConfig(t, srv.URL)

	receivers := withTenantHeader(cfg.Receivers, testTenantHeader, "tenant-a")
	sendWebhook(t, receivers[0].WebhookConfigs[0], srv, &got)

	// The tenant's own value is replaced, not added to; other headers are kept.
	assert.Equal(t, []string{"tenant-a"}, got.Values(testTenantHeader))
	assert.Equal(t, []string{"canary"}, got.Values("X-Canary"))
}

func TestWithTenantHeader_OffSendsTheConfigAsToday(t *testing.T) {
	var got http.Header
	srv := newHeaderRecorder(&got)
	defer srv.Close()
	cfg := loadTenantHeaderTestConfig(t, srv.URL)

	receivers := withTenantHeader(cfg.Receivers, "", "tenant-a")
	sendWebhook(t, receivers[0].WebhookConfigs[0], srv, &got)

	assert.Equal(t, []string{"someone-else"}, got.Values(testTenantHeader))
	assert.Equal(t, []string{"canary"}, got.Values("X-Canary"))
}

func TestWithTenantHeader_LeavesTheConfigAndOtherIntegrationsAlone(t *testing.T) {
	cfg := loadTenantHeaderTestConfig(t, "http://localhost/hook")
	before := cfg.Receivers[0].WebhookConfigs[0]
	beforeHTTP := before.HTTPConfig

	receivers := withTenantHeader(cfg.Receivers, testTenantHeader, "tenant-a")

	// The tenant's config is unchanged: the webhook and its HTTP config were copied.
	assert.Same(t, before, cfg.Receivers[0].WebhookConfigs[0])
	assert.Same(t, beforeHTTP, before.HTTPConfig)
	assert.Contains(t, beforeHTTP.HTTPHeaders.Headers, "x-scope-orgid")
	assert.NotContains(t, beforeHTTP.HTTPHeaders.Headers, testTenantHeader)
	assert.NotSame(t, before, receivers[0].WebhookConfigs[0])

	// Slack is not a webhook: it is passed through as is.
	assert.Same(t, cfg.Receivers[1].SlackConfigs[0], receivers[1].SlackConfigs[0])
	assert.Empty(t, receivers[1].WebhookConfigs)

	// Off: the same slice comes back.
	assert.Same(t, &cfg.Receivers[0], &withTenantHeader(cfg.Receivers, "", "tenant-a")[0])
}

func TestWithTenantHeader_WebhookWithNoHTTPConfig(t *testing.T) {
	cfg, err := config.Load(`
receivers:
  - name: hook
    webhook_configs:
      - url: http://localhost/hook
route:
  receiver: hook
`)
	require.NoError(t, err)
	cfg.Receivers[0].WebhookConfigs[0].HTTPConfig = nil

	receivers := withTenantHeader(cfg.Receivers, testTenantHeader, "tenant-a")

	headers := receivers[0].WebhookConfigs[0].HTTPConfig.HTTPHeaders.Headers
	assert.Equal(t, []string{"tenant-a"}, headers[testTenantHeader].Values)
	assert.Nil(t, cfg.Receivers[0].WebhookConfigs[0].HTTPConfig)
}

func TestValidateTenantHeaderNotSet(t *testing.T) {
	tests := map[string]struct {
		header string
		cfg    string
		err    bool
	}{
		"off allows a config that sets the header": {
			header: "",
			cfg:    fmt.Sprintf(tenantHeaderTestConfig, "http://localhost/hook"),
		},
		"a webhook setting the header, in any case, is refused": {
			header: testTenantHeader,
			cfg:    fmt.Sprintf(tenantHeaderTestConfig, "http://localhost/hook"),
			err:    true,
		},
		"another integration setting the header is refused": {
			header: testTenantHeader,
			cfg: `
receivers:
  - name: slack
    slack_configs:
      - api_url: http://localhost/slack
        channel: '#alerts'
        http_config:
          http_headers:
            X-Scope-OrgID:
              values: [someone-else]
route:
  receiver: slack
`,
			err: true,
		},
		"the global http_config setting the header is refused": {
			header: testTenantHeader,
			cfg: `
global:
  http_config:
    http_headers:
      X-Scope-OrgID:
        values: [someone-else]
receivers:
  - name: hook
    webhook_configs:
      - url: http://localhost/hook
route:
  receiver: hook
`,
			err: true,
		},
		"other headers are allowed": {
			header: testTenantHeader,
			cfg: `
receivers:
  - name: hook
    webhook_configs:
      - url: http://localhost/hook
        http_config:
          http_headers:
            X-Canary:
              values: [canary]
route:
  receiver: hook
`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateTenantHeaderNotSet(tc.cfg, tc.header)
			if tc.err {
				require.EqualError(t, err, "setting the X-Scope-OrgID header in http_headers is not allowed")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestSetUserConfig_TenantHeader(t *testing.T) {
	upload := func(enabled bool) *http.Response {
		store, err := prepareInMemoryAlertStore()
		require.NoError(t, err)
		am := &MultitenantAlertmanager{
			store:  store,
			logger: util_log.Logger,
			limits: &mockAlertManagerLimits{tenantHeaderEnabled: enabled},
			cfg:    &MultitenantAlertmanagerConfig{},
		}
		body := "alertmanager_config: |\n"
		for line := range bytes.SplitSeq([]byte(fmt.Sprintf(tenantHeaderTestConfig, "http://localhost/hook")), []byte("\n")) {
			body += "  " + string(line) + "\n"
		}
		req := httptest.NewRequest(http.MethodPost, "http://alertmanager/api/v1/alerts", bytes.NewReader([]byte(body)))
		w := httptest.NewRecorder()
		am.SetUserConfig(w, req.WithContext(user.InjectOrgID(req.Context(), "testing")))
		return w.Result()
	}

	resp := upload(true)
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Equal(t, "error validating Alertmanager config: setting the X-Scope-OrgID header in http_headers is not allowed\n", string(respBody))

	require.Equal(t, http.StatusCreated, upload(false).StatusCode)
}

func TestTenantHeader_FollowsTheTenantLimit(t *testing.T) {
	assert.Equal(t, "X-Scope-OrgID", tenantHeader(&mockAlertManagerLimits{tenantHeaderEnabled: true}, "tenant-a"))
	assert.Equal(t, "", tenantHeader(&mockAlertManagerLimits{}, "tenant-a"))
	assert.Equal(t, "", tenantHeader(nil, "tenant-a"))
}

// incident.io posts the same JSON as a webhook to a URL the tenant chooses. This config sets the
// tenant header on it, directly and through the global http_config. Uploading it with the switch
// on is refused; one stored before the switch was turned on is refused when it is loaded.
const tenantHeaderIncidentioConfig = `
global:
  http_config:
    http_headers:
      X-Scope-OrgID:
        values: [someone-else-global]
receivers:
  - name: incidentio
    incidentio_configs:
      - url: http://localhost/incidentio
        alert_source_token: token
        http_config:
          http_headers:
            x-scope-orgid:
              values: [someone-else]
route:
  receiver: incidentio
`

func TestWithTenantHeader_OtherIntegrationsAreLeftAlone(t *testing.T) {
	cfg, err := config.Load(tenantHeaderIncidentioConfig)
	require.NoError(t, err)

	receivers := withTenantHeader(cfg.Receivers, testTenantHeader, "tenant-a")

	// Webhooks only: incident.io is passed through as is (its config is refused instead).
	assert.Same(t, cfg.Receivers[0].IncidentioConfigs[0], receivers[0].IncidentioConfigs[0])
}

func TestMultitenantAlertmanager_RefusesAStoredConfigThatSetsTheTenantHeader(t *testing.T) {
	ctx := context.Background()
	store, err := prepareInMemoryAlertStore()
	require.NoError(t, err)
	require.NoError(t, store.SetAlertConfig(ctx, alertspb.AlertConfigDesc{
		User:      "user1",
		RawConfig: tenantHeaderIncidentioConfig,
		Templates: []*alertspb.TemplateDesc{},
	}))

	for _, enabled := range []bool{true, false} {
		limits := &mockAlertManagerLimits{tenantHeaderEnabled: enabled}
		am, err := createMultitenantAlertmanager(mockAlertmanagerConfig(t), nil, nil, store, nil, limits, log.NewNopLogger(), prometheus.NewPedanticRegistry())
		require.NoError(t, err)

		require.NoError(t, am.loadAndSyncConfigs(ctx, reasonPeriodic))

		// On: refused, so no Alertmanager runs it. Off: applied as today.
		_, running := am.alertmanagers["user1"]
		assert.Equal(t, !enabled, running, "switch on: %v", enabled)
		for _, userAM := range am.alertmanagers {
			userAM.StopAndWait()
		}
	}
}

// A clean webhook config: it never sets the tenant header.
const tenantHeaderCleanConfig = `
receivers:
  - name: hook
    webhook_configs:
      - url: http://localhost/hook
route:
  receiver: hook
`

func syncTenantHeaderTestConfig(t *testing.T, rawConfig string, limits *mockAlertManagerLimits) *MultitenantAlertmanager {
	ctx := context.Background()
	store, err := prepareInMemoryAlertStore()
	require.NoError(t, err)
	require.NoError(t, store.SetAlertConfig(ctx, alertspb.AlertConfigDesc{
		User:      "user1",
		RawConfig: rawConfig,
		Templates: []*alertspb.TemplateDesc{},
	}))
	am, err := createMultitenantAlertmanager(mockAlertmanagerConfig(t), nil, nil, store, nil, limits, log.NewNopLogger(), prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	require.NoError(t, am.loadAndSyncConfigs(ctx, reasonPeriodic))
	t.Cleanup(func() {
		for _, userAM := range am.alertmanagers {
			userAM.StopAndWait()
		}
	})
	return am
}

func TestMultitenantAlertmanager_TenantHeaderChangeIsAppliedAtTheNextSync(t *testing.T) {
	ctx := context.Background()
	limits := &mockAlertManagerLimits{}
	am := syncTenantHeaderTestConfig(t, tenantHeaderCleanConfig, limits)
	require.Equal(t, "", am.alertmanagers["user1"].tenantHeader)

	// The config does not change: only the tenant's limit does.
	limits.tenantHeaderEnabled = true
	require.NoError(t, am.loadAndSyncConfigs(ctx, reasonPeriodic))
	assert.Equal(t, testTenantHeader, am.alertmanagers["user1"].tenantHeader)

	limits.tenantHeaderEnabled = false
	require.NoError(t, am.loadAndSyncConfigs(ctx, reasonPeriodic))
	assert.Equal(t, "", am.alertmanagers["user1"].tenantHeader)
}

func TestMultitenantAlertmanager_StopsARunningAlertmanagerWhoseConfigSetsTheHeader(t *testing.T) {
	ctx := context.Background()
	limits := &mockAlertManagerLimits{}
	// Saved while the limit was off, so it is running and sends its own X-Scope-OrgID.
	am := syncTenantHeaderTestConfig(t, tenantHeaderIncidentioConfig, limits)
	running := am.alertmanagers["user1"]
	require.NotNil(t, running)

	limits.tenantHeaderEnabled = true
	require.NoError(t, am.loadAndSyncConfigs(ctx, reasonPeriodic))

	// Refused, and the running one is stopped instead of kept.
	assert.NotContains(t, am.alertmanagers, "user1")
	assert.NotContains(t, am.cfgs, "user1")
	select {
	case <-running.stop:
	case <-time.After(5 * time.Second):
		t.Fatal("the running Alertmanager was not stopped")
	}
}

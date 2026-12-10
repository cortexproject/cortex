package alertmanager

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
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
	"go.uber.org/atomic"
	"golang.org/x/time/rate"

	"github.com/cortexproject/cortex/pkg/alertmanager/alertspb"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
	util_net "github.com/cortexproject/cortex/pkg/util/net"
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

func TestWithTenantHeaderEnforced_WebhookCarriesTheTenant(t *testing.T) {
	var got http.Header
	srv := newHeaderRecorder(&got)
	defer srv.Close()
	cfg := loadTenantHeaderTestConfig(t, srv.URL)

	enforced, differs := withTenantHeaderEnforced(cfg.Receivers[0], testTenantHeader, "tenant-a")
	require.True(t, differs)
	sendWebhook(t, enforced.WebhookConfigs[0], srv, &got)

	// The tenant's own value is replaced, not added to; other headers are kept.
	assert.Equal(t, []string{"tenant-a"}, got.Values(testTenantHeader))
	assert.Equal(t, []string{"canary"}, got.Values("X-Canary"))
}

func TestWithTenantHeaderEnforced_LeavesTheConfigAlone(t *testing.T) {
	cfg := loadTenantHeaderTestConfig(t, "http://localhost/hook")
	before := cfg.Receivers[0].WebhookConfigs[0]
	beforeHTTP := before.HTTPConfig

	enforced, _ := withTenantHeaderEnforced(cfg.Receivers[0], testTenantHeader, "tenant-a")

	// The tenant's config is unchanged: the webhook and its HTTP config were copied.
	assert.Same(t, before, cfg.Receivers[0].WebhookConfigs[0])
	assert.Same(t, beforeHTTP, before.HTTPConfig)
	assert.Contains(t, beforeHTTP.HTTPHeaders.Headers, "x-scope-orgid")
	assert.NotContains(t, beforeHTTP.HTTPHeaders.Headers, testTenantHeader)
	assert.NotSame(t, before, enforced.WebhookConfigs[0])

	// A Slack config that does not set the header sends the same requests: no second notifier.
	slack, differs := withTenantHeaderEnforced(cfg.Receivers[1], testTenantHeader, "tenant-a")
	assert.False(t, differs)
	assert.Same(t, cfg.Receivers[1].SlackConfigs[0], slack.SlackConfigs[0])
}

func TestWithTenantHeaderEnforced_WebhookWithNoHTTPConfig(t *testing.T) {
	cfg, err := config.Load(tenantHeaderCleanConfig)
	require.NoError(t, err)
	cfg.Receivers[0].WebhookConfigs[0].HTTPConfig = nil

	enforced, differs := withTenantHeaderEnforced(cfg.Receivers[0], testTenantHeader, "tenant-a")

	require.True(t, differs)
	headers := enforced.WebhookConfigs[0].HTTPConfig.HTTPHeaders.Headers
	assert.Equal(t, []string{"tenant-a"}, headers[testTenantHeader].Values)
	assert.Nil(t, cfg.Receivers[0].WebhookConfigs[0].HTTPConfig)
}

func TestWithTenantHeaderEnforced_OtherIntegrationsDoNotSendTheHeader(t *testing.T) {
	cfg, err := config.Load(tenantHeaderIncidentioConfig)
	require.NoError(t, err)

	enforced, differs := withTenantHeaderEnforced(cfg.Receivers[0], testTenantHeader, "tenant-a")

	require.True(t, differs)
	assert.False(t, setsHeader(enforced.IncidentioConfigs[0].HTTPConfig, testTenantHeader))
	assert.Nil(t, enforced.WebhookConfigs)
	// The tenant's config still sets it (it is sent as today while the limit is off).
	assert.True(t, setsHeader(cfg.Receivers[0].IncidentioConfigs[0].HTTPConfig, testTenantHeader))
}

// withTenantHeaderEnforced finds the integration configs of a receiver by their HTTPConfig field.
// This test fails if Alertmanager adds an integration that has its HTTP config somewhere else, so
// that it is not left out without anyone seeing it.
func TestWithTenantHeaderEnforced_CoversEveryIntegration(t *testing.T) {
	noHTTP := map[reflect.Type]bool{reflect.TypeFor[*config.EmailConfig](): true}

	for f := range reflect.TypeFor[config.Receiver]().Fields() {
		if f.Type.Kind() != reflect.Slice {
			continue
		}
		elem := f.Type.Elem()
		if noHTTP[elem] {
			continue
		}
		require.Equal(t, reflect.Pointer, elem.Kind(), f.Name)
		httpField, ok := elem.Elem().FieldByName("HTTPConfig")
		require.True(t, ok, "%s has no HTTPConfig field", f.Name)
		require.Equal(t, httpClientConfigPtrType, httpField.Type, f.Name)
	}
}

// switchableLimits lets a test turn the tenant header limit on and off while an Alertmanager runs,
// as a runtime config reload does. The firewall is off, so a webhook can reach the test server.
type switchableLimits struct {
	*mockAlertManagerLimits
	tenantHeader atomic.Bool
}

func newSwitchableLimits() *switchableLimits {
	return &switchableLimits{mockAlertManagerLimits: &mockAlertManagerLimits{emailNotificationRateLimit: rate.Inf}}
}

func (l *switchableLimits) AlertmanagerReceiversTenantHeaderEnabled(string) bool {
	return l.tenantHeader.Load()
}

func (l *switchableLimits) AlertmanagerReceiversBlockCIDRNetworks(string) []flagext.CIDR {
	return nil
}

func (l *switchableLimits) AlertmanagerReceiversBlockPrivateAddresses(string) bool {
	return false
}

func TestBuildIntegrationsMap_ReadsTheTenantHeaderLimitForEachNotification(t *testing.T) {
	var got http.Header
	srv := newHeaderRecorder(&got)
	defer srv.Close()
	cfg := loadTenantHeaderTestConfig(t, srv.URL)
	tmpl, err := template.FromGlobs(nil)
	require.NoError(t, err)
	tmpl.ExternalURL, err = url.Parse("http://localhost/alertmanager")
	require.NoError(t, err)

	limits := newSwitchableLimits()
	enabled := func() bool { return limits.AlertmanagerReceiversTenantHeaderEnabled("tenant-a") }
	wrapped := 0
	integrations, err := buildIntegrationsMap(cfg.Receivers, "tenant-a", enabled, tmpl,
		util_net.NewFirewallDialer(newFirewallDialerConfigProvider("tenant-a", limits)), log.NewNopLogger(),
		func(_ string, n notify.Notifier) notify.Notifier {
			wrapped++
			return n
		})
	require.NoError(t, err)
	// One wrapper (the rate limiter) for each integration, not one for each of the two notifiers.
	require.Equal(t, 2, wrapped)
	require.Len(t, integrations["hook"], 1)
	hook := integrations["hook"][0]

	send := func() []string {
		got = nil
		_, err := hook.Notify(notify.WithGroupKey(context.Background(), "1"), &alert.Alert{Labels: model.LabelSet{"alertname": "a"}})
		require.NoError(t, err)
		require.NotNil(t, got)
		return got.Values(testTenantHeader)
	}

	// The same integration follows the limit: nothing is built again between the sends.
	assert.Equal(t, []string{"someone-else"}, send())
	limits.tenantHeader.Store(true)
	assert.Equal(t, []string{"tenant-a"}, send())
	limits.tenantHeader.Store(false)
	assert.Equal(t, []string{"someone-else"}, send())
}

// tenant-a stores a webhook that claims to be tenant-b.
const tenantHeaderSpoofingConfig = `
receivers:
  - name: hook
    webhook_configs:
      - url: %s
        http_config:
          http_headers:
            X-Scope-OrgID:
              values: [tenant-b]
route:
  receiver: hook
  group_wait: 10ms
  group_interval: 10ms
  repeat_interval: 1h
`

// A config stored while the limit was off can set X-Scope-OrgID. When the limit is turned on,
// before or after the config is loaded, the config is still applied (no tenant loses its
// Alertmanager), but its webhooks send the true tenant. No config sync is needed after the change.
func TestMultitenantAlertmanager_StoredConfigThatSetsTheTenantHeader(t *testing.T) {
	for _, onBeforeLoad := range []bool{true, false} {
		t.Run(fmt.Sprintf("on before load: %v", onBeforeLoad), func(t *testing.T) {
			ctx := context.Background()
			received := make(chan string, 10)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received <- r.Header.Get(testTenantHeader)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(srv.Close)

			store, err := prepareInMemoryAlertStore()
			require.NoError(t, err)
			require.NoError(t, store.SetAlertConfig(ctx, alertspb.AlertConfigDesc{
				User:      "tenant-a",
				RawConfig: fmt.Sprintf(tenantHeaderSpoofingConfig, srv.URL),
				Templates: []*alertspb.TemplateDesc{},
			}))

			limits := newSwitchableLimits()
			limits.tenantHeader.Store(onBeforeLoad)
			am, err := createMultitenantAlertmanager(mockAlertmanagerConfig(t), nil, nil, store, nil, limits, log.NewNopLogger(), prometheus.NewPedanticRegistry())
			require.NoError(t, err)
			t.Cleanup(func() {
				for _, userAM := range am.alertmanagers {
					userAM.StopAndWait()
				}
			})

			require.NoError(t, am.loadAndSyncConfigs(ctx, reasonPeriodic))
			userAM, running := am.alertmanagers["tenant-a"]
			require.True(t, running, "the stored config was not applied")

			// Turned on after the load: no sync runs before the alert.
			limits.tenantHeader.Store(true)

			now := time.Now()
			require.NoError(t, userAM.alerts.Put(ctx, &alert.Alert{
				Labels:    model.LabelSet{model.AlertNameLabel: "spoof"},
				StartsAt:  now,
				EndsAt:    now.Add(time.Hour),
				UpdatedAt: now,
			}))

			select {
			case got := <-received:
				require.Equal(t, "tenant-a", got)
			case <-time.After(5 * time.Second):
				t.Fatal("the webhook was not sent")
			}
		})
	}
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

// incident.io posts the same JSON as a webhook to a URL the tenant chooses. This config sets the
// tenant header on it, directly and through the global http_config. Uploading it with the limit
// on is refused. With the limit on, the header is never sent, whenever the config was stored.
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

// A clean webhook config: it never sets the tenant header.
const tenantHeaderCleanConfig = `
receivers:
  - name: hook
    webhook_configs:
      - url: http://localhost/hook
route:
  receiver: hook
`

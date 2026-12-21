package alertmanager

import (
	"context"
	"crypto/md5"
	"encoding/binary"
	"fmt"

	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/api"
	"github.com/prometheus/alertmanager/cluster"
	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/dispatch"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/featurecontrol"
	"github.com/prometheus/alertmanager/inhibit"
	"github.com/prometheus/alertmanager/marker"
	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/notify/discord"
	"github.com/prometheus/alertmanager/notify/email"
	"github.com/prometheus/alertmanager/notify/incidentio"
	"github.com/prometheus/alertmanager/notify/jira"
	"github.com/prometheus/alertmanager/notify/mattermost"
	"github.com/prometheus/alertmanager/notify/msteams"
	"github.com/prometheus/alertmanager/notify/msteamsv2"
	"github.com/prometheus/alertmanager/notify/opsgenie"
	"github.com/prometheus/alertmanager/notify/pagerduty"
	"github.com/prometheus/alertmanager/notify/pushover"
	"github.com/prometheus/alertmanager/notify/rocketchat"
	"github.com/prometheus/alertmanager/notify/slack"
	"github.com/prometheus/alertmanager/notify/sns"
	"github.com/prometheus/alertmanager/notify/telegram"
	"github.com/prometheus/alertmanager/notify/victorops"
	"github.com/prometheus/alertmanager/notify/webex"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/alertmanager/notify/wechat"
	"github.com/prometheus/alertmanager/provider/mem"
	"github.com/prometheus/alertmanager/silence"
	"github.com/prometheus/alertmanager/template"
	"github.com/prometheus/alertmanager/timeinterval"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	commoncfg "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/route"
	"github.com/weaveworks/common/user"
	"golang.org/x/time/rate"

	"github.com/cortexproject/cortex/pkg/alertmanager/alertstore"
	"github.com/cortexproject/cortex/pkg/alertmanager/ui"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
	"github.com/cortexproject/cortex/pkg/util/multierror"
	util_net "github.com/cortexproject/cortex/pkg/util/net"
	"github.com/cortexproject/cortex/pkg/util/services"
)

const (
	// MaintenancePeriod is used for periodic storing of silences and notifications to local file.
	maintenancePeriod          = 15 * time.Minute
	defaultMaintenanceInterval = 30 * time.Second

	// Filenames used within tenant-directory
	notificationLogSnapshot = "notifications"
	silencesSnapshot        = "silences"
	templatesDir            = "templates"
)

// Config configures an Alertmanager.
type Config struct {
	UserID      string
	Logger      log.Logger
	Peer        *cluster.Peer
	PeerTimeout time.Duration
	Retention   time.Duration
	ExternalURL *url.URL
	Limits      Limits

	// Tenant-specific local directory where AM can store its state (notifications, silences, templates). When AM is stopped, entire dir is removed.
	TenantDataDir string

	ShardingEnabled   bool
	ReplicationFactor int
	Replicator        Replicator
	Store             alertstore.AlertStore
	PersisterConfig   PersisterConfig
	APIConcurrency    int
	GCInterval        time.Duration
}

// An Alertmanager manages the alerts for one user.
type Alertmanager struct {
	cfg             *Config
	api             *api.API
	logger          log.Logger
	state           State
	persister       *statePersister
	nflog           *nflog.Log
	silences        *silence.Silences
	groupMarker     marker.GroupMarker
	alerts          *mem.Alerts
	dispatcher      *dispatch.Dispatcher
	inhibitor       *inhibit.Inhibitor
	pipelineBuilder *notify.PipelineBuilder
	stop            chan struct{}
	wg              sync.WaitGroup
	mux             *http.ServeMux
	registry        *prometheus.Registry

	// Pipeline created during last ApplyConfig call. Used for testing only.
	lastPipeline notify.Stage

	// The Dispatcher is the only component we need to recreate when we call ApplyConfig.
	// Given its metrics don't have any variable labels we need to reuse the same metrics.
	dispatcherMetrics *dispatch.DispatcherMetrics
	// This needs to be set to the hash of the config. All the hashes need to be same
	// for deduping of alerts to work, hence we need this metric. See https://github.com/prometheus/alertmanager/issues/596
	// Further, in upstream AM, this metric is handled using the config coordinator which we don't use
	// hence we need to generate the metric ourselves.
	configHashMetric prometheus.Gauge

	rateLimitedNotifications *prometheus.CounterVec

	requestDuration *prometheus.HistogramVec
}

// State helps with replication and synchronization of notifications and silences across several alertmanager replicas.
type State interface {
	AddState(string, cluster.State, prometheus.Registerer) cluster.ClusterChannel
	Position() int
	WaitReady(context.Context) error
}

// Replicator is used to exchange state with peers via the ring when sharding is enabled.
type Replicator interface {
	// ReplicateStateForUser writes the given partial state to the necessary replicas.
	ReplicateStateForUser(ctx context.Context, userID string, part *clusterpb.Part) error
	// The alertmanager replication protocol relies on a position related to other replicas.
	// This position is then used to identify who should notify about the alert first.
	GetPositionForUser(userID string) int
	// ReadFullStateForUser obtains the full state from other replicas in the cluster.
	ReadFullStateForUser(context.Context, string) ([]*clusterpb.FullState, error)
}

// Alertmanager uses the request path as the handler label, even for unmatched
// URLs. Only expose known API routes in the cross-tenant histogram.
func alertmanagerHandlerLabel(path string) string {
	switch path {
	case "/api/v2/alerts", "/api/v2/alerts/groups", "/api/v2/receivers",
		"/api/v2/silence/{silenceID}", "/api/v2/silences", "/api/v2/status":
		return path
	default:
		return "other"
	}
}

// New creates a new Alertmanager.
func New(cfg *Config, reg *prometheus.Registry) (*Alertmanager, error) {
	if cfg.TenantDataDir == "" {
		return nil, fmt.Errorf("directory for tenant-specific AlertManager is not configured")
	}

	requestDurationOpts := prometheus.HistogramOpts{
		Name:                            "alertmanager_http_request_duration_seconds",
		Help:                            "Histogram of latencies for HTTP requests.",
		Buckets:                         prometheus.DefBuckets,
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: 1 * time.Hour,
	}

	am := &Alertmanager{
		cfg:    cfg,
		logger: log.With(cfg.Logger, "user", cfg.UserID),
		stop:   make(chan struct{}),
		configHashMetric: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "alertmanager_config_hash",
			Help: "Hash of the currently loaded alertmanager configuration.",
		}),

		rateLimitedNotifications: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "alertmanager_notification_rate_limited_total",
			Help: "Number of rate-limited notifications per integration.",
		}, []string{"integration"}), // "integration" is consistent with other alertmanager metrics.

		requestDuration: prometheus.V2.NewHistogramVec(prometheus.HistogramVecOpts{
			HistogramOpts: requestDurationOpts,
			VariableLabels: prometheus.ConstrainedLabels{
				{Name: "handler", Constraint: alertmanagerHandlerLabel},
				{Name: "method"},
				{Name: "code"},
			},
		}),
	}

	reg.MustRegister(am.requestDuration)
	am.registry = reg

	// We currently have 3 operational modes:
	// 1) Alertmanager clustering with upstream Gossip
	// 2) Alertmanager sharding and ring-based replication
	// 3) Alertmanager no replication
	// These are covered in order.
	if cfg.Peer != nil {
		level.Debug(am.logger).Log("msg", "starting tenant alertmanager with gossip-based replication")
		am.state = cfg.Peer
	} else if cfg.ShardingEnabled {
		level.Debug(am.logger).Log("msg", "starting tenant alertmanager with ring-based replication")
		state := newReplicatedStates(cfg.UserID, cfg.ReplicationFactor, cfg.Replicator, cfg.Store, am.logger, am.registry)
		am.state = state
		am.persister = newStatePersister(cfg.PersisterConfig, cfg.UserID, state, cfg.Store, am.logger, am.registry)
	} else {
		level.Debug(am.logger).Log("msg", "starting tenant alertmanager without replication")
		am.state = &NilPeer{}
	}

	var err error

	notificationFile := filepath.Join(cfg.TenantDataDir, notificationLogSnapshot)
	am.nflog, err = nflog.New(nflog.Options{
		SnapshotFile: notificationFile,
		Retention:    cfg.Retention,
		Logger:       util_log.GoKitLogToSlog(log.With(am.logger, "component", "nflog")),
		Metrics:      am.registry,
	})

	if err != nil {
		return nil, fmt.Errorf("failed to create notification log: %v", err)
	}
	c := am.state.AddState("nfl:"+cfg.UserID, am.nflog, am.registry)
	am.nflog.SetBroadcast(c.Broadcast)
	am.wg.Go(func() {
		am.nflog.Maintenance(maintenancePeriod, notificationFile, am.stop, nil)
	})
	am.groupMarker = marker.NewGroupMarker()

	silencesFile := filepath.Join(cfg.TenantDataDir, silencesSnapshot)

	am.silences, err = silence.New(silence.Options{
		SnapshotFile: silencesFile,
		Retention:    cfg.Retention,
		Limits: silence.Limits{
			MaxSilences:         func() int { return cfg.Limits.AlertmanagerMaxSilencesCount(cfg.UserID) },
			MaxSilenceSizeBytes: func() int { return cfg.Limits.AlertmanagerMaxSilenceSizeBytes(cfg.UserID) },
		},
		Logger:  util_log.GoKitLogToSlog(log.With(am.logger, "component", "silences")),
		Metrics: am.registry,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create silences: %v", err)
	}
	c = am.state.AddState("sil:"+cfg.UserID, am.silences, am.registry)
	am.silences.SetBroadcast(c.Broadcast)
	// State replication needs to be started after the state keys are defined.
	if service, ok := am.state.(services.Service); ok {
		if err := service.StartAsync(context.Background()); err != nil {
			return nil, errors.Wrap(err, "failed to start ring-based replication service")
		}
	}

	if am.persister != nil {
		if err := am.persister.StartAsync(context.Background()); err != nil {
			return nil, errors.Wrap(err, "failed to start state persister service")
		}
	}

	// Lets not enable any AM experimental feature for now.
	featureConfig, err := featurecontrol.NewFlags(util_log.GoKitLogToSlog(am.logger), "")
	if err != nil {
		level.Error(am.logger).Log("msg", "error parsing the feature flag list", "err", err)
		return nil, errors.Wrap(err, "error parsing the feature flag list")
	}

	am.pipelineBuilder = notify.NewPipelineBuilder(am.registry, featureConfig, eventrecorder.NopRecorder())

	am.wg.Go(func() {
		am.silences.Maintenance(maintenancePeriod, silencesFile, am.stop, nil)
	})

	var callback mem.AlertStoreCallback
	if am.cfg.Limits != nil {
		callback = newAlertsLimiter(am.cfg.UserID, am.cfg.Limits, reg)
	}
	am.alerts, err = mem.NewAlerts(context.Background(), am.cfg.GCInterval, 0, callback, util_log.GoKitLogToSlog(am.logger), eventrecorder.NopRecorder(), am.registry, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create alerts: %v", err)
	}

	am.api, err = api.New(api.Options{
		Alerts:         am.alerts,
		Silences:       am.silences,
		GroupMutedFunc: am.groupMarker.Muted,
		// Cortex should not expose cluster information back to its tenants.
		Peer:     &NilPeer{},
		Registry: am.registry,
		Logger:   util_log.GoKitLogToSlog(log.With(am.logger, "component", "api")),
		GroupFunc: func(ctx context.Context, f1 func(*dispatch.Route) bool, f2 func(*alert.Alert, time.Time) bool) (dispatch.AlertGroups, map[model.Fingerprint][]string, error) {
			return am.dispatcher.Groups(ctx, f1, f2)
		},
		Concurrency:     am.cfg.APIConcurrency,
		RequestDuration: am.requestDuration,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create api: %v", err)
	}

	router := route.New().WithPrefix(am.cfg.ExternalURL.Path)

	ui.Register(router)
	am.mux = am.api.Register(router, am.cfg.ExternalURL.Path)
	am.dispatcherMetrics = dispatch.NewDispatcherMetrics(true, am.registry, nil)

	//TODO: From this point onward, the alertmanager _might_ receive requests - we need to make sure we've settled and are ready.
	return am, nil
}

func (am *Alertmanager) WaitInitialStateSync(ctx context.Context) error {
	if service, ok := am.state.(services.Service); ok {
		if err := service.AwaitRunning(ctx); err != nil {
			return errors.Wrap(err, "failed to wait for ring-based replication service")
		}
	}
	return nil
}

// clusterWait returns a function that inspects the current peer state and returns
// a duration of one base timeout for each peer with a higher ID than ourselves.
func clusterWait(position func() int, timeout time.Duration) func() time.Duration {
	return func() time.Duration {
		return time.Duration(position()) * timeout
	}
}

// ApplyConfig applies a new configuration to an Alertmanager.
func (am *Alertmanager) ApplyConfig(userID string, conf *config.Config, rawCfg string) error {
	templateFiles := make([]string, len(conf.Templates))
	for i, t := range conf.Templates {
		templateFilepath, err := safeTemplateFilepath(filepath.Join(am.cfg.TenantDataDir, templatesDir), t)
		if err != nil {
			return err
		}

		templateFiles[i] = templateFilepath
	}

	tmpl, err := template.FromGlobs(templateFiles)
	if err != nil {
		return err
	}
	tmpl.ExternalURL = am.cfg.ExternalURL

	// Ensure inhibitor is set before being called
	if am.inhibitor != nil {
		am.inhibitor.Stop()
	}

	// Ensure dispatcher is set before being called
	if am.dispatcher != nil {
		am.dispatcher.Stop()
	}

	am.inhibitor = inhibit.NewInhibitor(am.alerts, conf.InhibitRules, util_log.GoKitLogToSlog(log.With(am.logger, "component", "inhibitor")), eventrecorder.NopRecorder())
	silencer := silence.NewSilencer(am.silences, util_log.GoKitLogToSlog(am.logger), eventrecorder.NopRecorder())

	waitFunc := clusterWait(am.state.Position, am.cfg.PeerTimeout)

	timeoutFunc := func(d time.Duration) time.Duration {
		if d < notify.MinTimeout {
			d = notify.MinTimeout
		}
		return d + waitFunc()
	}

	// Create a firewall binded to the per-tenant config.
	firewallDialer := util_net.NewFirewallDialer(newFirewallDialerConfigProvider(userID, am.cfg.Limits))

	var tenantHeaderEnabled func() bool
	if am.cfg.Limits != nil {
		limits := am.cfg.Limits
		tenantHeaderEnabled = func() bool { return limits.AlertmanagerReceiversTenantHeaderEnabled(userID) }
	}

	integrationsMap, err := buildIntegrationsMap(conf.Receivers, userID, tenantHeaderEnabled, tmpl, firewallDialer, am.logger, func(integrationName string, notifier notify.Notifier) notify.Notifier {
		if am.cfg.Limits != nil {
			rl := &tenantRateLimits{
				tenant:      userID,
				limits:      am.cfg.Limits,
				integration: integrationName,
			}

			return newRateLimitedNotifier(notifier, rl, 10*time.Second, am.rateLimitedNotifications.WithLabelValues(integrationName))
		}
		return notifier
	})
	if err != nil {
		return err
	}

	timeIntervals := make(map[string][]timeinterval.TimeInterval, len(conf.MuteTimeIntervals)+len(conf.TimeIntervals))
	for _, ti := range conf.MuteTimeIntervals {
		timeIntervals[ti.Name] = ti.TimeIntervals
	}

	for _, ti := range conf.TimeIntervals {
		timeIntervals[ti.Name] = ti.TimeIntervals
	}

	pipeline := am.pipelineBuilder.New(
		integrationsMap,
		waitFunc,
		am.inhibitor,
		silencer,
		timeinterval.NewIntervener(timeIntervals),
		am.groupMarker,
		am.nflog,
		am.state,
	)
	am.lastPipeline = pipeline
	am.dispatcher = dispatch.NewDispatcher(
		am.alerts,
		dispatch.NewRoute(conf.Route, nil),
		pipeline,
		am.groupMarker,
		timeoutFunc,
		defaultMaintenanceInterval, // TODO: add to config
		&dispatcherLimits{tenant: am.cfg.UserID, limits: am.cfg.Limits},
		util_log.GoKitLogToSlog(log.With(am.logger, "component", "dispatcher")),
		eventrecorder.NopRecorder(),
		am.dispatcherMetrics,
		tmpl,
	)

	// Start the inhibitor and dispatcher and wait for each to finish loading
	// before returning, mirroring upstream cmd/alertmanager (inhibitor first,
	// so its cache is populated before the dispatcher can notify).
	// The waits create the happens-before edge between the startup of the
	// goroutines spawned here and any later Stop(): Dispatcher.Stop() calls
	// finished.Wait(), and running that concurrently with the WaitGroup's first
	// Add() inside Dispatcher.Run() is a data race by the Go memory model (what
	// -race reports in #7603). They likewise prevent Stop() from being silently
	// ignored - leaking the inhibitor goroutine forever - when it executes
	// before Run() has installed ih.cancel. ApplyConfig and Stop are serialized
	// by the callers (MultitenantAlertmanager.alertmanagersMtx), so once this
	// returns any later Stop() is ordered after dispatcher/inhibitor startup.
	go am.inhibitor.Run()
	am.inhibitor.WaitForLoading()

	// use scoped variable for inhibitor to avoid data race
	inhibitor := am.inhibitor

	updateCallback := func(ctx context.Context, labels model.LabelSet) {
		inhibitor.Mutes(ctx, labels)
		silencer.Mutes(ctx, labels)
	}

	am.api.Update(conf, updateCallback)

	go am.dispatcher.Run(time.Now())
	am.dispatcher.WaitForLoading()

	am.configHashMetric.Set(md5HashAsMetricValue([]byte(rawCfg)))
	return nil
}

// Stop stops the Alertmanager.
func (am *Alertmanager) Stop() {
	if am.inhibitor != nil {
		am.inhibitor.Stop()
	}

	if am.dispatcher != nil {
		am.dispatcher.Stop()
	}

	if am.persister != nil {
		am.persister.StopAsync()
	}

	if service, ok := am.state.(services.Service); ok {
		service.StopAsync()
	}

	am.alerts.Close()
	close(am.stop)
}

func (am *Alertmanager) StopAndWait() {
	am.Stop()

	if am.persister != nil {
		if err := am.persister.AwaitTerminated(context.Background()); err != nil {
			level.Warn(am.logger).Log("msg", "error while stopping state persister service", "err", err)
		}
	}

	if service, ok := am.state.(services.Service); ok {
		if err := service.AwaitTerminated(context.Background()); err != nil {
			level.Warn(am.logger).Log("msg", "error while stopping ring-based replication service", "err", err)
		}
	}

	am.wg.Wait()
}

func (am *Alertmanager) mergePartialExternalState(part *clusterpb.Part) error {
	if state, ok := am.state.(*state); ok {
		return state.MergePartialState(part)
	}
	return errors.New("ring-based sharding not enabled")
}

func (am *Alertmanager) getFullState() (*clusterpb.FullState, error) {
	if state, ok := am.state.(*state); ok {
		return state.GetFullState()
	}
	return nil, errors.New("ring-based sharding not enabled")
}

// buildIntegrationsMap builds a map of name to the list of integration notifiers off of a
// list of receiver config.
func buildIntegrationsMap(nc []config.Receiver, userID string, tenantHeaderEnabled func() bool, tmpl *template.Template, firewallDialer *util_net.FirewallDialer, logger log.Logger, notifierWrapper func(string, notify.Notifier) notify.Notifier) (map[string][]notify.Integration, error) {
	integrationsMap := make(map[string][]notify.Integration, len(nc))
	for _, rcv := range nc {
		integrations, err := buildReceiverIntegrationsWithTenantHeader(rcv, userID, tenantHeaderEnabled, tmpl, firewallDialer, logger, notifierWrapper)
		if err != nil {
			return nil, err
		}
		integrationsMap[rcv.Name] = integrations
	}
	return integrationsMap, nil
}

// buildReceiverIntegrationsWithTenantHeader builds the integrations of rcv. If tenantHeaderEnabled
// is not nil and the tenant header limit changes what rcv sends, each integration gets a
// tenantHeaderNotifier that selects, for each notification, between a notifier built from rcv and
// one built from withTenantHeaderEnforced(rcv). notifierWrapper (the rate limiter) wraps the
// tenantHeaderNotifier, so both share one rate limit.
func buildReceiverIntegrationsWithTenantHeader(rcv config.Receiver, userID string, tenantHeaderEnabled func() bool, tmpl *template.Template, firewallDialer *util_net.FirewallDialer, logger log.Logger, notifierWrapper func(string, notify.Notifier) notify.Notifier) ([]notify.Integration, error) {
	if tenantHeaderEnabled == nil {
		return buildReceiverIntegrations(rcv, tmpl, firewallDialer, logger, notifierWrapper)
	}
	enforced, differs := withTenantHeaderEnforced(rcv, user.OrgIDHeaderName, userID)
	if !differs {
		return buildReceiverIntegrations(rcv, tmpl, firewallDialer, logger, notifierWrapper)
	}

	// Both calls go through the same integration configs in the same order (enforced has the same
	// number of configs of each type as rcv), so the n-th notifier of one call and the n-th notifier
	// of the other are built from the same integration config.
	var onNotifiers []notify.Notifier
	if _, err := buildReceiverIntegrations(enforced, tmpl, firewallDialer, logger, func(_ string, n notify.Notifier) notify.Notifier {
		onNotifiers = append(onNotifiers, n)
		return n
	}); err != nil {
		return nil, err
	}

	next := 0
	integrations, err := buildReceiverIntegrations(rcv, tmpl, firewallDialer, logger, func(name string, off notify.Notifier) notify.Notifier {
		n := &tenantHeaderNotifier{enabled: tenantHeaderEnabled, on: onNotifiers[next], off: off}
		next++
		return notifierWrapper(name, n)
	})
	if err != nil {
		return nil, err
	}
	if next != len(onNotifiers) {
		return nil, fmt.Errorf("receiver %q: built %d notifiers with the tenant header and %d without", rcv.Name, len(onNotifiers), next)
	}
	return integrations, nil
}

// tenantHeaderNotifier sends each notification through one of two notifiers that were built from
// the same integration config. "on" was built from the config with the tenant header enforced
// (see withTenantHeaderEnforced), and "off" from the config as the tenant wrote it. The tenant's
// -alertmanager.receivers-tenant-header-enabled limit is read for each notification, so a change
// of the limit is used at the next notification, with no config re-apply and no restart.
type tenantHeaderNotifier struct {
	enabled func() bool
	on      notify.Notifier
	off     notify.Notifier
}

func (n *tenantHeaderNotifier) Notify(ctx context.Context, alerts ...*alert.Alert) (bool, error) {
	if n.enabled() {
		return n.on.Notify(ctx, alerts...)
	}
	return n.off.Notify(ctx, alerts...)
}

var (
	httpClientConfigPtrType = reflect.TypeFor[*commoncfg.HTTPClientConfig]()
	webhookConfigPtrType    = reflect.TypeFor[*webhook.WebhookConfig]()
)

// withTenantHeaderEnforced returns a copy of rcv as it must be sent while the tenant header limit
// is on. Every webhook sets the header to userID, and replaces any value of it from the tenant's
// config. Every other integration does not send the header at all, so that a tenant cannot point
// (for example) a Slack api_url at a webhook receiver and send a false tenant through it.
//
// The second return value is false if the copy sends the same requests as rcv (no webhook, and no
// integration sets the header). Then the caller does not have to build a second set of notifiers.
//
// rcv is not changed. Each integration config whose HTTP config changes is copied (a shallow copy),
// and so is its HTTP config. The integration configs are found by their HTTPConfig field, so a new
// integration that Alertmanager adds is included without a change here (see
// TestWithTenantHeaderEnforced_CoversEveryIntegration).
func withTenantHeaderEnforced(rcv config.Receiver, header, userID string) (config.Receiver, bool) {
	out := rcv
	differs := false
	outVal := reflect.ValueOf(&out).Elem()

	for _, field := range outVal.Fields() {
		if field.Kind() != reflect.Slice || field.Len() == 0 || !field.CanSet() {
			continue
		}
		elemType := field.Type().Elem()
		if elemType.Kind() != reflect.Pointer || elemType.Elem().Kind() != reflect.Struct {
			continue
		}
		httpField, ok := elemType.Elem().FieldByName("HTTPConfig")
		if !ok || httpField.Type != httpClientConfigPtrType {
			continue
		}

		isWebhook := elemType == webhookConfigPtrType
		newSlice := reflect.MakeSlice(field.Type(), field.Len(), field.Len())
		for j := 0; j < field.Len(); j++ {
			orig := field.Index(j)
			if orig.IsNil() {
				newSlice.Index(j).Set(orig)
				continue
			}
			httpCfg := orig.Elem().FieldByIndex(httpField.Index).Interface().(*commoncfg.HTTPClientConfig)

			var newHTTPCfg *commoncfg.HTTPClientConfig
			if isWebhook {
				newHTTPCfg = withHeader(httpCfg, header, userID)
			} else if setsHeader(httpCfg, header) {
				newHTTPCfg = withoutHeader(httpCfg, header)
			} else {
				newSlice.Index(j).Set(orig)
				continue
			}

			cp := reflect.New(elemType.Elem())
			cp.Elem().Set(orig.Elem())
			cp.Elem().FieldByIndex(httpField.Index).Set(reflect.ValueOf(newHTTPCfg))
			newSlice.Index(j).Set(cp)
			differs = true
		}
		field.Set(newSlice)
	}
	return out, differs
}

// setsHeader reports whether cfg sets the header in its http_headers (names compared canonically).
func setsHeader(cfg *commoncfg.HTTPClientConfig, header string) bool {
	if cfg == nil || cfg.HTTPHeaders == nil {
		return false
	}
	for name := range cfg.HTTPHeaders.Headers {
		if http.CanonicalHeaderKey(name) == http.CanonicalHeaderKey(header) {
			return true
		}
	}
	return false
}

// withoutHeader returns a copy of cfg (the default HTTP config if nil) with no value of the header
// (header names compared canonically).
func withoutHeader(cfg *commoncfg.HTTPClientConfig, header string) *commoncfg.HTTPClientConfig {
	httpCfg := commoncfg.DefaultHTTPClientConfig
	if cfg != nil {
		httpCfg = *cfg
	}
	headers := map[string]commoncfg.Header{}
	if httpCfg.HTTPHeaders != nil {
		for name, h := range httpCfg.HTTPHeaders.Headers {
			if http.CanonicalHeaderKey(name) != http.CanonicalHeaderKey(header) {
				headers[name] = h
			}
		}
	}
	httpCfg.HTTPHeaders = &commoncfg.Headers{Headers: headers}
	return &httpCfg
}

// withHeader returns a copy of cfg (the default HTTP config if nil) in which the header is set to
// value, replacing any value of it (header names compared canonically).
func withHeader(cfg *commoncfg.HTTPClientConfig, header, value string) *commoncfg.HTTPClientConfig {
	httpCfg := withoutHeader(cfg, header)
	httpCfg.HTTPHeaders.Headers[header] = commoncfg.Header{Values: []string{value}}
	return httpCfg
}

// buildReceiverIntegrations builds a list of integration notifiers off of a
// receiver config.
// Taken from https://github.com/prometheus/alertmanager/blob/d7b4f0c7322e7151d6e3b1e31cbc15361e295d8d/cmd/alertmanager/main.go#L135-L193.
func buildReceiverIntegrations(nc config.Receiver, tmpl *template.Template, firewallDialer *util_net.FirewallDialer, logger log.Logger, wrapper func(string, notify.Notifier) notify.Notifier) ([]notify.Integration, error) {
	var (
		errs         multierror.MultiError
		integrations []notify.Integration
		add          = func(name string, i int, rs notify.ResolvedSender, f func(l log.Logger) (notify.Notifier, error)) {
			n, err := f(log.With(logger, "integration", name))
			if err != nil {
				errs.Add(err)
				return
			}
			n = wrapper(name, n)
			integrations = append(integrations, notify.NewIntegration(n, rs, name, i, nc.Name))
		}
	)

	// Inject the firewall to any receiver integration supporting it.
	httpOps := []commoncfg.HTTPClientOption{
		commoncfg.WithDialContextFunc(firewallDialer.DialContext),
	}

	for i, c := range nc.WebhookConfigs {
		add("webhook", i, c, func(l log.Logger) (notify.Notifier, error) {
			return webhook.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.EmailConfigs {
		add("email", i, c, func(l log.Logger) (notify.Notifier, error) {
			return email.New(c, tmpl, util_log.GoKitLogToSlog(l)), nil
		})
	}
	for i, c := range nc.PagerdutyConfigs {
		add("pagerduty", i, c, func(l log.Logger) (notify.Notifier, error) {
			return pagerduty.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.OpsGenieConfigs {
		add("opsgenie", i, c, func(l log.Logger) (notify.Notifier, error) {
			return opsgenie.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.WechatConfigs {
		add("wechat", i, c, func(l log.Logger) (notify.Notifier, error) {
			return wechat.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.SlackConfigs {
		add("slack", i, c, func(l log.Logger) (notify.Notifier, error) {
			return slack.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.VictorOpsConfigs {
		add("victorops", i, c, func(l log.Logger) (notify.Notifier, error) {
			return victorops.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.PushoverConfigs {
		add("pushover", i, c, func(l log.Logger) (notify.Notifier, error) {
			return pushover.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.SNSConfigs {
		add("sns", i, c, func(l log.Logger) (notify.Notifier, error) {
			return sns.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.TelegramConfigs {
		add("telegram", i, c, func(l log.Logger) (notify.Notifier, error) {
			return telegram.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.DiscordConfigs {
		add("discord", i, c, func(l log.Logger) (notify.Notifier, error) {
			return discord.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.WebexConfigs {
		add("webex", i, c, func(l log.Logger) (notify.Notifier, error) {
			return webex.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.MSTeamsConfigs {
		add("msteams", i, c, func(l log.Logger) (notify.Notifier, error) {
			return msteams.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.MSTeamsV2Configs {
		add("msteamsv2", i, c, func(l log.Logger) (notify.Notifier, error) {
			return msteamsv2.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.JiraConfigs {
		add("jira", i, c, func(l log.Logger) (notify.Notifier, error) {
			return jira.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.RocketchatConfigs {
		add("rocketchat", i, c, func(l log.Logger) (notify.Notifier, error) {
			return rocketchat.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.IncidentioConfigs {
		add("incidentio", i, c, func(l log.Logger) (notify.Notifier, error) {
			return incidentio.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}
	for i, c := range nc.MattermostConfigs {
		add("mattermost", i, c, func(l log.Logger) (notify.Notifier, error) {
			return mattermost.New(c, tmpl, util_log.GoKitLogToSlog(l), httpOps...)
		})
	}

	// If we add support for more integrations, we need to add them to validation as well. See validation.allowedIntegrationNames field.
	if len(errs) > 0 {
		return nil, errs.Err()
	}
	return integrations, nil
}

func md5HashAsMetricValue(data []byte) float64 {
	sum := md5.Sum(data)
	// We only want 48 bits as a float64 only has a 53 bit mantissa.
	smallSum := sum[0:6]
	var bytes = make([]byte, 8)
	copy(bytes, smallSum)
	return float64(binary.LittleEndian.Uint64(bytes))
}

// NilPeer and NilChannel implements the Alertmanager clustering interface used by the API to expose cluster information.
// In a multi-tenant environment, we choose not to expose these to tenants and thus are not implemented.
type NilPeer struct{}

func (p *NilPeer) Name() string                    { return "" }
func (p *NilPeer) Status() string                  { return "ready" }
func (p *NilPeer) Peers() []cluster.ClusterMember  { return nil }
func (p *NilPeer) Position() int                   { return 0 }
func (p *NilPeer) WaitReady(context.Context) error { return nil }
func (p *NilPeer) AddState(string, cluster.State, prometheus.Registerer) cluster.ClusterChannel {
	return &NilChannel{}
}

type NilChannel struct{}

func (c *NilChannel) Broadcast([]byte) {}

type firewallDialerConfigProvider struct {
	userID string
	limits Limits
}

func newFirewallDialerConfigProvider(userID string, limits Limits) firewallDialerConfigProvider {
	return firewallDialerConfigProvider{
		userID: userID,
		limits: limits,
	}
}

func (p firewallDialerConfigProvider) BlockCIDRNetworks() []flagext.CIDR {
	return p.limits.AlertmanagerReceiversBlockCIDRNetworks(p.userID)
}

func (p firewallDialerConfigProvider) BlockPrivateAddresses() bool {
	return p.limits.AlertmanagerReceiversBlockPrivateAddresses(p.userID)
}

type tenantRateLimits struct {
	tenant      string
	integration string
	limits      Limits
}

func (t *tenantRateLimits) RateLimit() rate.Limit {
	return t.limits.NotificationRateLimit(t.tenant, t.integration)
}

func (t *tenantRateLimits) Burst() int {
	return t.limits.NotificationBurstSize(t.tenant, t.integration)
}

type dispatcherLimits struct {
	tenant string
	limits Limits
}

func (g *dispatcherLimits) MaxNumberOfAggregationGroups() int {
	return g.limits.AlertmanagerMaxDispatcherAggregationGroups(g.tenant)
}

var (
	errTooManyAlerts = "too many alerts, limit: %d, alert name: %s"
	errAlertsTooBig  = "alerts too big, total size limit: %d bytes"
)

// alertsLimiter limits the number and size of alerts being received by the Alertmanager.
// We consider an alert unique based on its fingerprint (a hash of its labels) and
// its size it's determined by the sum of bytes of its labels, annotations, and generator URL.
type alertsLimiter struct {
	tenant string
	limits Limits

	failureCounter prometheus.Counter

	mx        sync.Mutex
	sizes     map[model.Fingerprint]int
	count     int
	totalSize int
}

func newAlertsLimiter(tenant string, limits Limits, reg prometheus.Registerer) *alertsLimiter {
	limiter := &alertsLimiter{
		tenant: tenant,
		limits: limits,
		sizes:  map[model.Fingerprint]int{},
		failureCounter: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "alertmanager_alerts_insert_limited_total",
			Help: "Number of failures to insert new alerts to in-memory alert store.",
		}),
	}

	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{
		Name: "alertmanager_alerts_limiter_current_alerts",
		Help: "Number of alerts tracked by alerts limiter.",
	}, func() float64 {
		c, _ := limiter.currentStats()
		return float64(c)
	})

	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{
		Name: "alertmanager_alerts_limiter_current_alerts_size_bytes",
		Help: "Total size of alerts tracked by alerts limiter.",
	}, func() float64 {
		_, s := limiter.currentStats()
		return float64(s)
	})

	return limiter
}

func (a *alertsLimiter) PreStore(alert *alert.Alert, existing bool) error {
	if alert == nil {
		return nil
	}

	fp := alert.Fingerprint()

	countLimit := a.limits.AlertmanagerMaxAlertsCount(a.tenant)
	sizeLimit := a.limits.AlertmanagerMaxAlertsSizeBytes(a.tenant)

	sizeDiff := alertSize(alert.Alert)

	a.mx.Lock()
	defer a.mx.Unlock()

	if !existing && countLimit > 0 && (a.count+1) > countLimit {
		a.failureCounter.Inc()
		return fmt.Errorf(errTooManyAlerts, countLimit, alert.Name())
	}

	if existing {
		sizeDiff -= a.sizes[fp]
	}

	if sizeLimit > 0 && (a.totalSize+sizeDiff) > sizeLimit {
		a.failureCounter.Inc()
		return fmt.Errorf(errAlertsTooBig, sizeLimit)
	}

	return nil
}

func (a *alertsLimiter) PostStore(alert *alert.Alert, existing bool) {
	if alert == nil {
		return
	}

	newSize := alertSize(alert.Alert)
	fp := alert.Fingerprint()

	a.mx.Lock()
	defer a.mx.Unlock()

	if existing {
		a.totalSize -= a.sizes[fp]
	} else {
		a.count++
	}
	a.sizes[fp] = newSize
	a.totalSize += newSize
}

func (a *alertsLimiter) PostDelete(alert *alert.Alert) {
	if alert == nil {
		return
	}

	fp := alert.Fingerprint()

	a.mx.Lock()
	defer a.mx.Unlock()

	a.totalSize -= a.sizes[fp]
	delete(a.sizes, fp)
	a.count--
}

// PostGC is a no-op because alertsLimiter already cleans up per-alert state
// (count, totalSize, and sizes map) in PostDelete, which is called individually
// for each alert before PostGC is invoked. There is nothing left to do here.
func (a *alertsLimiter) PostGC(_ model.Fingerprints) {}

func (a *alertsLimiter) currentStats() (count, totalSize int) {
	a.mx.Lock()
	defer a.mx.Unlock()

	return a.count, a.totalSize
}

func alertSize(alert model.Alert) int {
	size := 0
	for l, v := range alert.Labels {
		size += len(l)
		size += len(v)
	}
	for l, v := range alert.Annotations {
		size += len(l)
		size += len(v)
	}
	size += len(alert.GeneratorURL)
	return size
}

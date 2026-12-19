package cortex

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/promql/parser"
	prom_storage "github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/server"

	"github.com/cortexproject/cortex/pkg/configs"
	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
)

func changeTargetConfig(c *Config) {
	c.Target = []string{"all", "ruler"}
}

func TestAPIConfig(t *testing.T) {
	actualCfg := newDefaultConfig()

	cortex := &Cortex{
		Server: &server.Server{},
	}

	for _, tc := range []struct {
		name               string
		path               string
		actualCfg          func(*Config)
		expectedStatusCode int
		expectedBody       func(*testing.T, string)
	}{
		{
			name:               "running with default config",
			path:               "/config",
			expectedStatusCode: 200,
		},
		{
			name:               "defaults with default config",
			path:               "/config?mode=defaults",
			expectedStatusCode: 200,
		},
		{
			name:               "diff with default config",
			path:               "/config?mode=diff",
			expectedStatusCode: 200,
			expectedBody: func(t *testing.T, body string) {
				assert.Equal(t, "{}\n", body)
			},
		},
		{
			name:               "running with changed target config",
			path:               "/config",
			actualCfg:          changeTargetConfig,
			expectedStatusCode: 200,
			expectedBody: func(t *testing.T, body string) {
				assert.Contains(t, body, "target: all,ruler\n")
			},
		},
		{
			name:               "defaults with changed target config",
			path:               "/config?mode=defaults",
			actualCfg:          changeTargetConfig,
			expectedStatusCode: 200,
			expectedBody: func(t *testing.T, body string) {
				assert.Contains(t, body, "target: all\n")
			},
		},
		{
			name:               "diff with changed target config",
			path:               "/config?mode=diff",
			actualCfg:          changeTargetConfig,
			expectedStatusCode: 200,
			expectedBody: func(t *testing.T, body string) {
				assert.Equal(t, "target: all,ruler\n", body)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cortex.Server.HTTP = mux.NewRouter()

			cortex.Cfg = *actualCfg
			if tc.actualCfg != nil {
				tc.actualCfg(&cortex.Cfg)
			}

			_, err := cortex.initAPI()
			require.NoError(t, err)

			req := httptest.NewRequest("GET", tc.path, nil)
			resp := httptest.NewRecorder()

			cortex.Server.HTTP.ServeHTTP(resp, req)

			assert.Equal(t, tc.expectedStatusCode, resp.Code)

			if tc.expectedBody != nil {
				tc.expectedBody(t, resp.Body.String())
			}
		})
	}
}

func TestCortex_InitRulerStorage(t *testing.T) {
	tests := map[string]struct {
		config       *Config
		expectedInit bool
	}{
		"should init the ruler storage with target=ruler": {
			config: func() *Config {
				cfg := newDefaultConfig()
				cfg.Target = []string{"ruler"}
				cfg.RulerStorage.Backend = "local"
				cfg.RulerStorage.Local.Directory = os.TempDir()
				return cfg
			}(),
			expectedInit: true,
		},
		"should not init the ruler storage on default config with target=all": {
			config: func() *Config {
				cfg := newDefaultConfig()
				cfg.Target = []string{"all"}
				return cfg
			}(),
			expectedInit: false,
		},
		"should init the ruler storage on ruler storage config with target=all": {
			config: func() *Config {
				cfg := newDefaultConfig()
				cfg.Target = []string{"all"}
				cfg.RulerStorage.Backend = "local"
				cfg.RulerStorage.Local.Directory = os.TempDir()
				return cfg
			}(),
			expectedInit: true,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			cortex := &Cortex{
				Server: &server.Server{},
				Cfg:    *testData.config,
			}

			_, err := cortex.initRulerStorage()
			require.NoError(t, err)

			if testData.expectedInit {
				assert.NotNil(t, cortex.RulerStorage)
			} else {
				assert.Nil(t, cortex.RulerStorage)
			}
		})
	}
}

// TestCortex_InitRing tests the flag picks the ring the distributor and querier
// read, and that either ring gets a status page on the same routes.
func TestCortex_InitRing(t *testing.T) {
	for _, tc := range []struct {
		name          string
		partitionRing bool
		expectedRing  any
		// expectedRingRoutes are the status page routes, as "<methods> <path>".
		expectedRingRoutes []string
	}{
		{
			name:               "the instance ring is the default",
			partitionRing:      false,
			expectedRing:       &ring.Ring{},
			expectedRingRoutes: []string{"GET,POST /ingester/ring", "GET,POST /ring"},
		},
		{
			name:          "the partition ring is used when enabled",
			partitionRing: true,
			expectedRing:  &ring.PartitionRing{},
			expectedRingRoutes: []string{
				"GET /ingester/ring", "GET /ring",
				"POST /ingester/ring", "POST /ring",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The ring registers its metrics on the default registerer.
			prepareGlobalMetricsRegistry(t)

			store, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
			t.Cleanup(func() { assert.NoError(t, closer.Close()) })

			cfg := newDefaultConfig()
			cfg.Ingester.PartitionRing.Enabled = tc.partitionRing
			cfg.Ingester.LifecyclerConfig.RingConfig.KVStore.Mock = store

			cortex := &Cortex{
				Server: &server.Server{HTTP: mux.NewRouter()},
				Cfg:    *cfg,
			}
			_, err := cortex.initAPI()
			require.NoError(t, err)

			service, err := cortex.initRing()
			require.NoError(t, err)
			assert.IsType(t, tc.expectedRing, cortex.Ring)
			assert.Same(t, cortex.Ring, service)
			assert.Equal(t, tc.expectedRingRoutes, ringRoutes(t, cortex.Server.HTTP))
		})
	}
}

// TestCortex_InitRingReadsThePartitionRingKey tests the partition ring reads the
// key the ingester's partition lifecycler writes.
func TestCortex_InitRingReadsThePartitionRingKey(t *testing.T) {
	const instanceID = "ingester-a"

	prepareGlobalMetricsRegistry(t)

	store, closer := consul.NewInMemoryClient(ring.GetPartitionRingCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	desc := ring.NewPartitionRingDesc()
	desc.Partitions[ring.FormatPartitionID(0)] = ring.PartitionDesc{
		State:     ring.PARTITION_ACTIVE,
		Tokens:    []uint32{1},
		Instances: map[string]ring.InstanceDesc{instanceID: {Addr: instanceID, Zone: "zone-a", State: ring.ACTIVE, Timestamp: time.Now().Unix()}},
	}
	require.NoError(t, store.CAS(context.Background(), ingester.PartitionRingKey, func(any) (any, bool, error) {
		return desc, true, nil
	}))

	cfg := newDefaultConfig()
	cfg.Ingester.PartitionRing.Enabled = true
	cfg.Ingester.LifecyclerConfig.RingConfig.KVStore.Mock = store

	cortex := &Cortex{Server: &server.Server{HTTP: mux.NewRouter()}, Cfg: *cfg}
	_, err := cortex.initAPI()
	require.NoError(t, err)

	service, err := cortex.initRing()
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), service))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), service) })

	assert.True(t, cortex.Ring.HasInstance(instanceID))
}

// TestCortex_InitRingGivesThePartitionRingsWritesAClientOfTheirOwn tests the
// page's write handler is not given the ring's KV client.
func TestCortex_InitRingGivesThePartitionRingsWritesAClientOfTheirOwn(t *testing.T) {
	prepareGlobalMetricsRegistry(t)

	cfg := newDefaultConfig()
	cfg.Ingester.PartitionRing.Enabled = true
	// A backend the KV client factory builds a new client for, not the mock the other tests share.
	cfg.Ingester.LifecyclerConfig.RingConfig.KVStore.Store = "mock"

	cortex := &Cortex{Server: &server.Server{HTTP: mux.NewRouter()}, Cfg: *cfg}
	_, err := cortex.initAPI()
	require.NoError(t, err)

	_, err = cortex.initRing()
	require.NoError(t, err)

	// One read per client, because a client reports nothing until it has served a
	// request. The ring is read rather than started, because the mock's value will not decode.
	partitionRing, ok := cortex.Ring.(*ring.PartitionRing)
	require.True(t, ok)
	_, err = partitionRing.KVClient.Get(context.Background(), ingester.PartitionRingKey)
	require.NoError(t, err)

	// A POST the write handler reads the ring for, through its own client.
	rec := httptest.NewRecorder()
	cortex.Server.HTTP.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ingester/ring?forget=ingester-a", nil))
	require.Equal(t, http.StatusFound, rec.Code, rec.Body.String())

	assert.Equal(t, []string{"ingester-partition-ring", "ingester-partition-ring-admin"}, kvClientNames(t))
}

// kvClientNames returns the kv_name labels on the KV request metrics gathered
// from the default registry, one per client that has made a request.
func kvClientNames(t *testing.T) []string {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var names []string
	for _, family := range families {
		if family.GetName() != "cortex_kv_request_duration_seconds" {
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

// ringRoutes returns the ingester ring status page routes, as "<methods> <path>".
func ringRoutes(t *testing.T, router *mux.Router) []string {
	t.Helper()

	var routes []string
	require.NoError(t, router.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		path, err := route.GetPathTemplate()
		if err != nil {
			return err
		}
		if path != "/ingester/ring" && path != "/ring" {
			return nil
		}

		methods, err := route.GetMethods()
		if err != nil {
			return err
		}
		routes = append(routes, strings.Join(methods, ",")+" "+path)
		return nil
	}))
	slices.Sort(routes)
	return routes
}

type myPusher struct{}

func (p *myPusher) Push(ctx context.Context, req *cortexpb.WriteRequest) (*cortexpb.WriteResponse, error) {
	return nil, nil
}

func TestCortex_InitRulerStorage_RegistersXFunctions(t *testing.T) {
	tests := map[string]struct {
		enabled          bool
		enableXFunctions bool
		expectRegistered bool
	}{
		"should register xfunctions when thanos engine is enabled and EnableXFunctions is true": {
			enabled:          true,
			enableXFunctions: true,
			expectRegistered: true,
		},
		"should not register xfunctions when EnableXFunctions is false": {
			enabled:          true,
			enableXFunctions: false,
			expectRegistered: false,
		},
		"should not register xfunctions when thanos engine is disabled": {
			enabled:          false,
			enableXFunctions: true,
			expectRegistered: false,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			// Clean up global state after each test
			originalFunctions := make(map[string]*parser.Function, len(parser.Functions))
			maps.Copy(originalFunctions, parser.Functions)
			defer func() {
				// Restore original parser.Functions
				for k := range parser.Functions {
					if _, ok := originalFunctions[k]; !ok {
						delete(parser.Functions, k)
					}
				}
			}()

			cfg := newDefaultConfig()
			cfg.Target = []string{"ruler"}
			cfg.RulerStorage.Backend = "local"
			cfg.RulerStorage.Local.Directory = os.TempDir()
			cfg.Querier.ThanosEngine.Enabled = testData.enabled
			cfg.Querier.ThanosEngine.EnableXFunctions = testData.enableXFunctions

			cortex := &Cortex{
				Server: &server.Server{},
				Cfg:    *cfg,
			}

			_, err := cortex.initRulerStorage()
			require.NoError(t, err)

			_, hasXincrease := parser.Functions["xincrease"]
			_, hasXrate := parser.Functions["xrate"]
			_, hasXdelta := parser.Functions["xdelta"]

			if testData.expectRegistered {
				assert.True(t, hasXincrease, "xincrease should be registered")
				assert.True(t, hasXrate, "xrate should be registered")
				assert.True(t, hasXdelta, "xdelta should be registered")
			} else {
				assert.False(t, hasXincrease, "xincrease should not be registered")
				assert.False(t, hasXrate, "xrate should not be registered")
				assert.False(t, hasXdelta, "xdelta should not be registered")
			}
		})
	}
}

type myQueryable struct{}

func (q *myQueryable) Querier(mint, maxt int64) (prom_storage.Querier, error) {
	return prom_storage.NoopQuerier(), nil
}

func Test_setupModuleManager(t *testing.T) {
	tests := []struct {
		config           *Config
		expectedOriginal bool
	}{
		{
			config: func() *Config {
				cfg := newDefaultConfig()
				cfg.Target = []string{"all"}
				cfg.RulerStorage.Backend = "local"
				cfg.RulerStorage.Local.Directory = os.TempDir()
				cfg.ExternalPusher = &myPusher{}
				cfg.ExternalQueryable = &myQueryable{}
				return cfg
			}(),
			expectedOriginal: false,
		},
		{
			config: func() *Config {
				cfg := newDefaultConfig()
				cfg.Target = []string{"all"}
				cfg.RulerStorage.Backend = "local"
				cfg.RulerStorage.Local.Directory = os.TempDir()
				return cfg
			}(),
			expectedOriginal: true,
		},
	}

	for _, test := range tests {
		cortex := &Cortex{
			Cfg:    *test.config,
			Server: &server.Server{},
		}

		err := cortex.setupModuleManager()
		require.Nil(t, err)

		deps := cortex.ModuleManager.DependenciesForModule(Ruler)
		originalDependecies := []string{DistributorService, StoreQueryable}

		if test.expectedOriginal {
			check := []bool{false, false}
			for _, dep := range deps {
				for i, o := range originalDependecies {
					if dep == o {
						check[i] = true
					}
				}
			}
			for _, val := range check {
				require.True(t, val)
			}
		} else {
			for _, dep := range deps {
				for _, o := range originalDependecies {
					require.NotEqual(t, dep, o)
				}
			}
		}
	}
}

func Test_initResourceMonitor_shouldFailOnInvalidResource(t *testing.T) {
	cortex := &Cortex{
		Server: &server.Server{},
		Cfg: Config{
			ResourceMonitor: configs.ResourceMonitor{
				Resources: []string{"invalid"},
			},
		},
	}

	// log warning message and spin up other cortex services
	_, err := cortex.initResourceMonitor()
	require.ErrorContains(t, err, "unknown resource type")
}

func TestConfigEndpoint_SecretsMasked(t *testing.T) {
	cfg := newDefaultConfig()

	// Use reflection to find every flagext.Secret field in the config and set
	// it to a sentinel value. This ensures newly added Secret fields are
	// automatically covered without updating this test.
	sentinel := "LEAKED_SECRET_VALUE"
	setAllSecrets(reflect.ValueOf(cfg), sentinel)

	cortex := &Cortex{
		Server: &server.Server{},
		Cfg:    *cfg,
	}
	cortex.Server.HTTP = mux.NewRouter()

	_, err := cortex.initAPI()
	require.NoError(t, err)

	req := httptest.NewRequest("GET", "/config", nil)
	resp := httptest.NewRecorder()
	cortex.Server.HTTP.ServeHTTP(resp, req)

	require.Equal(t, 200, resp.Code)

	body := resp.Body.String()

	// Verify the sentinel never appears in cleartext.
	assert.NotContains(t, body, sentinel, "a flagext.Secret value was leaked in /config output")

	// Verify at least one masked value is present (sanity check).
	assert.Contains(t, body, "********", "expected masked secrets in /config output")
}

// TestConfig_SensitiveFieldTypes verifies that every struct field in Config
// whose YAML tag name suggests a credential uses a masking type (flagext.Secret
// or flagext.SecretStringSliceCSV), not a plain string or []string.
// This catches new password/secret/key fields added as plain strings even if
// they have no default value.
func TestConfig_SensitiveFieldTypes(t *testing.T) {
	// Match exact known sensitive names, plus any tag ending with _key or _keys.
	sensitivePattern := regexp.MustCompile(`(?i)^(?:password|secret|secret_key|application_credential_secret|basic_auth_password)$|_keys?$`)
	secretType := reflect.TypeFor[flagext.Secret]()
	secretSliceType := reflect.TypeFor[flagext.SecretStringSliceCSV]()

	var violations []string
	checkSensitiveFields(reflect.TypeFor[Config](), "", sensitivePattern, secretType, secretSliceType, &violations)

	for _, v := range violations {
		t.Errorf("field should use flagext.Secret or flagext.SecretStringSliceCSV, not a plain string type: %s", v)
	}
}

// checkSensitiveFields recursively walks a type and reports any string or
// string-slice field whose YAML tag matches the sensitive pattern but does not
// use an approved masking type (secretType or secretSliceType).
func checkSensitiveFields(t reflect.Type, prefix string, pattern *regexp.Regexp, secretType reflect.Type, secretSliceType reflect.Type, violations *[]string) {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return
	}
	for f := range t.Fields() {
		path := prefix + f.Name

		yamlTag := f.Tag.Get("yaml")
		yamlName, _, _ := strings.Cut(yamlTag, ",")

		if pattern.MatchString(yamlName) && f.Type != secretType && f.Type != secretSliceType {
			isPlainString := f.Type.Kind() == reflect.String
			isStringSlice := f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.String
			if isPlainString || isStringSlice {
				*violations = append(*violations, path+" (yaml:\""+yamlName+"\")")
			}
		}

		ft := f.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if ft.Kind() == reflect.Struct && ft != secretType && ft != secretSliceType {
			checkSensitiveFields(ft, path+".", pattern, secretType, secretSliceType, violations)
		}
	}
}

// setAllSecrets recursively walks a reflect.Value and sets every
// flagext.Secret and flagext.SecretStringSliceCSV field to the given sentinel
// string so that TestConfigEndpoint_SecretsMasked can detect regressions.
func setAllSecrets(v reflect.Value, sentinel string) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			setAllSecrets(v.Elem(), sentinel)
		}
	case reflect.Struct:
		secretType := reflect.TypeFor[flagext.Secret]()
		secretSliceType := reflect.TypeFor[flagext.SecretStringSliceCSV]()
		for _, f := range v.Fields() {
			if !f.CanSet() {
				continue
			}
			switch f.Type() {
			case secretType:
				f.Set(reflect.ValueOf(flagext.Secret{Value: sentinel}))
			case secretSliceType:
				s := f.Addr().Interface().(*flagext.SecretStringSliceCSV)
				_ = s.Set(sentinel)
			default:
				setAllSecrets(f, sentinel)
			}
		}
	}
}

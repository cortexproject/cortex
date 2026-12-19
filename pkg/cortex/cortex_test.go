package cortex

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/server"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v2"

	"github.com/cortexproject/cortex/pkg/alertmanager"
	"github.com/cortexproject/cortex/pkg/alertmanager/alertstore"
	"github.com/cortexproject/cortex/pkg/configs"
	"github.com/cortexproject/cortex/pkg/cortex/storage"
	"github.com/cortexproject/cortex/pkg/frontend/v1/frontendv1pb"
	"github.com/cortexproject/cortex/pkg/ingester"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/ruler/rulestore"
	"github.com/cortexproject/cortex/pkg/ruler/rulestore/local"
	"github.com/cortexproject/cortex/pkg/scheduler/schedulerpb"
	"github.com/cortexproject/cortex/pkg/storage/bucket"
	"github.com/cortexproject/cortex/pkg/storage/bucket/s3"
	"github.com/cortexproject/cortex/pkg/storage/tsdb"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/users"
)

func TestCortex(t *testing.T) {
	cfg := Config{
		// Include the network names here explicitly. When CLI flags are registered
		// these values are set as defaults but since we aren't registering them, we
		// need to include the defaults here. These were hardcoded in a previous version
		// of weaveworks server.
		NameValidationScheme: model.LegacyValidation,
		Server: server.Config{
			GRPCListenNetwork: server.DefaultNetwork,
			HTTPListenNetwork: server.DefaultNetwork,
		},
		Storage: storage.Config{
			Engine: storage.StorageEngineBlocks, // makes config easier
		},
		Ingester: ingester.Config{
			BlocksStorageConfig: tsdb.BlocksStorageConfig{
				Bucket: bucket.Config{
					Backend: bucket.S3,
					S3: s3.Config{
						Endpoint:         "localhost",
						BucketLookupType: s3.BucketPathLookup,
					},
				},
			},
			LifecyclerConfig: ring.LifecyclerConfig{
				RingConfig: ring.Config{
					KVStore: kv.Config{
						Store: "inmemory",
					},
					ReplicationFactor: 3,
				},
				InfNames: []string{"en0", "eth0", "lo0", "lo"},
			},
		},
		BlocksStorage: tsdb.BlocksStorageConfig{
			Bucket: bucket.Config{
				Backend: bucket.S3,
				S3: s3.Config{
					Endpoint:         "localhost",
					BucketLookupType: s3.BucketPathLookup,
				},
			},
			BucketStore: tsdb.BucketStoreConfig{
				ChunkPoolMinBucketSizeBytes: tsdb.ChunkPoolDefaultMinBucketSize,
				ChunkPoolMaxBucketSizeBytes: tsdb.ChunkPoolDefaultMaxBucketSize,
				IndexCache: tsdb.IndexCacheConfig{
					Backend: tsdb.IndexCacheBackendInMemory,
				},
				BucketStoreType: string(tsdb.TSDBBucketStore),
			},
			UsersScanner: users.UsersScannerConfig{
				Strategy: users.UserScanStrategyList,
			},
		},
		RulerStorage: rulestore.Config{
			Config: bucket.Config{
				Backend: "local",
			},
			Local: local.Config{
				Directory: os.TempDir(),
			},
		},
		AlertmanagerStorage: alertstore.Config{
			Config: bucket.Config{
				Backend: "local",
			},
		},
		Target: []string{All},
	}

	externalURL := flagext.URLValue{}
	err := externalURL.Set("http://localhost/alertmanager")
	require.NoError(t, err)

	multiAlertmanagerCfg := &alertmanager.MultitenantAlertmanagerConfig{}
	flagext.DefaultValues(multiAlertmanagerCfg)
	multiAlertmanagerCfg.ExternalURL = externalURL
	cfg.Alertmanager = *multiAlertmanagerCfg

	c, err := New(cfg)
	require.NoError(t, err)

	serviceMap, err := c.ModuleManager.InitModuleServices(cfg.Target...)
	require.NoError(t, err)
	require.NotNil(t, serviceMap)

	for m, s := range serviceMap {
		// make sure each service is still New
		require.Equal(t, services.New, s.State(), "module: %s", m)
	}

	// check random modules that we expect to be configured when using Target=All
	require.NotNil(t, serviceMap[Server])
	require.NotNil(t, serviceMap[IngesterService])
	require.NotNil(t, serviceMap[Ring])
	require.NotNil(t, serviceMap[DistributorService])

	// check compactor and alertmanager are configured.
	require.NotNil(t, serviceMap[Compactor])
	require.NotNil(t, serviceMap[AlertManager])
}

func TestConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		getTestConfig func() *Config
		expectedError error
	}{
		{
			name: "should pass validation if the http prefix is empty",
			getTestConfig: func() *Config {
				return newDefaultConfig()
			},
			expectedError: nil,
		},
		{
			name: "should pass validation if the http prefix starts with /",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.HTTPPrefix = "/test"
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should fail validation for invalid prefix",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.HTTPPrefix = "test"
				return configuration
			},
			expectedError: errInvalidHTTPPrefix,
		},
		{
			name: "should fail validation if federated rules are enabled without tenant federation",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Ruler.EnableFederatedRules = true
				return configuration
			},
			expectedError: errRulerFederatedRulesRequireTenantFederation,
		},
		{
			name: "should pass validation if federated rules are enabled with tenant federation",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Ruler.EnableFederatedRules = true
				configuration.TenantFederation.Enabled = true
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should fail validation for invalid resource to monitor",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.ResourceMonitor = configs.ResourceMonitor{
					Resources: []string{"wrong"},
				}
				return configuration
			},
			expectedError: fmt.Errorf("unsupported resource type to monitor: %s", "wrong"),
		},
		{
			name: "should fail validation for invalid resource to monitor - 2",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.ResourceMonitor = configs.ResourceMonitor{
					Interval: -1,
				}
				return configuration
			},
			expectedError: fmt.Errorf("resource monitor interval must be greater than zero"),
		},
		{
			name: "should fail validation for invalid resource to monitor - 3",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.ResourceMonitor = configs.ResourceMonitor{
					Interval:        time.Second,
					CPURateInterval: time.Millisecond,
				}
				return configuration
			},
			expectedError: fmt.Errorf("resource monitor cpu rate interval cannot be smaller than resource monitor interval"),
		},
		{
			name: "should not fail validation for valid resources to monitor",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.ResourceMonitor = configs.ResourceMonitor{
					Resources:       []string{"cpu", "heap"},
					Interval:        time.Second,
					CPURateInterval: time.Minute,
				}
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should pass utf8 name validation scheme",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.NameValidationScheme = model.UTF8Validation
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should fail unset name validation scheme",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.NameValidationScheme = model.UnsetValidation
				return configuration
			},
			expectedError: fmt.Errorf("unsupported name validation scheme: unset"),
		},
		{
			name: "should fail when timeout classification is enabled but query stats is disabled",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Querier.TimeoutClassificationEnabled = true
				configuration.Querier.TimeoutClassificationDeadline = time.Minute + 59*time.Second
				configuration.Querier.TimeoutClassificationEvalThreshold = time.Minute + 30*time.Second
				configuration.Frontend.Handler.QueryStatsEnabled = false
				return configuration
			},
			expectedError: errTimeoutClassificationRequiresQueryStats,
		},
		{
			name: "should pass when timeout classification is enabled and query stats is enabled",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Querier.TimeoutClassificationEnabled = true
				configuration.Querier.TimeoutClassificationDeadline = time.Minute + 59*time.Second
				configuration.Querier.TimeoutClassificationEvalThreshold = time.Minute + 30*time.Second
				configuration.Frontend.Handler.QueryStatsEnabled = true
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should pass when timeout classification is disabled and query stats is disabled",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Querier.TimeoutClassificationEnabled = false
				configuration.Frontend.Handler.QueryStatsEnabled = false
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should fail when the partition ring is enabled and shard by all labels is disabled",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Ingester.PartitionRing.Enabled = true
				configuration.Distributor.ShardByAllLabels = false
				return configuration
			},
			expectedError: errPartitionRingRequiresShardByAllLabels,
		},
		{
			name: "should pass when the partition ring is enabled and shard by all labels is enabled",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Ingester.PartitionRing.Enabled = true
				configuration.Distributor.ShardByAllLabels = true
				return configuration
			},
			expectedError: nil,
		},
		{
			name: "should pass when the partition ring is disabled and shard by all labels is disabled",
			getTestConfig: func() *Config {
				configuration := newDefaultConfig()
				configuration.Ingester.PartitionRing.Enabled = false
				configuration.Distributor.ShardByAllLabels = false
				return configuration
			},
			expectedError: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.getTestConfig().Validate(nil)
			if tc.expectedError != nil {
				require.ErrorContains(t, err, tc.expectedError.Error())
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestConfigValidation_DeprecatedLimits(t *testing.T) {
	// The CLI flags and YAML fields that moved into the limits in 1.22 must keep working.
	for _, tc := range []struct {
		name          string
		args          []string
		yaml          string
		expectedError string
		check         func(t *testing.T, cfg *Config)
	}{
		{
			name: "old querier YAML fields set the default limits",
			yaml: "querier:\n  query_ingesters_within: 13h\n  query_store_after: 12h\n  shuffle_sharding_ingesters_lookback_period: 13h\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(13*time.Hour), cfg.LimitsConfig.QueryIngestersWithin)
				assert.Equal(t, model.Duration(12*time.Hour), cfg.LimitsConfig.QueryStoreAfter)
				assert.Equal(t, model.Duration(13*time.Hour), cfg.LimitsConfig.ShuffleShardingIngestersLookbackPeriod)
			},
		},
		{
			name: "old querier CLI flags set the default limits",
			args: []string{"-querier.query-ingesters-within=13h", "-querier.query-store-after=12h", "-querier.shuffle-sharding-ingesters-lookback-period=13h"},
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(13*time.Hour), cfg.LimitsConfig.QueryIngestersWithin)
				assert.Equal(t, model.Duration(12*time.Hour), cfg.LimitsConfig.QueryStoreAfter)
				assert.Equal(t, model.Duration(13*time.Hour), cfg.LimitsConfig.ShuffleShardingIngestersLookbackPeriod)
			},
		},
		{
			name: "old HA tracker YAML field sets the default limit",
			yaml: "distributor:\n  ha_tracker:\n    ha_tracker_failover_timeout: 45s\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(45*time.Second), cfg.LimitsConfig.HATrackerFailoverTimeout)
			},
		},
		{
			name: "old blocks storage YAML field sets the default close-idle TSDB timeout limit",
			yaml: "blocks_storage:\n  tsdb:\n    close_idle_tsdb_timeout: 14h\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(14*time.Hour), cfg.LimitsConfig.CloseIdleTSDBTimeout)
			},
		},
		{
			name: "old blocks storage CLI flag sets the default close-idle TSDB timeout limit",
			args: []string{"-blocks-storage.tsdb.close-idle-tsdb-timeout=14h"},
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(14*time.Hour), cfg.LimitsConfig.CloseIdleTSDBTimeout)
			},
		},
		{
			name:          "old and new close-idle TSDB timeout set to different values",
			yaml:          "blocks_storage:\n  tsdb:\n    close_idle_tsdb_timeout: 14h\nlimits:\n  close_idle_tsdb_timeout: 15h\n",
			expectedError: "are both set: remove blocks_storage.tsdb.close_idle_tsdb_timeout",
		},
		{
			name: "old and new set to the same value",
			yaml: "querier:\n  query_store_after: 12h\nlimits:\n  query_store_after: 12h\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(12*time.Hour), cfg.LimitsConfig.QueryStoreAfter)
			},
		},
		{
			name:          "old and new set to different values",
			yaml:          "querier:\n  query_store_after: 12h\nlimits:\n  query_store_after: 6h\n",
			expectedError: "limits.query_store_after (6h0m0s) and the deprecated querier.query_store_after (12h0m0s) are both set: remove querier.query_store_after",
		},
		{
			name:          "old HA tracker YAML field and the new one set to different values",
			yaml:          "distributor:\n  ha_tracker:\n    ha_tracker_failover_timeout: 45s\nlimits:\n  ha_tracker_failover_timeout: 1m\n",
			expectedError: "limits.ha_tracker_failover_timeout (1m0s) and the deprecated distributor.ha_tracker.ha_tracker_failover_timeout (45s) are both set: remove distributor.ha_tracker.ha_tracker_failover_timeout",
		},
		{
			name: "a new flag on the command line wins over the old YAML field, even at its default value",
			args: []string{"-distributor.ha-tracker.failover-timeout=30s"},
			yaml: "distributor:\n  ha_tracker:\n    ha_tracker_failover_timeout: 45s\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(30*time.Second), cfg.LimitsConfig.HATrackerFailoverTimeout)
			},
		},
		{
			name: "a new querier flag on the command line wins over the old YAML field, even at its default value",
			args: []string{"-limits.query-store-after=0"},
			yaml: "querier:\n  query_store_after: 12h\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(0), cfg.LimitsConfig.QueryStoreAfter)
			},
		},
		{
			name: "an old flag on the command line wins over the new YAML field",
			args: []string{"-querier.query-store-after=12h"},
			yaml: "limits:\n  query_ingesters_within: 13h\n  query_store_after: 6h\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(12*time.Hour), cfg.LimitsConfig.QueryStoreAfter)
			},
		},
		{
			name:          "old and new flags on the command line set to different values",
			args:          []string{"-querier.query-store-after=12h", "-limits.query-store-after=6h"},
			expectedError: "-limits.query-store-after (6h0m0s) and the deprecated -querier.query-store-after (12h0m0s) are both set: remove -querier.query-store-after",
		},
		{
			name: "old HA tracker YAML field and the new one set to the same value",
			yaml: "distributor:\n  ha_tracker:\n    ha_tracker_failover_timeout: 45s\nlimits:\n  ha_tracker_failover_timeout: 45s\n",
			check: func(t *testing.T, cfg *Config) {
				assert.Equal(t, model.Duration(45*time.Second), cfg.LimitsConfig.HATrackerFailoverTimeout)
			},
		},
		{
			name:          "old fields are validated like the new ones",
			yaml:          "querier:\n  query_ingesters_within: 12h\n  query_store_after: 12h\n",
			expectedError: "tenant default: query_store_after (12h0m0s) must be less than query_ingesters_within (12h0m0s)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Load the config the way cmd/cortex does: defaults, then the YAML file, then the
			// command line on top.
			cfg := &Config{}
			fs := flag.NewFlagSet("", flag.PanicOnError)
			cfg.RegisterFlags(fs)
			require.NoError(t, cfg.SetYAMLKeys([]byte(tc.yaml)))
			require.NoError(t, yaml.UnmarshalStrict([]byte(tc.yaml), cfg))
			require.NoError(t, fs.Parse(tc.args))
			cfg.SetCommandLineFlags(fs)

			err := cfg.Validate(nil)
			if tc.expectedError != "" {
				require.ErrorContains(t, err, tc.expectedError)
				return
			}
			require.NoError(t, err)
			tc.check(t, cfg)
		})
	}
}

func TestConfigValidation_DeprecatedLimitsWithoutSources(t *testing.T) {
	// A config built in code has no recorded sources, so a setting counts as set when it is
	// not at its default value.
	cfg := newDefaultConfig()
	cfg.Querier.DeprecatedQueryStoreAfter = 12 * time.Hour
	cfg.LimitsConfig.QueryIngestersWithin = model.Duration(13 * time.Hour)
	require.NoError(t, cfg.Validate(nil))
	assert.Equal(t, model.Duration(12*time.Hour), cfg.LimitsConfig.QueryStoreAfter)

	cfg = newDefaultConfig()
	cfg.Querier.DeprecatedQueryStoreAfter = 12 * time.Hour
	cfg.LimitsConfig.QueryStoreAfter = model.Duration(6 * time.Hour)
	require.ErrorContains(t, cfg.Validate(nil), "are both set: remove querier.query_store_after")
}

func TestGrpcAuthMiddleware(t *testing.T) {
	prepareGlobalMetricsRegistry(t)

	cfg := Config{
		AuthEnabled:          true, // We must enable this to enable Auth middleware for gRPC server.
		Server:               getServerConfig(t),
		Target:               []string{API}, // Something innocent that doesn't require much config.
		NameValidationScheme: model.LegacyValidation,
	}

	msch := &mockGrpcServiceHandler{}
	ctx := context.Background()

	// Setup server, using Cortex config. This includes authentication middleware.
	{
		c, err := New(cfg)
		require.NoError(t, err)

		serv, err := c.initServer()
		require.NoError(t, err)

		schedulerpb.RegisterSchedulerForQuerierServer(c.Server.GRPC, msch)
		frontendv1pb.RegisterFrontendServer(c.Server.GRPC, msch)

		require.NoError(t, services.StartAndAwaitRunning(ctx, serv))
		defer func() {
			require.NoError(t, services.StopAndAwaitTerminated(ctx, serv))
		}()
	}

	conn, err := grpc.NewClient(net.JoinHostPort(cfg.Server.GRPCListenAddress, strconv.Itoa(cfg.Server.GRPCListenPort)), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, conn.Close())
	}()

	{
		// Verify that we can call frontendClient.NotifyClientShutdown without user in the context, and we don't get any error.
		require.False(t, msch.clientShutdownCalled.Load())
		frontendClient := frontendv1pb.NewFrontendClient(conn)
		_, err = frontendClient.NotifyClientShutdown(ctx, &frontendv1pb.NotifyClientShutdownRequest{ClientID: "random-client-id"})
		require.NoError(t, err)
		require.True(t, msch.clientShutdownCalled.Load())
	}

	{
		// Verify that we can call schedulerClient.NotifyQuerierShutdown without user in the context, and we don't get any error.
		require.False(t, msch.querierShutdownCalled.Load())
		schedulerClient := schedulerpb.NewSchedulerForQuerierClient(conn)
		_, err = schedulerClient.NotifyQuerierShutdown(ctx, &schedulerpb.NotifyQuerierShutdownRequest{QuerierID: "random-querier-id"})
		require.NoError(t, err)
		require.True(t, msch.querierShutdownCalled.Load())
	}
}

func TestFlagDefaults(t *testing.T) {
	c := Config{}

	f := flag.NewFlagSet("test", flag.PanicOnError)
	c.RegisterFlags(f)

	buf := bytes.Buffer{}

	f.SetOutput(&buf)
	f.PrintDefaults()

	const delim = '\n'

	minTimeChecked := false
	pingWithoutStreamChecked := false
	for {
		line, err := buf.ReadString(delim)
		if err == io.EOF {
			break
		}

		require.NoError(t, err)

		if strings.Contains(line, "-server.grpc.keepalive.min-time-between-pings") {
			nextLine, err := buf.ReadString(delim)
			require.NoError(t, err)
			assert.Contains(t, nextLine, "(default 10s)")
			minTimeChecked = true
		}

		if strings.Contains(line, "-server.grpc.keepalive.ping-without-stream-allowed") {
			nextLine, err := buf.ReadString(delim)
			require.NoError(t, err)
			assert.Contains(t, nextLine, "(default true)")
			pingWithoutStreamChecked = true
		}
	}

	require.True(t, minTimeChecked)
	require.True(t, pingWithoutStreamChecked)

	require.Equal(t, true, c.Server.GRPCServerPingWithoutStreamAllowed)
	require.Equal(t, 10*time.Second, c.Server.GRPCServerMinTimeBetweenPings)
}

// Generates server config, with gRPC listening on random port.
func getServerConfig(t *testing.T) server.Config {
	listen, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	host, port, err := net.SplitHostPort(listen.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listen.Close())

	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)

	return server.Config{
		HTTPListenNetwork: server.DefaultNetwork,
		GRPCListenNetwork: server.DefaultNetwork,

		GRPCListenAddress: host,
		GRPCListenPort:    portNum,

		GPRCServerMaxRecvMsgSize: 1024,
	}
}

type mockGrpcServiceHandler struct {
	clientShutdownCalled  atomic.Bool
	querierShutdownCalled atomic.Bool
}

func (m *mockGrpcServiceHandler) NotifyClientShutdown(_ context.Context, _ *frontendv1pb.NotifyClientShutdownRequest) (*frontendv1pb.NotifyClientShutdownResponse, error) {
	m.clientShutdownCalled.Store(true)
	return &frontendv1pb.NotifyClientShutdownResponse{}, nil
}

func (m *mockGrpcServiceHandler) NotifyQuerierShutdown(_ context.Context, _ *schedulerpb.NotifyQuerierShutdownRequest) (*schedulerpb.NotifyQuerierShutdownResponse, error) {
	m.querierShutdownCalled.Store(true)
	return &schedulerpb.NotifyQuerierShutdownResponse{}, nil
}

func (m *mockGrpcServiceHandler) Process(_ frontendv1pb.Frontend_ProcessServer) error {
	panic("implement me")
}

func (m *mockGrpcServiceHandler) QuerierLoop(_ schedulerpb.SchedulerForQuerier_QuerierLoopServer) error {
	panic("implement me")
}

func prepareGlobalMetricsRegistry(t *testing.T) {
	oldReg, oldGat := prometheus.DefaultRegisterer, prometheus.DefaultGatherer

	reg := prometheus.NewRegistry()
	prometheus.DefaultRegisterer, prometheus.DefaultGatherer = reg, reg

	t.Cleanup(func() {
		prometheus.DefaultRegisterer, prometheus.DefaultGatherer = oldReg, oldGat
	})
}

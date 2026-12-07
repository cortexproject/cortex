package querier

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/thanos-io/thanos/pkg/strutil"
	"golang.org/x/sync/errgroup"

	"github.com/cortexproject/cortex/pkg/configs"
	"github.com/cortexproject/cortex/pkg/engine"
	"github.com/cortexproject/cortex/pkg/querier/batch"
	"github.com/cortexproject/cortex/pkg/querier/lazyquery"
	"github.com/cortexproject/cortex/pkg/querier/partialdata"
	querier_stats "github.com/cortexproject/cortex/pkg/querier/stats"
	"github.com/cortexproject/cortex/pkg/querysharding"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/limiter"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
	"github.com/cortexproject/cortex/pkg/util/parquetutil"
	"github.com/cortexproject/cortex/pkg/util/queryeviction"
	"github.com/cortexproject/cortex/pkg/util/resource"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/spanlogger"
	"github.com/cortexproject/cortex/pkg/util/users"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

// Config contains the configuration require to create a querier
type Config struct {
	MaxConcurrent                  int           `yaml:"max_concurrent"`
	Timeout                        time.Duration `yaml:"timeout"`
	IngesterLabelNamesWithMatchers bool          `yaml:"ingester_label_names_with_matchers"`
	MaxSamples                     int           `yaml:"max_samples"`
	EnablePerStepStats             bool          `yaml:"per_step_stats_enabled"`

	// Use compression for metrics query API or instant and range query APIs.
	ResponseCompression string `yaml:"response_compression"`

	MaxQueryIntoFuture time.Duration `yaml:"max_query_into_future"`

	// The default evaluation interval for the promql engine.
	// Needs to be configured for subqueries to work as it is the default
	// step if not specified.
	DefaultEvaluationInterval time.Duration `yaml:"default_evaluation_interval"`

	// Limit of number of steps allowed for every subquery expression in a query.
	MaxSubQuerySteps int64 `yaml:"max_subquery_steps"`

	// Directory for ActiveQueryTracker. If empty, ActiveQueryTracker will be disabled and MaxConcurrent will not be applied (!).
	// ActiveQueryTracker logs queries that were active during the last crash, but logs them on the next startup.
	// However, we need to use active query tracker, otherwise we cannot limit Max Concurrent queries in the PromQL
	// engine.
	ActiveQueryTrackerDir string `yaml:"active_query_tracker_dir"`
	// LookbackDelta determines the time since the last sample after which a time
	// series is considered stale.
	LookbackDelta time.Duration `yaml:"lookback_delta"`

	// These moved to the per-tenant limits of the same name, and are scheduled for removal
	// in v1.24.0. Kept so that 1.21 configs still start. A non-zero value is applied as the
	// default limit by cortex.Config.Validate.
	DeprecatedQueryIngestersWithin                   time.Duration `yaml:"query_ingesters_within,omitempty" doc:"hidden"`
	DeprecatedQueryStoreAfter                        time.Duration `yaml:"query_store_after,omitempty" doc:"hidden"`
	DeprecatedShuffleShardingIngestersLookbackPeriod time.Duration `yaml:"shuffle_sharding_ingesters_lookback_period,omitempty" doc:"hidden"`

	// Blocks storage only.
	StoreGatewayAddresses         string       `yaml:"store_gateway_addresses"`
	StoreGatewayClient            ClientConfig `yaml:"store_gateway_client"`
	StoreGatewayQueryStatsEnabled bool         `yaml:"store_gateway_query_stats"`

	// The maximum number of times we attempt fetching missing blocks from different Store Gateways.
	StoreGatewayConsistencyCheckMaxAttempts int `yaml:"store_gateway_consistency_check_max_attempts"`

	// The maximum number of series to be batched in a single gRPC response message from Store Gateways.
	StoreGatewaySeriesBatchSize int64 `yaml:"store_gateway_series_batch_size"`

	// The maximum number of times we attempt fetching data from Ingesters.
	IngesterQueryMaxAttempts int `yaml:"ingester_query_max_attempts"`

	ThanosEngine engine.ThanosEngineConfig `yaml:"thanos_engine"`

	// Ignore max query length check at Querier.
	IgnoreMaxQueryLength              bool `yaml:"ignore_max_query_length"`
	EnablePromQLExperimentalFunctions bool `yaml:"enable_promql_experimental_functions"`

	// Query Parquet files if available
	EnableParquetQueryable            bool                    `yaml:"enable_parquet_queryable"`
	ParquetShardCache                 parquetutil.CacheConfig `yaml:",inline"`
	ParquetQueryableDefaultBlockStore string                  `yaml:"parquet_queryable_default_block_store"`
	ParquetQueryableFallbackDisabled  bool                    `yaml:"parquet_queryable_fallback_disabled"`

	DistributedExecEnabled bool `yaml:"distributed_exec_enabled" doc:"hidden"`

	HonorProjectionHints bool `yaml:"honor_projection_hints"`

	// Timeout classification flags for converting 5XX to 4XX on expensive queries.
	TimeoutClassificationEnabled       bool          `yaml:"timeout_classification_enabled"`
	TimeoutClassificationDeadline      time.Duration `yaml:"timeout_classification_deadline"`
	TimeoutClassificationEvalThreshold time.Duration `yaml:"timeout_classification_eval_threshold"`

	// Query protection: resource-based rejection.
	QueryProtection configs.QueryProtection `yaml:"query_protection"`

	// Pool the merge iterator scratch buffer (batchesBuf) via sync.Pool instead of
	// allocating one per iterator.
	PoolIteratorBatchesBuf bool `yaml:"pool_iterator_batches_buf"`

	// LabelsExactTimeRange verifies sample timestamps in [start, end] for /api/v1/labels and
	// /api/v1/label/{name}/values when start is explicitly specified, instead of relying only
	// on block and TSDB head index time-range overlap.
	LabelsExactTimeRange bool `yaml:"labels_exact_time_range"`
}

var (
	errEmptyTimeRange                           = errors.New("empty time range")
	errUnsupportedResponseCompression           = errors.New("unsupported response compression. Supported compression 'gzip', 'snappy', 'zstd' and '' (disable compression)")
	errInvalidConsistencyCheckAttempts          = errors.New("store gateway consistency check max attempts should be greater or equal than 1")
	errInvalidSeriesBatchSize                   = errors.New("store gateway series batch size should be greater or equal than 0")
	errInvalidIngesterQueryMaxAttempts          = errors.New("ingester query max attempts should be greater or equal than 1")
	errInvalidParquetQueryableDefaultBlockStore = errors.New("unsupported parquet queryable default block store. Supported options are tsdb and parquet")

	errTimeoutClassificationDeadlineNotPositive          = errors.New("timeout_classification_deadline must be positive when timeout classification is enabled")
	errTimeoutClassificationEvalThresholdNotPositive     = errors.New("timeout_classification_eval_threshold must be positive when timeout classification is enabled")
	errTimeoutClassificationEvalThresholdExceedsDeadline = errors.New("timeout_classification_eval_threshold must be less than or equal to timeout_classification_deadline")
	errTimeoutClassificationDeadlineExceedsTimeout       = errors.New("timeout_classification_deadline must be less than the querier timeout")
)

// RegisterFlags adds the flags required to config this to the given FlagSet.
func (cfg *Config) RegisterFlags(f *flag.FlagSet) {
	cfg.ThanosEngine.RegisterFlagsWithPrefix("querier.", f)

	cfg.StoreGatewayClient.RegisterFlagsWithPrefix("querier.store-gateway-client", f)
	f.IntVar(&cfg.MaxConcurrent, "querier.max-concurrent", 20, "The maximum number of concurrent queries.")
	f.DurationVar(&cfg.Timeout, "querier.timeout", 2*time.Minute, "The timeout for a query.")
	f.BoolVar(&cfg.IngesterLabelNamesWithMatchers, "querier.ingester-label-names-with-matchers", false, "Use LabelNames ingester RPCs with match params.")
	f.IntVar(&cfg.MaxSamples, "querier.max-samples", 50e6, "Maximum number of samples a single query can load into memory.")
	f.BoolVar(&cfg.EnablePerStepStats, "querier.per-step-stats-enabled", false, "Enable returning samples stats per steps in query response.")
	f.StringVar(&cfg.ResponseCompression, "querier.response-compression", "gzip", "Use compression for metrics query API or instant and range query APIs. Supported compression 'gzip', 'snappy', 'zstd' and '' (disable compression)")
	f.DurationVar(&cfg.MaxQueryIntoFuture, "querier.max-query-into-future", 10*time.Minute, "Maximum duration into the future you can query. 0 to disable.")
	f.DurationVar(&cfg.DefaultEvaluationInterval, "querier.default-evaluation-interval", time.Minute, "The default evaluation interval or step size for subqueries.")
	f.StringVar(&cfg.ActiveQueryTrackerDir, "querier.active-query-tracker-dir", "./active-query-tracker", "Active query tracker monitors active queries, and writes them to the file in given directory. If Cortex discovers any queries in this log during startup, it will log them to the log file. Setting to empty value disables active query tracker, which also disables -querier.max-concurrent option.")
	f.StringVar(&cfg.StoreGatewayAddresses, "querier.store-gateway-addresses", "", "Comma separated list of store-gateway addresses in DNS Service Discovery format. This option should be set when using the blocks storage and the store-gateway sharding is disabled (when enabled, the store-gateway instances form a ring and addresses are picked from the ring).")
	f.BoolVar(&cfg.StoreGatewayQueryStatsEnabled, "querier.store-gateway-query-stats-enabled", true, "If enabled, store gateway query stats will be logged using `info` log level.")
	f.IntVar(&cfg.StoreGatewayConsistencyCheckMaxAttempts, "querier.store-gateway-consistency-check-max-attempts", maxFetchSeriesAttempts, "The maximum number of times we attempt fetching missing blocks from different store-gateways. If no more store-gateways are left (ie. due to lower replication factor) than we'll end the retries earlier")
	f.Int64Var(&cfg.StoreGatewaySeriesBatchSize, "querier.store-gateway-series-batch-size", 1, "[Experimental] The maximum number of series to be batched in a single gRPC response message from Store Gateways. A value of 0 or 1 disables batching.")
	f.IntVar(&cfg.IngesterQueryMaxAttempts, "querier.ingester-query-max-attempts", 1, "The maximum number of times we attempt fetching data from ingesters for retryable errors (ex. partial data returned).")
	f.DurationVar(&cfg.LookbackDelta, "querier.lookback-delta", 5*time.Minute, "Time since the last sample after which a time series is considered stale and ignored by expression evaluations.")
	f.DurationVar(&cfg.DeprecatedQueryIngestersWithin, "querier.query-ingesters-within", 0, "Deprecated (use -limits.query-ingesters-within instead) and will be removed in v1.24.0.")
	f.DurationVar(&cfg.DeprecatedQueryStoreAfter, "querier.query-store-after", 0, "Deprecated (use -limits.query-store-after instead) and will be removed in v1.24.0.")
	f.DurationVar(&cfg.DeprecatedShuffleShardingIngestersLookbackPeriod, "querier.shuffle-sharding-ingesters-lookback-period", 0, "Deprecated (use -limits.shuffle-sharding-ingesters-lookback-period instead) and will be removed in v1.24.0.")
	f.Int64Var(&cfg.MaxSubQuerySteps, "querier.max-subquery-steps", 0, "Max number of steps allowed for every subquery expression in query. Number of steps is calculated using subquery range / step. A value > 0 enables it.")
	f.BoolVar(&cfg.IgnoreMaxQueryLength, "querier.ignore-max-query-length", false, "If enabled, ignore max query length check at Querier select method. Users can choose to ignore it since the validation can be done before Querier evaluation like at Query Frontend or Ruler.")
	f.BoolVar(&cfg.EnablePromQLExperimentalFunctions, "querier.enable-promql-experimental-functions", false, "[Experimental] If true, experimental promQL functions are enabled.")
	f.BoolVar(&cfg.EnableParquetQueryable, "querier.enable-parquet-queryable", false, "[Experimental] If true, querier will try to query the parquet files if available.")
	cfg.ParquetShardCache.RegisterFlagsWithPrefix("querier.", f)
	f.StringVar(&cfg.ParquetQueryableDefaultBlockStore, "querier.parquet-queryable-default-block-store", string(parquetBlockStore), "[Experimental] Parquet queryable's default block store to query. Valid options are tsdb and parquet. If it is set to tsdb, parquet queryable always fallback to store gateway.")
	f.BoolVar(&cfg.HonorProjectionHints, "querier.honor-projection-hints", false, "[Experimental] If true, querier will honor projection hints and only materialize requested labels. Today, projection is only effective when Parquet Queryable is enabled. Projection is only applied when not querying mixed block types (parquet and non-parquet) and not querying ingesters.")
	f.BoolVar(&cfg.DistributedExecEnabled, "querier.distributed-exec-enabled", false, "Experimental: Enables distributed execution of queries by passing logical query plan fragments to downstream components.")
	f.BoolVar(&cfg.ParquetQueryableFallbackDisabled, "querier.parquet-queryable-fallback-disabled", false, "[Experimental] Disable Parquet queryable to fallback queries to Store Gateway if the block is not available as Parquet files but available in TSDB. Setting this to true will disable the fallback and users can remove Store Gateway. But need to make sure Parquet files are created before it is queryable.")
	f.BoolVar(&cfg.TimeoutClassificationEnabled, "querier.timeout-classification-enabled", false, "If true, classify query timeouts as 4XX (user error) or 5XX (system error) based on phase timing.")
	f.DurationVar(&cfg.TimeoutClassificationDeadline, "querier.timeout-classification-deadline", time.Minute+59*time.Second, "The total time before the querier proactively cancels a query for timeout classification. Set this a few seconds less than the querier timeout.")
	f.DurationVar(&cfg.TimeoutClassificationEvalThreshold, "querier.timeout-classification-eval-threshold", time.Minute+30*time.Second, "Eval time threshold above which a timeout is classified as user error (4XX).")
	cfg.QueryProtection.RegisterFlagsWithPrefix(f, "querier.")
	f.BoolVar(&cfg.PoolIteratorBatchesBuf, "querier.pool-iterator-batches-buf", false, "Pool the merge iterator scratch buffer (batchesBuf) via sync.Pool instead of allocating one per iterator.")
	f.BoolVar(&cfg.LabelsExactTimeRange, "querier.labels-exact-time-range", false, "[Experimental] If true, /api/v1/labels and /api/v1/label/{name}/values verify that matching series have at least one sample within [start, end] when start is specified, instead of relying only on block and TSDB head index time-range overlap.")
}

// Validate the config
func (cfg *Config) Validate(monitoredResources flagext.StringSliceCSV) error {

	if cfg.ResponseCompression != "" && cfg.ResponseCompression != "gzip" && cfg.ResponseCompression != "snappy" && cfg.ResponseCompression != "zstd" {
		return errUnsupportedResponseCompression
	}

	if cfg.StoreGatewayConsistencyCheckMaxAttempts < 1 {
		return errInvalidConsistencyCheckAttempts
	}

	if cfg.StoreGatewaySeriesBatchSize < 0 {
		return errInvalidSeriesBatchSize
	}

	if cfg.IngesterQueryMaxAttempts < 1 {
		return errInvalidIngesterQueryMaxAttempts
	}

	if cfg.EnableParquetQueryable {
		if !slices.Contains(validBlockStoreTypes, blockStoreType(cfg.ParquetQueryableDefaultBlockStore)) {
			return errInvalidParquetQueryableDefaultBlockStore
		}
	}

	if cfg.TimeoutClassificationEnabled {
		if cfg.TimeoutClassificationDeadline <= 0 {
			return errTimeoutClassificationDeadlineNotPositive
		}
		if cfg.TimeoutClassificationEvalThreshold <= 0 {
			return errTimeoutClassificationEvalThresholdNotPositive
		}
		if cfg.TimeoutClassificationEvalThreshold > cfg.TimeoutClassificationDeadline {
			return errTimeoutClassificationEvalThresholdExceedsDeadline
		}
		if cfg.TimeoutClassificationDeadline >= cfg.Timeout {
			return errTimeoutClassificationDeadlineExceedsTimeout
		}
	}

	if err := cfg.ThanosEngine.Validate(); err != nil {
		return err
	}

	if err := cfg.QueryProtection.Validate(monitoredResources); err != nil {
		return err
	}

	return nil
}

func (cfg *Config) GetStoreGatewayAddresses() []string {
	if cfg.StoreGatewayAddresses == "" {
		return nil
	}

	return strings.Split(cfg.StoreGatewayAddresses, ",")
}

func getChunksIteratorFunction(_ Config) chunkIteratorFunc {
	return batch.NewChunkMergeIterator
}

// New builds a queryable and promql engine.
func New(cfg Config, limits *validation.Overrides, distributor Distributor, stores []QueryableWithFilter, reg prometheus.Registerer, logger log.Logger, isPartialDataEnabled partialdata.IsCfgEnabledFunc, resourceMonitor resource.IMonitor) (storage.SampleAndChunkQueryable, storage.ExemplarQueryable, engine.QueryEngine, services.Service) {
	iteratorFunc := getChunksIteratorFunction(cfg)
	batch.SetPoolBatchesBuf(cfg.PoolIteratorBatchesBuf)

	// Create resource-based limiter if resource monitor is available and thresholds are configured.
	var resourceBasedLimiter *limiter.ResourceBasedLimiter
	if resourceMonitor != nil {
		resourceLimits := make(map[resource.Type]float64)
		if cfg.QueryProtection.Rejection.Threshold.CPUUtilization > 0 {
			resourceLimits[resource.CPU] = cfg.QueryProtection.Rejection.Threshold.CPUUtilization
		}
		if cfg.QueryProtection.Rejection.Threshold.HeapUtilization > 0 {
			resourceLimits[resource.Heap] = cfg.QueryProtection.Rejection.Threshold.HeapUtilization
		}
		if len(resourceLimits) > 0 {
			var err error
			resourceBasedLimiter, err = limiter.NewResourceBasedLimiter(resourceMonitor, resourceLimits, reg, "querier")
			if err != nil {
				level.Error(logger).Log("msg", "failed to create resource based limiter for querier", "err", err)
			}
		}
	}

	// Set up query eviction if configured.
	var queryRegistry *queryeviction.QueryRegistry
	var queryEvictor *queryeviction.QueryEvictor

	evictionCfg := cfg.QueryProtection.Eviction
	if evictionCfg.Enabled() && resourceMonitor != nil {
		metricFunc, err := queryeviction.ResolveMetricFunc(evictionCfg.EvictionMetric)
		if err != nil {
			panic(fmt.Sprintf("invalid eviction metric %q: %v", evictionCfg.EvictionMetric, err))
		}

		queryRegistry = queryeviction.NewQueryRegistry(metricFunc)
		queryEvictor = queryeviction.NewQueryEvictor(
			resourceMonitor, queryRegistry, evictionCfg,
			logger, reg, "querier",
		)
	}

	distributorQueryable := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, iteratorFunc, isPartialDataEnabled, cfg.IngesterQueryMaxAttempts, limits, nil)

	ns := make([]QueryableWithFilter, len(stores))
	for ix, s := range stores {
		ns[ix] = storeQueryable{
			QueryableWithFilter: s,
			limits:              limits,
		}
	}
	queryable := NewQueryable(distributorQueryable, ns, cfg, limits, resourceBasedLimiter, logger, reg)
	exemplarQueryable := newDistributorExemplarQueryable(distributor)

	lazyQueryable := storage.QueryableFunc(func(mint int64, maxt int64) (storage.Querier, error) {
		querier, err := queryable.Querier(mint, maxt)
		if err != nil {
			return nil, err
		}
		return lazyquery.NewLazyQuerier(querier), nil
	})

	// Emit max_concurrent config as a metric.
	maxConcurrentMetric := promauto.With(reg).NewGauge(prometheus.GaugeOpts{
		Namespace: "cortex",
		Name:      "max_concurrent_queries",
		Help:      "The maximum number of concurrent queries.",
	})
	maxConcurrentMetric.Set(float64(cfg.MaxConcurrent))

	opts := promql.EngineOpts{
		Logger:               util_log.GoKitLogToSlog(logger),
		Reg:                  reg,
		ActiveQueryTracker:   createActiveQueryTracker(cfg, logger),
		MaxSamples:           cfg.MaxSamples,
		Timeout:              cfg.Timeout,
		LookbackDelta:        cfg.LookbackDelta,
		EnablePerStepStats:   cfg.EnablePerStepStats,
		EnableAtModifier:     true,
		EnableNegativeOffset: true,
		NoStepSubqueryIntervalFn: func(int64) int64 {
			return cfg.DefaultEvaluationInterval.Milliseconds()
		},
	}
	queryEngine := engine.New(opts, cfg.ThanosEngine, reg)

	// Wrap the engine with eviction support if the registry was created.
	var eng engine.QueryEngine = queryEngine
	if queryRegistry != nil {
		eng = queryeviction.NewResourceEvictingEngine(queryEngine, queryRegistry)
	}

	// Return the evictor as a service so the caller can manage its lifecycle.
	var evictorService services.Service
	if queryEvictor != nil {
		evictorService = queryEvictor
	}
	return NewSampleAndChunkQueryable(lazyQueryable), exemplarQueryable, eng, evictorService
}

// NewSampleAndChunkQueryable creates a SampleAndChunkQueryable from a
// Queryable with a ChunkQueryable stub, that errors once it gets called.
func NewSampleAndChunkQueryable(q storage.Queryable) storage.SampleAndChunkQueryable {
	return &sampleAndChunkQueryable{q}
}

type sampleAndChunkQueryable struct {
	storage.Queryable
}

func (q *sampleAndChunkQueryable) ChunkQuerier(mint, maxt int64) (storage.ChunkQuerier, error) {
	return nil, errors.New("ChunkQuerier not implemented")
}

func createActiveQueryTracker(cfg Config, logger log.Logger) promql.QueryTracker {
	dir := cfg.ActiveQueryTrackerDir

	if dir != "" {
		return promql.NewActiveQueryTracker(dir, cfg.MaxConcurrent, util_log.GoKitLogToSlog(logger))
	}

	return nil
}

// QueryableWithFilter extends Queryable interface with `UseQueryable` filtering function.
type QueryableWithFilter interface {
	storage.Queryable

	// UseQueryable returns true if this queryable should be used to satisfy the query for given time range.
	// Query min and max time are in milliseconds since epoch.
	UseQueryable(now time.Time, userID string, queryMinT, queryMaxT int64) bool
}

type limiterHolder struct {
	limiter            *limiter.QueryLimiter
	limiterInitializer sync.Once
}

// NewQueryable creates a new Queryable for cortex.
func NewQueryable(distributor QueryableWithFilter, stores []QueryableWithFilter, cfg Config, limits *validation.Overrides, resourceBasedLimiter *limiter.ResourceBasedLimiter, logger log.Logger, reg prometheus.Registerer) storage.Queryable {
	var rejectedRequestsCounter *prometheus.CounterVec
	if resourceBasedLimiter != nil {
		rejectedRequestsCounter = promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Namespace: "cortex",
			Name:      "querier_rejected_requests_total",
			Help:      "Total number of queries rejected by resource based throttling.",
		}, []string{"reason"})
	}

	return storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
		q := querier{
			now:                     time.Now(),
			mint:                    mint,
			maxt:                    maxt,
			limits:                  limits,
			maxQueryIntoFuture:      cfg.MaxQueryIntoFuture,
			ignoreMaxQueryLength:    cfg.IgnoreMaxQueryLength,
			honorProjectionHints:    cfg.HonorProjectionHints,
			labelsExactTimeRange:    cfg.LabelsExactTimeRange,
			distributor:             distributor,
			stores:                  stores,
			limiterHolder:           &limiterHolder{},
			resourceBasedLimiter:    resourceBasedLimiter,
			rejectedRequestsCounter: rejectedRequestsCounter,
			logger:                  logger,
		}

		return q, nil
	})
}

type querier struct {
	now                     time.Time
	mint, maxt              int64
	limits                  *validation.Overrides
	maxQueryIntoFuture      time.Duration
	honorProjectionHints    bool
	labelsExactTimeRange    bool
	distributor             QueryableWithFilter
	stores                  []QueryableWithFilter
	limiterHolder           *limiterHolder
	resourceBasedLimiter    *limiter.ResourceBasedLimiter
	rejectedRequestsCounter *prometheus.CounterVec
	logger                  log.Logger

	ignoreMaxQueryLength bool
}

func (q querier) setupFromCtx(ctx context.Context) (context.Context, *querier_stats.QueryStats, string, int64, int64, storage.Querier, []storage.Querier, error) {
	stats := querier_stats.FromContext(ctx)
	userID, err := users.TenantID(ctx)
	if err != nil {
		return ctx, stats, userID, 0, 0, nil, nil, err
	}

	q.limiterHolder.limiterInitializer.Do(func() {
		q.limiterHolder.limiter = limiter.NewQueryLimiter(q.limits.MaxFetchedSeriesPerQuery(userID), q.limits.MaxFetchedChunkBytesPerQuery(userID), q.limits.MaxChunksPerQuery(userID), q.limits.MaxFetchedDataBytesPerQuery(userID))
	})

	ctx = limiter.AddQueryLimiterToContext(ctx, q.limiterHolder.limiter)

	mint, maxt, err := validateQueryTimeRange(ctx, userID, q.mint, q.maxt, q.limits, q.maxQueryIntoFuture)
	if err != nil {
		return ctx, stats, userID, 0, 0, nil, nil, err
	}

	dqr, err := q.distributor.Querier(mint, maxt)
	if err != nil {
		return ctx, stats, userID, 0, 0, nil, nil, err
	}
	metadataQuerier := dqr

	queriers := make([]storage.Querier, 0)
	if q.distributor.UseQueryable(q.now, userID, mint, maxt) {
		queriers = append(queriers, dqr)
	}

	for _, s := range q.stores {
		if !s.UseQueryable(q.now, userID, mint, maxt) {
			continue
		}

		cqr, err := s.Querier(mint, maxt)
		if err != nil {
			return ctx, stats, userID, 0, 0, nil, nil, err
		}

		queriers = append(queriers, cqr)
	}
	return ctx, stats, userID, mint, maxt, metadataQuerier, queriers, nil
}

// Select implements storage.Querier interface.
// The bool passed is ignored because the series is always sorted.
func (q querier) Select(ctx context.Context, sortSeries bool, sp *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	// Check resource utilization before processing the query.
	if err := q.checkResourceUtilization(); err != nil {
		return storage.ErrSeriesSet(err)
	}

	ctx, stats, userID, mint, maxt, metadataQuerier, queriers, err := q.setupFromCtx(ctx)
	if err == errEmptyTimeRange {
		return storage.EmptySeriesSet()
	} else if err != nil {
		return storage.ErrSeriesSet(err)
	}
	startT := time.Now()
	defer func() {
		stats.AddQueryStorageWallTime(time.Since(startT))
	}()

	log, ctx := spanlogger.New(ctx, "querier.Select")
	defer log.Finish()

	if sp != nil {
		level.Debug(log).Log("start", util.TimeFromMillis(sp.Start).UTC().String(), "end", util.TimeFromMillis(sp.End).UTC().String(), "step", sp.Step, "matchers", matchers)
	}

	if sp == nil {
		mint, maxt, err = validateQueryTimeRange(ctx, userID, mint, maxt, q.limits, q.maxQueryIntoFuture)
		if err == errEmptyTimeRange {
			return storage.EmptySeriesSet()
		} else if err != nil {
			return storage.ErrSeriesSet(err)
		}
		// if SelectHints is null, rely on minT, maxT of querier to scope in range for Select stmt
		sp = &storage.SelectHints{Start: mint, End: maxt}
	}

	// Validate query time range. Even if the time range has already been validated when we created
	// the querier, we need to check it again here because the time range specified in hints may be
	// different.
	startMs, endMs, err := validateQueryTimeRange(ctx, userID, sp.Start, sp.End, q.limits, q.maxQueryIntoFuture)
	if err == errEmptyTimeRange {
		return storage.NoopSeriesSet()
	} else if err != nil {
		return storage.ErrSeriesSet(err)
	}

	// The time range may have been manipulated during the validation,
	// so we make sure changes are reflected back to hints.
	sp.Start = startMs
	sp.End = endMs
	getSeries := sp.Func == "series"

	// For series queries without specifying the start time, we prefer to
	// only query ingesters and not to query maxQueryLength to avoid OOM kill.
	if getSeries && startMs == 0 {
		return metadataQuerier.Select(ctx, true, sp, matchers...)
	}

	startTime := model.Time(startMs)
	endTime := model.Time(endMs)

	// Validate query time range. This validation for instant / range queries can be done either at Query Frontend
	// or here at Querier. When the check is done at Query Frontend, we still want to enforce the max query length
	// check for /api/v1/series request since there is no specific tripperware for series.
	if !q.ignoreMaxQueryLength || getSeries {
		if maxQueryLength := q.limits.MaxQueryLength(userID); maxQueryLength > 0 && endTime.Sub(startTime) > maxQueryLength {
			limitErr := validation.LimitError(fmt.Sprintf(validation.ErrQueryTooLong, endTime.Sub(startTime), maxQueryLength))
			return storage.ErrSeriesSet(limitErr)
		}
	}

	// A vertically sharded selector that pins every sharding label belongs to a single shard. In any
	// other shard every series it selects would be dropped by the shard matcher in ingesters and
	// store-gateways, so skip querying them.
	if querysharding.ShardCannotMatchSelector(matchers) {
		level.Debug(log).Log("msg", "skipping select because the vertical shard cannot match any series", "matchers", fmt.Sprint(matchers))
		return storage.EmptySeriesSet()
	}

	// Reset projection hints if querying ingesters or projection is not included.
	// Projection can only be applied when not querying mixed sources (ingester + store).
	if q.honorProjectionHints {
		if !sp.ProjectionInclude || q.distributor.UseQueryable(q.now, userID, mint, maxt) {
			sp.ProjectionLabels = nil
			sp.ProjectionInclude = false
		}
	}

	if len(queriers) == 1 {
		return queriers[0].Select(ctx, sortSeries, sp, matchers...)
	}

	sets := make(chan storage.SeriesSet, len(queriers))
	for _, querier := range queriers {
		go func(querier storage.Querier) {
			// We should always select sorted here as we will need to merge the series
			sets <- querier.Select(ctx, true, sp, matchers...)
		}(querier)
	}

	var result []storage.SeriesSet
	for range queriers {
		select {
		case set := <-sets:
			result = append(result, set)
		case <-ctx.Done():
			return storage.ErrSeriesSet(ctx.Err())
		}
	}

	return storage.NewMergeSeriesSet(result, 0, storage.ChainedSeriesMerge)
}

// LabelValues implements storage.Querier.
func (q querier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.queryMetadataLabels(ctx, hints,
		func(ctx context.Context, metadataQuerier storage.Querier) ([]string, annotations.Annotations, error) {
			return metadataQuerier.LabelValues(ctx, name, hints, matchers...)
		},
		func(ctx context.Context, mint, maxt int64) ([]string, annotations.Annotations, error) {
			return q.exactLabelValues(ctx, mint, maxt, name, hints, matchers...)
		},
		func(ctx context.Context, qr storage.Querier) ([]string, annotations.Annotations, error) {
			return qr.LabelValues(ctx, name, hints, matchers...)
		},
	)
}

func (q querier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.queryMetadataLabels(ctx, hints,
		func(ctx context.Context, metadataQuerier storage.Querier) ([]string, annotations.Annotations, error) {
			return metadataQuerier.LabelNames(ctx, hints, matchers...)
		},
		func(ctx context.Context, mint, maxt int64) ([]string, annotations.Annotations, error) {
			return q.exactLabelNames(ctx, mint, maxt, hints, matchers...)
		},
		func(ctx context.Context, qr storage.Querier) ([]string, annotations.Annotations, error) {
			return qr.LabelNames(ctx, hints, matchers...)
		},
	)
}

func (q querier) queryMetadataLabels(
	ctx context.Context,
	hints *storage.LabelHints,
	ingesterOnlyFn func(context.Context, storage.Querier) ([]string, annotations.Annotations, error),
	exactFn func(context.Context, int64, int64) ([]string, annotations.Annotations, error),
	querierFn func(context.Context, storage.Querier) ([]string, annotations.Annotations, error),
) ([]string, annotations.Annotations, error) {
	// Check resource utilization before processing the query.
	if err := q.checkResourceUtilization(); err != nil {
		return nil, nil, err
	}

	ctx, stats, userID, mint, maxt, metadataQuerier, queriers, err := q.setupFromCtx(ctx)
	if err == errEmptyTimeRange {
		return nil, nil, nil
	} else if err != nil {
		return nil, nil, err
	}
	startT := time.Now()
	defer func() {
		stats.AddQueryStorageWallTime(time.Since(startT))
	}()

	// When start is omitted (negative MinTime clamped to mint=0) and max_query_lookback
	// did not advance mint, query only ingesters and skip maxQueryLength to avoid OOM.
	// Explicit start=0 with a bounded end (q.mint >= 0) still queries stores normally.
	if q.mint < 0 && mint == 0 {
		return ingesterOnlyFn(ctx, metadataQuerier)
	}

	startTime := model.Time(mint)
	endTime := model.Time(maxt)

	if maxQueryLength := q.limits.MaxQueryLength(userID); maxQueryLength > 0 && endTime.Sub(startTime) > maxQueryLength {
		limitErr := validation.LimitError(fmt.Sprintf(validation.ErrQueryTooLong, endTime.Sub(startTime), maxQueryLength))
		return nil, nil, limitErr
	}

	if q.labelsExactTimeRange && q.mint >= 0 {
		if mint > maxt {
			return nil, nil, nil
		}
		return exactFn(ctx, mint, maxt)
	}

	if len(queriers) == 1 {
		return querierFn(ctx, queriers[0])
	}

	var (
		g, _     = errgroup.WithContext(ctx)
		sets     = [][]string{}
		warnings = annotations.Annotations(nil)

		resMtx sync.Mutex
	)

	for _, qr := range queriers {
		g.Go(func() error {
			// NB: Values/Names are sorted in Cortex already.
			myItems, myWarnings, err := querierFn(ctx, qr)
			if err != nil {
				return err
			}

			resMtx.Lock()
			sets = append(sets, myItems)
			warnings.Merge(myWarnings)
			resMtx.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, err
	}

	limit := 0
	if hints != nil {
		limit = hints.Limit
	}

	return strutil.MergeSlices(limit, sets...), warnings, nil
}

// exactLabelValues selects matching series with chunks in [mint, maxt] and returns
// sorted unique values of labelName only from series with at least one sample in range.
func (q querier) exactLabelValues(ctx context.Context, mint, maxt int64, labelName string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	selectMatchers := make([]*labels.Matcher, 0, len(matchers)+1)
	selectMatchers = append(selectMatchers, matchers...)
	if labelName != "" {
		nonEmptyMatcher, err := labels.NewMatcher(labels.MatchNotEqual, labelName, "")
		if err != nil {
			return nil, nil, err
		}
		selectMatchers = append(selectMatchers, nonEmptyMatcher)
	}

	valsSet := make(map[string]struct{})
	warnings, err := q.forEachSeriesWithSampleInRange(ctx, mint, maxt, selectMatchers, func(s storage.Series) {
		if v := s.Labels().Get(labelName); v != "" {
			valsSet[v] = struct{}{}
		}
	})
	if err != nil {
		return nil, nil, err
	}

	return sortedSetWithLimit(valsSet, hints), warnings, nil
}

// exactLabelNames selects matching series with chunks in [mint, maxt] and returns
// sorted unique label names only from series with at least one sample in range.
func (q querier) exactLabelNames(ctx context.Context, mint, maxt int64, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	namesSet := make(map[string]struct{})
	warnings, err := q.forEachSeriesWithSampleInRange(ctx, mint, maxt, matchers, func(s storage.Series) {
		s.Labels().Range(func(l labels.Label) {
			namesSet[l.Name] = struct{}{}
		})
	})
	if err != nil {
		return nil, nil, err
	}

	return sortedSetWithLimit(namesSet, hints), warnings, nil
}

func (q querier) forEachSeriesWithSampleInRange(ctx context.Context, mint, maxt int64, matchers []*labels.Matcher, visit func(storage.Series)) (annotations.Annotations, error) {
	ss := q.Select(ctx, false, &storage.SelectHints{Start: mint, End: maxt}, matchers...)
	var it chunkenc.Iterator
	for ss.Next() {
		s := ss.At()
		it = s.Iterator(it)
		if it.Seek(mint) == chunkenc.ValNone {
			if err := it.Err(); err != nil {
				return nil, err
			}
			continue
		}
		if it.AtT() <= maxt {
			visit(s)
		}
	}
	if err := ss.Err(); err != nil {
		return nil, err
	}
	return ss.Warnings(), nil
}

func sortedSetWithLimit(set map[string]struct{}, hints *storage.LabelHints) []string {
	res := make([]string, 0, len(set))
	for v := range set {
		res = append(res, v)
	}
	sort.Strings(res)
	if hints != nil && hints.Limit > 0 && len(res) > hints.Limit {
		res = res[:hints.Limit]
	}
	return res
}

func (q querier) checkResourceUtilization() error {
	if q.resourceBasedLimiter == nil {
		return nil
	}

	if err := q.resourceBasedLimiter.AcceptNewRequest(); err != nil {
		level.Warn(q.logger).Log("msg", "querier failed to accept request due to resource utilization", "err", err)
		if q.rejectedRequestsCounter != nil {
			q.rejectedRequestsCounter.WithLabelValues("resource_utilization").Inc()
		}
		return limiter.ErrResourceLimitReached
	}

	return nil
}

func (querier) Close() error {
	return nil
}

type storeQueryable struct {
	QueryableWithFilter
	limits *validation.Overrides
}

func (s storeQueryable) UseQueryable(now time.Time, userID string, queryMinT, queryMaxT int64) bool {
	var queryStoreAfter time.Duration
	if s.limits != nil {
		queryStoreAfter = s.limits.QueryStoreAfter(userID)
	}

	// Include this store only if mint is within QueryStoreAfter w.r.t current time.
	if queryStoreAfter != 0 && queryMinT > util.TimeToMillis(now.Add(-queryStoreAfter)) {
		return false
	}
	return s.QueryableWithFilter.UseQueryable(now, userID, queryMinT, queryMaxT)
}

type alwaysTrueFilterQueryable struct {
	storage.Queryable
}

func (alwaysTrueFilterQueryable) UseQueryable(_ time.Time, _ string, _, _ int64) bool {
	return true
}

// Wraps storage.Queryable into QueryableWithFilter, with no query filtering.
func UseAlwaysQueryable(q storage.Queryable) QueryableWithFilter {
	return alwaysTrueFilterQueryable{Queryable: q}
}

type useBeforeTimestampQueryable struct {
	storage.Queryable
	ts int64 // Timestamp in milliseconds
}

func (u useBeforeTimestampQueryable) UseQueryable(_ time.Time, _ string, queryMinT, _ int64) bool {
	if u.ts == 0 {
		return true
	}
	return queryMinT < u.ts
}

// Returns QueryableWithFilter, that is used only if query starts before given timestamp.
// If timestamp is zero (time.IsZero), queryable is always used.
func UseBeforeTimestampQueryable(queryable storage.Queryable, ts time.Time) QueryableWithFilter {
	t := int64(0)
	if !ts.IsZero() {
		t = util.TimeToMillis(ts)
	}
	return useBeforeTimestampQueryable{
		Queryable: queryable,
		ts:        t,
	}
}

func validateQueryTimeRange(ctx context.Context, userID string, startMs, endMs int64, limits *validation.Overrides, maxQueryIntoFuture time.Duration) (int64, int64, error) {
	now := model.Now()
	startTime := model.Time(startMs)
	endTime := model.Time(endMs)

	// Clamp time range based on max query into future.
	if maxQueryIntoFuture > 0 && endTime.After(now.Add(maxQueryIntoFuture)) {
		origEndTime := endTime
		endTime = now.Add(maxQueryIntoFuture)

		// Make sure to log it in traces to ease debugging.
		level.Debug(spanlogger.FromContext(ctx)).Log(
			"msg", "the end time of the query has been manipulated because of the 'max query into future' setting",
			"original", util.FormatTimeModel(origEndTime),
			"updated", util.FormatTimeModel(endTime))

		if endTime.Before(startTime) {
			return 0, 0, errEmptyTimeRange
		}
	}

	// Clamp the time range based on the max query lookback.
	if maxQueryLookback := limits.MaxQueryLookback(userID); maxQueryLookback > 0 && startTime.Before(now.Add(-maxQueryLookback)) {
		origStartTime := startTime
		startTime = now.Add(-maxQueryLookback)

		// Make sure to log it in traces to ease debugging.
		level.Debug(spanlogger.FromContext(ctx)).Log(
			"msg", "the start time of the query has been manipulated because of the 'max query lookback' setting",
			"original", util.FormatTimeModel(origStartTime),
			"updated", util.FormatTimeModel(startTime))

		if endTime.Before(startTime) {
			return 0, 0, errEmptyTimeRange
		}
	}

	// start time should be at least non-negative to avoid int64 overflow.
	if startTime < 0 {
		startTime = 0
	}

	return int64(startTime), int64(endTime), nil
}

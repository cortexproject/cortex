package querier

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"
	"github.com/prometheus-community/parquet-common/schema"
	"github.com/prometheus/client_golang/prometheus"
	promutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/tsdbutil"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/promql-engine/engine"
	"github.com/thanos-io/promql-engine/logicalplan"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/weaveworks/common/user"
	"google.golang.org/grpc"

	"github.com/cortexproject/cortex/pkg/chunk"
	promchunk "github.com/cortexproject/cortex/pkg/chunk/encoding"
	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester/client"
	cortexparser "github.com/cortexproject/cortex/pkg/parser"
	"github.com/cortexproject/cortex/pkg/querier/batch"
	"github.com/cortexproject/cortex/pkg/querier/series"
	"github.com/cortexproject/cortex/pkg/querysharding"
	cortex_parquet "github.com/cortexproject/cortex/pkg/storage/parquet"
	"github.com/cortexproject/cortex/pkg/storage/tsdb/bucketindex"
	"github.com/cortexproject/cortex/pkg/storegateway/storegatewaypb"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/chunkcompat"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/limiter"
	"github.com/cortexproject/cortex/pkg/util/resource"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const (
	chunkOffset     = 1 * time.Hour
	chunkLength     = 3 * time.Hour
	sampleRate      = 15 * time.Second
	samplesPerChunk = chunkLength / sampleRate
)

type wrappedQuerier struct {
	storage.Querier
	selectCallsArgs [][]any
}

func (q *wrappedQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	q.selectCallsArgs = append(q.selectCallsArgs, []any{sortSeries, hints, matchers})
	return q.Querier.Select(ctx, sortSeries, hints, matchers...)
}

type wrappedSampleAndChunkQueryable struct {
	QueryableWithFilter
	queriers []*wrappedQuerier
}

func (q *wrappedSampleAndChunkQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	querier, err := q.QueryableWithFilter.Querier(mint, maxt)
	wQuerier := &wrappedQuerier{Querier: querier}
	q.queriers = append(q.queriers, wQuerier)
	return wQuerier, err
}

type query struct {
	query        string
	labels       labels.Labels
	samples      func(from, through time.Time, step time.Duration) int
	expectedFunc func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series)
	step         time.Duration
	encodings    []promchunk.Encoding
}

var (
	encodings = []promchunk.Encoding{
		promchunk.PrometheusXorChunk,
		promchunk.PrometheusHistogramChunk,
		promchunk.PrometheusFloatHistogramChunk,
	}

	queries = []query{
		// Windowed rates with small step;  This will cause BufferedIterator to read
		// all the samples.
		{
			query:  "rate(foo[59s])",
			step:   sampleRate * 4,
			labels: labels.Labels{},
			samples: func(from, through time.Time, step time.Duration) int {
				return int(through.Sub(from) / step)
			},
			expectedFunc: func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series) {
				var ts int64
				expected := func(t int64) (int64, float64) {
					return t + int64((sampleRate*4)/time.Millisecond), 1000.0
				}
				from, through := time.Unix(0, 0), end.Time()
				require.Equal(t, q.samples(from, through, q.step), len(series.Floats))
				for i, point := range series.Floats {
					expectedTime, expectedValue := expected(ts)
					require.Equal(t, expectedTime, point.T, strconv.Itoa(i))
					require.Equal(t, expectedValue, point.F, strconv.Itoa(i))
					ts += int64(q.step / time.Millisecond)
				}
			},
			// Skip running the query for non XOR chunk encoding to avoid putting
			// histogram rate calculation logic here.
			// We can test histogram queries using different promql functions.
			encodings: []promchunk.Encoding{promchunk.PrometheusXorChunk},
		},

		// Very simple single-point gets, with low step.  Performance should be
		// similar to above.
		{
			query:  "foo",
			step:   sampleRate * 4,
			labels: labels.FromStrings(labels.MetricName, "foo"),
			samples: func(from, through time.Time, step time.Duration) int {
				return int(through.Sub(from)/step) + 1
			},
			expectedFunc: func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series) {
				var ts int64
				from, through := time.Unix(0, 0), end.Time()
				switch enc {
				case promchunk.PrometheusXorChunk:
					require.Equal(t, q.samples(from, through, q.step), len(series.Floats))
					for i, point := range series.Floats {
						require.Equal(t, ts, point.T, strconv.Itoa(i))
						require.Equal(t, float64(ts), point.F, strconv.Itoa(i))
						ts += int64(q.step / time.Millisecond)
					}
				case promchunk.PrometheusHistogramChunk, promchunk.PrometheusFloatHistogramChunk:
					require.Equal(t, q.samples(from, through, q.step), len(series.Histograms))
					for i, point := range series.Histograms {
						require.Equal(t, ts, point.T, strconv.Itoa(i))
						// Convert expected value to float histogram.
						expectedH := tsdbutil.GenerateTestGaugeFloatHistogram(ts)
						require.Equal(t, expectedH, point.H, strconv.Itoa(i))
						ts += int64(q.step / time.Millisecond)
					}
				}
			},
		},

		// Rates with large step; excersise everything.
		{
			query:  "rate(foo[59s])",
			step:   sampleRate * 4 * 10,
			labels: labels.Labels{},
			samples: func(from, through time.Time, step time.Duration) int {
				return int(through.Sub(from) / step)
			},
			expectedFunc: func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series) {
				var ts int64
				expected := func(t int64) (int64, float64) {
					return t + int64((sampleRate*4)/time.Millisecond)*10, 1000.0
				}
				from, through := time.Unix(0, 0), end.Time()
				require.Equal(t, q.samples(from, through, q.step), len(series.Floats))
				for i, point := range series.Floats {
					expectedTime, expectedValue := expected(ts)
					require.Equal(t, expectedTime, point.T, strconv.Itoa(i))
					require.Equal(t, expectedValue, point.F, strconv.Itoa(i))
					ts += int64(q.step / time.Millisecond)
				}
			},
			// Skip running the query for non XOR chunk encoding to avoid putting
			// histogram rate calculation logic here.
			// We can test histogram queries using different promql functions.
			encodings: []promchunk.Encoding{promchunk.PrometheusXorChunk},
		},

		// Single points gets with large step; excersise Seek performance.
		{
			query:  "foo",
			step:   sampleRate * 4 * 10,
			labels: labels.FromStrings(labels.MetricName, "foo"),
			samples: func(from, through time.Time, step time.Duration) int {
				return int(through.Sub(from)/step) + 1
			},
			expectedFunc: func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series) {
				var ts int64
				from, through := time.Unix(0, 0), end.Time()
				switch enc {
				case promchunk.PrometheusXorChunk:
					require.Equal(t, q.samples(from, through, q.step), len(series.Floats))
					for i, point := range series.Floats {
						require.Equal(t, ts, point.T, strconv.Itoa(i))
						require.Equal(t, float64(ts), point.F, strconv.Itoa(i))
						ts += int64(q.step / time.Millisecond)
					}
				case promchunk.PrometheusHistogramChunk, promchunk.PrometheusFloatHistogramChunk:
					require.Equal(t, q.samples(from, through, q.step), len(series.Histograms))
					for i, point := range series.Histograms {
						require.Equal(t, ts, point.T, strconv.Itoa(i))
						// Convert expected value to float histogram.
						expectedH := tsdbutil.GenerateTestGaugeFloatHistogram(ts)
						require.Equal(t, expectedH, point.H, strconv.Itoa(i))
						ts += int64(q.step / time.Millisecond)
					}
				}
			},
		},

		{
			query:  "histogram_sum(foo)",
			step:   sampleRate * 4 * 10,
			labels: labels.Labels{},
			samples: func(from, through time.Time, step time.Duration) int {
				return int(through.Sub(from)/step) + 1
			},
			expectedFunc: func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series) {
				var ts int64
				from, through := time.Unix(0, 0), end.Time()
				require.Equal(t, q.samples(from, through, q.step), len(series.Floats))
				for i, point := range series.Floats {
					expectedFH := tsdbutil.GenerateTestFloatHistogram(ts)
					require.Equal(t, ts, point.T, strconv.Itoa(i))
					require.Equal(t, expectedFH.Sum, point.F, strconv.Itoa(i))
					ts += int64(q.step / time.Millisecond)
				}
			},
			encodings: []promchunk.Encoding{promchunk.PrometheusHistogramChunk, promchunk.PrometheusFloatHistogramChunk},
		},

		{
			query:  "histogram_count(foo)",
			step:   sampleRate * 4 * 10,
			labels: labels.Labels{},
			samples: func(from, through time.Time, step time.Duration) int {
				return int(through.Sub(from)/step) + 1
			},
			expectedFunc: func(t testing.TB, q query, end model.Time, enc promchunk.Encoding, series promql.Series) {
				var ts int64
				from, through := time.Unix(0, 0), end.Time()
				require.Equal(t, q.samples(from, through, q.step), len(series.Floats))
				for i, point := range series.Floats {
					expectedFH := tsdbutil.GenerateTestFloatHistogram(ts)
					require.Equal(t, ts, point.T, strconv.Itoa(i))
					require.Equal(t, expectedFH.Count, point.F, strconv.Itoa(i))
					ts += int64(q.step / time.Millisecond)
				}
			},
			encodings: []promchunk.Encoding{promchunk.PrometheusHistogramChunk, promchunk.PrometheusFloatHistogramChunk},
		},
	}
)

func TestShouldSortSeriesIfQueryingMultipleQueryables(t *testing.T) {
	t.Parallel()
	start := time.Now().Add(-2 * time.Hour)
	end := time.Now()
	ctx := user.InjectOrgID(context.Background(), "0")
	var cfg Config
	flagext.DefaultValues(&cfg)
	overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)
	const chunks = 1
	distributor := &MockDistributor{}

	for _, enc := range encodings {
		chks1, _ := makeMockChunks(t, chunks, enc, model.TimeFromUnix(start.Unix()), labels.Label{Name: "order", Value: "1"})
		chks2, _ := makeMockChunks(t, chunks, enc, model.TimeFromUnix(start.Unix()), labels.Label{Name: "order", Value: "2"})

		db := NewMockStoreQueryable(&mockChunkStore{chunks: append(chks1, chks2...)})

		clientChks1, err := chunkcompat.ToChunks(chks1)
		require.NoError(t, err)
		clientChks2, err := chunkcompat.ToChunks(chks2)
		require.NoError(t, err)
		unorderedResponse := client.QueryStreamResponse{
			Chunkseries: []client.TimeSeriesChunk{
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "order", Value: "2"},
					},
					Chunks: clientChks2,
				},
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "order", Value: "1"},
					},
					Chunks: clientChks1,
				},
			},
		}

		distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&unorderedResponse, nil)

		// Create limits with default QueryIngestersWithin
		limits := DefaultLimitsConfig()
		testOverrides := validation.NewOverrides(limits, nil)

		distributorQueryable := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, testOverrides, nil)

		tCases := []struct {
			name                 string
			distributorQueryable QueryableWithFilter
			storeQueriables      []QueryableWithFilter
			sorted               bool
		}{
			{
				name:                 "should sort if querying 2 queryables",
				distributorQueryable: distributorQueryable,
				storeQueriables:      []QueryableWithFilter{UseAlwaysQueryable(db)},
				sorted:               true,
			},
			{
				name:                 "should not sort if querying only ingesters",
				distributorQueryable: distributorQueryable,
				storeQueriables:      []QueryableWithFilter{UseBeforeTimestampQueryable(db, start.Add(-1*time.Hour))},
				sorted:               false,
			},
			{
				name:                 "should not sort if querying only stores",
				distributorQueryable: UseBeforeTimestampQueryable(distributorQueryable, start.Add(-1*time.Hour)),
				storeQueriables:      []QueryableWithFilter{UseAlwaysQueryable(db)},
				sorted:               false,
			},
		}

		for _, tc := range tCases {
			for _, thanosEngine := range []bool{false, true} {
				t.Run(tc.name+fmt.Sprintf("thanos engine: %t, encoding=%s", thanosEngine, enc.String()), func(t *testing.T) {
					wDistributorQueriable := &wrappedSampleAndChunkQueryable{QueryableWithFilter: tc.distributorQueryable}
					var wQueriables []QueryableWithFilter
					for _, queryable := range tc.storeQueriables {
						wQueriables = append(wQueriables, &wrappedSampleAndChunkQueryable{QueryableWithFilter: queryable})
					}
					queryable := NewQueryable(wDistributorQueriable, wQueriables, cfg, overrides, nil, log.NewNopLogger(), nil)
					opts := promql.EngineOpts{
						Logger:     promslog.NewNopLogger(),
						MaxSamples: 1e6,
						Timeout:    1 * time.Minute,
					}
					var queryEngine promql.QueryEngine
					if thanosEngine {
						queryEngine = engine.New(engine.Opts{
							EngineOpts:        opts,
							LogicalOptimizers: logicalplan.AllOptimizers,
						})
					} else {
						queryEngine = promql.NewEngine(opts)
					}

					query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, "foo", start, end, 1*time.Minute)
					r := query.Exec(ctx)

					require.NoError(t, err)
					require.Equal(t, 2, r.Value.(promql.Matrix).Len())

					for _, queryable := range append(wQueriables, wDistributorQueriable) {
						var wQueryable = queryable.(*wrappedSampleAndChunkQueryable)
						if wQueryable.UseQueryable(time.Now(), "0", start.Unix()*1000, end.Unix()*1000) {
							require.Equal(t, tc.sorted, wQueryable.queriers[0].selectCallsArgs[0][0])
						}
					}
				})
			}
		}
	}
}

type tenantLimit struct {
	MaxFetchedSeriesPerQuery int
}

func (t tenantLimit) ByUserID(userID string) *validation.Limits {
	return &validation.Limits{
		MaxFetchedSeriesPerQuery: t.MaxFetchedSeriesPerQuery,
	}
}

func (t tenantLimit) AllByUserID() map[string]*validation.Limits {
	defaults := DefaultLimitsConfig()
	return map[string]*validation.Limits{
		"0": &defaults,
	}
}

// By testing limits, we are ensuring queries with multiple selects share the query limiter
func TestLimits(t *testing.T) {
	t.Parallel()
	start := time.Now().Add(-2 * time.Hour)
	end := time.Now()
	ctx := user.InjectOrgID(context.Background(), "0")
	var cfg Config
	flagext.DefaultValues(&cfg)
	const chunks = 1

	for _, enc := range encodings {
		chks, _ := makeMockChunks(t, chunks, enc, model.TimeFromUnix(start.Unix()))
		clientChks, err := chunkcompat.ToChunks(chks)
		require.NoError(t, err)
		streamResponse := client.QueryStreamResponse{
			Chunkseries: []client.TimeSeriesChunk{
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "order", Value: "2"},
					},
					Chunks: clientChks,
				},
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "order", Value: "1"},
					},
					Chunks: clientChks,
				},
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "orders", Value: "3"},
					},
					Chunks: clientChks,
				},
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "bar"},
						{Name: "orders", Value: "2"},
					},
					Chunks: clientChks,
				},
				{
					Labels: []cortexpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "bar"},
						{Name: "orders", Value: "1"},
					},
					Chunks: clientChks,
				},
			},
		}

		distributor := &MockLimitingDistributor{
			response: &streamResponse,
		}

		// Create limits with default QueryIngestersWithin
		limits := DefaultLimitsConfig()
		testOverrides := validation.NewOverrides(limits, nil)

		distributorQueryableStreaming := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, testOverrides, nil)

		tCases := []struct {
			name                 string
			description          string
			distributorQueryable QueryableWithFilter
			storeQueriables      []QueryableWithFilter
			tenantLimit          validation.TenantLimits
			query                string
			assert               func(t *testing.T, r *promql.Result)
		}{
			{

				name:                 "should result in limit failure for multi-select and an individual select hits the series limit",
				description:          "query results in multi-select but duplicate finger prints get deduped but still results in # of series greater than limit",
				query:                "foo + foo",
				distributorQueryable: distributorQueryableStreaming,
				storeQueriables:      []QueryableWithFilter{UseAlwaysQueryable(distributorQueryableStreaming)},
				tenantLimit: &tenantLimit{
					MaxFetchedSeriesPerQuery: 2,
				},
				assert: func(t *testing.T, r *promql.Result) {
					require.Error(t, r.Err)
				},
			},
			{

				name:                 "should not result in limit failure for multi-select and the query does not hit the series limit",
				description:          "query results in multi-select but duplicate series finger prints get deduped resulting in # of series within the limit",
				query:                "foo + foo",
				distributorQueryable: distributorQueryableStreaming,
				storeQueriables:      []QueryableWithFilter{UseAlwaysQueryable(distributorQueryableStreaming)},
				tenantLimit: &tenantLimit{
					MaxFetchedSeriesPerQuery: 3,
				},
				assert: func(t *testing.T, r *promql.Result) {
					require.NoError(t, r.Err)
				},
			},
			{

				name:                 "should result in limit failure for multi-select and query hits the series limit",
				description:          "query results in multi-select but each individual select does not hit the limit but cumulatively the query hits the limit",
				query:                "foo + bar",
				distributorQueryable: distributorQueryableStreaming,
				storeQueriables:      []QueryableWithFilter{UseAlwaysQueryable(distributorQueryableStreaming)},
				tenantLimit: &tenantLimit{
					MaxFetchedSeriesPerQuery: 3,
				},
				assert: func(t *testing.T, r *promql.Result) {
					require.Error(t, r.Err)
				},
			},
			{

				name:                 "should not result in limit failure for multi-select and query does not hit the series limit",
				description:          "query results in multi-select and the cumulative limit is >= series",
				query:                "foo + bar",
				distributorQueryable: distributorQueryableStreaming,
				storeQueriables:      []QueryableWithFilter{UseAlwaysQueryable(distributorQueryableStreaming)},
				tenantLimit: &tenantLimit{
					MaxFetchedSeriesPerQuery: 5,
				},
				assert: func(t *testing.T, r *promql.Result) {
					require.NoError(t, r.Err)
				},
			},
		}

		for i, tc := range tCases {
			t.Run(tc.name+fmt.Sprintf(", encoding=%s, Test: %d", enc.String(), i), func(t *testing.T) {
				wDistributorQueriable := &wrappedSampleAndChunkQueryable{QueryableWithFilter: tc.distributorQueryable}
				var wQueriables []QueryableWithFilter
				for _, queryable := range tc.storeQueriables {
					wQueriables = append(wQueriables, &wrappedSampleAndChunkQueryable{QueryableWithFilter: queryable})
				}
				overrides := validation.NewOverrides(DefaultLimitsConfig(), tc.tenantLimit)

				queryable := NewQueryable(wDistributorQueriable, wQueriables, cfg, overrides, nil, log.NewNopLogger(), nil)
				opts := promql.EngineOpts{
					Logger:     promslog.NewNopLogger(),
					MaxSamples: 1e6,
					Timeout:    1 * time.Minute,
				}

				queryEngine := promql.NewEngine(opts)

				query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, tc.query, start, end, 1*time.Minute)
				require.NoError(t, err)

				r := query.Exec(ctx)

				tc.assert(t, r)
			})
		}
	}
}

func TestQuerier(t *testing.T) {
	var cfg Config
	flagext.DefaultValues(&cfg)
	const chunks = 24

	opts := promql.EngineOpts{
		Logger:     promslog.NewNopLogger(),
		MaxSamples: 1e6,
		Timeout:    1 * time.Minute,
	}
	for _, thanosEngine := range []bool{false, true} {
		for _, query := range queries {
			encs := encodings
			if len(query.encodings) > 0 {
				encs = query.encodings
			}
			for _, enc := range encs {
				t.Run(fmt.Sprintf("thanosEngine=%t,encoding=%s,query=%s", thanosEngine, enc.String(), query.query), func(t *testing.T) {
					var queryEngine promql.QueryEngine
					if thanosEngine {
						queryEngine = engine.New(engine.Opts{
							EngineOpts:        opts,
							LogicalOptimizers: logicalplan.AllOptimizers,
						})
					} else {
						queryEngine = promql.NewEngine(opts)
					}
					// Disable active query tracker to avoid mmap error.
					cfg.ActiveQueryTrackerDir = ""

					chunkStore, through := makeMockChunkStore(t, chunks, enc)
					distributor := mockDistibutorFor(t, chunkStore.chunks)

					overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)

					queryables := []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}
					queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)
					testRangeQuery(t, queryable, queryEngine, through, query, enc)
				})
			}
		}
	}
}

func TestQuerierMetric(t *testing.T) {
	var cfg Config
	flagext.DefaultValues(&cfg)
	cfg.MaxConcurrent = 120

	overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)

	chunkStore, _ := makeMockChunkStore(t, 24, promchunk.PrometheusXorChunk)
	distributor := mockDistibutorFor(t, chunkStore.chunks)

	queryables := []QueryableWithFilter{}
	r := prometheus.NewRegistry()
	reg := prometheus.WrapRegistererWith(prometheus.Labels{"engine": "querier"}, r)
	New(cfg, overrides, distributor, queryables, reg, log.NewNopLogger(), nil, nil)
	assert.NoError(t, promutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_max_concurrent_queries The maximum number of concurrent queries.
		# TYPE cortex_max_concurrent_queries gauge
		cortex_max_concurrent_queries{engine="querier"} 120
	`), "cortex_max_concurrent_queries"))
}

func TestNoHistoricalQueryToIngester(t *testing.T) {
	testCases := []struct {
		name                 string
		mint, maxt           time.Time
		hitIngester          bool
		queryIngestersWithin time.Duration
	}{
		{
			name:                 "hit-test1",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now().Add(1 * time.Hour),
			hitIngester:          true,
			queryIngestersWithin: 1 * time.Hour,
		},
		{
			name:                 "hit-test2",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now().Add(-55 * time.Minute),
			hitIngester:          true,
			queryIngestersWithin: 1 * time.Hour,
		},
		{ // Skipping ingester is disabled.
			name:                 "hit-test2",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now().Add(-50 * time.Minute),
			hitIngester:          true,
			queryIngestersWithin: 0,
		},
		{
			name:                 "dont-hit-test1",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now().Add(-100 * time.Minute),
			hitIngester:          false,
			queryIngestersWithin: 1 * time.Hour,
		},
		{
			name:                 "dont-hit-test2",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now().Add(-61 * time.Minute),
			hitIngester:          false,
			queryIngestersWithin: 1 * time.Hour,
		},
	}

	opts := promql.EngineOpts{
		Logger:     promslog.NewNopLogger(),
		MaxSamples: 1e6,
		Timeout:    1 * time.Minute,
	}
	cfg := Config{
		// Disable active query tracker to avoid mmap error.
		ActiveQueryTrackerDir: ""}
	for _, thanosEngine := range []bool{true, false} {
		for _, encoding := range encodings {
			for _, c := range testCases {
				t.Run(fmt.Sprintf("thanosEngine=%t,encoding=%s,queryIngestersWithin=%v, test=%s", thanosEngine, encoding.String(), c.queryIngestersWithin, c.name), func(t *testing.T) {
					var queryEngine promql.QueryEngine
					if thanosEngine {
						queryEngine = engine.New(engine.Opts{
							EngineOpts:        opts,
							LogicalOptimizers: logicalplan.AllOptimizers,
						})
					} else {
						queryEngine = promql.NewEngine(opts)
					}

					chunkStore, _ := makeMockChunkStore(t, 24, encoding)
					distributor := &errDistributor{}

					// Create limits with QueryIngestersWithin from test case
					limits := DefaultLimitsConfig()
					limits.QueryIngestersWithin = model.Duration(c.queryIngestersWithin)
					overrides := validation.NewOverrides(limits, nil)

					ctx := user.InjectOrgID(context.Background(), "0")
					queryable, _, _, _ := New(cfg, overrides, distributor, []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}, nil, log.NewNopLogger(), nil, nil)
					query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, "dummy", c.mint, c.maxt, 1*time.Minute)
					require.NoError(t, err)

					r := query.Exec(ctx)
					_, err = r.Matrix()

					if c.hitIngester {
						// If the ingester was hit, the distributor always returns errDistributorError. Prometheus
						// wrap any Select() error into "expanding series", so we do wrap it as well to have a match.
						require.Error(t, err)
						if !thanosEngine {
							require.Equal(t, errors.Wrap(errDistributorError, "expanding series").Error(), err.Error())
						} else {
							require.Equal(t, errDistributorError.Error(), err.Error())
						}
					} else {
						// If the ingester was hit, there would have been an error from errDistributor.
						require.NoError(t, err)
					}
				})
			}
		}
	}
}

func TestQuerier_ValidateQueryTimeRange_MaxQueryIntoFuture(t *testing.T) {
	const engineLookbackDelta = 5 * time.Minute

	now := time.Now()

	tests := map[string]struct {
		maxQueryIntoFuture time.Duration
		queryStartTime     time.Time
		queryEndTime       time.Time
		expectedSkipped    bool
		expectedStartTime  time.Time
		expectedEndTime    time.Time
	}{
		"should manipulate query if end time is after the limit": {
			maxQueryIntoFuture: 10 * time.Minute,
			queryStartTime:     now.Add(-5 * time.Hour),
			queryEndTime:       now.Add(1 * time.Hour),
			expectedStartTime:  now.Add(-5 * time.Hour).Add(-engineLookbackDelta),
			expectedEndTime:    now.Add(10 * time.Minute),
		},
		"should not manipulate query if end time is far in the future but limit is disabled": {
			maxQueryIntoFuture: 0,
			queryStartTime:     now.Add(-5 * time.Hour),
			queryEndTime:       now.Add(100 * time.Hour),
			expectedStartTime:  now.Add(-5 * time.Hour).Add(-engineLookbackDelta),
			expectedEndTime:    now.Add(100 * time.Hour),
		},
		"should not manipulate query if end time is in the future but below the limit": {
			maxQueryIntoFuture: 10 * time.Minute,
			queryStartTime:     now.Add(-100 * time.Minute),
			queryEndTime:       now.Add(5 * time.Minute),
			expectedStartTime:  now.Add(-100 * time.Minute).Add(-engineLookbackDelta),
			expectedEndTime:    now.Add(5 * time.Minute),
		},
		"should skip executing a query outside the allowed time range": {
			maxQueryIntoFuture: 10 * time.Minute,
			queryStartTime:     now.Add(50 * time.Minute),
			queryEndTime:       now.Add(60 * time.Minute),
			expectedSkipped:    true,
		},
	}

	opts := promql.EngineOpts{
		Logger:        promslog.NewNopLogger(),
		MaxSamples:    1e6,
		Timeout:       1 * time.Minute,
		LookbackDelta: engineLookbackDelta,
	}

	cfg := Config{}
	flagext.DefaultValues(&cfg)
	// Disable active query tracker to avoid mmap error.
	cfg.ActiveQueryTrackerDir = ""

	for name, c := range tests {
		cfg.MaxQueryIntoFuture = c.maxQueryIntoFuture
		t.Run(name, func(t *testing.T) {
			queryEngine := promql.NewEngine(opts)

			chunkStore := &emptyChunkStore{}
			distributor := &MockDistributor{}
			distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)

			overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)

			ctx := user.InjectOrgID(context.Background(), "0")
			queryables := []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}
			queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)
			query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, "dummy", c.queryStartTime, c.queryEndTime, time.Minute)
			require.NoError(t, err)

			r := query.Exec(ctx)
			require.Nil(t, r.Err)

			_, err = r.Matrix()
			require.Nil(t, err)

			if !c.expectedSkipped {
				// Assert on the time range of the actual executed query (5s delta).
				delta := float64(5000)
				require.Len(t, distributor.Calls, 1)
				assert.InDelta(t, util.TimeToMillis(c.expectedStartTime), int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), delta)
				assert.InDelta(t, util.TimeToMillis(c.expectedEndTime), int64(distributor.Calls[0].Arguments.Get(2).(model.Time)), delta)
			} else {
				// Ensure no query has been executed (because skipped).
				assert.Len(t, distributor.Calls, 0)
			}
		})
	}
}

func TestQuerier_ValidateQueryTimeRange_MaxQueryLength(t *testing.T) {
	const maxQueryLength = 30 * 24 * time.Hour

	tests := map[string]struct {
		query          string
		queryStartTime time.Time
		queryEndTime   time.Time
		expected       error

		// If enabled, skip max query length check at Querier.
		ignoreMaxQueryLength bool
	}{
		"should allow query on short time range and rate time window close to the limit": {
			query:          "rate(foo[29d])",
			queryStartTime: time.Now().Add(-time.Hour),
			queryEndTime:   time.Now(),
			expected:       nil,
		},
		"should allow query on large time range close to the limit and short rate time window": {
			query:          "rate(foo[1m])",
			queryStartTime: time.Now().Add(-maxQueryLength).Add(time.Hour),
			queryEndTime:   time.Now(),
			expected:       nil,
		},
		"should forbid query on short time range and rate time window over the limit": {
			query:          "rate(foo[31d])",
			queryStartTime: time.Now().Add(-time.Hour),
			queryEndTime:   time.Now(),
			expected:       errors.New("expanding series: the query time range exceeds the limit (query length: 744h59m59.999s, limit: 720h0m0s)"),
		},
		"should forbid query on large time range over the limit and short rate time window": {
			query:          "rate(foo[1m])",
			queryStartTime: time.Now().Add(-maxQueryLength).Add(-time.Hour),
			queryEndTime:   time.Now(),
			expected:       errors.New("expanding series: the query time range exceeds the limit (query length: 721h0m59.999s, limit: 720h0m0s)"),
		},
		"max query length check ignored, invalid query is still allowed": {
			query:                "rate(foo[1m])",
			queryStartTime:       time.Now().Add(-maxQueryLength).Add(-time.Hour),
			queryEndTime:         time.Now(),
			expected:             nil,
			ignoreMaxQueryLength: true,
		},
	}

	opts := promql.EngineOpts{
		Logger:             promslog.NewNopLogger(),
		ActiveQueryTracker: nil,
		MaxSamples:         1e6,
		Timeout:            1 * time.Minute,
	}
	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			//parallel testing causes data race
			var cfg Config
			flagext.DefaultValues(&cfg)
			// Disable active query tracker to avoid mmap error.
			cfg.ActiveQueryTrackerDir = ""
			cfg.IgnoreMaxQueryLength = testData.ignoreMaxQueryLength

			limits := DefaultLimitsConfig()
			limits.MaxQueryLength = model.Duration(maxQueryLength)
			overrides := validation.NewOverrides(limits, nil)

			chunkStore := &emptyChunkStore{}
			distributor := &emptyDistributor{}

			queryables := []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}
			queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)

			queryEngine := promql.NewEngine(opts)
			ctx := user.InjectOrgID(context.Background(), "test")
			query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, testData.query, testData.queryStartTime, testData.queryEndTime, time.Minute)
			require.NoError(t, err)

			r := query.Exec(ctx)

			if testData.expected != nil {
				require.NotNil(t, r.Err)
				assert.True(t, strings.Contains(testData.expected.Error(), r.Err.Error()))
			} else {
				assert.Nil(t, r.Err)
			}
		})
	}
}

func TestQuerier_ValidateQueryTimeRange_MaxQueryLength_Series(t *testing.T) {
	const maxQueryLength = 30 * 24 * time.Hour

	//parallel testing causes data race
	var cfg Config
	flagext.DefaultValues(&cfg)
	// Disable active query tracker to avoid mmap error.
	cfg.ActiveQueryTrackerDir = ""
	// Ignore max query length check at Querier but it still enforces it for Series.
	cfg.IgnoreMaxQueryLength = true

	limits := DefaultLimitsConfig()
	limits.MaxQueryLength = model.Duration(maxQueryLength)
	overrides := validation.NewOverrides(limits, nil)

	chunkStore := &emptyChunkStore{}
	distributor := &emptyDistributor{}

	queryables := []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}
	queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)

	ctx := user.InjectOrgID(context.Background(), "test")
	now := time.Now()
	end := now.Add(-time.Minute)
	start := end.Add(-maxQueryLength - time.Hour)
	minT := util.TimeToMillis(start)
	maxT := util.TimeToMillis(end)
	q, err := queryable.Querier(minT, maxT)
	require.NoError(t, err)
	ss := q.Select(ctx, false, &storage.SelectHints{Func: "series", Start: minT, End: maxT})
	require.False(t, ss.Next())
	require.True(t, strings.Contains(ss.Err().Error(), "the query time range exceeds the limit (query length: 721h0m0s, limit: 720h0m0s)"))
}

func TestQuerier_ValidateQueryTimeRange_MaxQueryLength_Labels(t *testing.T) {
	const maxQueryLength = 30 * 24 * time.Hour
	tests := map[string]struct {
		startTime            time.Time
		endTime              time.Time
		expected             error
		ignoreMaxQueryLength bool
	}{
		"time range shorter than maxQueryLength": {
			startTime:            time.Now().Add(-maxQueryLength).Add(time.Hour),
			endTime:              time.Now(),
			expected:             nil,
			ignoreMaxQueryLength: false,
		},
		"time range longer than maxQueryLength": {
			startTime:            time.Now().Add(-maxQueryLength).Add(-time.Hour),
			endTime:              time.Now(),
			expected:             validation.LimitError("expanding series: the query time range exceeds the limit (query length: 721h0m0s, limit: 720h0m0s)"),
			ignoreMaxQueryLength: false,
		},
		"time range longer than maxQueryLength and ignoreMaxQueryLength is true": {
			startTime:            time.Now().Add(-maxQueryLength).Add(-time.Hour),
			endTime:              time.Now(),
			expected:             validation.LimitError("expanding series: the query time range exceeds the limit (query length: 721h0m0s, limit: 720h0m0s)"),
			ignoreMaxQueryLength: true,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			var cfg Config
			flagext.DefaultValues(&cfg)
			cfg.ActiveQueryTrackerDir = ""
			cfg.IgnoreMaxQueryLength = testData.ignoreMaxQueryLength

			limits := DefaultLimitsConfig()
			limits.MaxQueryLength = model.Duration(maxQueryLength)
			overrides := validation.NewOverrides(limits, nil)

			chunkStore := &emptyChunkStore{}
			distributor := &emptyDistributor{}

			queryables := []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}
			queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)

			ctx := user.InjectOrgID(context.Background(), "test")

			q, err := queryable.Querier(util.TimeToMillis(testData.startTime), util.TimeToMillis(testData.endTime))
			require.NoError(t, err)

			_, _, err = q.LabelNames(ctx, &storage.LabelHints{Limit: 0})

			if testData.expected != nil {
				require.NotNil(t, err)
				assert.True(t, strings.Contains(testData.expected.Error(), err.Error()))
			} else {
				assert.Nil(t, err)
			}

			_, _, err = q.LabelValues(ctx, labels.MetricName, &storage.LabelHints{Limit: 0})

			if testData.expected != nil {
				require.NotNil(t, err)
				assert.True(t, strings.Contains(testData.expected.Error(), err.Error()))
			} else {
				assert.Nil(t, err)
			}
		})
	}
}

func TestQuerier_ValidateQueryTimeRange_MaxQueryLookback(t *testing.T) {
	const (
		engineLookbackDelta = 5 * time.Minute
		thirtyDays          = 30 * 24 * time.Hour
	)

	now := time.Now()

	tests := map[string]struct {
		maxQueryLookback          model.Duration
		query                     string
		queryStartTime            time.Time
		queryEndTime              time.Time
		expectedSkipped           bool
		expectedQueryStartTime    time.Time
		expectedQueryEndTime      time.Time
		expectedMetadataStartTime time.Time
		expectedMetadataEndTime   time.Time
	}{
		"should not manipulate time range for a query on short time range and rate time window close to the limit": {
			maxQueryLookback:          model.Duration(thirtyDays),
			query:                     "rate(foo[29d])",
			queryStartTime:            now.Add(-time.Hour),
			queryEndTime:              now,
			expectedQueryStartTime:    now.Add(-time.Hour).Add(-29 * 24 * time.Hour),
			expectedQueryEndTime:      now,
			expectedMetadataStartTime: now.Add(-time.Hour),
			expectedMetadataEndTime:   now,
		},
		"should not manipulate a query on large time range close to the limit and short rate time window": {
			maxQueryLookback:          model.Duration(thirtyDays),
			query:                     "rate(foo[1m])",
			queryStartTime:            now.Add(-thirtyDays).Add(time.Hour),
			queryEndTime:              now,
			expectedQueryStartTime:    now.Add(-thirtyDays).Add(time.Hour).Add(-time.Minute),
			expectedQueryEndTime:      now,
			expectedMetadataStartTime: now.Add(-thirtyDays).Add(time.Hour),
			expectedMetadataEndTime:   now,
		},
		"should manipulate a query on short time range and rate time window over the limit": {
			maxQueryLookback:          model.Duration(thirtyDays),
			query:                     "rate(foo[31d])",
			queryStartTime:            now.Add(-time.Hour),
			queryEndTime:              now,
			expectedQueryStartTime:    now.Add(-thirtyDays),
			expectedQueryEndTime:      now,
			expectedMetadataStartTime: now.Add(-time.Hour),
			expectedMetadataEndTime:   now,
		},
		"should manipulate a query on large time range over the limit and short rate time window": {
			maxQueryLookback:          model.Duration(thirtyDays),
			query:                     "rate(foo[1m])",
			queryStartTime:            now.Add(-thirtyDays).Add(-100 * time.Hour),
			queryEndTime:              now,
			expectedQueryStartTime:    now.Add(-thirtyDays),
			expectedQueryEndTime:      now,
			expectedMetadataStartTime: now.Add(-thirtyDays),
			expectedMetadataEndTime:   now,
		},
		"should skip executing a query outside the allowed time range": {
			maxQueryLookback: model.Duration(thirtyDays),
			query:            "rate(foo[1m])",
			queryStartTime:   now.Add(-thirtyDays).Add(-100 * time.Hour),
			queryEndTime:     now.Add(-thirtyDays).Add(-90 * time.Hour),
			expectedSkipped:  true,
		},
		"negative start time with max query lookback": {
			maxQueryLookback:          model.Duration(thirtyDays),
			queryStartTime:            time.Unix(-1000, 0),
			queryEndTime:              now,
			expectedMetadataStartTime: now.Add(-thirtyDays),
			expectedMetadataEndTime:   now,
		},
		"negative start time without max query lookback": {
			queryStartTime:            time.Unix(-1000, 0),
			queryEndTime:              now,
			expectedMetadataStartTime: time.Unix(0, 0),
			expectedMetadataEndTime:   now,
		},
	}

	opts := promql.EngineOpts{
		Logger:             promslog.NewNopLogger(),
		ActiveQueryTracker: nil,
		MaxSamples:         1e6,
		LookbackDelta:      engineLookbackDelta,
		Timeout:            1 * time.Minute,
	}
	queryEngine := promql.NewEngine(opts)
	expectedMethodForLabelMatchers := "MetricsForLabelMatchersStream"
	expectedMethodForLabelNames := "LabelNamesStream"
	expectedMethodForLabelValues := "LabelValuesForLabelNameStream"

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			ctx := user.InjectOrgID(context.Background(), "test")

			var cfg Config
			flagext.DefaultValues(&cfg)
			// Disable active query tracker to avoid mmap error.
			cfg.ActiveQueryTrackerDir = ""

			limits := DefaultLimitsConfig()
			limits.MaxQueryLookback = testData.maxQueryLookback
			overrides := validation.NewOverrides(limits, nil)

			chunkStore := &emptyChunkStore{}
			queryables := []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}

			t.Run("query range", func(t *testing.T) {
				if testData.query == "" {
					return
				}
				distributor := &MockDistributor{}
				distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)

				queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)

				query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, testData.query, testData.queryStartTime, testData.queryEndTime, time.Minute)
				require.NoError(t, err)

				r := query.Exec(ctx)
				require.Nil(t, r.Err)

				_, err = r.Matrix()
				require.Nil(t, err)

				if !testData.expectedSkipped {
					// Assert on the time range of the actual executed query (5s delta).
					delta := float64(5000)
					require.Len(t, distributor.Calls, 1)
					assert.InDelta(t, util.TimeToMillis(testData.expectedQueryStartTime), int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), delta)
					assert.InDelta(t, util.TimeToMillis(testData.expectedQueryEndTime), int64(distributor.Calls[0].Arguments.Get(2).(model.Time)), delta)
				} else {
					// Ensure no query has been executed (because skipped).
					assert.Len(t, distributor.Calls, 0)
				}
			})

			t.Run("series", func(t *testing.T) {
				distributor := &MockDistributor{}
				distributor.On("MetricsForLabelMatchers", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]labels.Labels{}, nil)
				distributor.On("MetricsForLabelMatchersStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]labels.Labels{}, nil)

				queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)
				q, err := queryable.Querier(util.TimeToMillis(testData.queryStartTime), util.TimeToMillis(testData.queryEndTime))
				require.NoError(t, err)

				// We apply the validation here again since when initializing querier we change the start/end time,
				// but when querying series we don't validate again. So we should pass correct hints here.
				start, end, err := validateQueryTimeRange(ctx, "test", util.TimeToMillis(testData.queryStartTime), util.TimeToMillis(testData.queryEndTime), overrides, 0)
				// Skipped query will hit errEmptyTimeRange during validation.
				if !testData.expectedSkipped {
					require.NoError(t, err)
				}

				hints := &storage.SelectHints{
					Start: start,
					End:   end,
					Func:  "series",
				}
				matcher := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test")

				set := q.Select(ctx, false, hints, matcher)
				require.False(t, set.Next()) // Expected to be empty.
				require.NoError(t, set.Err())

				if !testData.expectedSkipped {
					// Assert on the time range of the actual executed query (5s delta).
					delta := float64(5000)
					require.Len(t, distributor.Calls, 1)
					assert.Equal(t, expectedMethodForLabelMatchers, distributor.Calls[0].Method)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataStartTime), int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), delta)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataEndTime), int64(distributor.Calls[0].Arguments.Get(2).(model.Time)), delta)
				} else {
					// Ensure no query has been executed (because skipped).
					assert.Len(t, distributor.Calls, 0)
				}
			})

			t.Run("label names", func(t *testing.T) {
				distributor := &MockDistributor{}
				distributor.On("LabelNames", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)
				distributor.On("LabelNamesStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)

				queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)
				q, err := queryable.Querier(util.TimeToMillis(testData.queryStartTime), util.TimeToMillis(testData.queryEndTime))
				require.NoError(t, err)

				_, _, err = q.LabelNames(ctx, nil)
				require.NoError(t, err)

				if !testData.expectedSkipped {
					// Assert on the time range of the actual executed query (5s delta).
					delta := float64(5000)
					require.Len(t, distributor.Calls, 1)
					assert.Equal(t, expectedMethodForLabelNames, distributor.Calls[0].Method)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataStartTime), int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), delta)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataEndTime), int64(distributor.Calls[0].Arguments.Get(2).(model.Time)), delta)
				} else {
					// Ensure no query has been executed (because skipped).
					assert.Len(t, distributor.Calls, 0)
				}
			})

			t.Run("label names with matchers", func(t *testing.T) {
				matchers := []*labels.Matcher{
					labels.MustNewMatcher(labels.MatchNotEqual, "route", "get_user"),
				}
				distributor := &MockDistributor{}
				distributor.On("MetricsForLabelMatchers", mock.Anything, mock.Anything, mock.Anything, mock.Anything, matchers).Return([]labels.Labels{}, nil)
				distributor.On("MetricsForLabelMatchersStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, matchers).Return([]labels.Labels{}, nil)

				queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)
				q, err := queryable.Querier(util.TimeToMillis(testData.queryStartTime), util.TimeToMillis(testData.queryEndTime))
				require.NoError(t, err)

				_, _, err = q.LabelNames(ctx, nil, matchers...)
				require.NoError(t, err)

				if !testData.expectedSkipped {
					// Assert on the time range of the actual executed query (5s delta).
					delta := float64(5000)
					require.Len(t, distributor.Calls, 1)
					assert.Equal(t, expectedMethodForLabelMatchers, distributor.Calls[0].Method)
					args := distributor.Calls[0].Arguments
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataStartTime), int64(args.Get(1).(model.Time)), delta)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataEndTime), int64(args.Get(2).(model.Time)), delta)
					assert.Equal(t, matchers, args.Get(4).([]*labels.Matcher))
				} else {
					// Ensure no query has been executed (because skipped).
					assert.Len(t, distributor.Calls, 0)
				}
			})

			t.Run("label values", func(t *testing.T) {
				distributor := &MockDistributor{}
				distributor.On("LabelValuesForLabelName", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)
				distributor.On("LabelValuesForLabelNameStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)

				queryable, _, _, _ := New(cfg, overrides, distributor, queryables, nil, log.NewNopLogger(), nil, nil)
				q, err := queryable.Querier(util.TimeToMillis(testData.queryStartTime), util.TimeToMillis(testData.queryEndTime))
				require.NoError(t, err)

				_, _, err = q.LabelValues(ctx, labels.MetricName, nil)
				require.NoError(t, err)

				if !testData.expectedSkipped {
					// Assert on the time range of the actual executed query (5s delta).
					delta := float64(5000)
					require.Len(t, distributor.Calls, 1)
					assert.Equal(t, expectedMethodForLabelValues, distributor.Calls[0].Method)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataStartTime), int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), delta)
					assert.InDelta(t, util.TimeToMillis(testData.expectedMetadataEndTime), int64(distributor.Calls[0].Arguments.Get(2).(model.Time)), delta)
				} else {
					// Ensure no query has been executed(because skipped).
					assert.Len(t, distributor.Calls, 0)
				}
			})
		})
	}
}

// Test max query length limit works with new validateQueryTimeRange function.
func TestValidateMaxQueryLength(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Now()
	for _, tc := range []struct {
		name              string
		start             time.Time
		end               time.Time
		expectedStartMs   int64
		expectedEndMs     int64
		maxQueryLength    time.Duration
		exceedQueryLength bool
	}{
		{
			name:              "normal params, not hit max query length",
			start:             now.Add(-time.Hour),
			end:               now,
			expectedStartMs:   util.TimeToMillis(now.Add(-time.Hour)),
			expectedEndMs:     util.TimeToMillis(now),
			maxQueryLength:    24 * time.Hour,
			exceedQueryLength: false,
		},
		{
			name:              "normal params, hit max query length",
			start:             now.Add(-100 * time.Hour),
			end:               now,
			expectedStartMs:   util.TimeToMillis(now.Add(-100 * time.Hour)),
			expectedEndMs:     util.TimeToMillis(now),
			maxQueryLength:    24 * time.Hour,
			exceedQueryLength: true,
		},
		{
			name:              "negative start",
			start:             time.Unix(-1000, 0),
			end:               now,
			expectedStartMs:   0,
			expectedEndMs:     util.TimeToMillis(now),
			maxQueryLength:    24 * time.Hour,
			exceedQueryLength: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			//parallel testing causes data race
			limits := DefaultLimitsConfig()
			overrides := validation.NewOverrides(limits, nil)
			startMs, endMs, err := validateQueryTimeRange(ctx, "test", util.TimeToMillis(tc.start), util.TimeToMillis(tc.end), overrides, 0)
			require.NoError(t, err)
			startTime := model.Time(startMs)
			endTime := model.Time(endMs)
			if tc.maxQueryLength > 0 {
				require.Equal(t, tc.exceedQueryLength, endTime.Sub(startTime) > tc.maxQueryLength)
			}
		})
	}
}

// mockDistibutorFor duplicates the chunks in the mockChunkStore into the mockDistributor
// so we can test everything is dedupe correctly.
func mockDistibutorFor(t *testing.T, cks []chunk.Chunk) *MockDistributor {
	//parallel testing causes data race
	chunks, err := chunkcompat.ToChunks(cks)
	require.NoError(t, err)

	tsc := client.TimeSeriesChunk{
		Labels: []cortexpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "foo"}},
		Chunks: chunks,
	}

	result := &MockDistributor{}
	result.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{Chunkseries: []client.TimeSeriesChunk{tsc}}, nil)
	return result
}

func testRangeQuery(t testing.TB, queryable storage.Queryable, queryEngine promql.QueryEngine, end model.Time, q query, enc promchunk.Encoding) *promql.Result {
	from, through, step := time.Unix(0, 0), end.Time(), q.step
	ctx := user.InjectOrgID(context.Background(), "0")
	query, err := queryEngine.NewRangeQuery(ctx, queryable, nil, q.query, from, through, step)
	require.NoError(t, err)

	r := query.Exec(ctx)
	m, err := r.Matrix()
	require.NoError(t, err)

	require.Len(t, m, 1)
	series := m[0]
	require.Equal(t, q.labels, series.Metric)
	q.expectedFunc(t, q, end, enc, series)
	return r
}

type errDistributor struct{}

var errDistributorError = fmt.Errorf("errDistributorError")

func (m *errDistributor) QueryStream(ctx context.Context, from, to model.Time, partialDataEnabled bool, matchers ...*labels.Matcher) (*client.QueryStreamResponse, error) {
	return nil, errDistributorError
}
func (m *errDistributor) QueryExemplars(ctx context.Context, from, to model.Time, matchers ...[]*labels.Matcher) (*client.ExemplarQueryResponse, error) {
	return nil, errDistributorError
}
func (m *errDistributor) LabelValuesForLabelName(context.Context, model.Time, model.Time, model.LabelName, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, errDistributorError
}
func (m *errDistributor) LabelValuesForLabelNameStream(context.Context, model.Time, model.Time, model.LabelName, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, errDistributorError
}
func (m *errDistributor) LabelNames(context.Context, model.Time, model.Time, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, errDistributorError
}
func (m *errDistributor) LabelNamesStream(context.Context, model.Time, model.Time, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, errDistributorError
}
func (m *errDistributor) MetricsForLabelMatchers(ctx context.Context, from, through model.Time, hint *storage.SelectHints, partialDataEnabled bool, matchers ...*labels.Matcher) ([]labels.Labels, error) {
	return nil, errDistributorError
}
func (m *errDistributor) MetricsForLabelMatchersStream(ctx context.Context, from, through model.Time, hint *storage.SelectHints, partialDataEnabled bool, matchers ...*labels.Matcher) ([]labels.Labels, error) {
	return nil, errDistributorError
}

func (m *errDistributor) MetricsMetadata(ctx context.Context, request *client.MetricsMetadataRequest) ([]scrape.MetricMetadata, error) {
	return nil, errDistributorError
}

type emptyChunkStore struct {
	sync.Mutex
	called bool
}

func (c *emptyChunkStore) Get() ([]chunk.Chunk, error) {
	c.Lock()
	defer c.Unlock()
	c.called = true
	return nil, nil
}

func (c *emptyChunkStore) IsCalled() bool {
	c.Lock()
	defer c.Unlock()
	return c.called
}

type emptyDistributor struct{}

func (d *emptyDistributor) QueryStream(ctx context.Context, from, to model.Time, partialDataEnabled bool, matchers ...*labels.Matcher) (*client.QueryStreamResponse, error) {
	return &client.QueryStreamResponse{}, nil
}

func (d *emptyDistributor) QueryExemplars(ctx context.Context, from, to model.Time, matchers ...[]*labels.Matcher) (*client.ExemplarQueryResponse, error) {
	return nil, nil
}

func (d *emptyDistributor) LabelValuesForLabelName(context.Context, model.Time, model.Time, model.LabelName, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, nil
}

func (d *emptyDistributor) LabelValuesForLabelNameStream(context.Context, model.Time, model.Time, model.LabelName, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, nil
}

func (d *emptyDistributor) LabelNames(context.Context, model.Time, model.Time, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, nil
}

func (d *emptyDistributor) LabelNamesStream(context.Context, model.Time, model.Time, *storage.LabelHints, bool, ...*labels.Matcher) ([]string, error) {
	return nil, nil
}

func (d *emptyDistributor) MetricsForLabelMatchers(ctx context.Context, from, through model.Time, hint *storage.SelectHints, partialDataEnabled bool, matchers ...*labels.Matcher) ([]labels.Labels, error) {
	return nil, nil
}

func (d *emptyDistributor) MetricsForLabelMatchersStream(ctx context.Context, from, through model.Time, hint *storage.SelectHints, partialDataEnabled bool, matchers ...*labels.Matcher) ([]labels.Labels, error) {
	return nil, nil
}

func (d *emptyDistributor) MetricsMetadata(ctx context.Context, request *client.MetricsMetadataRequest) ([]scrape.MetricMetadata, error) {
	return nil, nil
}

type mockStore interface {
	Get() ([]chunk.Chunk, error)
}

// NewMockStoreQueryable returns the storage.Queryable implementation against the chunks store.
func NewMockStoreQueryable(store mockStore) storage.Queryable {
	return newMockStoreQueryable(store, getChunksIteratorFunction(Config{}))
}

func newMockStoreQueryable(store mockStore, chunkIteratorFunc chunkIteratorFunc) storage.Queryable {
	return storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
		return &mockStoreQuerier{
			store:             store,
			chunkIteratorFunc: chunkIteratorFunc,
			mint:              mint,
			maxt:              maxt,
		}, nil
	})
}

type mockStoreQuerier struct {
	store             mockStore
	chunkIteratorFunc chunkIteratorFunc
	mint, maxt        int64
}

// Select implements storage.Querier interface.
// The bool passed is ignored because the series is always sorted.
func (q *mockStoreQuerier) Select(_ context.Context, _ bool, sp *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	// If we don't skip here, it'll make /series lookups extremely slow as all the chunks will be loaded.
	// That flag is only to be set with blocks storage engine, and this is a protective measure.
	if sp != nil && sp.Func == "series" {
		return storage.EmptySeriesSet()
	}

	chunks, err := q.store.Get()
	if err != nil {
		return storage.ErrSeriesSet(err)
	}

	cs := make([]storage.Series, 0, len(chunks))
	chunksBySeries := map[string][]chunk.Chunk{}

	for _, c := range chunks {
		key := client.LabelsToKeyString(c.Metric)
		chunksBySeries[key] = append(chunksBySeries[key], c)
	}

	for i, c := range chunksBySeries {
		cs = append(cs, &storage.SeriesEntry{
			Lset: chunksBySeries[i][0].Metric,
			SampleIteratorFn: func(it chunkenc.Iterator) chunkenc.Iterator {
				return q.chunkIteratorFunc(it, c, model.Time(mint), model.Time(maxt))
			},
		})
	}

	return series.NewConcreteSeriesSet(true, cs)
}

func (q *mockStoreQuerier) LabelValues(ctx context.Context, name string, _ *storage.LabelHints, labels ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *mockStoreQuerier) LabelNames(ctx context.Context, _ *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *mockStoreQuerier) Close() error {
	return nil
}

func TestShortTermQueryToLTS(t *testing.T) {
	testCases := []struct {
		name                 string
		mint, maxt           time.Time
		hitIngester          bool
		hitLTS               bool
		queryIngestersWithin time.Duration
		queryStoreAfter      time.Duration
	}{
		{
			name:                 "hit only ingester",
			mint:                 time.Now().Add(-5 * time.Minute),
			maxt:                 time.Now(),
			hitIngester:          true,
			hitLTS:               false,
			queryIngestersWithin: 1 * time.Hour,
			queryStoreAfter:      time.Hour,
		},
		{
			name:                 "hit both",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now(),
			hitIngester:          true,
			hitLTS:               true,
			queryIngestersWithin: 1 * time.Hour,
			queryStoreAfter:      time.Hour,
		},
		{
			name:                 "hit only storage",
			mint:                 time.Now().Add(-5 * time.Hour),
			maxt:                 time.Now().Add(-2 * time.Hour),
			hitIngester:          false,
			hitLTS:               true,
			queryIngestersWithin: 1 * time.Hour,
			queryStoreAfter:      0,
		},
	}

	engine := promql.NewEngine(promql.EngineOpts{
		Logger:     promslog.NewNopLogger(),
		MaxSamples: 1e6,
		Timeout:    1 * time.Minute,
	})

	cfg := Config{}
	flagext.DefaultValues(&cfg)
	// Disable active query tracker to avoid mmap error.
	cfg.ActiveQueryTrackerDir = ""

	for _, c := range testCases {
		t.Run(c.name, func(t *testing.T) {
			//parallel testing causes data race
			chunkStore := &emptyChunkStore{}
			distributor := &errDistributor{}

			// Create limits with QueryIngestersWithin and QueryStoreAfter from test case
			limits := DefaultLimitsConfig()
			limits.QueryIngestersWithin = model.Duration(c.queryIngestersWithin)
			limits.QueryStoreAfter = model.Duration(c.queryStoreAfter)
			overrides := validation.NewOverrides(limits, nil)

			queryable, _, _, _ := New(cfg, overrides, distributor, []QueryableWithFilter{UseAlwaysQueryable(NewMockStoreQueryable(chunkStore))}, nil, log.NewNopLogger(), nil, nil)
			ctx := user.InjectOrgID(context.Background(), "0")
			query, err := engine.NewRangeQuery(ctx, queryable, nil, "dummy", c.mint, c.maxt, 1*time.Minute)
			require.NoError(t, err)

			r := query.Exec(ctx)
			_, err = r.Matrix()

			if c.hitIngester {
				// If the ingester was hit, the distributor always returns errDistributorError. Prometheus
				// wrap any Select() error into "expanding series", so we do wrap it as well to have a match.
				require.Error(t, err)
				require.Equal(t, errors.Wrap(errDistributorError, "expanding series").Error(), err.Error())
			} else {
				// If the ingester was hit, there would have been an error from errDistributor.
				require.NoError(t, err)
			}

			// Verify if the test did/did not hit the LTS
			time.Sleep(30 * time.Millisecond) // NOTE: Since this is a lazy querier there is a race condition between the response and chunk store being called
			require.Equal(t, c.hitLTS, chunkStore.IsCalled())
		})
	}
}

func TestUseAlwaysQueryable(t *testing.T) {
	t.Parallel()
	m := &mockQueryableWithFilter{}
	qwf := UseAlwaysQueryable(m)

	require.True(t, qwf.UseQueryable(time.Now(), "test", 0, 0))
	require.False(t, m.useQueryableCalled)
}

func TestUseBeforeTimestamp(t *testing.T) {
	t.Parallel()
	m := &mockQueryableWithFilter{}
	now := time.Now()
	qwf := UseBeforeTimestampQueryable(m, now.Add(-1*time.Hour))

	require.False(t, qwf.UseQueryable(now, "test", util.TimeToMillis(now.Add(-5*time.Minute)), util.TimeToMillis(now)))
	require.False(t, m.useQueryableCalled)

	require.False(t, qwf.UseQueryable(now, "test", util.TimeToMillis(now.Add(-1*time.Hour)), util.TimeToMillis(now)))
	require.False(t, m.useQueryableCalled)

	require.True(t, qwf.UseQueryable(now, "test", util.TimeToMillis(now.Add(-1*time.Hour).Add(-time.Millisecond)), util.TimeToMillis(now)))
	require.False(t, m.useQueryableCalled) // UseBeforeTimestampQueryable wraps Queryable, and not QueryableWithFilter.
}

func TestStoreQueryable(t *testing.T) {
	t.Parallel()
	m := &mockQueryableWithFilter{}
	now := time.Now()

	// Create limits with QueryStoreAfter set to 1 hour
	limits := DefaultLimitsConfig()
	limits.QueryStoreAfter = model.Duration(time.Hour)
	overrides := validation.NewOverrides(limits, nil)

	sq := storeQueryable{m, overrides}

	require.False(t, sq.UseQueryable(now, "test", util.TimeToMillis(now.Add(-5*time.Minute)), util.TimeToMillis(now)))
	require.False(t, m.useQueryableCalled)

	require.False(t, sq.UseQueryable(now, "test", util.TimeToMillis(now.Add(-1*time.Hour).Add(time.Millisecond)), util.TimeToMillis(now)))
	require.False(t, m.useQueryableCalled)

	require.True(t, sq.UseQueryable(now, "test", util.TimeToMillis(now.Add(-1*time.Hour)), util.TimeToMillis(now)))
	require.True(t, m.useQueryableCalled) // storeQueryable wraps QueryableWithFilter, so it must call its UseQueryable method.
}

func TestConfig_Validate(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		setup    func(cfg *Config)
		expected error
	}{
		"should pass with default config": {
			setup: func(cfg *Config) {},
		},
		"should fail if invalid parquet queryable default block store": {
			setup: func(cfg *Config) {
				cfg.EnableParquetQueryable = true
				cfg.ParquetQueryableDefaultBlockStore = "none"
			},
			expected: errInvalidParquetQueryableDefaultBlockStore,
		},
		"should if if invalid series batch size": {
			setup: func(cfg *Config) {
				cfg.StoreGatewaySeriesBatchSize = -1
			},
			expected: errInvalidSeriesBatchSize,
		},
		"should pass when 0 series batch size": {
			setup: func(cfg *Config) {
				cfg.StoreGatewaySeriesBatchSize = 0
			},
			expected: nil,
		},
		"should pass with valid timeout classification config": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 58 * time.Second
				cfg.TimeoutClassificationEvalThreshold = 45 * time.Second
				cfg.Timeout = 2 * time.Minute
			},
		},
		"should fail with zero timeout classification deadline": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 0
				cfg.TimeoutClassificationEvalThreshold = 45 * time.Second
			},
			expected: errTimeoutClassificationDeadlineNotPositive,
		},
		"should fail with negative timeout classification eval threshold": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 58 * time.Second
				cfg.TimeoutClassificationEvalThreshold = -1 * time.Second
			},
			expected: errTimeoutClassificationEvalThresholdNotPositive,
		},
		"should fail when eval threshold exceeds deadline": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 30 * time.Second
				cfg.TimeoutClassificationEvalThreshold = 45 * time.Second
			},
			expected: errTimeoutClassificationEvalThresholdExceedsDeadline,
		},
		"should pass when eval threshold equals deadline": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 45 * time.Second
				cfg.TimeoutClassificationEvalThreshold = 45 * time.Second
				cfg.Timeout = 2 * time.Minute
			},
		},
		"should fail when deadline equals engine timeout": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 2 * time.Minute
				cfg.TimeoutClassificationEvalThreshold = 45 * time.Second
				cfg.Timeout = 2 * time.Minute
			},
			expected: errTimeoutClassificationDeadlineExceedsTimeout,
		},
		"should fail when deadline exceeds engine timeout": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = true
				cfg.TimeoutClassificationDeadline = 3 * time.Minute
				cfg.TimeoutClassificationEvalThreshold = 45 * time.Second
				cfg.Timeout = 2 * time.Minute
			},
			expected: errTimeoutClassificationDeadlineExceedsTimeout,
		},
		"should pass with timeout classification disabled even with invalid values": {
			setup: func(cfg *Config) {
				cfg.TimeoutClassificationEnabled = false
				cfg.TimeoutClassificationDeadline = 0
				cfg.TimeoutClassificationEvalThreshold = -1 * time.Second
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			cfg := &Config{}
			flagext.DefaultValues(cfg)
			testData.setup(cfg)

			assert.Equal(t, testData.expected, cfg.Validate(nil))
		})
	}
}

func Test_EnableExperimentalPromQLFunctions(t *testing.T) {
	cortexparser.Setup(true, true)
	defer cortexparser.Setup(false, false)

	// Verify experimental functions flag is set
	require.True(t, parser.EnableExperimentalFunctions)

	// double_exponential_smoothing function should exist
	doubleExponentialSmoothingFunc, ok := parser.Functions["double_exponential_smoothing"]
	require.True(t, ok)
	require.Equal(t, "double_exponential_smoothing", doubleExponentialSmoothingFunc.Name)
	require.True(t, parser.Functions["double_exponential_smoothing"].Experimental)

	// holt_winters should exist
	holtWintersFunc, ok := parser.Functions["holt_winters"]
	require.True(t, ok)
	require.Equal(t, "holt_winters", holtWintersFunc.Name)
	require.False(t, holtWintersFunc.Experimental)

	// holt_winters's Variadic, ReturnType, and ArgTypes are the same as the double_exponential_smoothing
	require.Equal(t, doubleExponentialSmoothingFunc.Variadic, holtWintersFunc.Variadic)
	require.Equal(t, doubleExponentialSmoothingFunc.ReturnType, holtWintersFunc.ReturnType)
	require.Equal(t, doubleExponentialSmoothingFunc.ArgTypes, holtWintersFunc.ArgTypes)

	// holt_winters function calls should exist
	_, ok = promql.FunctionCalls["holt_winters"]
	require.True(t, ok)

	// double_exponential_smoothing function calls should exist
	_, ok = promql.FunctionCalls["double_exponential_smoothing"]
	require.True(t, ok)
}

type mockQueryableWithFilter struct {
	useQueryableCalled bool
}

func (m *mockQueryableWithFilter) Querier(_, _ int64) (storage.Querier, error) {
	return nil, nil
}

func (m *mockQueryableWithFilter) UseQueryable(_ time.Time, _ string, _, _ int64) bool {
	m.useQueryableCalled = true
	return true
}

func TestQuerier_ProjectionHints(t *testing.T) {
	t.Parallel()
	start := time.Now().Add(-2 * time.Hour)
	end := time.Now()
	ctx := user.InjectOrgID(context.Background(), "0")

	tests := map[string]struct {
		honorProjectionHints      bool
		inputProjectionInclude    bool
		inputProjectionLabels     []string
		queryIngesters            bool // Whether ingesters should be queried
		expectedProjectionInclude bool
		expectedProjectionLabels  []string
	}{
		"projection preserved: honor enabled, projection included, not querying ingesters": {
			honorProjectionHints:      true,
			inputProjectionInclude:    true,
			inputProjectionLabels:     []string{"__name__", "job"},
			queryIngesters:            false,
			expectedProjectionInclude: true,
			expectedProjectionLabels:  []string{"__name__", "job"},
		},
		"projection reset: honor enabled, projection included, querying ingesters": {
			honorProjectionHints:      true,
			inputProjectionInclude:    true,
			inputProjectionLabels:     []string{"__name__", "job"},
			queryIngesters:            true,
			expectedProjectionInclude: false,
			expectedProjectionLabels:  nil,
		},
		"projection reset: honor enabled, projection not included": {
			honorProjectionHints:      true,
			inputProjectionInclude:    false,
			inputProjectionLabels:     []string{"__name__", "job"},
			queryIngesters:            false,
			expectedProjectionInclude: false,
			expectedProjectionLabels:  nil,
		},
		"projection reset: honor disabled, projection included, querying ingesters": {
			honorProjectionHints:      false,
			inputProjectionInclude:    true,
			inputProjectionLabels:     []string{"__name__", "job"},
			queryIngesters:            true,
			expectedProjectionInclude: false,
			expectedProjectionLabels:  nil,
		},
		"projection reset: honor disabled, projection included, not querying ingesters": {
			honorProjectionHints:      false,
			inputProjectionInclude:    true,
			inputProjectionLabels:     []string{"__name__", "job"},
			queryIngesters:            false,
			expectedProjectionInclude: false,
			expectedProjectionLabels:  nil,
		},
		"projection reset: honor disabled, projection not included": {
			honorProjectionHints:      false,
			inputProjectionInclude:    false,
			inputProjectionLabels:     []string{"__name__", "job"},
			queryIngesters:            false,
			expectedProjectionInclude: false,
			expectedProjectionLabels:  nil,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			flagext.DefaultValues(&cfg)
			cfg.ActiveQueryTrackerDir = ""
			cfg.HonorProjectionHints = testData.honorProjectionHints

			overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)

			// Create mock store
			chunkStore := &emptyChunkStore{}
			storeQueryable := &wrappedSampleAndChunkQueryable{
				QueryableWithFilter: UseAlwaysQueryable(NewMockStoreQueryable(chunkStore)),
			}

			// Create mock distributor
			distributor := &MockDistributor{}
			distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)

			// Create limits with default QueryIngestersWithin
			limits := DefaultLimitsConfig()
			testOverrides := validation.NewOverrides(limits, nil)

			// Create distributor queryable that can be controlled to be used or not
			var distributorQueryable QueryableWithFilter
			if testData.queryIngesters {
				// Ingesters will be queried
				distributorQueryable = newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, testOverrides, nil)
			} else {
				// Ingesters will not be queried (time range is too old)
				distributorQueryable = UseBeforeTimestampQueryable(
					newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, testOverrides, nil),
					start.Add(-1*time.Hour),
				)
			}

			wDistributorQueryable := &wrappedSampleAndChunkQueryable{QueryableWithFilter: distributorQueryable}

			queryable := NewQueryable(wDistributorQueryable, []QueryableWithFilter{storeQueryable}, cfg, overrides, nil, log.NewNopLogger(), nil)
			q, err := queryable.Querier(util.TimeToMillis(start), util.TimeToMillis(end))
			require.NoError(t, err)

			// Create select hints with projection
			hints := &storage.SelectHints{
				Start:             util.TimeToMillis(start),
				End:               util.TimeToMillis(end),
				ProjectionInclude: testData.inputProjectionInclude,
				ProjectionLabels:  testData.inputProjectionLabels,
			}

			matcher := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test")
			set := q.Select(ctx, false, hints, matcher)
			require.False(t, set.Next()) // Expected to be empty
			require.NoError(t, set.Err())

			// Check the projection hints received by the underlying querier(s)
			var receivedHints *storage.SelectHints
			for _, queryable := range append([]QueryableWithFilter{storeQueryable}, wDistributorQueryable) {
				wQueryable := queryable.(*wrappedSampleAndChunkQueryable)
				if wQueryable.UseQueryable(time.Now(), "0", util.TimeToMillis(start), util.TimeToMillis(end)) {
					require.Len(t, wQueryable.queriers, 1)
					require.Len(t, wQueryable.queriers[0].selectCallsArgs, 1)
					receivedHints = wQueryable.queriers[0].selectCallsArgs[0][1].(*storage.SelectHints)
					break
				}
			}

			require.NotNil(t, receivedHints, "should have received hints")
			assert.Equal(t, testData.expectedProjectionInclude, receivedHints.ProjectionInclude, "ProjectionInclude mismatch")
			assert.Equal(t, testData.expectedProjectionLabels, receivedHints.ProjectionLabels, "ProjectionLabels mismatch")
		})
	}
}

// projectingStoreGatewayClientMock mimics a parquet store gateway running with
// -blocks-storage.bucket-store.honor-projection-hints=true.
type projectingStoreGatewayClientMock struct {
	*storeGatewayClientMock
	series  labels.Labels
	samples []cortexpb.Sample
	blockID ulid.ULID
}

func (m *projectingStoreGatewayClientMock) Series(ctx context.Context, in *storepb.SeriesRequest, opts ...grpc.CallOption) (storegatewaypb.StoreGateway_SeriesClient, error) {
	lbls := m.series
	if in.QueryHints != nil && in.QueryHints.ProjectionInclude {
		b := labels.NewBuilder(labels.EmptyLabels())
		for _, name := range in.QueryHints.ProjectionLabels {
			b.Set(name, m.series.Get(name))
		}
		b.Set(schema.SeriesHashColumn, strconv.FormatUint(m.series.Hash(), 10))
		lbls = b.Labels()
	}
	m.mockedSeriesResponses = []*storepb.SeriesResponse{
		mockSeriesResponse(lbls, m.samples, nil, nil),
		mockHintsResponse(m.blockID),
	}
	return m.storeGatewayClientMock.Series(ctx, in, opts...)
}

// Ensures a projecting store gateway never returns projected series for a query that
// also hits ingesters, regardless of the querier's honor-projection-hints setting.
func TestQuerier_ProjectionHints_IngestersAndProjectingStoreGateway(t *testing.T) {
	t.Parallel()
	const userID = "user-1"
	end := time.Now()
	start := end.Add(-time.Hour)
	minT, maxT := util.TimeToMillis(start), util.TimeToMillis(end)
	block1 := ulid.MustNew(1, nil)

	seriesLabels := labels.FromStrings(labels.MetricName, "test", "job", "a", "instance", "i1")
	samples := []cortexpb.Sample{{TimestampMs: minT, Value: 1}, {TimestampMs: minT + 1000, Value: 2}}

	for _, honorProjectionHints := range []bool{true, false} {
		t.Run(fmt.Sprintf("querier honor-projection-hints=%t", honorProjectionHints), func(t *testing.T) {
			t.Parallel()
			var cfg Config
			flagext.DefaultValues(&cfg)
			cfg.ActiveQueryTrackerDir = ""
			cfg.HonorProjectionHints = honorProjectionHints

			// Ingesters hold the same samples, returned with the full label set.
			matrix := model.Matrix{{Metric: util.LabelsToMetric(seriesLabels)}}
			for _, s := range samples {
				matrix[0].Values = append(matrix[0].Values, model.SamplePair{Timestamp: model.Time(s.TimestampMs), Value: model.SampleValue(s.Value)})
			}
			ingesterQueryable := UseAlwaysQueryable(storage.QueryableFunc(func(_, _ int64) (storage.Querier, error) {
				return mockQuerier{matrix: matrix}, nil
			}))

			sgClient := &projectingStoreGatewayClientMock{
				storeGatewayClientMock: &storeGatewayClientMock{remoteAddr: "1.1.1.1"},
				series:                 seriesLabels,
				samples:                samples,
				blockID:                block1,
			}
			storeQueryable := UseAlwaysQueryable(storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
				// The block is parquet v2, so the blocks store querier keeps projection hints and only
				// the ingester check in the querier can reset them.
				blocks := bucketindex.Blocks{&bucketindex.Block{ID: block1, Parquet: &cortex_parquet.ConverterMarkMeta{Version: cortex_parquet.ParquetConverterMarkVersion2}}}
				finder := &blocksFinderMock{}
				finder.On("GetBlocks", mock.Anything, userID, mock.Anything, mock.Anything, mock.Anything).Return(blocks, map[ulid.ULID]*bucketindex.BlockDeletionMark(nil), nil)
				return &blocksStoreQuerier{
					minT:        mint,
					maxT:        maxt,
					finder:      finder,
					stores:      &blocksStoreSetMock{mockedResponses: []any{map[BlocksStoreClient][]ulid.ULID{sgClient: {block1}}}},
					consistency: NewBlocksConsistencyChecker(0, 0, log.NewNopLogger(), nil),
					logger:      log.NewNopLogger(),
					metrics:     newBlocksStoreQueryableMetrics(prometheus.NewPedanticRegistry()),
					limits:      &blocksStoreLimitsMock{},

					storeGatewayConsistencyCheckMaxAttempts: 1,
				}, nil
			}))

			overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)
			queryable := NewQueryable(ingesterQueryable, []QueryableWithFilter{storeQueryable}, cfg, overrides, nil, log.NewNopLogger(), nil)
			q, err := queryable.Querier(minT, maxT)
			require.NoError(t, err)

			// Hints as produced by the Thanos engine projection optimizer for `sum by (job) (test)`.
			hints := &storage.SelectHints{Start: minT, End: maxT, ProjectionInclude: true, ProjectionLabels: []string{"job"}}
			ctx := limiter.AddQueryLimiterToContext(user.InjectOrgID(context.Background(), userID), limiter.NewQueryLimiter(0, 0, 0, 0))
			set := q.Select(ctx, true, hints, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test"))

			var got []labels.Labels
			for set.Next() {
				got = append(got, set.At().Labels())
			}
			require.NoError(t, set.Err())

			// The same series is held by both ingesters and the store gateway, so it must be
			// merged into one; otherwise overlapping samples are counted twice by aggregations.
			assert.Equal(t, []labels.Labels{seriesLabels}, got)
		})
	}
}

func TestQuerier_ResourceBasedLimiter(t *testing.T) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	cfg.MaxQueryIntoFuture = 0

	limits := DefaultLimitsConfig()
	overrides := validation.NewOverrides(limits, nil)

	mockMonitor := &limiter.MockMonitor{
		CpuUtilization:  0.9,
		HeapUtilization: 0.9,
	}

	resourceLimits := map[resource.Type]float64{
		resource.CPU:  0.8,
		resource.Heap: 0.8,
	}

	resourceBasedLimiter, err := limiter.NewResourceBasedLimiter(mockMonitor, resourceLimits, nil, "querier")
	require.NoError(t, err)

	chunkStore := &errDistributor{}
	distributorQueryable := newDistributorQueryable(chunkStore, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, overrides, nil)

	reg := prometheus.NewPedanticRegistry()
	queryable := NewQueryable(distributorQueryable, nil, cfg, overrides, resourceBasedLimiter, log.NewNopLogger(), reg)

	ctx := user.InjectOrgID(context.Background(), "test")
	q, err := queryable.Querier(util.TimeToMillis(time.Now().Add(-1*time.Hour)), util.TimeToMillis(time.Now()))
	require.NoError(t, err)

	// Select should fail due to resource limit.
	ss := q.Select(ctx, true, &storage.SelectHints{Start: util.TimeToMillis(time.Now().Add(-1 * time.Hour)), End: util.TimeToMillis(time.Now())})
	require.Error(t, ss.Err())
	require.ErrorIs(t, ss.Err(), limiter.ErrResourceLimitReached)

	// LabelValues should fail due to resource limit.
	_, _, err = q.LabelValues(ctx, "__name__", nil)
	require.Error(t, err)
	require.ErrorIs(t, err, limiter.ErrResourceLimitReached)

	// LabelNames should fail due to resource limit.
	_, _, err = q.LabelNames(ctx, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, limiter.ErrResourceLimitReached)

	// Verify the rejected requests metric was incremented for all 3 rejected queries.
	err = promutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_querier_rejected_requests_total Total number of queries rejected by resource based throttling.
		# TYPE cortex_querier_rejected_requests_total counter
		cortex_querier_rejected_requests_total{reason="resource_utilization"} 3
	`), "cortex_querier_rejected_requests_total")
	require.NoError(t, err)
}

func TestQuerier_ResourceBasedLimiter_Nil(t *testing.T) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	cfg.MaxQueryIntoFuture = 0

	limits := DefaultLimitsConfig()
	overrides := validation.NewOverrides(limits, nil)

	distributor := &MockDistributor{}
	distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)
	distributor.On("LabelValuesForLabelNameStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)
	distributor.On("LabelNamesStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)

	distributorQueryable := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, overrides, nil)

	// nil resourceBasedLimiter should not block queries.
	queryable := NewQueryable(distributorQueryable, nil, cfg, overrides, nil, log.NewNopLogger(), nil)

	ctx := user.InjectOrgID(context.Background(), "test")
	q, err := queryable.Querier(util.TimeToMillis(time.Now().Add(-1*time.Hour)), util.TimeToMillis(time.Now()))
	require.NoError(t, err)

	ss := q.Select(ctx, true, &storage.SelectHints{Start: util.TimeToMillis(time.Now().Add(-1 * time.Hour)), End: util.TimeToMillis(time.Now())})
	require.NoError(t, ss.Err())

	_, _, err = q.LabelValues(ctx, "__name__", nil)
	require.NoError(t, err)

	_, _, err = q.LabelNames(ctx, nil)
	require.NoError(t, err)
}

func TestQuerier_SkipsVerticalShardThatCannotMatch(t *testing.T) {
	t.Parallel()
	const totalShards = 3
	start := time.Now().Add(-2 * time.Hour)
	end := time.Now()
	ctx := user.InjectOrgID(context.Background(), "0")

	tests := map[string]struct {
		matchers []*labels.Matcher
		// pinned is true when only one shard queries storage.
		pinned bool
	}{
		"pinned sharding label": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "up"),
				labels.MustNewMatcher(labels.MatchEqual, "cluster", "c1"),
			},
			pinned: true,
		},
		"regex literal on the sharding label": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "up"),
				labels.MustNewMatcher(labels.MatchRegexp, "cluster", "c1"),
			},
			pinned: true,
		},
		"regex that is not a set of literals on the sharding label": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "up"),
				labels.MustNewMatcher(labels.MatchRegexp, "cluster", "c.*"),
			},
		},
		"missing matcher on the sharding label": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "up"),
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			flagext.DefaultValues(&cfg)
			cfg.ActiveQueryTrackerDir = ""

			overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)
			distributor := &MockDistributor{}
			distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)

			queryingShards := 0
			for shard := range int64(totalShards) {
				storeQueryable := &wrappedSampleAndChunkQueryable{
					QueryableWithFilter: UseAlwaysQueryable(NewMockStoreQueryable(&emptyChunkStore{})),
				}
				distributorQueryable := &wrappedSampleAndChunkQueryable{
					QueryableWithFilter: newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, overrides, nil),
				}
				queryable := NewQueryable(distributorQueryable, []QueryableWithFilter{storeQueryable}, cfg, overrides, nil, log.NewNopLogger(), nil)
				q, err := queryable.Querier(util.TimeToMillis(start), util.TimeToMillis(end))
				require.NoError(t, err)

				shardInfo := &storepb.ShardInfo{TotalShards: totalShards, ShardIndex: shard, By: true, Labels: []string{"cluster"}}
				encoded, err := shardInfo.Marshal()
				require.NoError(t, err)
				matchers := append(append([]*labels.Matcher{}, testData.matchers...), labels.MustNewMatcher(labels.MatchEqual, querysharding.CortexShardByLabel, base64.StdEncoding.EncodeToString(encoded)))

				set := q.Select(ctx, false, &storage.SelectHints{Start: util.TimeToMillis(start), End: util.TimeToMillis(end)}, matchers...)
				require.False(t, set.Next())
				require.NoError(t, set.Err())

				calls := len(storeQueryable.queriers[0].selectCallsArgs) + len(distributorQueryable.queriers[0].selectCallsArgs)
				if calls > 0 {
					require.Equal(t, 2, calls, "both the ingesters and the store must be queried")
					queryingShards++
				}
			}

			if testData.pinned {
				require.Equal(t, 1, queryingShards)
			} else {
				require.Equal(t, totalShards, queryingShards)
			}
		})
	}
}

type tsdbQueryable struct {
	*tsdb.DB
}

func (q *tsdbQueryable) UseQueryable(_ time.Time, _ string, _, _ int64) bool {
	return true
}

func TestQuerier_LabelQueries_ExplicitStartZero(t *testing.T) {
	t.Parallel()

	var cfg Config
	flagext.DefaultValues(&cfg)
	cfg.ActiveQueryTrackerDir = ""

	limits := DefaultLimitsConfig()
	overrides := validation.NewOverrides(limits, nil)

	distributor := &MockDistributor{}
	distributor.On("LabelNamesStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{"__name__"}, nil)
	distributor.On("LabelValuesForLabelNameStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{"head_metric"}, nil)
	distributor.On("MetricsForLabelMatchersStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]labels.Labels{labels.FromStrings("__name__", "head_metric")}, nil)

	db, err := tsdb.Open(t.TempDir(), promslog.NewNopLogger(), nil, tsdb.DefaultOptions(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})

	app := db.Appender(context.Background())
	_, err = app.Append(0, labels.FromStrings("__name__", "store_metric", "store_label", "1"), 500, 1)
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	distributorQueryable := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, overrides, nil)
	queryable := NewQueryable(distributorQueryable, []QueryableWithFilter{&tsdbQueryable{DB: db}}, cfg, overrides, nil, log.NewNopLogger(), nil)
	ctx := user.InjectOrgID(context.Background(), "test")

	// Explicit start=0, end=1000 must still query stores (not fall into the omitted-start shortcut).
	q, err := queryable.Querier(0, 1000)
	require.NoError(t, err)

	names, _, err := q.LabelNames(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"__name__", "store_label"}, names)

	vals, _, err := q.LabelValues(ctx, "__name__", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"head_metric", "store_metric"}, vals)

	ss := q.Select(ctx, true, &storage.SelectHints{Func: "series", Start: 0, End: 1000}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
	var selected []string
	for ss.Next() {
		selected = append(selected, ss.At().Labels().Get(labels.MetricName))
	}
	require.NoError(t, ss.Err())
	assert.Equal(t, []string{"head_metric", "store_metric"}, selected)

	// Negative start (omitted start in Prometheus API) with max_query_lookback=0 still uses ingester-only path.
	qOmitted, err := queryable.Querier(-1, 1000)
	require.NoError(t, err)

	names, _, err = qOmitted.LabelNames(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"__name__"}, names)

	vals, _, err = qOmitted.LabelValues(ctx, "__name__", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"head_metric"}, vals)

	ssOmitted := qOmitted.Select(ctx, true, &storage.SelectHints{Func: "series", Start: -1, End: 1000}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
	var selectedOmitted []string
	for ssOmitted.Next() {
		selectedOmitted = append(selectedOmitted, ssOmitted.At().Labels().Get(labels.MetricName))
	}
	require.NoError(t, ssOmitted.Err())
	assert.Equal(t, []string{"head_metric"}, selectedOmitted)

	// Explicit start=0 with a bounded end must also enforce MaxQueryLength, whereas omitted start (-1) bypasses it.
	boundedLimits := DefaultLimitsConfig()
	boundedLimits.MaxQueryLength = model.Duration(500 * time.Millisecond)
	boundedOverrides := validation.NewOverrides(boundedLimits, nil)
	boundedQueryable := NewQueryable(distributorQueryable, []QueryableWithFilter{&tsdbQueryable{DB: db}}, cfg, boundedOverrides, nil, log.NewNopLogger(), nil)

	qBounded, err := boundedQueryable.Querier(0, 1000)
	require.NoError(t, err)
	_, _, err = qBounded.LabelNames(ctx, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the query time range exceeds the limit")
	_, _, err = qBounded.LabelValues(ctx, "__name__", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the query time range exceeds the limit")
	ssBounded := qBounded.Select(ctx, true, &storage.SelectHints{Func: "series", Start: 0, End: 1000}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
	require.False(t, ssBounded.Next())
	require.Error(t, ssBounded.Err())
	assert.Contains(t, ssBounded.Err().Error(), "the query time range exceeds the limit")

	qOmittedBounded, err := boundedQueryable.Querier(-1, 1000)
	require.NoError(t, err)
	names, _, err = qOmittedBounded.LabelNames(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"__name__"}, names)
	vals, _, err = qOmittedBounded.LabelValues(ctx, "__name__", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"head_metric"}, vals)
	ssOmittedBounded := qOmittedBounded.Select(ctx, true, &storage.SelectHints{Func: "series", Start: -1, End: 1000}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
	selectedOmitted = nil
	for ssOmittedBounded.Next() {
		selectedOmitted = append(selectedOmitted, ssOmittedBounded.At().Labels().Get(labels.MetricName))
	}
	require.NoError(t, ssOmittedBounded.Err())
	assert.Equal(t, []string{"head_metric"}, selectedOmitted)

	// Reusing the same *storage.SelectHints across multiple match[] calls (as Prometheus /api/v1/series does)
	// must not mutate Start from -1 to 0, both sequentially and concurrently.
	sharedHints := &storage.SelectHints{Func: "series", Start: -1, End: 1000}
	for range 2 {
		ssShared := qOmittedBounded.Select(ctx, true, sharedHints, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
		var selectedShared []string
		for ssShared.Next() {
			selectedShared = append(selectedShared, ssShared.At().Labels().Get(labels.MetricName))
		}
		require.NoError(t, ssShared.Err())
		assert.Equal(t, []string{"head_metric"}, selectedShared)
		assert.Equal(t, int64(-1), sharedHints.Start)
		assert.Equal(t, int64(1000), sharedHints.End)
	}

	const concurrentCalls = 4
	var wg sync.WaitGroup
	errs := make(chan error, concurrentCalls)
	results := make(chan []string, concurrentCalls)
	for range concurrentCalls {
		wg.Go(func() {
			ssConcurrent := qOmittedBounded.Select(ctx, true, sharedHints, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
			var got []string
			for ssConcurrent.Next() {
				got = append(got, ssConcurrent.At().Labels().Get(labels.MetricName))
			}
			errs <- ssConcurrent.Err()
			results <- got
		})
	}
	wg.Wait()
	close(errs)
	close(results)
	for err := range errs {
		require.NoError(t, err)
	}
	for got := range results {
		assert.Equal(t, []string{"head_metric"}, got)
	}
	assert.Equal(t, int64(-1), sharedHints.Start)
	assert.Equal(t, int64(1000), sharedHints.End)

	// LabelHints.Limit truncates merged results across ingester and store.
	namesLimited, _, err := q.LabelNames(ctx, &storage.LabelHints{Limit: 1})
	require.NoError(t, err)
	assert.Equal(t, []string{"__name__"}, namesLimited)

	valsLimited, _, err := q.LabelValues(ctx, "__name__", &storage.LabelHints{Limit: 1})
	require.NoError(t, err)
	assert.Equal(t, []string{"head_metric"}, valsLimited)

	// Single-querier path (QueryIngestersWithin filters out distributorQueryable for [0, 1000]).
	oldLimits := DefaultLimitsConfig()
	oldLimits.QueryIngestersWithin = model.Duration(time.Hour)
	oldOverrides := validation.NewOverrides(oldLimits, nil)
	oldDistributorQueryable := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, oldOverrides, nil)
	storeOnlyQueryable := NewQueryable(oldDistributorQueryable, []QueryableWithFilter{&tsdbQueryable{DB: db}}, cfg, oldOverrides, nil, log.NewNopLogger(), nil)
	qStoreOnly, err := storeOnlyQueryable.Querier(0, 1000)
	require.NoError(t, err)
	names, _, err = qStoreOnly.LabelNames(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"__name__", "store_label"}, names)
	vals, _, err = qStoreOnly.LabelValues(ctx, "__name__", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"store_metric"}, vals)
	ssStoreOnly := qStoreOnly.Select(ctx, true, &storage.SelectHints{Func: "series", Start: 0, End: 1000}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
	var selectedStoreOnly []string
	for ssStoreOnly.Next() {
		selectedStoreOnly = append(selectedStoreOnly, ssStoreOnly.At().Labels().Get(labels.MetricName))
	}
	require.NoError(t, ssStoreOnly.Err())
	assert.Equal(t, []string{"store_metric"}, selectedStoreOnly)

	// Omitted start (-1) with MaxQueryLookback > 0 advances mint > 0, so stores ARE queried.
	t.Run("omitted start with max_query_lookback queries stores", func(t *testing.T) {
		recentDB, err := tsdb.Open(t.TempDir(), promslog.NewNopLogger(), nil, tsdb.DefaultOptions(), nil)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, recentDB.Close())
		})

		recentTs := util.TimeToMillis(time.Now().Add(-10 * time.Minute))
		recentApp := recentDB.Appender(context.Background())
		_, err = recentApp.Append(0, labels.FromStrings("__name__", "recent_store_metric", "recent_store_label", "1"), recentTs, 1)
		require.NoError(t, err)
		require.NoError(t, recentApp.Commit())

		lookbackLimits := DefaultLimitsConfig()
		lookbackLimits.MaxQueryLookback = model.Duration(time.Hour)
		lookbackOverrides := validation.NewOverrides(lookbackLimits, nil)
		lookbackDistQ := newDistributorQueryable(distributor, cfg.IngesterLabelNamesWithMatchers, batch.NewChunkMergeIterator, nil, 1, lookbackOverrides, nil)
		lookbackQueryable := NewQueryable(lookbackDistQ, []QueryableWithFilter{&tsdbQueryable{DB: recentDB}}, cfg, lookbackOverrides, nil, log.NewNopLogger(), nil)

		qLookback, err := lookbackQueryable.Querier(-1, util.TimeToMillis(time.Now()))
		require.NoError(t, err)

		names, _, err := qLookback.LabelNames(ctx, nil)
		require.NoError(t, err)
		assert.Equal(t, []string{"__name__", "recent_store_label"}, names)

		vals, _, err := qLookback.LabelValues(ctx, "__name__", nil)
		require.NoError(t, err)
		assert.Equal(t, []string{"head_metric", "recent_store_metric"}, vals)

		ssLookback := qLookback.Select(ctx, true, &storage.SelectHints{Func: "series", Start: -1, End: util.TimeToMillis(time.Now())}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".*"))
		var selectedLookback []string
		for ssLookback.Next() {
			selectedLookback = append(selectedLookback, ssLookback.At().Labels().Get(labels.MetricName))
		}
		require.NoError(t, ssLookback.Err())
		assert.Equal(t, []string{"head_metric", "recent_store_metric"}, selectedLookback)
	})
}

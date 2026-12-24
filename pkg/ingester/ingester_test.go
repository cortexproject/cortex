package ingester

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tsdbutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/thanos/pkg/runutil"
	"github.com/thanos-io/thanos/pkg/shipper"
	storecache "github.com/thanos-io/thanos/pkg/store/cache"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/weaveworks/common/httpgrpc"
	"github.com/weaveworks/common/middleware"
	"github.com/weaveworks/common/user"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/cortexproject/cortex/pkg/chunk"
	"github.com/cortexproject/cortex/pkg/chunk/encoding"
	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/querier/batch"
	"github.com/cortexproject/cortex/pkg/querier/series"
	"github.com/cortexproject/cortex/pkg/ring"
	cortex_tsdb "github.com/cortexproject/cortex/pkg/storage/tsdb"
	"github.com/cortexproject/cortex/pkg/storage/tsdb/bucketindex"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/chunkcompat"
	"github.com/cortexproject/cortex/pkg/util/limiter"
	"github.com/cortexproject/cortex/pkg/util/resource"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
	"github.com/cortexproject/cortex/pkg/util/users"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

var (
	encodings = []encoding.Encoding{
		encoding.PrometheusXorChunk,
		encoding.PrometheusHistogramChunk,
		encoding.PrometheusFloatHistogramChunk,
	}
)

func runTestQuery(ctx context.Context, t *testing.T, ing *Ingester, ty labels.MatchType, n, v string) (model.Matrix, *client.QueryRequest, error) {
	return runTestQueryTimes(ctx, t, ing, ty, n, v, model.Earliest, model.Latest)
}

func runTestQueryTimes(ctx context.Context, t *testing.T, ing *Ingester, ty labels.MatchType, n, v string, start, end model.Time) (model.Matrix, *client.QueryRequest, error) {
	matcher, err := labels.NewMatcher(ty, n, v)
	if err != nil {
		return nil, nil, err
	}
	req, err := client.ToQueryRequest(start, end, []*labels.Matcher{matcher})
	if err != nil {
		return nil, nil, err
	}
	s := &mockQueryStreamServer{ctx: ctx}
	err = ing.QueryStream(req, s)
	if err != nil {
		return nil, nil, err
	}
	set, err := seriesSetFromResponseStream(s)
	if err != nil {
		return nil, nil, err
	}
	res, err := client.MatrixFromSeriesSet(set)
	sort.Sort(res)
	return res, req, err
}

func seriesSetFromResponseStream(s *mockQueryStreamServer) (storage.SeriesSet, error) {
	serieses := make([]storage.Series, 0, len(s.series))

	for _, result := range s.series {
		ls := cortexpb.FromLabelAdaptersToLabels(result.Labels)

		chunks, err := chunkcompat.FromChunks(ls, result.Chunks)
		if err != nil {
			return nil, err
		}

		serieses = append(serieses, &storage.SeriesEntry{
			Lset: ls,
			SampleIteratorFn: func(it chunkenc.Iterator) chunkenc.Iterator {
				return batch.NewChunkMergeIterator(it, chunks, math.MinInt64, math.MaxInt64)
			},
		})
	}
	set := series.NewConcreteSeriesSet(false, serieses)
	return set, nil
}

func TestMatcherCache(t *testing.T) {
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	userID := "1"
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})
	registry := prometheus.NewRegistry()

	dir := t.TempDir()
	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))
	cfg := defaultIngesterTestConfig(t)
	cfg.MatchersCacheMaxItems = 50
	ing, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, blocksDir, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))

	defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return ing.lifecycler.GetState()
	})
	ctx := user.InjectOrgID(context.Background(), userID)
	// Lets have 1 key evicted
	numberOfDifferentMatchers := cfg.MatchersCacheMaxItems + 1
	callPerMatcher := 10
	for j := range numberOfDifferentMatchers {
		for range callPerMatcher {
			s := &mockQueryStreamServer{ctx: ctx}
			err = ing.QueryStream(&client.QueryRequest{
				StartTimestampMs: math.MinInt64,
				EndTimestampMs:   math.MaxInt64,
				Matchers:         []*client.LabelMatcher{{Type: client.REGEX_MATCH, Name: labels.MetricName, Value: fmt.Sprintf("%d", j)}},
			}, s)
			require.NoError(t, err)
		}
	}

	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(fmt.Sprintf(`
				# HELP cortex_ingester_matchers_cache_evicted_total Total number of items evicted from the cache
				# TYPE cortex_ingester_matchers_cache_evicted_total counter
				cortex_ingester_matchers_cache_evicted_total 1
				# HELP cortex_ingester_matchers_cache_hits_total Total number of cache hits for series matchers
				# TYPE cortex_ingester_matchers_cache_hits_total counter
				cortex_ingester_matchers_cache_hits_total %v
				# HELP cortex_ingester_matchers_cache_items Total number of cached items
				# TYPE cortex_ingester_matchers_cache_items gauge
				cortex_ingester_matchers_cache_items %v
				# HELP cortex_ingester_matchers_cache_max_items Maximum number of items that can be cached
				# TYPE cortex_ingester_matchers_cache_max_items gauge
				cortex_ingester_matchers_cache_max_items 50
				# HELP cortex_ingester_matchers_cache_requests_total Total number of cache requests for series matchers
				# TYPE cortex_ingester_matchers_cache_requests_total counter
				cortex_ingester_matchers_cache_requests_total %v
	`, callPerMatcher*numberOfDifferentMatchers-numberOfDifferentMatchers, cfg.MatchersCacheMaxItems, callPerMatcher*numberOfDifferentMatchers)), "ingester_matchers_cache_requests_total", "ingester_matchers_cache_hits_total", "ingester_matchers_cache_items", "ingester_matchers_cache_max_items", "ingester_matchers_cache_evicted_total"))
}

func TestIngesterDeletionRace(t *testing.T) {
	registry := prometheus.NewRegistry()
	limits := defaultLimitsTestConfig()
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.PostingsCache = cortex_tsdb.TSDBPostingsCacheConfig{
		Head: cortex_tsdb.PostingsCacheConfig{
			Enabled:  true,
			Ttl:      time.Hour,
			MaxBytes: 1024 * 1024 * 1024,
		},
		Blocks: cortex_tsdb.PostingsCacheConfig{
			Enabled:  true,
			Ttl:      time.Hour,
			MaxBytes: 1024 * 1024 * 1024,
		},
	}

	dir := t.TempDir()
	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	ing, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, blocksDir, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
	defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck
	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return ing.lifecycler.GetState()
	})

	numberOfTenants := 50
	wg := sync.WaitGroup{}
	wg.Add(numberOfTenants)

	for i := range numberOfTenants {
		go func() {
			defer wg.Done()
			u := fmt.Sprintf("userId_%v", i)
			ctx := user.InjectOrgID(context.Background(), u)
			samples := []cortexpb.Sample{{Value: 2, TimestampMs: 10}}
			_, err := ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels.FromStrings(labels.MetricName, "name")}, samples, nil, nil, cortexpb.API))
			require.NoError(t, err)
			db, _ := ing.getTSDB(u)
			db.postingCache = &wrappedExpandedPostingsCache{ExpandedPostingsCache: db.postingCache, purgeDelay: 10 * time.Millisecond}
			db.deletionMarkFound.Store(true) // lets force close the tenant
		}()
	}

	wg.Wait()

	ctx := t.Context()

	wg.Add(1)
	go func() {
		wg.Done()
		ing.expirePostingsCache(ctx) //nolint:errcheck
	}()

	go func() {
		wg.Wait()                            // make sure we clean after we started the purge go routine
		ing.closeAndDeleteIdleUserTSDBs(ctx) //nolint:errcheck
	}()

	test.Poll(t, 5*time.Second, 0, func() any {
		return len(ing.getTSDBUsers())
	})
}

// The per-labelset backfill scans the head index, so it must not hold the TSDB state lock:
// a state change waiting behind it would block the tenant's pushes and queries.
func TestIngester_UpdateActiveSeriesBackfillsLabelSetsWithoutStateLock(t *testing.T) {
	limits := defaultLimitsTestConfig()
	limits.LimitsPerLabelSet = []validation.LimitsPerLabelSet{
		{LabelSet: labels.FromStrings("label1", "value1"), Limits: validation.LimitsPerLabelSetEntry{MaxSeries: 10}},
	}
	b, err := json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})

	r := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, tenantLimits, "", r)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
	})
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)
	req, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test", "label1", "value1"), 1, util.TimeToMillis(time.Now()))
	_, err = i.Push(ctx, req)
	require.NoError(t, err)

	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	limitHash := db.limiter.limits.LimitsPerLabelSet(userID)[0].Hash
	shard := db.labelSetCounter.shards[util.HashFP(model.Fingerprint(limitHash))%numMetricCounterShards]
	tracked := func() bool {
		shard.RLock()
		defer shard.RUnlock()
		_, ok := shard.valuesCounter[limitHash]
		return ok
	}
	untrack := func() {
		shard.Lock()
		delete(shard.valuesCounter, limitHash)
		shard.Unlock()
	}

	// Hold the state write lock, as a pending state change would, and check the backfill still runs.
	untrack()
	db.stateMtx.Lock()
	done := make(chan struct{})
	go func() {
		i.updateActiveSeries(context.Background())
		close(done)
	}()
	backfilled := assert.Eventually(t, tracked, 5*time.Second, 10*time.Millisecond, "labelset backfill waited for the TSDB state lock")
	db.stateMtx.Unlock()
	<-done
	require.True(t, backfilled)
	require.Equal(t, 1.0, testutil.ToFloat64(i.metrics.usagePerLabelSet.WithLabelValues(userID, "max_series", `{label1="value1"}`)))

	// A closed TSDB gets no labelset gauges back.
	untrack()
	ok, _ := db.casState(active, closed)
	require.True(t, ok)
	t.Cleanup(func() { db.casState(closed, active) })
	i.metrics.deletePerUserMetrics(userID)
	i.updateActiveSeries(context.Background())
	require.True(t, tracked())
	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(""), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))
}

func TestIngesterPerLabelsetLimitExceeded(t *testing.T) {
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	userID := "1"
	registry := prometheus.NewRegistry()

	limits.LimitsPerLabelSet = []validation.LimitsPerLabelSet{
		{
			LabelSet: labels.FromMap(map[string]string{
				"label1": "value1",
			}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 3,
			},
		},
		{
			LabelSet: labels.FromMap(map[string]string{
				"label2": "value2",
			}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 2,
			},
		},
	}
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})

	b, err := json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))

	dir := t.TempDir()
	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	ing, err := prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, tenantLimits, blocksDir, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return ing.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)
	samples := []cortexpb.Sample{{Value: 2, TimestampMs: 10}}

	// Create first series within the limits
	for _, set := range limits.LimitsPerLabelSet {
		lbls := []string{labels.MetricName, "metric_name"}
		set.LabelSet.Range(func(l labels.Label) {
			lbls = append(lbls, l.Name, l.Value)
		})
		for i := 0; i < set.Limits.MaxSeries; i++ {
			_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
				[]labels.Labels{labels.FromStrings(append(lbls, "extraLabel", fmt.Sprintf("extraValue%v", i))...)}, samples, nil, nil, cortexpb.API))
			require.NoError(t, err)
		}
	}

	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	// Should impose limits
	for _, set := range limits.LimitsPerLabelSet {
		lbls := []string{labels.MetricName, "metric_name"}
		set.LabelSet.Range(func(l labels.Label) {
			lbls = append(lbls, l.Name, l.Value)
		})
		_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
			[]labels.Labels{labels.FromStrings(append(lbls, "newLabel", "newValue")...)}, samples, nil, nil, cortexpb.API))
		httpResp, ok := httpgrpc.HTTPResponseFromError(err)
		require.True(t, ok, "returned error is not an httpgrpc response")
		assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
		require.ErrorContains(t, err, set.Id)
	}

	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_discarded_samples_per_labelset_total The total number of samples that were discarded for each labelset.
				# TYPE cortex_discarded_samples_per_labelset_total counter
				cortex_discarded_samples_per_labelset_total{labelset="{label1=\"value1\"}",reason="per_labelset_series_limit",user="1"} 1
				cortex_discarded_samples_per_labelset_total{labelset="{label2=\"value2\"}",reason="per_labelset_series_limit",user="1"} 1
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="per_labelset_series_limit",user="1"} 2
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset", "cortex_discarded_samples_total", "cortex_discarded_samples_per_labelset_total"))

	// Should apply composite limits
	limits.LimitsPerLabelSet = append(limits.LimitsPerLabelSet,
		validation.LimitsPerLabelSet{LabelSet: labels.FromMap(map[string]string{
			"comp1": "compValue1",
		}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 10,
			},
		},
		validation.LimitsPerLabelSet{LabelSet: labels.FromMap(map[string]string{
			"comp2": "compValue2",
		}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 10,
			},
		},
		validation.LimitsPerLabelSet{LabelSet: labels.FromMap(map[string]string{
			"comp1": "compValue1",
			"comp2": "compValue2",
		}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 2,
			},
		},
	)

	b, err = json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))
	tenantLimits.setLimits(userID, &limits)

	// Should backfill
	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_discarded_samples_per_labelset_total The total number of samples that were discarded for each labelset.
				# TYPE cortex_discarded_samples_per_labelset_total counter
				cortex_discarded_samples_per_labelset_total{labelset="{label1=\"value1\"}",reason="per_labelset_series_limit",user="1"} 1
				cortex_discarded_samples_per_labelset_total{labelset="{label2=\"value2\"}",reason="per_labelset_series_limit",user="1"} 1
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="per_labelset_series_limit",user="1"} 2
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 0
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 0
				cortex_ingester_usage_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 0
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset", "cortex_discarded_samples_total", "cortex_discarded_samples_per_labelset_total"))

	// Adding 5 metrics with only 1 label
	for i := range 5 {
		lbls := []string{labels.MetricName, "metric_name", "comp1", "compValue1"}
		_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
			[]labels.Labels{labels.FromStrings(append(lbls, "extraLabel", fmt.Sprintf("extraValue%v", i))...)}, samples, nil, nil, cortexpb.API))
		require.NoError(t, err)
	}

	// Adding 2 metrics with both labels (still below the limit)
	lbls := []string{labels.MetricName, "metric_name", "comp1", "compValue1", "comp2", "compValue2"}
	for i := range 2 {
		_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
			[]labels.Labels{labels.FromStrings(append(lbls, "extraLabel", fmt.Sprintf("extraValue%v", i))...)}, samples, nil, nil, cortexpb.API))
		require.NoError(t, err)
	}

	// Now we should hit the limit as we already have 2 metrics with comp1=compValue1, comp2=compValue2
	_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
		[]labels.Labels{labels.FromStrings(append(lbls, "newLabel", "newValue")...)}, samples, nil, nil, cortexpb.API))
	httpResp, ok := httpgrpc.HTTPResponseFromError(err)
	require.True(t, ok, "returned error is not an httpgrpc response")
	assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
	require.ErrorContains(t, err, labels.FromStrings("comp1", "compValue1", "comp2", "compValue2").String())

	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_discarded_samples_per_labelset_total The total number of samples that were discarded for each labelset.
				# TYPE cortex_discarded_samples_per_labelset_total counter
				cortex_discarded_samples_per_labelset_total{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",reason="per_labelset_series_limit",user="1"} 1
				cortex_discarded_samples_per_labelset_total{labelset="{comp1=\"compValue1\"}",reason="per_labelset_series_limit",user="1"} 1
				cortex_discarded_samples_per_labelset_total{labelset="{comp2=\"compValue2\"}",reason="per_labelset_series_limit",user="1"} 1
				cortex_discarded_samples_per_labelset_total{labelset="{label1=\"value1\"}",reason="per_labelset_series_limit",user="1"} 1
				cortex_discarded_samples_per_labelset_total{labelset="{label2=\"value2\"}",reason="per_labelset_series_limit",user="1"} 1
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="per_labelset_series_limit",user="1"} 3
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 7
				cortex_ingester_usage_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 2
		`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset", "cortex_discarded_samples_total", "cortex_discarded_samples_per_labelset_total"))

	// Should bootstrap and apply limits when configuration change
	limits.LimitsPerLabelSet = append(limits.LimitsPerLabelSet,
		validation.LimitsPerLabelSet{LabelSet: labels.FromMap(map[string]string{
			labels.MetricName: "metric_name",
			"comp2":           "compValue2",
		}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 3, // we already have 2 so we need to allow 1 more
			},
		},
	)

	b, err = json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))
	tenantLimits.setLimits(userID, &limits)

	lbls = []string{labels.MetricName, "metric_name", "comp2", "compValue2"}
	_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
		[]labels.Labels{labels.FromStrings(append(lbls, "extraLabel", "extraValueUpdate")...)}, samples, nil, nil, cortexpb.API))
	require.NoError(t, err)

	_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
		[]labels.Labels{labels.FromStrings(append(lbls, "extraLabel", "extraValueUpdate2")...)}, samples, nil, nil, cortexpb.API))
	httpResp, ok = httpgrpc.HTTPResponseFromError(err)
	require.True(t, ok, "returned error is not an httpgrpc response")
	assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
	require.ErrorContains(t, err, labels.FromStrings(lbls...).String())

	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{__name__=\"metric_name\", comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{__name__=\"metric_name\", comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 7
				cortex_ingester_usage_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 3
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	// Add default partition -> no label set configured working as a fallback when a series
	// doesn't match any existing label set limit.
	emptyLabels := labels.EmptyLabels()
	defaultPartitionLimits := validation.LimitsPerLabelSet{LabelSet: emptyLabels,
		Limits: validation.LimitsPerLabelSetEntry{
			MaxSeries: 2,
		},
	}
	limits.LimitsPerLabelSet = append(limits.LimitsPerLabelSet, defaultPartitionLimits)
	b, err = json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))
	tenantLimits.setLimits(userID, &limits)

	lbls = []string{labels.MetricName, "test_default"}
	for i := range 2 {
		_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
			[]labels.Labels{labels.FromStrings(append(lbls, "series", strconv.Itoa(i))...)}, samples, nil, nil, cortexpb.API))
		require.NoError(t, err)
	}

	// Max series limit for default partition is 2 so 1 more series will be throttled.
	_, err = ing.Push(ctx, cortexpb.ToWriteRequest(
		[]labels.Labels{labels.FromStrings(append(lbls, "extraLabel", "extraValueUpdate2")...)}, samples, nil, nil, cortexpb.API))
	httpResp, ok = httpgrpc.HTTPResponseFromError(err)
	require.True(t, ok, "returned error is not an httpgrpc response")
	assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
	require.ErrorContains(t, err, emptyLabels.String())

	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{__name__=\"metric_name\", comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{__name__=\"metric_name\", comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 7
				cortex_ingester_usage_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{}",limit="max_series",user="1"} 2
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	// Add a new label set limit.
	limits.LimitsPerLabelSet = append(limits.LimitsPerLabelSet,
		validation.LimitsPerLabelSet{LabelSet: labels.FromMap(map[string]string{
			"series": "0",
		}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 3,
			},
		},
	)
	b, err = json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))
	tenantLimits.setLimits(userID, &limits)
	ing.updateActiveSeries(ctx)
	// Default partition usage reduced from 2 to 1 as one series in default partition
	// now counted into the new partition.
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{__name__=\"metric_name\", comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 10
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{series=\"0\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{__name__=\"metric_name\", comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\", comp2=\"compValue2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{comp1=\"compValue1\"}",limit="max_series",user="1"} 7
				cortex_ingester_usage_per_labelset{labelset="{comp2=\"compValue2\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{series=\"0\"}",limit="max_series",user="1"} 1
				cortex_ingester_usage_per_labelset{labelset="{}",limit="max_series",user="1"} 1
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	// Should remove metrics when the limits is removed, keep default partition limit
	limits.LimitsPerLabelSet = limits.LimitsPerLabelSet[:2]
	limits.LimitsPerLabelSet = append(limits.LimitsPerLabelSet, defaultPartitionLimits)
	b, err = json.Marshal(limits)
	require.NoError(t, err)
	require.NoError(t, limits.UnmarshalJSON(b))
	tenantLimits.setLimits(userID, &limits)
	ing.updateActiveSeries(ctx)
	// Default partition usage increased from 2 to 10 as some existing partitions got removed.
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{}",limit="max_series",user="1"} 10
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	// Should persist between restarts
	services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck
	registry = prometheus.NewRegistry()
	ing, err = prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, tenantLimits, blocksDir, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
	ing.updateActiveSeries(ctx)
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(`
				# HELP cortex_ingester_limits_per_labelset Limits per user and labelset.
				# TYPE cortex_ingester_limits_per_labelset gauge
				cortex_ingester_limits_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_limits_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_limits_per_labelset{labelset="{}",limit="max_series",user="1"} 2
				# HELP cortex_ingester_usage_per_labelset Current usage per user and labelset.
				# TYPE cortex_ingester_usage_per_labelset gauge
				cortex_ingester_usage_per_labelset{labelset="{label1=\"value1\"}",limit="max_series",user="1"} 3
				cortex_ingester_usage_per_labelset{labelset="{label2=\"value2\"}",limit="max_series",user="1"} 2
				cortex_ingester_usage_per_labelset{labelset="{}",limit="max_series",user="1"} 10
	`), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	// Force set tenant to be deleted.
	db, _ := ing.getTSDB(userID)
	db.deletionMarkFound.Store(true)
	require.Equal(t, tsdbTenantMarkedForDeletion, ing.closeAndDeleteUserTSDBIfIdle(userID, 0))
	// LabelSet metrics cleaned up.
	require.NoError(t, testutil.GatherAndCompare(registry, bytes.NewBufferString(``), "cortex_ingester_usage_per_labelset", "cortex_ingester_limits_per_labelset"))

	services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

}

func TestPushRace(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	l := defaultLimitsTestConfig()
	l.EnableNativeHistograms = true
	cfg.LabelsStringInterningEnabled = true
	cfg.LifecyclerConfig.JoinAfter = 0

	l.LimitsPerLabelSet = []validation.LimitsPerLabelSet{
		{
			LabelSet: labels.FromMap(map[string]string{
				labels.MetricName: "foo",
			}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 10e10,
			},
		},
		{
			// Default partition.
			LabelSet: labels.EmptyLabels(),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 10e10,
			},
		},
	}

	dir := t.TempDir()
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	ing, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, l, nil, blocksDir, prometheus.NewRegistry())
	require.NoError(t, err)
	defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return ing.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)
	sample1 := cortexpb.Sample{
		TimestampMs: 0,
		Value:       1,
	}

	concurrentRequest := 100
	numberOfSeries := 100
	wg := sync.WaitGroup{}
	wg.Add(numberOfSeries * concurrentRequest)
	for k := range numberOfSeries {
		for range concurrentRequest {
			go func() {
				defer wg.Done()
				_, err := ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels.FromStrings(labels.MetricName, "foo", "userId", userID, "k", strconv.Itoa(k))}, []cortexpb.Sample{sample1}, nil, nil, cortexpb.API))
				require.NoError(t, err)

				// Go to default partition.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels.FromStrings(labels.MetricName, "bar", "userId", userID, "k", strconv.Itoa(k))}, []cortexpb.Sample{sample1}, nil, nil, cortexpb.API))
				require.NoError(t, err)
			}()
		}
	}

	wg.Wait()

	db, _ := ing.getTSDB(userID)
	ir, err := db.db.Head().Index()
	require.NoError(t, err)

	p, err := ir.Postings(ctx, "", "")
	require.NoError(t, err)
	p = ir.SortedPostings(p)
	total := 0
	var builder labels.ScratchBuilder

	for p.Next() {
		total++
		err = ir.Series(p.At(), &builder, nil)
		require.NoError(t, err)
		lbls := builder.Labels()
		require.True(t, lbls.Get(labels.MetricName) == "foo" || lbls.Get(labels.MetricName) == "bar")
		require.Equal(t, "1", lbls.Get("userId"))
		require.NotEmpty(t, lbls.Get("k"))
		builder.Reset()
	}
	require.Equal(t, 2*numberOfSeries, total)
	require.Equal(t, uint64(2*numberOfSeries), db.Head().NumSeries())
}

func TestIngesterUserLimitExceeded(t *testing.T) {
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.MaxLocalSeriesPerUser = 1
	limits.MaxLocalNativeHistogramSeriesPerUser = 1
	limits.MaxLocalMetricsWithMetadataPerUser = 1

	userID := "1"
	// Series
	labels1 := labels.FromStrings(labels.MetricName, "testmetric", "foo", "bar")
	sample1 := cortexpb.Sample{
		TimestampMs: 0,
		Value:       1,
	}
	sample2 := cortexpb.Sample{
		TimestampMs: 1,
		Value:       2,
	}
	labels3 := labels.FromStrings(labels.MetricName, "testmetric", "foo", "biz")
	sample3 := cortexpb.Sample{
		TimestampMs: 1,
		Value:       3,
	}
	// Metadata
	metadata1 := &cortexpb.MetricMetadata{MetricFamilyName: "testmetric", Help: "a help for testmetric", Type: cortexpb.COUNTER}
	metadata2 := &cortexpb.MetricMetadata{MetricFamilyName: "testmetric2", Help: "a help for testmetric2", Type: cortexpb.COUNTER}

	dir := t.TempDir()

	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	blocksIngesterGenerator := func(reg prometheus.Registerer) *Ingester {
		ing, err := prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, nil, blocksDir, reg)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
		// Wait until it's ACTIVE
		test.Poll(t, time.Second, ring.ACTIVE, func() any {
			return ing.lifecycler.GetState()
		})

		return ing
	}

	tests := []string{"blocks"}
	for i, ingGenerator := range []func(reg prometheus.Registerer) *Ingester{blocksIngesterGenerator} {
		t.Run(tests[i], func(t *testing.T) {
			reg := prometheus.NewRegistry()
			ing := ingGenerator(reg)

			// Append only one series and one metadata first, expect no error.
			ctx := user.InjectOrgID(context.Background(), userID)
			_, err := ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels1}, []cortexpb.Sample{sample1}, []*cortexpb.MetricMetadata{metadata1}, nil, cortexpb.API))
			require.NoError(t, err)

			testLimits := func(reg prometheus.Gatherer) {
				// Append to two series, expect series-exceeded error.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels1, labels3}, []cortexpb.Sample{sample2, sample3}, nil, nil, cortexpb.API))
				httpResp, ok := httpgrpc.HTTPResponseFromError(err)
				require.True(t, ok, "returned error is not an httpgrpc response")
				assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
				assert.Equal(t, wrapWithUser(makeLimitError(perUserSeriesLimit, ing.limiter.FormatError(userID, errMaxSeriesPerUserLimitExceeded, labels1)), userID).Error(), string(httpResp.Body))

				// Append two metadata, expect no error since metadata is a best effort approach.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest(nil, nil, []*cortexpb.MetricMetadata{metadata1, metadata2}, nil, cortexpb.API))
				require.NoError(t, err)

				// Read samples back via ingester queries.
				res, _, err := runTestQuery(ctx, t, ing, labels.MatchEqual, model.MetricNameLabel, "testmetric")
				require.NoError(t, err)

				expected := model.Matrix{
					{
						Metric: cortexpb.FromLabelAdaptersToMetric(cortexpb.FromLabelsToLabelAdapters(labels1)),
						Values: []model.SamplePair{
							{
								Timestamp: model.Time(sample1.TimestampMs),
								Value:     model.SampleValue(sample1.Value),
							},
							{
								Timestamp: model.Time(sample2.TimestampMs),
								Value:     model.SampleValue(sample2.Value),
							},
						},
					},
				}

				// Verify samples
				require.Equal(t, expected, res)

				// Verify metadata
				m, err := ing.MetricsMetadata(ctx, &client.MetricsMetadataRequest{Limit: -1, LimitPerMetric: -1, Metric: ""})
				require.NoError(t, err)
				assert.Equal(t, []*cortexpb.MetricMetadata{metadata1}, m.Metadata)

				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="per_user_series_limit",user="1"} 1
	`), "cortex_discarded_samples_total"))
			}

			testLimits(reg)

			// Limits should hold after restart.
			services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck
			// Use new registry to prevent metrics registration panic.
			reg = prometheus.NewRegistry()
			ing = ingGenerator(reg)
			defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

			testLimits(reg)
		})
	}

}

func TestIngesterUserLimitExceededForNativeHistogram(t *testing.T) {
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.MaxLocalNativeHistogramSeriesPerUser = 1
	limits.MaxLocalSeriesPerUser = 2
	limits.MaxLocalMetricsWithMetadataPerUser = 1

	userID := "1"
	// Series
	labels1 := labels.FromStrings(labels.MetricName, "testmetric", "foo", "bar")
	labels3 := labels.FromStrings(labels.MetricName, "testmetric", "foo", "biz")
	sampleNativeHistogram1 := cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(0, tsdbutil.GenerateTestHistogram(1)))
	sampleNativeHistogram2 := cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1, tsdbutil.GenerateTestHistogram(2)))
	sampleNativeHistogram3 := cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(0, tsdbutil.GenerateTestHistogram(3)))

	// Metadata
	metadata1 := &cortexpb.MetricMetadata{MetricFamilyName: "testmetric", Help: "a help for testmetric", Type: cortexpb.COUNTER}
	metadata2 := &cortexpb.MetricMetadata{MetricFamilyName: "testmetric2", Help: "a help for testmetric2", Type: cortexpb.COUNTER}

	dir := t.TempDir()

	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	blocksIngesterGenerator := func(reg prometheus.Registerer) *Ingester {
		ing, err := prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, nil, blocksDir, reg)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
		// Wait until it's ACTIVE
		test.Poll(t, time.Second, ring.ACTIVE, func() any {
			return ing.lifecycler.GetState()
		})

		return ing
	}

	tests := []string{"blocks"}
	for i, ingGenerator := range []func(reg prometheus.Registerer) *Ingester{blocksIngesterGenerator} {
		t.Run(tests[i], func(t *testing.T) {
			reg := prometheus.NewRegistry()
			ing := ingGenerator(reg)

			// Append only one series and one metadata first, expect no error.
			ctx := user.InjectOrgID(context.Background(), userID)
			_, err := ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels1}, nil, []*cortexpb.MetricMetadata{metadata1}, []cortexpb.WrappedHistogram{sampleNativeHistogram1}, cortexpb.API))
			require.NoError(t, err)

			testLimits := func(reg prometheus.Gatherer) {
				// Append to two series, expect series-exceeded error.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels1, labels3}, nil, nil, []cortexpb.WrappedHistogram{sampleNativeHistogram2, sampleNativeHistogram3}, cortexpb.API))
				httpResp, ok := httpgrpc.HTTPResponseFromError(err)
				require.True(t, ok, "returned error is not an httpgrpc response")
				assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
				assert.Equal(t, wrapWithUser(makeLimitError(perUserNativeHistogramSeriesLimit, ing.limiter.FormatError(userID, errMaxNativeHistogramSeriesPerUserLimitExceeded, labels1)), userID).Error(), string(httpResp.Body))

				// Append two metadata, expect no error since metadata is a best effort approach.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest(nil, nil, []*cortexpb.MetricMetadata{metadata1, metadata2}, nil, cortexpb.API))
				require.NoError(t, err)

				// Read samples back via ingester queries.
				res, _, err := runTestQuery(ctx, t, ing, labels.MatchEqual, model.MetricNameLabel, "testmetric")
				require.NoError(t, err)
				require.NotNil(t, res)

				// Verify metadata
				m, err := ing.MetricsMetadata(ctx, &client.MetricsMetadataRequest{Limit: -1, LimitPerMetric: -1, Metric: ""})
				require.NoError(t, err)
				assert.Equal(t, []*cortexpb.MetricMetadata{metadata1}, m.Metadata)
			}

			testLimits(reg)

			// Limits should hold after restart.
			services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck
			// Use new registry to prevent metrics registration panic.
			reg = prometheus.NewRegistry()
			ing = ingGenerator(reg)
			defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

			testLimits(reg)
		})
	}

}

func benchmarkData(nSeries int) (allLabels []labels.Labels, allSamples []cortexpb.Sample) {
	for j := range nSeries {
		lbls := chunk.BenchmarkLabels.Copy()

		builder := labels.NewBuilder(labels.EmptyLabels())
		lbls.Range(func(l labels.Label) {
			val := l.Value
			if l.Name == "cpu" {
				val = fmt.Sprintf("cpu%02d", j)
			}

			builder.Set(l.Name, val)
		})

		allLabels = append(allLabels, builder.Labels())
		allSamples = append(allSamples, cortexpb.Sample{TimestampMs: 0, Value: float64(j)})
	}
	return
}

func TestIngesterMetricLimitExceeded(t *testing.T) {
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.MaxLocalSeriesPerMetric = 1
	limits.MaxLocalNativeHistogramSeriesPerUser = 1
	limits.MaxLocalMetadataPerMetric = 1

	userID := "1"
	labels1 := labels.FromStrings(labels.MetricName, "testmetric", "foo", "bar")
	sample1 := cortexpb.Sample{
		TimestampMs: 0,
		Value:       1,
	}
	sample2 := cortexpb.Sample{
		TimestampMs: 1,
		Value:       2,
	}
	labels3 := labels.FromStrings(labels.MetricName, "testmetric", "foo", "biz")
	sample3 := cortexpb.Sample{
		TimestampMs: 1,
		Value:       3,
	}

	// Metadata
	metadata1 := &cortexpb.MetricMetadata{MetricFamilyName: "testmetric", Help: "a help for testmetric", Type: cortexpb.COUNTER}
	metadata2 := &cortexpb.MetricMetadata{MetricFamilyName: "testmetric", Help: "a help for testmetric2", Type: cortexpb.COUNTER}

	dir := t.TempDir()

	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	blocksIngesterGenerator := func(reg prometheus.Registerer) *Ingester {
		ing, err := prepareIngesterWithBlocksStorageAndLimits(t, defaultIngesterTestConfig(t), limits, nil, blocksDir, reg)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
		// Wait until it's ACTIVE
		test.Poll(t, time.Second, ring.ACTIVE, func() any {
			return ing.lifecycler.GetState()
		})

		return ing
	}

	tests := []string{"chunks", "blocks"}
	for i, ingGenerator := range []func(reg prometheus.Registerer) *Ingester{blocksIngesterGenerator} {
		t.Run(tests[i], func(t *testing.T) {
			reg := prometheus.NewRegistry()
			ing := ingGenerator(reg)

			// Append only one series and one metadata first, expect no error.
			ctx := user.InjectOrgID(context.Background(), userID)
			_, err := ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels1}, []cortexpb.Sample{sample1}, []*cortexpb.MetricMetadata{metadata1}, nil, cortexpb.API))
			require.NoError(t, err)

			testLimits := func(reg prometheus.Gatherer) {
				// Append two series, expect series-exceeded error.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{labels1, labels3}, []cortexpb.Sample{sample2, sample3}, nil, nil, cortexpb.API))
				httpResp, ok := httpgrpc.HTTPResponseFromError(err)
				require.True(t, ok, "returned error is not an httpgrpc response")
				assert.Equal(t, http.StatusBadRequest, int(httpResp.Code))
				assert.Equal(t, wrapWithUser(makeMetricLimitError(perMetricSeriesLimit, labels3, ing.limiter.FormatError(userID, errMaxSeriesPerMetricLimitExceeded, labels1)), userID).Error(), string(httpResp.Body))

				// Append two metadata for the same metric. Drop the second one, and expect no error since metadata is a best effort approach.
				_, err = ing.Push(ctx, cortexpb.ToWriteRequest(nil, nil, []*cortexpb.MetricMetadata{metadata1, metadata2}, nil, cortexpb.API))
				require.NoError(t, err)

				// Read samples back via ingester queries.
				res, _, err := runTestQuery(ctx, t, ing, labels.MatchEqual, model.MetricNameLabel, "testmetric")
				require.NoError(t, err)

				// Verify Series
				expected := model.Matrix{
					{
						Metric: cortexpb.FromLabelAdaptersToMetric(cortexpb.FromLabelsToLabelAdapters(labels1)),
						Values: []model.SamplePair{
							{
								Timestamp: model.Time(sample1.TimestampMs),
								Value:     model.SampleValue(sample1.Value),
							},
							{
								Timestamp: model.Time(sample2.TimestampMs),
								Value:     model.SampleValue(sample2.Value),
							},
						},
					},
				}

				assert.Equal(t, expected, res)

				// Verify metadata
				m, err := ing.MetricsMetadata(ctx, &client.MetricsMetadataRequest{Limit: -1, LimitPerMetric: -1, Metric: ""})
				require.NoError(t, err)
				assert.Equal(t, []*cortexpb.MetricMetadata{metadata1}, m.Metadata)

				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="per_metric_series_limit",user="1"} 1
	`), "cortex_discarded_samples_total"))
			}

			testLimits(reg)

			// Limits should hold after restart.
			services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck
			reg = prometheus.NewRegistry()
			ing = ingGenerator(reg)
			defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

			testLimits(reg)
		})
	}
}

func TestGetIgnoreSeriesLimitForMetricNamesMap(t *testing.T) {
	cfg := Config{}

	require.Nil(t, cfg.getIgnoreSeriesLimitForMetricNamesMap())

	cfg.IgnoreSeriesLimitForMetricNames = ", ,,,"
	require.Nil(t, cfg.getIgnoreSeriesLimitForMetricNamesMap())

	cfg.IgnoreSeriesLimitForMetricNames = "foo, bar, ,"
	require.Equal(t, map[string]struct{}{"foo": {}, "bar": {}}, cfg.getIgnoreSeriesLimitForMetricNamesMap())
}

func TestIngester_Push(t *testing.T) {
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)
	metricNames := []string{
		"cortex_ingester_ingested_samples_total",
		"cortex_ingester_ingested_samples_failures_total",
		"cortex_ingester_memory_series",
		"cortex_ingester_memory_users",
		"cortex_ingester_memory_series_created_total",
		"cortex_ingester_memory_series_removed_total",
	}
	userID := "test"

	testHistogram := cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, tsdbutil.GenerateTestHistogram(1)))
	testFloatHistogram := cortexpb.WrapHistogram(cortexpb.FloatHistogramToHistogramProto(11, tsdbutil.GenerateTestFloatHistogram(1)))
	tests := map[string]struct {
		reqs                      []*cortexpb.WriteRequest
		expectedErr               error
		expectedIngested          []cortexpb.TimeSeries
		expectedMetadataIngested  []*cortexpb.MetricMetadata
		expectedExemplarsIngested []cortexpb.TimeSeries
		expectedMetrics           string
		additionalMetrics         []string
		disableActiveSeries       bool
		maxExemplars              int
		oooTimeWindow             time.Duration
		disableNativeHistogram    bool
	}{
		"should record native histogram discarded": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					[]*cortexpb.MetricMetadata{
						{MetricFamilyName: "metric_name_2", Help: "a help for metric_name_2", Unit: "", Type: cortexpb.GAUGE},
					},
					[]cortexpb.WrappedHistogram{
						{
							TimestampMs: 10},
					},
					cortexpb.API),
			},
			expectedErr: nil,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 10}}},
			},
			expectedMetadataIngested: []*cortexpb.MetricMetadata{
				{MetricFamilyName: "metric_name_2", Help: "a help for metric_name_2", Unit: "", Type: cortexpb.GAUGE},
			},
			additionalMetrics:      []string{"cortex_discarded_samples_total", "cortex_ingester_active_series", "cortex_ingester_active_native_histogram_series"},
			disableNativeHistogram: true,
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="native-histogram-sample",user="test"} 1
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"should succeed on valid series and metadata": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
					[]*cortexpb.MetricMetadata{
						{MetricFamilyName: "metric_name_1", Help: "a help for metric_name_1", Unit: "", Type: cortexpb.COUNTER},
					},
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					[]*cortexpb.MetricMetadata{
						{MetricFamilyName: "metric_name_2", Help: "a help for metric_name_2", Unit: "", Type: cortexpb.GAUGE},
					},
					nil,
					cortexpb.API),
			},
			expectedErr: nil,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 9}, {Value: 2, TimestampMs: 10}}},
			},
			expectedMetadataIngested: []*cortexpb.MetricMetadata{
				{MetricFamilyName: "metric_name_2", Help: "a help for metric_name_2", Unit: "", Type: cortexpb.GAUGE},
				{MetricFamilyName: "metric_name_1", Help: "a help for metric_name_1", Unit: "", Type: cortexpb.COUNTER},
			},
			additionalMetrics: []string{
				// Metadata.
				"cortex_ingester_memory_metadata",
				"cortex_ingester_memory_metadata_created_total",
				"cortex_ingester_ingested_metadata_total",
				"cortex_ingester_ingested_metadata_failures_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_metadata_failures_total The total number of metadata that errored on ingestion.
				# TYPE cortex_ingester_ingested_metadata_failures_total counter
				cortex_ingester_ingested_metadata_failures_total 0
				# HELP cortex_ingester_ingested_metadata_total The total number of metadata ingested.
				# TYPE cortex_ingester_ingested_metadata_total counter
				cortex_ingester_ingested_metadata_total 2
				# HELP cortex_ingester_memory_metadata The current number of metadata in memory.
				# TYPE cortex_ingester_memory_metadata gauge
				cortex_ingester_memory_metadata 2
				# HELP cortex_ingester_memory_metadata_created_total The total number of metadata that were created per user
				# TYPE cortex_ingester_memory_metadata_created_total counter
				cortex_ingester_memory_metadata_created_total{user="test"} 2
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 2
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"should succeed on valid series with exemplars": {
			maxExemplars: 2,
			reqs: []*cortexpb.WriteRequest{
				// Ingesting an exemplar requires a sample to create the series first
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
					nil,
					nil,
					cortexpb.API),
				{
					Timeseries: []cortexpb.PreallocTimeseries{
						{
							TimeSeries: &cortexpb.TimeSeries{
								Labels: []cortexpb.LabelAdapter{metricLabelAdapters[0]}, // Cannot reuse test slice var because it is cleared and returned to the pool
								Exemplars: []cortexpb.Exemplar{
									{
										Labels:      []cortexpb.LabelAdapter{{Name: "traceID", Value: "123"}},
										TimestampMs: 1000,
										Value:       1000,
									},
									{
										Labels:      []cortexpb.LabelAdapter{{Name: "traceID", Value: "456"}},
										TimestampMs: 1001,
										Value:       1001,
									},
								},
							},
						},
					},
				},
			},
			expectedErr: nil,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 9}}},
			},
			expectedExemplarsIngested: []cortexpb.TimeSeries{
				{
					Labels: metricLabelAdapters,
					Exemplars: []cortexpb.Exemplar{
						{
							Labels:      []cortexpb.LabelAdapter{{Name: "traceID", Value: "123"}},
							TimestampMs: 1000,
							Value:       1000,
						},
						{
							Labels:      []cortexpb.LabelAdapter{{Name: "traceID", Value: "456"}},
							TimestampMs: 1001,
							Value:       1001,
						},
					},
				},
			},
			expectedMetadataIngested: nil,
			additionalMetrics: []string{
				"cortex_ingester_tsdb_exemplar_exemplars_appended_total",
				"cortex_ingester_tsdb_exemplar_exemplars_in_storage",
				"cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage",
				"cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds",
				"cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0

				# HELP cortex_ingester_tsdb_exemplar_exemplars_appended_total Total number of TSDB exemplars appended.
				# TYPE cortex_ingester_tsdb_exemplar_exemplars_appended_total counter
				cortex_ingester_tsdb_exemplar_exemplars_appended_total 2

				# HELP cortex_ingester_tsdb_exemplar_exemplars_in_storage Number of TSDB exemplars currently in storage.
				# TYPE cortex_ingester_tsdb_exemplar_exemplars_in_storage gauge
				cortex_ingester_tsdb_exemplar_exemplars_in_storage 2

				# HELP cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage Number of TSDB series with exemplars currently in storage.
				# TYPE cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage gauge
				cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage{user="test"} 1

				# HELP cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds The timestamp of the oldest exemplar stored in circular storage. Useful to check for what time range the current exemplar buffer limit allows. This usually means the last timestamp for all exemplars for a typical setup. This is not true though if one of the series timestamp is in future compared to rest series.
				# TYPE cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds gauge
				cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds{user="test"} 1

				# HELP cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total Total number of out of order exemplar ingestion failed attempts.
				# TYPE cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total counter
				cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total 0
			`,
		},
		"successful push, active series disabled": {
			disableActiveSeries: true,
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					nil,
					nil,
					cortexpb.API),
			},
			expectedErr: nil,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 9}, {Value: 2, TimestampMs: 10}}},
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 2
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
			`,
		},
		"ooo disabled, rule staleness marker out of order is not counted as a discarded sample": {
			// A staleness marker appended by the ruler is internal bookkeeping, so it is not reported as a discarded tenant sample. The TSDB counter still records the rejection and the request still fails with 400.
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: math.Float64frombits(value.StaleNaN), TimestampMs: 9}},
					nil,
					nil,
					cortexpb.RULE),
			},
			expectedErr: httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErr(storage.ErrOutOfOrderSample, model.Time(9), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 10}}},
			},
			additionalMetrics: []string{
				"cortex_discarded_samples_total",
				"cortex_ingester_tsdb_out_of_order_samples_total",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_tsdb_out_of_order_samples_total Total number of out of order samples ingestion failed attempts due to out of order being disabled.
				# TYPE cortex_ingester_tsdb_out_of_order_samples_total counter
				cortex_ingester_tsdb_out_of_order_samples_total{type="float",user="test"} 1
				cortex_ingester_tsdb_out_of_order_samples_total{type="histogram",user="test"} 0
			`,
		},
		"ooo disabled, rule result out of order is counted as a discarded sample": {
			// Rule evaluation results are tenant data even though Source is RULE, so they must still be reported as discarded.
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
					nil,
					nil,
					cortexpb.RULE),
			},
			expectedErr: httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErr(storage.ErrOutOfOrderSample, model.Time(9), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 10}}},
			},
			additionalMetrics: []string{
				"cortex_discarded_samples_total",
				"cortex_ingester_tsdb_out_of_order_samples_total",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_tsdb_out_of_order_samples_total Total number of out of order samples ingestion failed attempts due to out of order being disabled.
				# TYPE cortex_ingester_tsdb_out_of_order_samples_total counter
				cortex_ingester_tsdb_out_of_order_samples_total{type="float",user="test"} 1
				cortex_ingester_tsdb_out_of_order_samples_total{type="histogram",user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="sample-out-of-order",user="test"} 1
			`,
		},
		"ooo disabled, tenant staleness marker out of order is counted as a discarded sample": {
			// Tenants legitimately send staleness markers over remote write, so a stale NaN from a non-ruler source must still be reported as discarded.
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: math.Float64frombits(value.StaleNaN), TimestampMs: 9}},
					nil,
					nil,
					cortexpb.API),
			},
			expectedErr: httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErr(storage.ErrOutOfOrderSample, model.Time(9), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 10}}},
			},
			additionalMetrics: []string{
				"cortex_discarded_samples_total",
				"cortex_ingester_tsdb_out_of_order_samples_total",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_tsdb_out_of_order_samples_total Total number of out of order samples ingestion failed attempts due to out of order being disabled.
				# TYPE cortex_ingester_tsdb_out_of_order_samples_total counter
				cortex_ingester_tsdb_out_of_order_samples_total{type="float",user="test"} 1
				cortex_ingester_tsdb_out_of_order_samples_total{type="histogram",user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="sample-out-of-order",user="test"} 1
			`,
		},
		"ooo disabled, should soft fail on sample out of order": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
					nil,
					[]cortexpb.WrappedHistogram{
						cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(9, tsdbutil.GenerateTestHistogram(1))),
					},
					cortexpb.API),
			},
			expectedErr: httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErr(storage.ErrOutOfOrderSample, model.Time(9), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 10}}},
			},
			additionalMetrics: []string{
				"cortex_ingester_tsdb_out_of_order_samples_total",
				"cortex_ingester_tsdb_head_out_of_order_samples_appended_total",
				"cortex_discarded_samples_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_ingested_native_histograms_total The total number of native histograms ingested.
				# TYPE cortex_ingester_ingested_native_histograms_total counter
				cortex_ingester_ingested_native_histograms_total 0
				# HELP cortex_ingester_ingested_native_histograms_failures_total The total number of native histograms that errored on ingestion.
				# TYPE cortex_ingester_ingested_native_histograms_failures_total counter
				cortex_ingester_ingested_native_histograms_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
        	    # HELP cortex_ingester_tsdb_head_out_of_order_samples_appended_total Total number of appended out of order samples.
        	    # TYPE cortex_ingester_tsdb_head_out_of_order_samples_appended_total counter
        	    cortex_ingester_tsdb_head_out_of_order_samples_appended_total{type="float",user="test"} 0
				cortex_ingester_tsdb_head_out_of_order_samples_appended_total{type="histogram",user="test"} 0
        	    # HELP cortex_ingester_tsdb_out_of_order_samples_total Total number of out of order samples ingestion failed attempts due to out of order being disabled.
        	    # TYPE cortex_ingester_tsdb_out_of_order_samples_total counter
        	    cortex_ingester_tsdb_out_of_order_samples_total{type="float",user="test"} 1
        	    cortex_ingester_tsdb_out_of_order_samples_total{type="histogram",user="test"} 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="sample-out-of-order",user="test"} 2
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"ooo disabled, should soft fail on sample out of bound": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 1575043969 - (86400 * 1000)}},
					nil,
					[]cortexpb.WrappedHistogram{
						cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969-(86400*1000), tsdbutil.GenerateTestHistogram(1))),
					},
					cortexpb.API),
			},
			expectedErr: httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErrWithHeadMaxTime(storage.ErrOutOfBounds, model.Time(1575043969-(86400*1000)), model.Time(1575043969), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}}},
			},
			additionalMetrics: []string{"cortex_ingester_active_series", "cortex_ingester_active_native_histogram_series"},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_ingested_native_histograms_total The total number of native histograms ingested.
				# TYPE cortex_ingester_ingested_native_histograms_total counter
				cortex_ingester_ingested_native_histograms_total 1
				# HELP cortex_ingester_ingested_native_histograms_failures_total The total number of native histograms that errored on ingestion.
				# TYPE cortex_ingester_ingested_native_histograms_failures_total counter
				cortex_ingester_ingested_native_histograms_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="sample-out-of-bounds",user="test"} 2
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"ooo enabled, should soft fail on sample too old": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 1575043969 - (600 * 1000)}},
					nil,
					nil,
					cortexpb.API),
			},
			oooTimeWindow: 5 * time.Minute,
			expectedErr:   httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErrWithHeadMaxTime(storage.ErrTooOldSample, model.Time(1575043969-(600*1000)), model.Time(1575043969), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}}},
			},
			additionalMetrics: []string{
				"cortex_discarded_samples_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="sample-too-old",user="test"} 1
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"ooo enabled, should succeed": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 1575043969 - (60 * 1000)}},
					nil,
					nil,
					cortexpb.API),
			},
			oooTimeWindow: 5 * time.Minute,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 1575043969 - (60 * 1000)}, {Value: 2, TimestampMs: 1575043969}}},
			},
			additionalMetrics: []string{"cortex_ingester_active_series", "cortex_ingester_active_native_histogram_series"},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 2
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"native histogram ooo enabled, should soft fail on sample too old": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969, tsdbutil.GenerateTestHistogram(1)))},
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969-(600*1000), tsdbutil.GenerateTestHistogram(1)))},
					cortexpb.API),
			},
			oooTimeWindow: 5 * time.Minute,
			expectedErr:   httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErrWithHeadMaxTime(storage.ErrTooOldSample, model.Time(1575043969-(600*1000)), model.Time(1575043969), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Histograms: []cortexpb.WrappedHistogram{cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969, tsdbutil.GenerateTestHistogram(1)))}},
			},
			additionalMetrics: []string{
				"cortex_ingester_tsdb_head_samples_appended_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
				"cortex_discarded_samples_total",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 0
				# HELP cortex_ingester_ingested_native_histograms_total The total number of native histograms ingested.
				# TYPE cortex_ingester_ingested_native_histograms_total counter
				cortex_ingester_ingested_native_histograms_total 1
				# HELP cortex_ingester_ingested_native_histograms_failures_total The total number of native histograms that errored on ingestion.
				# TYPE cortex_ingester_ingested_native_histograms_failures_total counter
				cortex_ingester_ingested_native_histograms_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
        	    # HELP cortex_ingester_tsdb_head_samples_appended_total Total number of appended samples.
        	    # TYPE cortex_ingester_tsdb_head_samples_appended_total counter
        	    cortex_ingester_tsdb_head_samples_appended_total{type="float",user="test"} 0
        	    cortex_ingester_tsdb_head_samples_appended_total{type="histogram",user="test"} 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="sample-too-old",user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 1
			`,
		},
		"native histogram ooo enabled, should succeed": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969, tsdbutil.GenerateTestHistogram(1)))},
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969-(10), tsdbutil.GenerateTestHistogram(1)))},
					cortexpb.API),
			},
			oooTimeWindow: 5 * time.Minute,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Histograms: []cortexpb.WrappedHistogram{cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969-(10), tsdbutil.GenerateTestHistogram(1))), cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(1575043969, tsdbutil.GenerateTestHistogram(1)))}},
			},
			additionalMetrics: []string{
				"cortex_ingester_tsdb_head_samples_appended_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 0
				# HELP cortex_ingester_ingested_native_histograms_total The total number of native histograms ingested.
				# TYPE cortex_ingester_ingested_native_histograms_total counter
				cortex_ingester_ingested_native_histograms_total 2
				# HELP cortex_ingester_ingested_native_histograms_failures_total The total number of native histograms that errored on ingestion.
				# TYPE cortex_ingester_ingested_native_histograms_failures_total counter
				cortex_ingester_ingested_native_histograms_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
        	    # HELP cortex_ingester_tsdb_head_samples_appended_total Total number of appended samples.
        	    # TYPE cortex_ingester_tsdb_head_samples_appended_total counter
        	    cortex_ingester_tsdb_head_samples_appended_total{type="float",user="test"} 0
        	    cortex_ingester_tsdb_head_samples_appended_total{type="histogram",user="test"} 2
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 1
			`,
		},
		"should soft fail on two different sample values at the same timestamp": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}},
					nil,
					nil,
					cortexpb.API),
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: 1, TimestampMs: 1575043969}},
					nil,
					nil,
					cortexpb.API),
			},
			expectedErr: httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErr(storage.NewDuplicateFloatErr(1575043969, 2, 1), model.Time(1575043969), cortexpb.FromLabelsToLabelAdapters(metricLabels)), userID).Error()),
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 1575043969}}},
			},
			additionalMetrics: []string{"cortex_discarded_samples_total", "cortex_ingester_active_series", "cortex_ingester_active_native_histogram_series"},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 1
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 1
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				cortex_discarded_samples_total{reason="new-value-for-timestamp",user="test"} 1
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0
			`,
		},
		"should soft fail on exemplar with unknown series": {
			maxExemplars: 1,
			reqs: []*cortexpb.WriteRequest{
				// Ingesting an exemplar requires a sample to create the series first
				// This is not done here.
				{
					Timeseries: []cortexpb.PreallocTimeseries{
						{
							TimeSeries: &cortexpb.TimeSeries{
								Labels: []cortexpb.LabelAdapter{metricLabelAdapters[0]}, // Cannot reuse test slice var because it is cleared and returned to the pool
								Exemplars: []cortexpb.Exemplar{
									{
										Labels:      []cortexpb.LabelAdapter{{Name: "traceID", Value: "123"}},
										TimestampMs: 1000,
										Value:       1000,
									},
								},
							},
						},
					},
				},
			},
			expectedErr:              httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestExemplarErr(errExemplarRef, model.Time(1000), cortexpb.FromLabelsToLabelAdapters(metricLabels), []cortexpb.LabelAdapter{{Name: "traceID", Value: "123"}}), userID).Error()),
			expectedIngested:         nil,
			expectedMetadataIngested: nil,
			additionalMetrics: []string{
				"cortex_ingester_tsdb_exemplar_exemplars_appended_total",
				"cortex_ingester_tsdb_exemplar_exemplars_in_storage",
				"cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage",
				"cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds",
				"cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 0
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 0
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 0
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 0
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 0

				# HELP cortex_ingester_tsdb_exemplar_exemplars_appended_total Total number of TSDB exemplars appended.
				# TYPE cortex_ingester_tsdb_exemplar_exemplars_appended_total counter
				cortex_ingester_tsdb_exemplar_exemplars_appended_total 0

				# HELP cortex_ingester_tsdb_exemplar_exemplars_in_storage Number of TSDB exemplars currently in storage.
				# TYPE cortex_ingester_tsdb_exemplar_exemplars_in_storage gauge
				cortex_ingester_tsdb_exemplar_exemplars_in_storage 0

				# HELP cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage Number of TSDB series with exemplars currently in storage.
				# TYPE cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage gauge
				cortex_ingester_tsdb_exemplar_series_with_exemplars_in_storage{user="test"} 0

				# HELP cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds The timestamp of the oldest exemplar stored in circular storage. Useful to check for what time range the current exemplar buffer limit allows. This usually means the last timestamp for all exemplars for a typical setup. This is not true though if one of the series timestamp is in future compared to rest series.
				# TYPE cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds gauge
				cortex_ingester_tsdb_exemplar_last_exemplars_timestamp_seconds{user="test"} 0

				# HELP cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total Total number of out of order exemplar ingestion failed attempts.
				# TYPE cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total counter
				cortex_ingester_tsdb_exemplar_out_of_order_exemplars_total 0
			`,
		},
		"should succeed when only native histogram present if enabled": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{testHistogram},
					cortexpb.API),
			},
			expectedErr: nil,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Histograms: []cortexpb.WrappedHistogram{testHistogram}},
			},
			additionalMetrics: []string{
				"cortex_ingester_tsdb_head_samples_appended_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 0
				# HELP cortex_ingester_ingested_native_histograms_total The total number of native histograms ingested.
				# TYPE cortex_ingester_ingested_native_histograms_total counter
				cortex_ingester_ingested_native_histograms_total 1
				# HELP cortex_ingester_ingested_native_histograms_failures_total The total number of native histograms that errored on ingestion.
				# TYPE cortex_ingester_ingested_native_histograms_failures_total counter
				cortex_ingester_ingested_native_histograms_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
        	    # HELP cortex_ingester_tsdb_head_out_of_order_samples_appended_total Total number of appended out of order samples.
        	    # TYPE cortex_ingester_tsdb_head_out_of_order_samples_appended_total counter
        	    cortex_ingester_tsdb_head_out_of_order_samples_appended_total{type="float",user="test"} 0
        	    # HELP cortex_ingester_tsdb_head_samples_appended_total Total number of appended samples.
        	    # TYPE cortex_ingester_tsdb_head_samples_appended_total counter
        	    cortex_ingester_tsdb_head_samples_appended_total{type="float",user="test"} 0
        	    cortex_ingester_tsdb_head_samples_appended_total{type="histogram",user="test"} 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 1
			`,
		},
		"should succeed when only float native histogram present if enabled": {
			reqs: []*cortexpb.WriteRequest{
				cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{testFloatHistogram},
					cortexpb.API),
			},
			expectedErr: nil,
			expectedIngested: []cortexpb.TimeSeries{
				{Labels: metricLabelAdapters, Histograms: []cortexpb.WrappedHistogram{testFloatHistogram}},
			},
			additionalMetrics: []string{
				"cortex_ingester_tsdb_head_samples_appended_total",
				"cortex_ingester_active_series",
				"cortex_ingester_active_native_histogram_series",
			},
			expectedMetrics: `
				# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
				# TYPE cortex_ingester_ingested_samples_total counter
				cortex_ingester_ingested_samples_total 0
				# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
				# TYPE cortex_ingester_ingested_samples_failures_total counter
				cortex_ingester_ingested_samples_failures_total 0
				# HELP cortex_ingester_ingested_native_histograms_total The total number of native histograms ingested.
				# TYPE cortex_ingester_ingested_native_histograms_total counter
				cortex_ingester_ingested_native_histograms_total 1
				# HELP cortex_ingester_ingested_native_histograms_failures_total The total number of native histograms that errored on ingestion.
				# TYPE cortex_ingester_ingested_native_histograms_failures_total counter
				cortex_ingester_ingested_native_histograms_failures_total 0
				# HELP cortex_ingester_memory_users The current number of users in memory.
				# TYPE cortex_ingester_memory_users gauge
				cortex_ingester_memory_users 1
        	    # HELP cortex_ingester_tsdb_head_out_of_order_samples_appended_total Total number of appended out of order samples.
        	    # TYPE cortex_ingester_tsdb_head_out_of_order_samples_appended_total counter
        	    cortex_ingester_tsdb_head_out_of_order_samples_appended_total{type="float",user="test"} 0
        	    # HELP cortex_ingester_tsdb_head_samples_appended_total Total number of appended samples.
        	    # TYPE cortex_ingester_tsdb_head_samples_appended_total counter
        	    cortex_ingester_tsdb_head_samples_appended_total{type="float",user="test"} 0
        	    cortex_ingester_tsdb_head_samples_appended_total{type="histogram",user="test"} 1
				# HELP cortex_ingester_memory_series The current number of series in memory.
				# TYPE cortex_ingester_memory_series gauge
				cortex_ingester_memory_series 1
				# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
				# TYPE cortex_ingester_memory_series_created_total counter
				cortex_ingester_memory_series_created_total{user="test"} 1
				# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
				# TYPE cortex_ingester_memory_series_removed_total counter
				cortex_ingester_memory_series_removed_total{user="test"} 0
				# HELP cortex_discarded_samples_total The total number of samples that were discarded.
				# TYPE cortex_discarded_samples_total counter
				# HELP cortex_ingester_active_series Number of currently active series per user.
				# TYPE cortex_ingester_active_series gauge
				cortex_ingester_active_series{user="test"} 1
				# HELP cortex_ingester_active_native_histogram_series Number of currently active native histogram series per user.
				# TYPE cortex_ingester_active_native_histogram_series gauge
				cortex_ingester_active_native_histogram_series{user="test"} 1
			`,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			registry := prometheus.NewRegistry()

			// Create a mocked ingester
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0
			cfg.ActiveSeriesMetricsEnabled = !testData.disableActiveSeries

			limits := defaultLimitsTestConfig()
			limits.EnableNativeHistograms = !testData.disableNativeHistogram
			limits.MaxExemplars = testData.maxExemplars
			limits.OutOfOrderTimeWindow = model.Duration(testData.oooTimeWindow)
			limits.LimitsPerLabelSet = []validation.LimitsPerLabelSet{
				{
					LabelSet: labels.FromMap(map[string]string{model.MetricNameLabel: "test"}),
					Hash:     0,
				},
				{
					LabelSet: labels.EmptyLabels(),
					Hash:     1,
				},
			}
			i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", registry)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			ctx := user.InjectOrgID(context.Background(), userID)

			// Wait until the ingester is ACTIVE
			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			// Push timeseries
			for idx, req := range testData.reqs {
				_, err := i.Push(ctx, req)

				// We expect no error on any request except the last one
				// which may error (and in that case we assert on it)
				if idx < len(testData.reqs)-1 {
					assert.NoError(t, err)
				} else {
					assert.Equal(t, testData.expectedErr, err)
				}
			}

			// Read back samples to see what has been really ingested
			s := &mockQueryStreamServer{ctx: ctx}
			err = i.QueryStream(&client.QueryRequest{
				StartTimestampMs: math.MinInt64,
				EndTimestampMs:   math.MaxInt64,
				Matchers:         []*client.LabelMatcher{{Type: client.REGEX_MATCH, Name: labels.MetricName, Value: ".*"}},
			}, s)
			require.NoError(t, err)
			set, err := seriesSetFromResponseStream(s)
			require.NoError(t, err)

			require.NotNil(t, set)
			r, err := client.SeriesSetToQueryResponse(set)
			require.NoError(t, err)
			assert.Equal(t, testData.expectedIngested, r.Timeseries)

			// Read back samples to see what has been really ingested
			exemplarRes, err := i.QueryExemplars(ctx, &client.ExemplarQueryRequest{
				StartTimestampMs: math.MinInt64,
				EndTimestampMs:   math.MaxInt64,
				Matchers: []*client.LabelMatchers{
					{Matchers: []*client.LabelMatcher{{Type: client.REGEX_MATCH, Name: labels.MetricName, Value: ".*"}}},
				},
			})

			require.NoError(t, err)
			require.NotNil(t, exemplarRes)
			assert.Equal(t, testData.expectedExemplarsIngested, exemplarRes.Timeseries)

			// Read back metadata to see what has been really ingested.
			mres, err := i.MetricsMetadata(ctx, &client.MetricsMetadataRequest{Limit: -1, LimitPerMetric: -1, Metric: ""})

			require.NoError(t, err)
			require.NotNil(t, mres)

			// Order is never guaranteed.
			assert.ElementsMatch(t, testData.expectedMetadataIngested, mres.Metadata)

			// Update active series for metrics check.
			if !testData.disableActiveSeries {
				i.updateActiveSeries(ctx)
			}

			// Append additional metrics to assert on.
			mn := append(metricNames, testData.additionalMetrics...)

			// Check tracked Prometheus metrics
			err = testutil.GatherAndCompare(registry, strings.NewReader(testData.expectedMetrics), mn...)
			assert.NoError(t, err)
		})
	}
}

func TestIngester_Push_StartTimestamp(t *testing.T) {
	tests := []struct {
		name       string
		metricName string
		req        *cortexpb.WriteRequest
		assertFn   func(t *testing.T, ts cortexpb.TimeSeries)
	}{
		{
			name:       "sample start timestamp appends zero sample",
			metricName: "test_start_timestamp_sample",
			req: cortexpb.ToWriteRequest(
				[]labels.Labels{labels.FromStrings(labels.MetricName, "test_start_timestamp_sample")},
				[]cortexpb.Sample{{Value: 42, TimestampMs: 200, StartTimestampMs: 100}},
				nil,
				nil,
				cortexpb.API,
			),
			assertFn: func(t *testing.T, ts cortexpb.TimeSeries) {
				require.Len(t, ts.Samples, 2)
				assert.Equal(t, int64(100), ts.Samples[0].TimestampMs)
				assert.Equal(t, float64(0), ts.Samples[0].Value)
				assert.Equal(t, int64(200), ts.Samples[1].TimestampMs)
				assert.Equal(t, float64(42), ts.Samples[1].Value)
			},
		},
		{
			name:       "histogram start timestamp appends zero histogram",
			metricName: "test_start_timestamp_histogram",
			req: func() *cortexpb.WriteRequest {
				h := cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(200, tsdbutil.GenerateTestHistogram(1)))
				h.StartTimestampMs = 100
				return cortexpb.ToWriteRequest(
					[]labels.Labels{labels.FromStrings(labels.MetricName, "test_start_timestamp_histogram")},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{h},
					cortexpb.API,
				)
			}(),
			assertFn: func(t *testing.T, ts cortexpb.TimeSeries) {
				require.Len(t, ts.Histograms, 2)
				assert.Equal(t, int64(100), ts.Histograms[0].TimestampMs)
				assert.Equal(t, int64(200), ts.Histograms[1].TimestampMs)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0

			limits := defaultLimitsTestConfig()
			limits.EnableNativeHistograms = true

			ing, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", prometheus.NewRegistry())
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
			defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return ing.lifecycler.GetState()
			})

			ctx := user.InjectOrgID(context.Background(), "test")
			_, err = ing.Push(ctx, tc.req)
			require.NoError(t, err)

			s := &mockQueryStreamServer{ctx: ctx}
			err = ing.QueryStream(&client.QueryRequest{
				StartTimestampMs: math.MinInt64,
				EndTimestampMs:   math.MaxInt64,
				Matchers:         []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: tc.metricName}},
			}, s)
			require.NoError(t, err)

			set, err := seriesSetFromResponseStream(s)
			require.NoError(t, err)

			resp, err := client.SeriesSetToQueryResponse(set)
			require.NoError(t, err)
			require.Len(t, resp.Timeseries, 1)

			ts := resp.Timeseries[0]
			tc.assertFn(t, ts)
		})
	}
}

func TestIngester_Push_StartTimestampAppendFailureMetrics(t *testing.T) {
	tests := []struct {
		name           string
		req            *cortexpb.WriteRequest
		expectedType   string
		unexpectedType string
	}{
		{
			name: "sample start timestamp append failure increments float metric",
			req: cortexpb.ToWriteRequest(
				[]labels.Labels{labels.FromStrings(labels.MetricName, "test_start_timestamp_failure_sample")},
				[]cortexpb.Sample{{Value: 42, TimestampMs: 200, StartTimestampMs: math.MinInt64}},
				nil,
				nil,
				cortexpb.API,
			),
			expectedType:   sampleMetricTypeFloat,
			unexpectedType: sampleMetricTypeHistogram,
		},
		{
			name: "histogram start timestamp append failure increments histogram metric",
			req: func() *cortexpb.WriteRequest {
				h := cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(200, tsdbutil.GenerateTestHistogram(1)))
				h.StartTimestampMs = math.MinInt64
				return cortexpb.ToWriteRequest(
					[]labels.Labels{labels.FromStrings(labels.MetricName, "test_start_timestamp_failure_histogram")},
					nil,
					nil,
					[]cortexpb.WrappedHistogram{h},
					cortexpb.API,
				)
			}(),
			expectedType:   sampleMetricTypeHistogram,
			unexpectedType: sampleMetricTypeFloat,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0

			limits := defaultLimitsTestConfig()
			limits.EnableNativeHistograms = true

			registry := prometheus.NewRegistry()
			ing, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", registry)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
			defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return ing.lifecycler.GetState()
			})

			ctx := user.InjectOrgID(context.Background(), "test")
			_, err = ing.Push(ctx, tc.req)
			require.NoError(t, err)

			require.Equal(t, float64(1), testutil.ToFloat64(ing.metrics.startTimestampFail.WithLabelValues(tc.expectedType)))
			require.Equal(t, float64(0), testutil.ToFloat64(ing.metrics.startTimestampFail.WithLabelValues(tc.unexpectedType)))
		})
	}
}

// Referred from https://github.com/prometheus/prometheus/blob/v3.9.1/model/histogram/histogram_test.go#L1384.
func TestIngester_PushNativeHistogramErrors(t *testing.T) {
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)
	for _, tc := range []struct {
		name        string
		histograms  []cortexpb.WrappedHistogram
		expectedErr error
	}{
		{
			name: "rejects histogram with NaN observations that has its Count (2) lower than the actual total of buckets (2 + 1)",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					ZeroCount:       2,
					Count:           2,
					Sum:             math.NaN(),
					PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}},
					PositiveBuckets: []int64{1},
				})),
			},
			expectedErr: fmt.Errorf("3 observations found in buckets, but the Count field is 2: %w", histogram.ErrHistogramCountNotBigEnough),
		},
		{
			name: "rejects histogram without NaN observations that has its Count (4) higher than the actual total of buckets (2 + 1)",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					ZeroCount:       2,
					Count:           4,
					Sum:             333,
					PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}},
					PositiveBuckets: []int64{1},
				})),
			},
			expectedErr: fmt.Errorf("3 observations found in buckets, but the Count field is 4: %w", histogram.ErrHistogramCountMismatch),
		},
		{
			name: "rejects histogram that has too few negative buckets",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					NegativeSpans:   []histogram.Span{{Offset: 0, Length: 1}},
					NegativeBuckets: []int64{},
				})),
			},
			expectedErr: fmt.Errorf("negative side: spans need 1 buckets, have 0 buckets: %w", histogram.ErrHistogramSpansBucketsMismatch),
		},
		{
			name: "rejects histogram that has too few positive buckets",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}},
					PositiveBuckets: []int64{},
				})),
			},
			expectedErr: fmt.Errorf("positive side: spans need 1 buckets, have 0 buckets: %w", histogram.ErrHistogramSpansBucketsMismatch),
		},
		{
			name: "rejects histogram that has too many negative buckets",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					NegativeSpans:   []histogram.Span{{Offset: 0, Length: 1}},
					NegativeBuckets: []int64{1, 2},
				})),
			},
			expectedErr: fmt.Errorf("negative side: spans need 1 buckets, have 2 buckets: %w", histogram.ErrHistogramSpansBucketsMismatch),
		},
		{
			name: "rejects histogram that has too many positive buckets",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}},
					PositiveBuckets: []int64{1, 2},
				})),
			},
			expectedErr: fmt.Errorf("positive side: spans need 1 buckets, have 2 buckets: %w", histogram.ErrHistogramSpansBucketsMismatch),
		},
		{
			name: "rejects a histogram that has a negative span with a negative offset",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					NegativeSpans:   []histogram.Span{{Offset: -1, Length: 1}, {Offset: -1, Length: 1}},
					NegativeBuckets: []int64{1, 2},
				})),
			},
			expectedErr: fmt.Errorf("negative side: span number 2 with offset -1: %w", histogram.ErrHistogramSpanNegativeOffset),
		},
		{
			name: "rejects a histogram that has a positive span with a negative offset",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					PositiveSpans:   []histogram.Span{{Offset: -1, Length: 1}, {Offset: -1, Length: 1}},
					PositiveBuckets: []int64{1, 2},
				})),
			},
			expectedErr: fmt.Errorf("positive side: span number 2 with offset -1: %w", histogram.ErrHistogramSpanNegativeOffset),
		},
		{
			name: "rejects a histogram that has a negative span with a negative count",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					NegativeSpans:   []histogram.Span{{Offset: -1, Length: 1}},
					NegativeBuckets: []int64{-1},
				})),
			},
			expectedErr: fmt.Errorf("negative side: bucket number 1 has observation count of -1: %w", histogram.ErrHistogramNegativeBucketCount),
		},
		{
			name: "rejects a histogram that has a positive span with a negative count",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					PositiveSpans:   []histogram.Span{{Offset: -1, Length: 1}},
					PositiveBuckets: []int64{-1},
				})),
			},
			expectedErr: fmt.Errorf("positive side: bucket number 1 has observation count of -1: %w", histogram.ErrHistogramNegativeBucketCount),
		},
		{
			name: "rejects a histogram that has a lower count than count in buckets",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:           0,
					NegativeSpans:   []histogram.Span{{Offset: -1, Length: 1}},
					PositiveSpans:   []histogram.Span{{Offset: -1, Length: 1}},
					NegativeBuckets: []int64{1},
					PositiveBuckets: []int64{1},
				})),
			},
			expectedErr: fmt.Errorf("2 observations found in buckets, but the Count field is 0: %w", histogram.ErrHistogramCountMismatch),
		},
		{
			name: "rejects a histogram that doesn't count the zero bucket in its count",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:           2,
					ZeroCount:       1,
					NegativeSpans:   []histogram.Span{{Offset: -1, Length: 1}},
					PositiveSpans:   []histogram.Span{{Offset: -1, Length: 1}},
					NegativeBuckets: []int64{1},
					PositiveBuckets: []int64{1},
				})),
			},
			expectedErr: fmt.Errorf("3 observations found in buckets, but the Count field is 2: %w", histogram.ErrHistogramCountMismatch),
		},
		{
			name: "rejects an exponential histogram with custom buckets schema",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:         12,
					ZeroCount:     2,
					ZeroThreshold: 0.001,
					Sum:           19.4,
					Schema:        histogram.CustomBucketsSchema,
					PositiveSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1, 0},
					NegativeSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					NegativeBuckets: []int64{1, 1, -1, 0},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: only 0 custom bounds defined which is insufficient to cover total span length of 5: %w", histogram.ErrHistogramCustomBucketsMismatch),
		},
		{
			name: "rejects a custom buckets histogram with exponential schema",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:  5,
					Sum:    19.4,
					Schema: 0,
					PositiveSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1, 0},
					CustomValues:    []float64{1, 2, 3, 4},
				})),
			},
			expectedErr: histogram.ErrHistogramExpSchemaCustomBounds,
		},
		{
			name: "rejects a custom buckets histogram with zero/negative buckets",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:         12,
					ZeroCount:     2,
					ZeroThreshold: 0.001,
					Sum:           19.4,
					Schema:        histogram.CustomBucketsSchema,
					PositiveSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1, 0},
					NegativeSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					NegativeBuckets: []int64{1, 1, -1, 0},
					CustomValues:    []float64{1, 2, 3, 4},
				})),
			},
			expectedErr: histogram.ErrHistogramCustomBucketsZeroCount,
		},
		{
			name: "rejects a custom buckets histogram with negative offset in first span",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:  5,
					Sum:    19.4,
					Schema: histogram.CustomBucketsSchema,
					PositiveSpans: []histogram.Span{
						{Offset: -1, Length: 2},
						{Offset: 1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1, 0},
					CustomValues:    []float64{1, 2, 3, 4},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: span number 1 with offset -1: %w", histogram.ErrHistogramSpanNegativeOffset),
		},
		{
			name: "rejects a custom buckets histogram with negative offset in subsequent spans",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:  5,
					Sum:    19.4,
					Schema: histogram.CustomBucketsSchema,
					PositiveSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: -1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1, 0},
					CustomValues:    []float64{1, 2, 3, 4},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: span number 2 with offset -1: %w", histogram.ErrHistogramSpanNegativeOffset),
		},
		{
			name: "rejects a custom buckets histogram with non-matching bucket counts",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:  5,
					Sum:    19.4,
					Schema: histogram.CustomBucketsSchema,
					PositiveSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1},
					CustomValues:    []float64{1, 2, 3, 4},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: spans need 4 buckets, have 3 buckets: %w", histogram.ErrHistogramSpansBucketsMismatch),
		},
		{
			name: "rejects a custom buckets histogram with too few bounds",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Count:  5,
					Sum:    19.4,
					Schema: histogram.CustomBucketsSchema,
					PositiveSpans: []histogram.Span{
						{Offset: 0, Length: 2},
						{Offset: 1, Length: 2},
					},
					PositiveBuckets: []int64{1, 1, -1, 0},
					CustomValues:    []float64{1, 2, 3},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: only 3 custom bounds defined which is insufficient to cover total span length of 5: %w", histogram.ErrHistogramCustomBucketsMismatch),
		},
		{
			name: "reject custom buckets histogram with non-increasing bound",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Schema:       histogram.CustomBucketsSchema,
					CustomValues: []float64{0, 0},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: previous bound is 0.000000 and current is 0.000000: %w", histogram.ErrHistogramCustomBucketsInvalid),
		},
		{
			name: "reject custom buckets histogram with explicit +Inf bound",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Schema:       histogram.CustomBucketsSchema,
					CustomValues: []float64{1, math.Inf(1)},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: last +Inf bound must not be explicitly defined: %w", histogram.ErrHistogramCustomBucketsInfinite),
		},
		{
			name: "reject custom buckets histogram with NaN bound",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Schema:       histogram.CustomBucketsSchema,
					CustomValues: []float64{1, math.NaN(), 3},
				})),
			},
			expectedErr: fmt.Errorf("custom buckets: %w", histogram.ErrHistogramCustomBucketsNaN),
		},
		{
			name: "schema too high",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Schema: 10,
				})),
			},
			expectedErr: histogram.InvalidSchemaError(10),
		},
		{
			name: "schema too low",
			histograms: []cortexpb.WrappedHistogram{
				cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(10, &histogram.Histogram{
					Schema: -10,
				})),
			},
			expectedErr: histogram.InvalidSchemaError(-10),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()

			// Create a mocked ingester
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0

			limits := defaultLimitsTestConfig()
			limits.EnableNativeHistograms = true
			i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", registry)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			ctx := user.InjectOrgID(context.Background(), userID)

			// Wait until the ingester is ACTIVE
			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			req := cortexpb.ToWriteRequest([]labels.Labels{metricLabels}, nil, nil, tc.histograms, cortexpb.API)
			// Push timeseries
			_, err = i.Push(ctx, req)
			assert.Equal(t, httpgrpc.Errorf(http.StatusBadRequest, "%s", wrapWithUser(wrappedTSDBIngestErr(tc.expectedErr, model.Time(10), metricLabelAdapters), userID).Error()), err)

			require.Equal(t, testutil.ToFloat64(i.metrics.ingestedHistogramsFail), float64(1))
		})
	}
}

func TestIngester_Push_FloatHistogramWithZeroCount(t *testing.T) {
	// Regression test: a float histogram with a count of 0 (e.g. a staleness
	// marker or an empty histogram) has the CountFloat oneof set, so it IS a
	// float histogram. A value-based discriminator (hp.GetCountFloat() > 0)
	// misroutes it to the integer decoder cortexpb.HistogramProtoToHistogram,
	// which panics with "HistogramProtoToHistogram called with a float
	// histogram" and crashes the ingester. The decoder must be selected by the
	// proto type via IsFloatHistogram() instead.
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)
	userID := "test"

	for _, tc := range []struct {
		name      string
		histogram cortexpb.WrappedHistogram
	}{
		{
			name:      "staleness marker float histogram with zero count",
			histogram: cortexpb.WrapHistogram(cortexpb.FloatHistogramToHistogramProto(10, &histogram.FloatHistogram{Sum: math.Float64frombits(value.StaleNaN)})),
		},
		{
			name:      "empty float histogram with zero count",
			histogram: cortexpb.WrapHistogram(cortexpb.FloatHistogramToHistogramProto(10, &histogram.FloatHistogram{})),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()

			// Create a mocked ingester
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0

			limits := defaultLimitsTestConfig()
			limits.EnableNativeHistograms = true
			i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", registry)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			ctx := user.InjectOrgID(context.Background(), userID)

			// Wait until the ingester is ACTIVE
			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			req := cortexpb.ToWriteRequest([]labels.Labels{metricLabels}, nil, nil, []cortexpb.WrappedHistogram{tc.histogram}, cortexpb.API)
			// Before the fix this panics inside Push; after the fix it must be
			// ingested without error.
			_, err = i.Push(ctx, req)
			require.NoError(t, err)

			require.Equal(t, float64(0), testutil.ToFloat64(i.metrics.ingestedHistogramsFail))
			require.Equal(t, float64(1), testutil.ToFloat64(i.metrics.ingestedHistograms))
		})
	}
}

func TestIngester_Push_ShouldCorrectlyTrackMetricsInMultiTenantScenario(t *testing.T) {
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)
	metricNames := []string{
		"cortex_ingester_ingested_samples_total",
		"cortex_ingester_ingested_samples_failures_total",
		"cortex_ingester_memory_series",
		"cortex_ingester_memory_users",
		"cortex_ingester_memory_series_created_total",
		"cortex_ingester_memory_series_removed_total",
		"cortex_ingester_active_series",
	}

	registry := prometheus.NewRegistry()

	// Create a mocked ingester
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0

	i, err := prepareIngesterWithBlocksStorage(t, cfg, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until the ingester is ACTIVE
	test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push timeseries for each user
	for _, userID := range []string{"test-1", "test-2"} {
		reqs := []*cortexpb.WriteRequest{
			cortexpb.ToWriteRequest(
				[]labels.Labels{metricLabels},
				[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
				nil,
				nil,
				cortexpb.API),
			cortexpb.ToWriteRequest(
				[]labels.Labels{metricLabels},
				[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
				nil,
				nil,
				cortexpb.API),
		}

		for _, req := range reqs {
			ctx := user.InjectOrgID(context.Background(), userID)
			_, err := i.Push(ctx, req)
			require.NoError(t, err)
		}
	}

	// Update active series for metrics check.
	i.updateActiveSeries(context.Background())

	// Check tracked Prometheus metrics
	expectedMetrics := `
		# HELP cortex_ingester_ingested_samples_total The total number of samples ingested.
		# TYPE cortex_ingester_ingested_samples_total counter
		cortex_ingester_ingested_samples_total 4
		# HELP cortex_ingester_ingested_samples_failures_total The total number of samples that errored on ingestion.
		# TYPE cortex_ingester_ingested_samples_failures_total counter
		cortex_ingester_ingested_samples_failures_total 0
		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 2
		# HELP cortex_ingester_memory_series The current number of series in memory.
		# TYPE cortex_ingester_memory_series gauge
		cortex_ingester_memory_series 2
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="test-1"} 1
		cortex_ingester_memory_series_created_total{user="test-2"} 1
		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="test-1"} 0
		cortex_ingester_memory_series_removed_total{user="test-2"} 0
		# HELP cortex_ingester_active_series Number of currently active series per user.
		# TYPE cortex_ingester_active_series gauge
		cortex_ingester_active_series{user="test-1"} 1
		cortex_ingester_active_series{user="test-2"} 1
	`

	assert.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(expectedMetrics), metricNames...))
}

func TestIngester_Push_DecreaseInactiveSeries(t *testing.T) {
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)
	metricNames := []string{
		"cortex_ingester_memory_series_created_total",
		"cortex_ingester_memory_series_removed_total",
		"cortex_ingester_active_series",
	}

	registry := prometheus.NewRegistry()

	// Create a mocked ingester
	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetricsIdleTimeout = 100 * time.Millisecond
	cfg.LifecyclerConfig.JoinAfter = 0

	i, err := prepareIngesterWithBlocksStorage(t, cfg, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until the ingester is ACTIVE
	test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push timeseries for each user
	for _, userID := range []string{"test-1", "test-2"} {
		reqs := []*cortexpb.WriteRequest{
			cortexpb.ToWriteRequest(
				[]labels.Labels{metricLabels},
				[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
				nil,
				nil,
				cortexpb.API),
			cortexpb.ToWriteRequest(
				[]labels.Labels{metricLabels},
				[]cortexpb.Sample{{Value: 2, TimestampMs: 10}},
				nil,
				nil,
				cortexpb.API),
		}

		for _, req := range reqs {
			ctx := user.InjectOrgID(context.Background(), userID)
			_, err := i.Push(ctx, req)
			require.NoError(t, err)
		}
	}

	// Wait a bit to make series inactive (set to 100ms above).
	time.Sleep(200 * time.Millisecond)

	// Update active series for metrics check. This will remove inactive series.
	i.updateActiveSeries(context.Background())

	// Check tracked Prometheus metrics
	expectedMetrics := `
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="test-1"} 1
		cortex_ingester_memory_series_created_total{user="test-2"} 1
		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="test-1"} 0
		cortex_ingester_memory_series_removed_total{user="test-2"} 0
		# HELP cortex_ingester_active_series Number of currently active series per user.
		# TYPE cortex_ingester_active_series gauge
		cortex_ingester_active_series{user="test-1"} 0
		cortex_ingester_active_series{user="test-2"} 0
	`

	assert.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(expectedMetrics), metricNames...))
}

func TestIngester_Push_OutOfOrderLabels(t *testing.T) {
	// Create ingester
	cfg := defaultIngesterTestConfig(t)
	r := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, r)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), "test-user")

	outOfOrderLabels := []cortexpb.LabelAdapter{
		{Name: labels.MetricName, Value: "test_metric"},
		{Name: "c", Value: "3"},
		{Name: "a", Value: "1"},
	}

	req, _ := mockWriteRequest(t, cortexpb.FromLabelAdaptersToLabels(outOfOrderLabels), 1, 2)
	_, err = i.Push(ctx, req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "out-of-order label set found")

	metric := `
		# HELP cortex_ingester_out_of_order_labels_total The total number of out of order label found per user.
		# TYPE cortex_ingester_out_of_order_labels_total counter
		cortex_ingester_out_of_order_labels_total{user="test-user"} 1
`
	err = testutil.GatherAndCompare(r, bytes.NewBufferString(metric), "cortex_ingester_out_of_order_labels_total")
	require.NoError(t, err)
}

func TestIngester_IngestionDelayMetric(t *testing.T) {
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)

	t.Run("float samples with delays", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		cfg := defaultIngesterTestConfig(t)
		cfg.LifecyclerConfig.JoinAfter = 0

		ing, err := prepareIngesterWithBlocksStorage(t, cfg, registry)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
		defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

		test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
			return ing.lifecycler.GetState()
		})

		userID := "user-1"
		ctx := user.InjectOrgID(context.Background(), userID)

		// Push samples with different delays (oldest first to avoid OOO)
		now := time.Now().UnixMilli()
		samples := []cortexpb.Sample{
			{Value: 1, TimestampMs: now - 30000}, // 30 seconds ago
			{Value: 2, TimestampMs: now - 10000}, // 10 seconds ago
			{Value: 3, TimestampMs: now - 5000},  // 5 seconds ago
		}

		for _, sample := range samples {
			req := cortexpb.ToWriteRequest(
				[]labels.Labels{metricLabels},
				[]cortexpb.Sample{sample},
				nil,
				nil,
				cortexpb.API,
			)
			_, err = ing.Push(ctx, req)
			require.NoError(t, err)
		}

		// Verify metric exists and has 3 observations
		metricFamily, err := registry.Gather()
		require.NoError(t, err)

		var found bool
		var sampleCount uint64
		var sampleSum float64
		for _, mf := range metricFamily {
			if mf.GetName() == "cortex_ingester_ingestion_delay_seconds" {
				for _, metric := range mf.GetMetric() {
					for _, label := range metric.GetLabel() {
						if label.GetName() == "user" && label.GetValue() == userID {
							found = true
							if metric.Histogram != nil {
								sampleCount = metric.Histogram.GetSampleCount()
								sampleSum = metric.Histogram.GetSampleSum()
							}
						}
					}
				}
			}
		}

		require.True(t, found, "ingestion delay metric not found")
		assert.Equal(t, uint64(3), sampleCount, "expected 3 observations")

		// Verify delays were actually measured (sum should be positive and reasonable)
		// We sent samples 30s, 10s, and 5s old, so total delay should be ~45s (with some execution time added)
		assert.Greater(t, sampleSum, 40.0, "sum of delays should be at least 40s")
	})

	t.Run("future timestamps are filtered", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		cfg := defaultIngesterTestConfig(t)
		cfg.LifecyclerConfig.JoinAfter = 0

		ing, err := prepareIngesterWithBlocksStorage(t, cfg, registry)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
		defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

		test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
			return ing.lifecycler.GetState()
		})

		userID := "user-future"
		ctx := user.InjectOrgID(context.Background(), userID)

		// Push sample with future timestamp
		futureTimestamp := time.Now().UnixMilli() + 60000 // 60 seconds in the future
		req := cortexpb.ToWriteRequest(
			[]labels.Labels{metricLabels},
			[]cortexpb.Sample{{Value: 1, TimestampMs: futureTimestamp}},
			nil,
			nil,
			cortexpb.API,
		)

		_, err = ing.Push(ctx, req)
		require.NoError(t, err)

		// Verify metric has 0 observations (future timestamp filtered)
		metricFamily, err := registry.Gather()
		require.NoError(t, err)

		for _, mf := range metricFamily {
			if mf.GetName() == "cortex_ingester_ingestion_delay_seconds" {
				for _, metric := range mf.GetMetric() {
					for _, label := range metric.GetLabel() {
						if label.GetName() == "user" && label.GetValue() == userID {
							if metric.Histogram != nil {
								assert.Equal(t, uint64(0), metric.Histogram.GetSampleCount(),
									"future timestamp should not be observed")
							}
						}
					}
				}
			}
		}
	})

	t.Run("per-user isolation", func(t *testing.T) {
		registry := prometheus.NewRegistry()
		cfg := defaultIngesterTestConfig(t)
		cfg.LifecyclerConfig.JoinAfter = 0

		ing, err := prepareIngesterWithBlocksStorage(t, cfg, registry)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
		defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

		test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
			return ing.lifecycler.GetState()
		})

		// Push samples for two users
		baseTime := time.Now().UnixMilli()
		for _, u := range []struct {
			id         string
			numSamples int
			delayMs    int64
		}{
			{"user-a", 2, 5000},
			{"user-b", 3, 30000},
		} {
			ctx := user.InjectOrgID(context.Background(), u.id)
			// Send in chronological order (oldest first)
			for idx := u.numSamples - 1; idx >= 0; idx-- {
				timestamp := baseTime - u.delayMs - int64(idx*1000)
				req := cortexpb.ToWriteRequest(
					[]labels.Labels{metricLabels},
					[]cortexpb.Sample{{Value: float64(idx + 1), TimestampMs: timestamp}},
					nil,
					nil,
					cortexpb.API,
				)
				_, err := ing.Push(ctx, req)
				require.NoError(t, err)
			}
		}

		// Verify each user has their own metric
		metricFamily, err := registry.Gather()
		require.NoError(t, err)

		userCounts := make(map[string]uint64)
		for _, mf := range metricFamily {
			if mf.GetName() == "cortex_ingester_ingestion_delay_seconds" {
				for _, metric := range mf.GetMetric() {
					for _, label := range metric.GetLabel() {
						if label.GetName() == "user" {
							userID := label.GetValue()
							if metric.Histogram != nil {
								userCounts[userID] = metric.Histogram.GetSampleCount()
							}
						}
					}
				}
			}
		}

		assert.Equal(t, uint64(2), userCounts["user-a"])
		assert.Equal(t, uint64(3), userCounts["user-b"])
	})
}

func BenchmarkIngesterPush(b *testing.B) {
	limits := defaultLimitsTestConfig()
	benchmarkIngesterPush(b, limits, false)
}

func benchmarkIngesterPush(b *testing.B, limits validation.Limits, errorsExpected bool) {
	registry := prometheus.NewRegistry()
	ctx := user.InjectOrgID(context.Background(), userID)

	// Create a mocked ingester
	cfg := defaultIngesterTestConfig(b)
	cfg.LifecyclerConfig.JoinAfter = 0

	ingester, err := prepareIngesterWithBlocksStorage(b, cfg, registry)
	require.NoError(b, err)
	require.NoError(b, services.StartAndAwaitRunning(context.Background(), ingester))
	defer services.StopAndAwaitTerminated(context.Background(), ingester) //nolint:errcheck

	// Wait until the ingester is ACTIVE
	test.Poll(b, 100*time.Millisecond, ring.ACTIVE, func() any {
		return ingester.lifecycler.GetState()
	})

	// Push a single time series to set the TSDB min time.
	metricLabelAdapters := []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}}
	metricLabels := cortexpb.FromLabelAdaptersToLabels(metricLabelAdapters)
	startTime := util.TimeToMillis(time.Now())

	currTimeReq := cortexpb.ToWriteRequest(
		[]labels.Labels{metricLabels},
		[]cortexpb.Sample{{Value: 1, TimestampMs: startTime}},
		nil,
		nil,
		cortexpb.API)
	_, err = ingester.Push(ctx, currTimeReq)
	require.NoError(b, err)

	const (
		series  = 10000
		samples = 10
	)

	allLabels, allSamples := benchmarkData(series)

	for iter := 0; b.Loop(); iter++ {
		// Bump the timestamp on each of our test samples each time round the loop
		for j := range samples {
			for i := range allSamples {
				allSamples[i].TimestampMs = startTime + int64(iter*samples+j+1)
			}
			_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(allLabels, allSamples, nil, nil, cortexpb.API))
			if !errorsExpected {
				require.NoError(b, err)
			}
		}
	}
}

func verifyErrorString(tb testing.TB, err error, expectedErr string) {
	if err == nil || !strings.Contains(err.Error(), expectedErr) {
		tb.Helper()
		tb.Fatalf("unexpected error. expected: %s actual: %v", expectedErr, err)
	}
}

func Benchmark_Ingester_PushOnError(b *testing.B) {
	var (
		ctx             = user.InjectOrgID(context.Background(), userID)
		sampleTimestamp = int64(100)
		metricName      = "test"
	)

	scenarios := map[string]struct {
		numSeriesPerRequest  int
		numConcurrentClients int
	}{
		"no concurrency": {
			numSeriesPerRequest:  1000,
			numConcurrentClients: 1,
		},
		"low concurrency": {
			numSeriesPerRequest:  1000,
			numConcurrentClients: 100,
		},
		"high concurrency": {
			numSeriesPerRequest:  1000,
			numConcurrentClients: 1000,
		},
	}

	instanceLimits := map[string]*InstanceLimits{
		"no limits":  nil,
		"limits set": {MaxIngestionRate: 1000, MaxInMemoryTenants: 1, MaxInMemorySeries: 1000, MaxInflightPushRequests: 1000}, // these match max values from scenarios
	}

	tests := map[string]struct {
		// If this returns false, test is skipped.
		prepareConfig   func(limits *validation.Limits, instanceLimits *InstanceLimits) bool
		beforeBenchmark func(b *testing.B, ingester *Ingester, numSeriesPerRequest int)
		runBenchmark    func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample)
	}{
		"out of bound samples": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool { return true },
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				// Push a single time series to set the TSDB min time.
				currTimeReq := cortexpb.ToWriteRequest(
					[]labels.Labels{labels.FromStrings(labels.MetricName, metricName)},
					[]cortexpb.Sample{{Value: 1, TimestampMs: util.TimeToMillis(time.Now())}},
					nil,
					nil,
					cortexpb.API)
				_, err := ingester.Push(ctx, currTimeReq)
				require.NoError(b, err)
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				expectedErr := storage.ErrOutOfBounds.Error()

				// Push out of bound samples.
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API)) // nolint:errcheck

					verifyErrorString(b, err, expectedErr)
				}
			},
		},
		"out of order samples": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool { return true },
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				// For each series, push a single sample with a timestamp greater than next pushes.
				for i := range numSeriesPerRequest {
					currTimeReq := cortexpb.ToWriteRequest(
						[]labels.Labels{labels.FromStrings(labels.MetricName, metricName, "cardinality", strconv.Itoa(i))},
						[]cortexpb.Sample{{Value: 1, TimestampMs: sampleTimestamp + 1}},
						nil,
						nil,
						cortexpb.API)

					_, err := ingester.Push(ctx, currTimeReq)
					require.NoError(b, err)
				}
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				expectedErr := storage.ErrOutOfOrderSample.Error()

				// Push out of order samples.
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API)) // nolint:errcheck

					verifyErrorString(b, err, expectedErr)
				}
			},
		},
		"per-user series limit reached": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool {
				limits.MaxLocalSeriesPerUser = 1
				return true
			},
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				// Push a series with a metric name different than the one used during the benchmark.
				currTimeReq := cortexpb.ToWriteRequest(
					[]labels.Labels{labels.FromStrings(labels.MetricName, "another")},
					[]cortexpb.Sample{{Value: 1, TimestampMs: sampleTimestamp + 1}},
					nil,
					nil,
					cortexpb.API)
				_, err := ingester.Push(ctx, currTimeReq)
				require.NoError(b, err)
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				// Push series with a different name than the one already pushed.
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API)) // nolint:errcheck
					verifyErrorString(b, err, "per-user series limit")
				}
			},
		},
		"per-metric series limit reached": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool {
				limits.MaxLocalSeriesPerMetric = 1
				return true
			},
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				// Push a series with the same metric name but different labels than the one used during the benchmark.
				currTimeReq := cortexpb.ToWriteRequest(
					[]labels.Labels{labels.FromStrings(labels.MetricName, metricName, "cardinality", "another")},
					[]cortexpb.Sample{{Value: 1, TimestampMs: sampleTimestamp + 1}},
					nil,
					nil,
					cortexpb.API)
				_, err := ingester.Push(ctx, currTimeReq)
				require.NoError(b, err)
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				// Push series with different labels than the one already pushed.
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API)) // nolint:errcheck
					verifyErrorString(b, err, "per-metric series limit")
				}
			},
		},
		"very low ingestion rate limit": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool {
				if instanceLimits == nil {
					return false
				}
				instanceLimits.MaxIngestionRate = 0.00001 // very low
				return true
			},
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				// Send a lot of samples
				_, err := ingester.Push(ctx, generateSamplesForLabel(labels.FromStrings(labels.MetricName, "test"), 10000, 1))
				require.NoError(b, err)

				ingester.ingestionRate.Tick()
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				// Push series with different labels than the one already pushed.
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API))
					verifyErrorString(b, err, "push rate reached")
				}
			},
		},
		"max number of tenants reached": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool {
				if instanceLimits == nil {
					return false
				}
				instanceLimits.MaxInMemoryTenants = 1
				return true
			},
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				// Send some samples for one tenant (not the same that is used during the test)
				ctx := user.InjectOrgID(context.Background(), "different_tenant")
				_, err := ingester.Push(ctx, generateSamplesForLabel(labels.FromStrings(labels.MetricName, "test"), 10000, 1))
				require.NoError(b, err)
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				// Push series with different labels than the one already pushed.
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API))
					verifyErrorString(b, err, "max tenants limit reached")
				}
			},
		},
		"max number of series reached": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool {
				if instanceLimits == nil {
					return false
				}
				instanceLimits.MaxInMemorySeries = 1
				return true
			},
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				_, err := ingester.Push(ctx, generateSamplesForLabel(labels.FromStrings(labels.MetricName, "test"), 10000, 1))
				require.NoError(b, err)
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API))
					verifyErrorString(b, err, "max series limit reached")
				}
			},
		},
		"max inflight requests reached": {
			prepareConfig: func(limits *validation.Limits, instanceLimits *InstanceLimits) bool {
				if instanceLimits == nil {
					return false
				}
				instanceLimits.MaxInflightPushRequests = 1
				return true
			},
			beforeBenchmark: func(b *testing.B, ingester *Ingester, numSeriesPerRequest int) {
				ingester.inflightPushRequests.Inc()
			},
			runBenchmark: func(b *testing.B, ingester *Ingester, metrics []labels.Labels, samples []cortexpb.Sample) {
				for b.Loop() {
					_, err := ingester.Push(ctx, cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API))
					verifyErrorString(b, err, "too many inflight push requests")
				}
			},
		},
	}

	for testName, testData := range tests {
		for scenarioName, scenario := range scenarios {
			for limitsName, limits := range instanceLimits {
				b.Run(fmt.Sprintf("failure: %s, scenario: %s, limits: %s", testName, scenarioName, limitsName), func(b *testing.B) {
					registry := prometheus.NewRegistry()

					instanceLimits := limits
					if instanceLimits != nil {
						// make a copy, to avoid changing value in the instanceLimits map.
						newLimits := &InstanceLimits{}
						*newLimits = *instanceLimits
						instanceLimits = newLimits
					}

					// Create a mocked ingester
					cfg := defaultIngesterTestConfig(b)
					cfg.LifecyclerConfig.JoinAfter = 0

					limits := defaultLimitsTestConfig()
					limits.EnableNativeHistograms = true
					if !testData.prepareConfig(&limits, instanceLimits) {
						b.SkipNow()
					}

					cfg.InstanceLimitsFn = func() *InstanceLimits {
						return instanceLimits
					}

					ingester, err := prepareIngesterWithBlocksStorageAndLimits(b, cfg, limits, nil, "", registry)
					require.NoError(b, err)
					require.NoError(b, services.StartAndAwaitRunning(context.Background(), ingester))
					defer services.StopAndAwaitTerminated(context.Background(), ingester) //nolint:errcheck

					// Wait until the ingester is ACTIVE
					test.Poll(b, 100*time.Millisecond, ring.ACTIVE, func() any {
						return ingester.lifecycler.GetState()
					})

					testData.beforeBenchmark(b, ingester, scenario.numSeriesPerRequest)

					// Prepare the request.
					metrics := make([]labels.Labels, 0, scenario.numSeriesPerRequest)
					samples := make([]cortexpb.Sample, 0, scenario.numSeriesPerRequest)
					for i := 0; i < scenario.numSeriesPerRequest; i++ {
						metrics = append(metrics, labels.FromStrings(labels.MetricName, metricName, "cardinality", strconv.Itoa(i)))
						samples = append(samples, cortexpb.Sample{Value: float64(i), TimestampMs: sampleTimestamp})
					}

					// Run the benchmark.
					wg := sync.WaitGroup{}
					wg.Add(scenario.numConcurrentClients)
					start := make(chan struct{})

					b.ReportAllocs()

					for c := 0; c < scenario.numConcurrentClients; c++ {
						go func() {
							defer wg.Done()
							<-start

							testData.runBenchmark(b, ingester, metrics, samples)
						}()
					}

					b.ResetTimer()
					close(start)
					wg.Wait()
				})
			}
		}
	}
}

func Test_Ingester_LabelNames(t *testing.T) {
	series := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000},
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "500"), 1, 110000},
		{labels.FromStrings("__name__", "test_2"), 2, 200000},
	}

	expected := []string{"__name__", "route", "status"}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series
	ctx := user.InjectOrgID(context.Background(), "test")

	for _, series := range series {
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	tests := map[string]struct {
		limit    int
		expected []string
	}{
		"should return all label names if no limit is set": {
			expected: expected,
		},
		"should return limited label names if a limit is set": {
			limit:    2,
			expected: expected[:2],
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			// Get label names
			res, err := i.LabelNames(ctx, &client.LabelNamesRequest{
				StartTimestampMs: 0,
				EndTimestampMs:   math.MaxInt64,
				Limit:            int64(testData.limit),
			})
			require.NoError(t, err)
			assert.ElementsMatch(t, testData.expected, res.LabelNames)
		})
	}
}

func Test_Ingester_LabelValues(t *testing.T) {
	series := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000},
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "500"), 1, 110000},
		{labels.FromStrings("__name__", "test_2"), 2, 200000},
	}

	expected := map[string][]string{
		"__name__": {"test_1", "test_2"},
		"status":   {"200", "500"},
		"route":    {"get_user"},
		"unknown":  {},
	}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series
	ctx := user.InjectOrgID(context.Background(), "test")

	for _, series := range series {
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	tests := map[string]struct {
		limit int64
		match []*labels.Matcher
	}{
		"should return all label values if no limit is set": {
			limit: 0,
		},
		"should return limited label values if a limit is set": {
			limit: 1,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			for labelName, expectedValues := range expected {
				req := &client.LabelValuesRequest{
					LabelName:        labelName,
					StartTimestampMs: 0,
					EndTimestampMs:   math.MaxInt64,
					Limit:            testData.limit,
				}
				res, err := i.LabelValues(ctx, req)
				require.NoError(t, err)
				if testData.limit > 0 && len(expectedValues) > int(testData.limit) {
					expectedValues = expectedValues[:testData.limit]
				}
				assert.ElementsMatch(t, expectedValues, res.LabelValues)
			}
		})
	}

}

func Test_Ingester_MetadataTimeRange(t *testing.T) {
	series := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{labels.FromStrings("__name__", "test_1", "env", "prod", "only_old", "1"), 1, 100000},
		{labels.FromStrings("__name__", "test_2", "env", "staging", "only_new", "1"), 2, 200000},
	}

	envProdMatcher := &client.LabelMatchers{
		Matchers: []*client.LabelMatcher{
			{Type: client.EQUAL, Name: "env", Value: "prod"},
		},
	}
	allSeriesMatchers := []*client.LabelMatchers{{
		Matchers: []*client.LabelMatcher{
			{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: ".*"},
		},
	}}

	cfg := defaultIngesterTestConfig(t)
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), "test")
	for _, s := range series {
		req, _ := mockWriteRequest(t, s.lbls, s.value, s.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	tests := map[string]struct {
		startMs          int64
		endMs            int64
		expectedNames    []string
		expectedProdName []string
		expectedValues   []string
		expectedSeries   int
	}{
		"before head min": {
			startMs: 100,
			endMs:   1000,
		},
		"partially overlapping head min": {
			startMs: 50000,
			endMs:   150000,
			// LabelNames and LabelValues are head-level index lookups in TSDB when the range
			// overlaps [Head.MinTime(), Head.MaxTime()], while matchers/series check sample intervals.
			expectedNames:    []string{"__name__", "env", "only_new", "only_old"},
			expectedProdName: []string{"__name__", "env", "only_old"},
			expectedValues:   []string{"prod", "staging"},
			expectedSeries:   1,
		},
		"after head max": {
			startMs: 300000,
			endMs:   400000,
		},
		"overlapping full head range": {
			startMs:          90000,
			endMs:            210000,
			expectedNames:    []string{"__name__", "env", "only_new", "only_old"},
			expectedProdName: []string{"__name__", "env", "only_old"},
			expectedValues:   []string{"prod", "staging"},
			expectedSeries:   2,
		},
		"unbounded [0, MaxInt64]": {
			startMs:          0,
			endMs:            math.MaxInt64,
			expectedNames:    []string{"__name__", "env", "only_new", "only_old"},
			expectedProdName: []string{"__name__", "env", "only_old"},
			expectedValues:   []string{"prod", "staging"},
			expectedSeries:   2,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			lnRes, err := i.LabelNames(ctx, &client.LabelNamesRequest{
				StartTimestampMs: tc.startMs,
				EndTimestampMs:   tc.endMs,
			})
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.expectedNames, lnRes.LabelNames)

			lnMatchRes, err := i.LabelNames(ctx, &client.LabelNamesRequest{
				StartTimestampMs: tc.startMs,
				EndTimestampMs:   tc.endMs,
				Matchers:         envProdMatcher,
			})
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.expectedProdName, lnMatchRes.LabelNames)

			lvRes, err := i.LabelValues(ctx, &client.LabelValuesRequest{
				LabelName:        "env",
				StartTimestampMs: tc.startMs,
				EndTimestampMs:   tc.endMs,
			})
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.expectedValues, lvRes.LabelValues)

			seriesRes, err := i.MetricsForLabelMatchers(ctx, &client.MetricsForLabelMatchersRequest{
				StartTimestampMs: tc.startMs,
				EndTimestampMs:   tc.endMs,
				MatchersSet:      allSeriesMatchers,
			})
			require.NoError(t, err)
			assert.Len(t, seriesRes.Metric, tc.expectedSeries)
		})
	}
}

func Test_Ingester_LabelValue_MaxInflightQueryRequest(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.DefaultLimits.MaxInflightQueryRequests = 1
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	i.inflightQueryRequests.Add(1)

	// Mock request
	ctx := user.InjectOrgID(context.Background(), "test")

	wreq, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000)
	_, err = i.Push(ctx, wreq)
	require.NoError(t, err)

	rreq := &client.LabelValuesRequest{}
	_, err = i.LabelValues(ctx, rreq)
	require.Error(t, err)
	require.Equal(t, err, errTooManyInflightQueryRequests)
}

func Test_Ingester_Query(t *testing.T) {
	series := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000},
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "500"), 1, 110000},
		{labels.FromStrings("__name__", "test_2"), 2, 200000},
	}

	tests := map[string]struct {
		from     int64
		to       int64
		matchers []*client.LabelMatcher
		expected []cortexpb.TimeSeries
	}{
		"should return an empty response if no metric matches": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "unknown"},
			},
			expected: []cortexpb.TimeSeries{},
		},
		"should filter series by == matcher": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
			},
			expected: []cortexpb.TimeSeries{
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[0].lbls), Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 100000}}},
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[1].lbls), Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 110000}}},
			},
		},
		"should filter series by != matcher": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatcher{
				{Type: client.NOT_EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
			},
			expected: []cortexpb.TimeSeries{
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[2].lbls), Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 200000}}},
			},
		},
		"should filter series by =~ matcher": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatcher{
				{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: ".*_1"},
			},
			expected: []cortexpb.TimeSeries{
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[0].lbls), Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 100000}}},
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[1].lbls), Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 110000}}},
			},
		},
		"should filter series by !~ matcher": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatcher{
				{Type: client.REGEX_NO_MATCH, Name: model.MetricNameLabel, Value: ".*_1"},
			},
			expected: []cortexpb.TimeSeries{
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[2].lbls), Samples: []cortexpb.Sample{{Value: 2, TimestampMs: 200000}}},
			},
		},
		"should filter series by multiple matchers": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
				{Type: client.REGEX_MATCH, Name: "status", Value: "5.."},
			},
			expected: []cortexpb.TimeSeries{
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[1].lbls), Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 110000}}},
			},
		},
		"should filter series by matcher and time range": {
			from: 100000,
			to:   100000,
			matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
			},
			expected: []cortexpb.TimeSeries{
				{Labels: cortexpb.FromLabelsToLabelAdapters(series[0].lbls), Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 100000}}},
			},
		},
	}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series
	ctx := user.InjectOrgID(context.Background(), "test")

	for _, series := range series {
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	// Run tests
	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			req := &client.QueryRequest{
				StartTimestampMs: testData.from,
				EndTimestampMs:   testData.to,
				Matchers:         testData.matchers,
			}

			s := &mockQueryStreamServer{ctx: ctx}
			err = i.QueryStream(req, s)
			require.NoError(t, err)
			set, err := seriesSetFromResponseStream(s)
			require.NoError(t, err)
			r, err := client.SeriesSetToQueryResponse(set)
			require.NoError(t, err)
			assert.ElementsMatch(t, testData.expected, r.Timeseries)
		})
	}
}

func Test_Ingester_Query_MaxInflightQueryRequest(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.DefaultLimits.MaxInflightQueryRequests = 1
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	i.inflightQueryRequests.Add(1)

	// Mock request
	ctx := user.InjectOrgID(context.Background(), "test")

	wreq, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000)
	_, err = i.Push(ctx, wreq)
	require.NoError(t, err)

	rreq := &client.QueryRequest{}
	s := &mockQueryStreamServer{ctx: ctx}
	err = i.QueryStream(rreq, s)
	require.Error(t, err)
	require.Equal(t, err, errTooManyInflightQueryRequests)
}

func TestIngester_Query_ShouldNotCreateTSDBIfDoesNotExists(t *testing.T) {
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Mock request
	userID := "test"
	ctx := user.InjectOrgID(context.Background(), userID)
	req := &client.QueryRequest{}
	s := &mockQueryStreamServer{ctx: ctx}
	err = i.QueryStream(req, s)
	require.NoError(t, err)
	set, err := seriesSetFromResponseStream(s)
	require.NoError(t, err)
	r, err := client.SeriesSetToQueryResponse(set)
	require.NoError(t, err)
	require.Len(t, r.Timeseries, 0)

	// Check if the TSDB has been created
	_, tsdbCreated := i.TSDBState.dbs[userID]
	assert.False(t, tsdbCreated)
}

func Test_Ingester_Query_ResourceThresholdBreached(t *testing.T) {
	series := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000},
	}

	cfg := defaultIngesterTestConfig(t)
	cfg.DefaultLimits.MaxInflightQueryRequests = 1
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	limits := map[resource.Type]float64{
		resource.CPU:  0.5,
		resource.Heap: 0.5,
	}
	monitor := &mockResourceMonitor{cpu: 0.4, heap: 0.6}
	i.resourceBasedLimiter, err = limiter.NewResourceBasedLimiter(monitor, limits, nil, "ingester")
	require.NoError(t, err)

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series
	ctx := user.InjectOrgID(context.Background(), "test")

	for _, series := range series {
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	rreq := &client.QueryRequest{}
	s := &mockQueryStreamServer{ctx: ctx}
	err = i.QueryStream(rreq, s)
	require.Error(t, err)

	// Expected error from isRetryableError in blocks_store_queryable.go
	require.ErrorIs(t, err, limiter.ErrResourceLimitReached)
	require.Equal(t, int64(0), i.inflightQueryRequests.Load())

	// Verify that a query not blocked by the limiter still succeeds after the rejected request.
	monitor.heap = 0.4
	s = &mockQueryStreamServer{ctx: ctx}
	require.NoError(t, i.QueryStream(rreq, s))
}

func TestIngester_LabelValues_ShouldNotCreateTSDBIfDoesNotExists(t *testing.T) {
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Mock request
	userID := "test"
	ctx := user.InjectOrgID(context.Background(), userID)
	req := &client.LabelValuesRequest{}

	res, err := i.LabelValues(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, &client.LabelValuesResponse{}, res)

	// Check if the TSDB has been created
	_, tsdbCreated := i.TSDBState.dbs[userID]
	assert.False(t, tsdbCreated)
}

func TestIngester_LabelNames_ShouldNotCreateTSDBIfDoesNotExists(t *testing.T) {
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Mock request
	userID := "test"
	ctx := user.InjectOrgID(context.Background(), userID)
	req := &client.LabelNamesRequest{}

	res, err := i.LabelNames(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, &client.LabelNamesResponse{}, res)

	// Check if the TSDB has been created
	_, tsdbCreated := i.TSDBState.dbs[userID]
	assert.False(t, tsdbCreated)
}

func TestIngester_Push_ShouldNotCreateTSDBIfNotInActiveState(t *testing.T) {
	// Configure the lifecycler to not immediately join the ring, to make sure
	// the ingester will NOT be in the ACTIVE state when we'll push samples.
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 10 * time.Second

	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck
	require.Equal(t, ring.PENDING, i.lifecycler.GetState())

	// Mock request
	userID := "test"
	ctx := user.InjectOrgID(context.Background(), userID)
	req := &cortexpb.WriteRequest{}

	res, err := i.Push(ctx, req)
	assert.Equal(t, wrapWithUser(fmt.Errorf(errTSDBCreateIncompatibleState, "PENDING"), userID).Error(), err.Error())
	assert.Nil(t, res)

	// Check if the TSDB has been created
	_, tsdbCreated := i.TSDBState.dbs[userID]
	assert.False(t, tsdbCreated)
}

func TestIngester_getOrCreateTSDB_ShouldNotAllowToCreateTSDBIfIngesterStateIsNotActive(t *testing.T) {
	tests := map[string]struct {
		state       ring.InstanceState
		expectedErr error
	}{
		"not allow to create TSDB if in PENDING state": {
			state:       ring.PENDING,
			expectedErr: fmt.Errorf(errTSDBCreateIncompatibleState, ring.PENDING),
		},
		"not allow to create TSDB if in JOINING state": {
			state:       ring.JOINING,
			expectedErr: fmt.Errorf(errTSDBCreateIncompatibleState, ring.JOINING),
		},
		"not allow to create TSDB if in LEAVING state": {
			state:       ring.LEAVING,
			expectedErr: fmt.Errorf(errTSDBCreateIncompatibleState, ring.LEAVING),
		},
		"allow to create TSDB if in ACTIVE state": {
			state:       ring.ACTIVE,
			expectedErr: nil,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 60 * time.Second

			i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Switch ingester state to the expected one in the test
			if i.lifecycler.GetState() != testData.state {
				var stateChain []ring.InstanceState

				if testData.state == ring.LEAVING {
					stateChain = []ring.InstanceState{ring.ACTIVE, ring.LEAVING}
				} else {
					stateChain = []ring.InstanceState{testData.state}
				}

				for _, s := range stateChain {
					err = i.lifecycler.ChangeState(context.Background(), s)
					require.NoError(t, err)
				}
			}

			db, err := i.getOrCreateTSDB("test", false)
			assert.Equal(t, testData.expectedErr, err)

			if testData.expectedErr != nil {
				assert.Nil(t, db)
			} else {
				assert.NotNil(t, db)
			}
		})
	}
}

func Test_Ingester_MetricsForLabelMatchers(t *testing.T) {
	fixtures := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{labels.FromStrings("__name__", "test_1", "status", "200"), 1, 100000},
		{labels.FromStrings("__name__", "test_1", "status", "500"), 1, 110000},
		{labels.FromStrings("__name__", "test_2"), 2, 200000},
		// The two following series have the same FastFingerprint=e002a3a451262627
		{labels.FromStrings("__name__", "collision", "app", "l", "uniq0", "0", "uniq1", "1"), 1, 300000},
		{labels.FromStrings("__name__", "collision", "app", "m", "uniq0", "1", "uniq1", "1"), 1, 300000},
	}

	tests := map[string]struct {
		from                 int64
		to                   int64
		limit                int64
		matchers             []*client.LabelMatchers
		expected             []*cortexpb.Metric
		queryIngestersWithin time.Duration
	}{
		"should return an empty response if no metric match": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatchers{{
				Matchers: []*client.LabelMatcher{
					{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "unknown"},
				},
			}},
			expected: []*cortexpb.Metric{},
		},
		"should filter metrics by single matcher": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatchers{{
				Matchers: []*client.LabelMatcher{
					{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
				},
			}},
			expected: []*cortexpb.Metric{
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[0].lbls)},
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[1].lbls)},
			},
		},
		"should filter metrics by multiple matchers": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatchers{
				{
					Matchers: []*client.LabelMatcher{
						{Type: client.EQUAL, Name: "status", Value: "200"},
					},
				},
				{
					Matchers: []*client.LabelMatcher{
						{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_2"},
					},
				},
			},
			expected: []*cortexpb.Metric{
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[0].lbls)},
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[2].lbls)},
			},
		},
		"should filter metrics by time range and return empty when queried for older time ranges": {
			from: 100,
			to:   1000,
			matchers: []*client.LabelMatchers{{
				Matchers: []*client.LabelMatcher{
					{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
				},
			}},
			expected: []*cortexpb.Metric{},
		},
		"should filter metrics by time range if queryIngestersWithin is enabled": {
			from: 99999,
			to:   100001,
			matchers: []*client.LabelMatchers{{
				Matchers: []*client.LabelMatcher{
					{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
				},
			}},
			expected: []*cortexpb.Metric{
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[0].lbls)},
			},
			queryIngestersWithin: time.Hour,
		},
		"should not return duplicated metrics on overlapping matchers": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatchers{
				{
					Matchers: []*client.LabelMatcher{
						{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_1"},
					},
				},
				{
					Matchers: []*client.LabelMatcher{
						{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "test.*"},
					},
				},
			},
			expected: []*cortexpb.Metric{
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[0].lbls)},
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[1].lbls)},
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[2].lbls)},
			},
		},
		"should return all matching metrics even if their FastFingerprint collide": {
			from: math.MinInt64,
			to:   math.MaxInt64,
			matchers: []*client.LabelMatchers{{
				Matchers: []*client.LabelMatcher{
					{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "collision"},
				},
			}},
			expected: []*cortexpb.Metric{
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[3].lbls)},
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[4].lbls)},
			},
		},
		"should return only limited results": {
			from:  math.MinInt64,
			to:    math.MaxInt64,
			limit: 1,
			matchers: []*client.LabelMatchers{
				{
					Matchers: []*client.LabelMatcher{
						{Type: client.EQUAL, Name: "status", Value: "200"},
					},
				},
				{
					Matchers: []*client.LabelMatcher{
						{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "test_2"},
					},
				},
			},
			expected: []*cortexpb.Metric{
				{Labels: cortexpb.FromLabelsToLabelAdapters(fixtures[0].lbls)},
			},
		},
	}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push fixtures
	ctx := user.InjectOrgID(context.Background(), "test")

	for _, series := range fixtures {
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	// Run tests
	for testName, testData := range tests {

		t.Run(testName, func(t *testing.T) {
			limits := defaultLimitsTestConfig()
			limits.QueryIngestersWithin = model.Duration(testData.queryIngestersWithin)
			tenantLimits := newMockTenantLimits(map[string]*validation.Limits{"test": &limits})
			i.limits = validation.NewOverrides(limits, tenantLimits)

			req := &client.MetricsForLabelMatchersRequest{
				StartTimestampMs: testData.from,
				EndTimestampMs:   testData.to,
				MatchersSet:      testData.matchers,
				Limit:            testData.limit,
			}
			res, err := i.MetricsForLabelMatchers(ctx, req)
			require.NoError(t, err)
			assert.ElementsMatch(t, testData.expected, res.Metric)

			// Stream
			ss := mockMetricsForLabelMatchersStreamServer{ctx: ctx}
			err = i.MetricsForLabelMatchersStream(req, &ss)
			require.NoError(t, err)
			assert.ElementsMatch(t, testData.expected, ss.res.Metric)
		})
	}
}

func Test_Ingester_MetricsForLabelMatchers_Deduplication(t *testing.T) {
	const (
		userID    = "test"
		numSeries = 100000
	)

	now := util.TimeToMillis(time.Now())
	i := createIngesterWithSeries(t, userID, numSeries, 1, now, 1)
	ctx := user.InjectOrgID(context.Background(), "test")

	req := &client.MetricsForLabelMatchersRequest{
		StartTimestampMs: now,
		EndTimestampMs:   now,
		// Overlapping matchers to make sure series are correctly deduplicated.
		MatchersSet: []*client.LabelMatchers{
			{Matchers: []*client.LabelMatcher{
				{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "test.*"},
			}},
			{Matchers: []*client.LabelMatcher{
				{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "test.*0"},
			}},
		},
	}

	res, err := i.MetricsForLabelMatchers(ctx, req)
	require.NoError(t, err)
	require.Len(t, res.GetMetric(), numSeries)
}

func Benchmark_Ingester_MetricsForLabelMatchers(b *testing.B) {
	var (
		userID              = "test"
		numSeries           = 10000
		numSamplesPerSeries = 60 * 6 // 6h on 1 sample per minute
		startTimestamp      = util.TimeToMillis(time.Now())
		step                = int64(60000) // 1 sample per minute
	)

	i := createIngesterWithSeries(b, userID, numSeries, numSamplesPerSeries, startTimestamp, step)
	ctx := user.InjectOrgID(context.Background(), "test")

	// Flush the ingester to ensure blocks have been compacted, so we'll test
	// fetching labels from blocks.
	i.Flush()

	b.ReportAllocs()

	for b.Loop() {
		req := &client.MetricsForLabelMatchersRequest{
			StartTimestampMs: math.MinInt64,
			EndTimestampMs:   math.MaxInt64,
			MatchersSet: []*client.LabelMatchers{{Matchers: []*client.LabelMatcher{
				{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "test.*"},
			}}},
		}

		res, err := i.MetricsForLabelMatchers(ctx, req)
		require.NoError(b, err)
		require.Len(b, res.GetMetric(), numSeries)
	}
}

// createIngesterWithSeries creates an ingester and push numSeries with numSamplesPerSeries each.
func createIngesterWithSeries(t testing.TB, userID string, numSeries, numSamplesPerSeries int, startTimestamp, step int64) *Ingester {
	const maxBatchSize = 1000

	// Create ingester.
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
	})

	// Wait until it's ACTIVE.
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push fixtures.
	ctx := user.InjectOrgID(context.Background(), userID)

	for ts := startTimestamp; ts < startTimestamp+(step*int64(numSamplesPerSeries)); ts += step {
		for o := 0; o < numSeries; o += maxBatchSize {
			batchSize := min(maxBatchSize, numSeries-o)

			// Generate metrics and samples (1 for each series).
			metrics := make([]labels.Labels, 0, batchSize)
			samples := make([]cortexpb.Sample, 0, batchSize)

			for s := range batchSize {
				metrics = append(metrics, labels.FromStrings("__name__", fmt.Sprintf("test_%d", o+s)))
				samples = append(samples, cortexpb.Sample{
					TimestampMs: ts,
					Value:       1,
				})
			}

			// Send metrics to the ingester.
			req := cortexpb.ToWriteRequest(metrics, samples, nil, nil, cortexpb.API)
			_, err := i.Push(ctx, req)
			require.NoError(t, err)
		}
	}

	return i
}

func TestIngester_QueryStream(t *testing.T) {
	// Create ingester.
	cfg := defaultIngesterTestConfig(t)

	for _, enc := range encodings {
		t.Run(enc.String(), func(t *testing.T) {
			i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Wait until it's ACTIVE.
			test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			// Push series.
			ctx := user.InjectOrgID(context.Background(), userID)
			lbls := labels.FromStrings(labels.MetricName, "foo")
			var (
				req                    *cortexpb.WriteRequest
				expectedResponseChunks *client.QueryStreamResponse
			)
			switch enc {
			case encoding.PrometheusXorChunk:
				req, expectedResponseChunks = mockWriteRequest(t, lbls, 123000, 456)
			case encoding.PrometheusHistogramChunk:
				req, expectedResponseChunks = mockHistogramWriteRequest(t, lbls, 123000, 456, false)
			case encoding.PrometheusFloatHistogramChunk:
				req, expectedResponseChunks = mockHistogramWriteRequest(t, lbls, 123000, 456, true)
			}
			_, err = i.Push(ctx, req)
			require.NoError(t, err)

			// Create a GRPC server used to query back the data.
			serv := grpc.NewServer(grpc.StreamInterceptor(middleware.StreamServerUserHeaderInterceptor))
			defer serv.GracefulStop()
			client.RegisterIngesterServer(serv, i)

			listener, err := net.Listen("tcp", "localhost:0")
			require.NoError(t, err)

			go func() {
				require.NoError(t, serv.Serve(listener))
			}()

			// Query back the series using GRPC streaming.
			c, err := client.MakeIngesterClient(listener.Addr().String(), defaultClientTestConfig(), false)
			require.NoError(t, err)
			defer c.Close()

			queryRequest := &client.QueryRequest{
				StartTimestampMs: 0,
				EndTimestampMs:   200000,
				Matchers: []*client.LabelMatcher{{
					Type:  client.EQUAL,
					Name:  model.MetricNameLabel,
					Value: "foo",
				}},
			}

			chunksTest := func(t *testing.T) {
				s, err := c.QueryStream(ctx, queryRequest)
				require.NoError(t, err)

				count := 0
				var lastResp *client.QueryStreamResponse
				for {
					resp, err := s.Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					count += len(resp.Chunkseries)
					lastResp = resp
				}
				require.Equal(t, 1, count)
				require.Equal(t, expectedResponseChunks, lastResp)
			}

			t.Run("chunks", chunksTest)
		})
	}
}

func TestIngester_QueryStreamManySamplesChunks(t *testing.T) {
	// Create ingester.
	cfg := defaultIngesterTestConfig(t)

	reg := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE.
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series.
	ctx := user.InjectOrgID(context.Background(), userID)

	const samplesCount = 1000000
	samples := make([]cortexpb.Sample, 0, samplesCount)

	for i := range samplesCount {
		samples = append(samples, cortexpb.Sample{
			Value:       float64(i),
			TimestampMs: int64(i),
		})
	}

	// 100k samples in chunks use about 154 KiB,
	_, err = i.Push(ctx, writeRequestSingleSeries(labels.FromStrings("__name__", "foo", "l", "1"), samples[0:100000]))
	require.NoError(t, err)

	// 1M samples in chunks use about 1.51 MiB,
	_, err = i.Push(ctx, writeRequestSingleSeries(labels.FromStrings("__name__", "foo", "l", "2"), samples))
	require.NoError(t, err)

	// 500k samples in chunks need 775 KiB,
	_, err = i.Push(ctx, writeRequestSingleSeries(labels.FromStrings("__name__", "foo", "l", "3"), samples[0:500000]))
	require.NoError(t, err)

	// Create a GRPC server used to query back the data.
	serv := grpc.NewServer(grpc.StreamInterceptor(middleware.StreamServerUserHeaderInterceptor))
	defer serv.GracefulStop()
	client.RegisterIngesterServer(serv, i)

	listener, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	go func() {
		require.NoError(t, serv.Serve(listener))
	}()

	// Query back the series using GRPC streaming.
	c, err := client.MakeIngesterClient(listener.Addr().String(), defaultClientTestConfig(), false)
	require.NoError(t, err)
	defer c.Close()

	s, err := c.QueryStream(ctx, &client.QueryRequest{
		StartTimestampMs: 0,
		EndTimestampMs:   samplesCount + 1,

		Matchers: []*client.LabelMatcher{{
			Type:  client.EQUAL,
			Name:  model.MetricNameLabel,
			Value: "foo",
		}},
	})
	require.NoError(t, err)

	recvMsgs := 0
	series := 0
	totalSamples := 0
	totalChunks := 0

	for {
		resp, err := s.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.True(t, len(resp.Chunkseries) > 0) // No empty messages.

		recvMsgs++
		series += len(resp.Chunkseries)

		for _, ts := range resp.Chunkseries {
			for _, c := range ts.Chunks {
				enc := encoding.Encoding(c.Encoding).PromChunkEncoding()
				require.True(t, enc != chunkenc.EncNone)
				chk, err := chunkenc.FromData(enc, c.Data)
				require.NoError(t, err)
				totalSamples += chk.NumSamples()
			}
			totalChunks += len(ts.Chunks)
		}
	}

	// As ingester doesn't guarantee sorting of series, we can get 2 (100k + 500k in first, 1M in second)
	// or 3 messages (100k or 500k first, 1M second, and 500k or 100k last).

	require.True(t, 2 <= recvMsgs && recvMsgs <= 3)
	require.Equal(t, 3, series)
	require.Equal(t, 100000+500000+samplesCount, totalSamples)
	require.Equal(t, 13335, totalChunks)
	require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_ingester_queried_chunks The total number of chunks returned from queries.
		# TYPE cortex_ingester_queried_chunks histogram
		cortex_ingester_queried_chunks_bucket{le="10"} 0
		cortex_ingester_queried_chunks_bucket{le="80"} 0
		cortex_ingester_queried_chunks_bucket{le="640"} 0
		cortex_ingester_queried_chunks_bucket{le="5120"} 0
		cortex_ingester_queried_chunks_bucket{le="40960"} 1
		cortex_ingester_queried_chunks_bucket{le="327680"} 1
		cortex_ingester_queried_chunks_bucket{le="2.62144e+06"} 1
		cortex_ingester_queried_chunks_bucket{le="+Inf"} 1
		cortex_ingester_queried_chunks_sum 13335
		cortex_ingester_queried_chunks_count 1
	`), `cortex_ingester_queried_chunks`))
}

func writeRequestSingleSeries(lbls labels.Labels, samples []cortexpb.Sample) *cortexpb.WriteRequest {
	req := &cortexpb.WriteRequest{
		Source: cortexpb.API,
	}

	ts := cortexpb.TimeSeries{
		Labels:  cortexpb.FromLabelsToLabelAdapters(lbls),
		Samples: samples}
	req.Timeseries = append(req.Timeseries, cortexpb.PreallocTimeseries{TimeSeries: &ts})

	return req
}

type mockMetricsForLabelMatchersStreamServer struct {
	grpc.ServerStream
	ctx context.Context
	res client.MetricsForLabelMatchersStreamResponse
}

func (m *mockMetricsForLabelMatchersStreamServer) Send(response *client.MetricsForLabelMatchersStreamResponse) error {
	m.res.Metric = append(m.res.Metric, response.Metric...)
	return nil
}

func (m *mockMetricsForLabelMatchersStreamServer) Context() context.Context {
	return m.ctx
}

type wrappedExpandedPostingsCache struct {
	cortex_tsdb.ExpandedPostingsCache

	purgeDelay time.Duration
}

func (w *wrappedExpandedPostingsCache) PurgeExpiredItems() {
	time.Sleep(w.purgeDelay)
	w.ExpandedPostingsCache.PurgeExpiredItems()
}

type mockQueryStreamServer struct {
	grpc.ServerStream
	ctx         context.Context
	shouldPanic bool

	series []client.TimeSeriesChunk
}

func (m *mockQueryStreamServer) Send(response *client.QueryStreamResponse) error {
	if m.shouldPanic {
		panic("runtime error")
	}
	m.series = append(m.series, response.Chunkseries...)
	return nil
}

func (m *mockQueryStreamServer) Context() context.Context {
	return m.ctx
}

func BenchmarkIngester_QueryStream_Chunks(b *testing.B) {
	tc := []struct {
		samplesCount, seriesCount int
	}{
		{samplesCount: 10, seriesCount: 10},
		{samplesCount: 10, seriesCount: 50},
		{samplesCount: 10, seriesCount: 100},
		{samplesCount: 50, seriesCount: 10},
		{samplesCount: 50, seriesCount: 50},
		{samplesCount: 50, seriesCount: 100},
	}

	for _, c := range tc {
		b.Run(fmt.Sprintf("samplesCount=%v; seriesCount=%v", c.samplesCount, c.seriesCount), func(b *testing.B) {
			benchmarkQueryStream(b, c.samplesCount, c.seriesCount)
		})
	}
}

func BenchmarkIngester_QueryStreamChunks_MatcherOptimization(b *testing.B) {
	tests := map[string]struct {
		matchers    []*labels.Matcher
		description string
	}{
		"metric name with regex matchers": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "test_metric"),
				labels.MustNewMatcher(labels.MatchRegexp, "region", ".+"),
				labels.MustNewMatcher(labels.MatchRegexp, "job", ".+"),
			},
			description: "Metric name with .+ regex matchers",
		},
		"metric name with not equal empty": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "test_metric"),
				labels.MustNewMatcher(labels.MatchNotEqual, "env", ""),
				labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""),
			},
			description: "Metric name with != \"\" matchers",
		},
		"metric name with sparse label": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "test_metric"),
				labels.MustNewMatcher(labels.MatchRegexp, "sparse_label", ".+"),
			},
			description: "Metric name with sparse label matcher",
		},
		"complex matchers": {
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "test_metric"),
				labels.MustNewMatcher(labels.MatchRegexp, "region", ".+"),
				labels.MustNewMatcher(labels.MatchRegexp, "job", ".+"),
				labels.MustNewMatcher(labels.MatchRegexp, "env", ".+"),
				labels.MustNewMatcher(labels.MatchRegexp, "pod", ".+"),
			},
			description: "Complex matchers with .+ regex",
		},
	}

	for testName, testData := range tests {
		b.Run(testName+"_optimization_disabled", func(b *testing.B) {
			benchmarkQueryStreamChunksWithMatcherOptimization(b, false, testData.matchers, testData.description+" without optimization")
		})
		b.Run(testName+"_optimization_enabled", func(b *testing.B) {
			benchmarkQueryStreamChunksWithMatcherOptimization(b, true, testData.matchers, testData.description+" with optimization")
		})
	}
}

func benchmarkQueryStreamChunksWithMatcherOptimization(b *testing.B, enableMatcherOptimization bool, matchers []*labels.Matcher, description string) {
	const userID = "test"

	cfg := defaultIngesterTestConfig(b)
	cfg.EnableMatcherOptimization = enableMatcherOptimization

	i, err := prepareIngesterWithBlocksStorage(b, cfg, prometheus.NewRegistry())
	require.NoError(b, err)
	require.NoError(b, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(b, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)

	for s := range 1000 {
		// Create base labels
		labelPairs := []string{
			labels.MetricName, "test_metric",
			"region", fmt.Sprintf("region-%d", s%10),
			"job", fmt.Sprintf("job-%d", s%20),
			"env", fmt.Sprintf("env-%d", s%5),
			"pod", fmt.Sprintf("pod-%d", s%1000),
		}

		// Add sparse label only for half of the series
		if s%2 == 0 {
			labelPairs = append(labelPairs, "sparse_label", fmt.Sprintf("sparse-%d", s%50))
		}

		lbls := labels.FromStrings(labelPairs...)

		samples := make([]cortexpb.Sample, 0, 5)
		for t := range 5 {
			samples = append(samples, cortexpb.Sample{
				Value:       float64(s + t),
				TimestampMs: int64(s*5 + t),
			})
		}

		// Create labels slice with same length as samples
		labelsSlice := make([]labels.Labels, len(samples))
		for j := range labelsSlice {
			labelsSlice[j] = lbls
		}

		req := cortexpb.ToWriteRequest(labelsSlice, samples, nil, nil, cortexpb.API)
		_, err = i.Push(ctx, req)
		require.NoError(b, err)
	}

	db, err := i.getTSDB(userID)
	require.NoError(b, err)
	require.NotNil(b, db)

	mockStream := &mockQueryStreamServer{ctx: ctx}
	sm := (&storepb.ShardInfo{
		TotalShards: 0,
	}).Matcher(nil)

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		numSeries, numSamples, _, numChunks, err := i.queryStreamChunks(
			ctx, userID, db, 0, 5000, matchers, sm, mockStream)

		require.NoError(b, err)
		require.Greater(b, numSeries, 0)
		require.Greater(b, numSamples, 0)
		require.Greater(b, numChunks, 0)

		// Reset the mock stream for next iteration
		mockStream.series = mockStream.series[:0]
	}
}

func benchmarkQueryStream(b *testing.B, samplesCount, seriesCount int) {
	cfg := defaultIngesterTestConfig(b)

	// Create ingester.
	i, err := prepareIngesterWithBlocksStorage(b, cfg, prometheus.NewRegistry())
	require.NoError(b, err)
	require.NoError(b, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE.
	test.Poll(b, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series.
	ctx := user.InjectOrgID(context.Background(), userID)

	samples := make([]cortexpb.Sample, 0, samplesCount)

	for i := range samplesCount {
		samples = append(samples, cortexpb.Sample{
			Value:       float64(i),
			TimestampMs: int64(i),
		})
	}

	for s := range seriesCount {
		_, err = i.Push(ctx, writeRequestSingleSeries(labels.FromStrings("__name__", "foo", "l", strconv.Itoa(s)), samples))
		require.NoError(b, err)
	}

	req := &client.QueryRequest{
		StartTimestampMs: 0,
		EndTimestampMs:   int64(samplesCount + 1),

		Matchers: []*client.LabelMatcher{{
			Type:  client.EQUAL,
			Name:  model.MetricNameLabel,
			Value: "foo",
		}},
	}

	mockStream := &mockQueryStreamServer{ctx: ctx}

	b.ReportAllocs()

	for b.Loop() {
		err := i.QueryStream(req, mockStream)
		require.NoError(b, err)
	}
}

func mockWriteRequest(t *testing.T, lbls labels.Labels, value float64, timestampMs int64) (*cortexpb.WriteRequest, *client.QueryStreamResponse) {
	samples := []cortexpb.Sample{
		{
			TimestampMs: timestampMs,
			Value:       value,
		},
	}

	req := cortexpb.ToWriteRequest([]labels.Labels{lbls}, samples, nil, nil, cortexpb.API)

	chunk := chunkenc.NewXORChunk()
	app, err := chunk.Appender()
	require.NoError(t, err)
	app.Append(timestampMs, value)
	chunk.Compact()

	expectedQueryStreamResChunks := &client.QueryStreamResponse{
		Chunkseries: []client.TimeSeriesChunk{
			{
				Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
				Chunks: []client.Chunk{
					{
						StartTimestampMs: timestampMs,
						EndTimestampMs:   timestampMs,
						Encoding:         int32(encoding.PrometheusXorChunk),
						Data:             chunk.Bytes(),
					},
				},
			},
		},
	}

	return req, expectedQueryStreamResChunks
}

func mockHistogramWriteRequest(t *testing.T, lbls labels.Labels, value int64, timestampMs int64, float bool) (*cortexpb.WriteRequest, *client.QueryStreamResponse) {
	var (
		histograms []cortexpb.WrappedHistogram
		h          *histogram.Histogram
		fh         *histogram.FloatHistogram
		c          chunkenc.Chunk
	)
	if float {
		fh = tsdbutil.GenerateTestFloatHistogram(value)
		histograms = []cortexpb.WrappedHistogram{
			cortexpb.WrapHistogram(cortexpb.FloatHistogramToHistogramProto(timestampMs, fh)),
		}
		c = chunkenc.NewFloatHistogramChunk()
	} else {
		h = tsdbutil.GenerateTestHistogram(value)
		histograms = []cortexpb.WrappedHistogram{
			cortexpb.WrapHistogram(cortexpb.HistogramToHistogramProto(timestampMs, h)),
		}
		c = chunkenc.NewHistogramChunk()
	}

	app, err := c.Appender()
	require.NoError(t, err)
	if float {
		_, _, _, err = app.AppendFloatHistogram(nil, timestampMs, fh, true)
	} else {
		_, _, _, err = app.AppendHistogram(nil, timestampMs, h, true)
	}
	require.NoError(t, err)
	c.Compact()

	req := cortexpb.ToWriteRequest([]labels.Labels{lbls}, nil, nil, histograms, cortexpb.API)
	enc := int32(encoding.PrometheusHistogramChunk)
	if float {
		enc = int32(encoding.PrometheusFloatHistogramChunk)
	}
	expectedQueryStreamResChunks := &client.QueryStreamResponse{
		Chunkseries: []client.TimeSeriesChunk{
			{
				Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
				Chunks: []client.Chunk{
					{
						StartTimestampMs: timestampMs,
						EndTimestampMs:   timestampMs,
						Encoding:         enc,
						Data:             c.Bytes(),
					},
				},
			},
		},
	}

	return req, expectedQueryStreamResChunks
}

func prepareIngesterWithBlocksStorage(t testing.TB, ingesterCfg Config, registerer prometheus.Registerer) (*Ingester, error) {
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	return prepareIngesterWithBlocksStorageAndLimits(t, ingesterCfg, limits, nil, "", registerer)
}

func prepareIngesterWithBlocksStorageAndLimits(t testing.TB, ingesterCfg Config, limits validation.Limits, tenantLimits validation.TenantLimits, dataDir string, registerer prometheus.Registerer) (*Ingester, error) {
	// Create a data dir if none has been provided.
	if dataDir == "" {
		dataDir = t.TempDir()
	}

	bucketDir := t.TempDir()

	overrides := validation.NewOverrides(limits, tenantLimits)

	ingesterCfg.BlocksStorageConfig.TSDB.Dir = dataDir
	ingesterCfg.BlocksStorageConfig.Bucket.Backend = "filesystem"
	ingesterCfg.BlocksStorageConfig.Bucket.Filesystem.Directory = bucketDir

	ingester, err := New(ingesterCfg, overrides, registerer, log.NewNopLogger(), nil)
	if err != nil {
		return nil, err
	}

	return ingester, nil
}

type mockResourceMonitor struct {
	cpu  float64
	heap float64
}

func (m *mockResourceMonitor) GetCPUUtilization() float64 {
	return m.cpu
}

func (m *mockResourceMonitor) GetHeapUtilization() float64 {
	return m.heap
}

func TestIngester_OpenExistingTSDBOnStartup(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		concurrency int
		setup       func(*testing.T, string)
		check       func(*testing.T, *Ingester)
		expectedErr string
	}{
		"should not load TSDB if the user directory is empty": {
			concurrency: 10,
			setup: func(t *testing.T, dir string) {
				require.NoError(t, os.Mkdir(filepath.Join(dir, "user0"), 0700))
			},
			check: func(t *testing.T, i *Ingester) {
				db, err := i.getTSDB("user0")
				require.Nil(t, db)
				require.ErrorIs(t, err, errNoUserDb)
			},
		},
		"should not load any TSDB if the root directory is empty": {
			concurrency: 10,
			setup:       func(t *testing.T, dir string) {},
			check: func(t *testing.T, i *Ingester) {
				require.Zero(t, len(i.TSDBState.dbs))
			},
		},
		"should not load any TSDB is the root directory is missing": {
			concurrency: 10,
			setup: func(t *testing.T, dir string) {
				require.NoError(t, os.Remove(dir))
			},
			check: func(t *testing.T, i *Ingester) {
				require.Zero(t, len(i.TSDBState.dbs))
			},
		},
		"should load TSDB for any non-empty user directory": {
			concurrency: 10,
			setup: func(t *testing.T, dir string) {
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user0", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user1", "dummy"), 0700))
				require.NoError(t, os.Mkdir(filepath.Join(dir, "user2"), 0700))
			},
			check: func(t *testing.T, i *Ingester) {
				require.Equal(t, 2, len(i.TSDBState.dbs))
				db0, err := i.getTSDB("user0")
				require.NotNil(t, db0)
				require.Nil(t, err)
				db1, err := i.getTSDB("user1")
				require.NotNil(t, db1)
				require.Nil(t, err)
				db2, err := i.getTSDB("user2")
				require.Nil(t, db2)
				require.ErrorIs(t, err, errNoUserDb)
			},
		},
		"should load all TSDBs on concurrency < number of TSDBs": {
			concurrency: 2,
			setup: func(t *testing.T, dir string) {
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user0", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user1", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user2", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user3", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user4", "dummy"), 0700))
			},
			check: func(t *testing.T, i *Ingester) {
				require.Equal(t, 5, len(i.TSDBState.dbs))
				require.NotNil(t, getTSDB(t, i, "user0"))
				require.NotNil(t, getTSDB(t, i, "user1"))
				require.NotNil(t, getTSDB(t, i, "user2"))
				require.NotNil(t, getTSDB(t, i, "user3"))
				require.NotNil(t, getTSDB(t, i, "user4"))
			},
		},
		"should fail and rollback if an error occur while loading a TSDB on concurrency > number of TSDBs": {
			concurrency: 10,
			setup: func(t *testing.T, dir string) {
				// Create a fake TSDB on disk with an empty chunks head segment file (it's invalid unless
				// it's the last one and opening TSDB should fail).
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user0", "wal", ""), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user0", "chunks_head", ""), 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "user0", "chunks_head", "00000001"), nil, 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "user0", "chunks_head", "00000002"), nil, 0700))

				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user1", "dummy"), 0700))
			},
			check: func(t *testing.T, i *Ingester) {
				require.Equal(t, 0, len(i.TSDBState.dbs))
				db0, err := i.getTSDB("user0")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db0)
				db1, err := i.getTSDB("user1")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db1)
			},
			expectedErr: "unable to open TSDB for user user0",
		},
		"should fail and rollback if an error occur while loading a TSDB on concurrency < number of TSDBs": {
			concurrency: 2,
			setup: func(t *testing.T, dir string) {
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user0", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user1", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user3", "dummy"), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user4", "dummy"), 0700))

				// Create a fake TSDB on disk with an empty chunks head segment file (it's invalid unless
				// it's the last one and opening TSDB should fail).
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user2", "wal", ""), 0700))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "user2", "chunks_head", ""), 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "user2", "chunks_head", "00000001"), nil, 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "user2", "chunks_head", "00000002"), nil, 0700))
			},
			check: func(t *testing.T, i *Ingester) {
				require.Equal(t, 0, len(i.TSDBState.dbs))
				db, err := i.getTSDB("user0")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db)
				db, err = i.getTSDB("user1")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db)
				db, err = i.getTSDB("user2")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db)
				db, err = i.getTSDB("user3")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db)
				db, err = i.getTSDB("user4")
				require.ErrorIs(t, err, errNoUserDb)
				require.Nil(t, db)
			},
			expectedErr: "unable to open TSDB for user user2",
		},
	}

	for name, test := range tests {
		testName := name
		testData := test
		t.Run(testName, func(t *testing.T) {
			limits := defaultLimitsTestConfig()

			overrides := validation.NewOverrides(limits, nil)

			// Create a temporary directory for TSDB
			tempDir := t.TempDir()

			ingesterCfg := defaultIngesterTestConfig(t)
			ingesterCfg.BlocksStorageConfig.TSDB.Dir = tempDir
			ingesterCfg.BlocksStorageConfig.TSDB.MaxTSDBOpeningConcurrencyOnStartup = testData.concurrency
			ingesterCfg.BlocksStorageConfig.Bucket.Backend = "s3"
			ingesterCfg.BlocksStorageConfig.Bucket.S3.Endpoint = "localhost"

			// setup the tsdbs dir
			testData.setup(t, tempDir)

			ingester, err := New(ingesterCfg, overrides, prometheus.NewRegistry(), log.NewNopLogger(), nil)
			require.NoError(t, err)

			startErr := services.StartAndAwaitRunning(context.Background(), ingester)
			if testData.expectedErr == "" {
				require.NoError(t, startErr)
			} else {
				require.Error(t, startErr)
				assert.Contains(t, startErr.Error(), testData.expectedErr)
			}

			defer services.StopAndAwaitTerminated(context.Background(), ingester) //nolint:errcheck
			testData.check(t, ingester)
		})
	}
}

func getTSDB(t *testing.T, i *Ingester, uId string) *userTSDB {
	db, err := i.getTSDB(uId)
	require.NoError(t, err)
	return db
}

func TestIngester_shipBlocks(t *testing.T) {
	testCases := map[string]struct {
		ss                   bucketindex.Status
		expectetNumberOfCall int
	}{
		"should ship blocks if status ok": {
			ss:                   bucketindex.Status{Version: bucketindex.IndexVersion1, Status: bucketindex.Ok},
			expectetNumberOfCall: 1,
		},
		"should not ship on cmk errors": {
			ss:                   bucketindex.Status{Version: bucketindex.IndexVersion1, Status: bucketindex.CustomerManagedKeyError},
			expectetNumberOfCall: 0,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {

			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0
			cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 2

			// Create ingester
			i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Wait until it's ACTIVE
			test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			// Create the TSDB for 3 users and then replace the shipper with the mocked one
			mocks := []*shipperMock{}
			for _, userID := range []string{"user-1", "user-2", "user-3"} {
				bucketindex.WriteSyncStatus(context.Background(), i.TSDBState.bucket, userID, tc.ss, log.NewNopLogger())
				userDB, err := i.getOrCreateTSDB(userID, false)
				require.NoError(t, err)
				require.NotNil(t, userDB)

				m := &shipperMock{}
				m.On("Sync", mock.Anything).Return(0, nil)
				mocks = append(mocks, m)

				userDB.shipper = m
			}

			// Ship blocks and assert on the mocked shipper
			i.shipBlocks(context.Background(), nil)

			for _, m := range mocks {
				m.AssertNumberOfCalls(t, "Sync", tc.expectetNumberOfCall)
			}
		})
	}
}

func TestIngester_dontShipBlocksWhenTenantDeletionMarkerIsPresent(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 2

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	// Use in-memory bucket.
	bucket := objstore.NewInMemBucket()

	i.TSDBState.bucket = bucket
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleWithMetadata(t, i)
	require.Equal(t, int64(1), i.TSDBState.seriesCount.Load())
	i.compactBlocks(context.Background(), true, nil)
	require.Equal(t, int64(0), i.TSDBState.seriesCount.Load())
	i.shipBlocks(context.Background(), nil)

	numObjects := len(bucket.Objects())
	require.NotZero(t, numObjects)

	require.NoError(t, users.WriteTenantDeletionMark(context.Background(), objstore.WithNoopInstr(bucket), userID, users.NewTenantDeletionMark(time.Now())))
	numObjects++ // For deletion marker

	db, err := i.getTSDB(userID)
	require.NotNil(t, db)
	require.NoError(t, err)
	db.lastDeletionMarkCheck.Store(0)

	// After writing tenant deletion mark,
	pushSingleSampleWithMetadata(t, i)
	require.Equal(t, int64(1), i.TSDBState.seriesCount.Load())
	i.compactBlocks(context.Background(), true, nil)
	require.Equal(t, int64(0), i.TSDBState.seriesCount.Load())
	i.shipBlocks(context.Background(), nil)

	numObjectsAfterMarkingTenantForDeletion := len(bucket.Objects())
	require.Equal(t, numObjects, numObjectsAfterMarkingTenantForDeletion)
	require.Equal(t, tsdbTenantMarkedForDeletion, i.closeAndDeleteUserTSDBIfIdle(userID, 0))
}

func TestIngester_seriesCountIsCorrectAfterClosingTSDBForDeletedTenant(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 2

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	// Use in-memory bucket.
	bucket := objstore.NewInMemBucket()

	// Write tenant deletion mark.
	require.NoError(t, users.WriteTenantDeletionMark(context.Background(), objstore.WithNoopInstr(bucket), userID, users.NewTenantDeletionMark(time.Now())))

	i.TSDBState.bucket = bucket
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleWithMetadata(t, i)
	require.Equal(t, int64(1), i.TSDBState.seriesCount.Load())

	// We call shipBlocks to check for deletion marker (it happens inside this method).
	i.shipBlocks(context.Background(), nil)

	// Verify that tenant deletion mark was found.
	db, err := i.getTSDB(userID)
	require.NotNil(t, db)
	require.NoError(t, err)
	require.True(t, db.deletionMarkFound.Load())

	// If we try to close TSDB now, it should succeed, even though TSDB is not idle and empty.
	require.Equal(t, uint64(1), db.Head().NumSeries())
	require.Equal(t, tsdbTenantMarkedForDeletion, i.closeAndDeleteUserTSDBIfIdle(userID, 0))

	// Closing should decrease series count.
	require.Equal(t, int64(0), i.TSDBState.seriesCount.Load())
}

func TestIngester_sholdUpdateCacheShippedBlocks(t *testing.T) {
	ctx := context.Background()
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 2

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, i))
	defer services.StopAndAwaitTerminated(ctx, i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	mockUserShipper(t, i)

	// Mock the shipper meta (no blocks).
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	err = db.updateCachedShippedBlocks()
	require.NoError(t, err)

	require.Equal(t, len(db.getCachedShippedBlocks()), 0)
	shippedBlock, _ := ulid.Parse("01D78XZ44G0000000000000000")

	require.NoError(t, shipper.WriteMetaFile(log.NewNopLogger(), db.shipperMetadataFilePath, &shipper.Meta{
		Version:  shipper.MetaVersion1,
		Uploaded: []ulid.ULID{shippedBlock},
	}))

	err = db.updateCachedShippedBlocks()
	require.NoError(t, err)

	require.Equal(t, len(db.getCachedShippedBlocks()), 1)
}

func TestIngester_closeAndDeleteUserTSDBIfIdle_shouldNotCloseTSDBIfShippingIsInProgress(t *testing.T) {
	ctx := context.Background()
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 2

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, i))
	defer services.StopAndAwaitTerminated(ctx, i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Mock the shipper to slow down Sync() execution.
	s := mockUserShipper(t, i)
	s.On("Sync", mock.Anything).Run(func(args mock.Arguments) {
		time.Sleep(3 * time.Second)
	}).Return(0, nil)

	// Mock the shipper meta (no blocks).
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NoError(t, shipper.WriteMetaFile(log.NewNopLogger(), db.shipperMetadataFilePath, &shipper.Meta{
		Version: shipper.MetaVersion1,
	}))

	// Run blocks shipping in a separate go routine.
	go i.shipBlocks(ctx, nil)

	// Wait until shipping starts.
	test.Poll(t, 1*time.Second, activeShipping, func() any {
		db.stateMtx.RLock()
		defer db.stateMtx.RUnlock()
		return db.state
	})
	assert.Equal(t, tsdbNotActive, i.closeAndDeleteUserTSDBIfIdle(userID, 0))
}

func TestIngester_closingAndOpeningTsdbConcurrently(t *testing.T) {
	ctx := context.Background()
	cfg := defaultIngesterTestConfig(t)

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, i))
	defer services.StopAndAwaitTerminated(ctx, i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	_, err = i.getOrCreateTSDB(userID, false)
	require.NoError(t, err)

	iterations := 5000
	chanErr := make(chan error, 1)
	quit := make(chan bool)

	go func() {
		for {
			select {
			case <-quit:
				return
			default:
				_, err = i.getOrCreateTSDB(userID, false)
				if err != nil {
					chanErr <- err
				}
			}
		}
	}()

	for range iterations {
		i.closeAndDeleteUserTSDBIfIdle(userID, 0)
	}

	select {
	case err := <-chanErr:
		assert.Fail(t, err.Error())
		quit <- true
	default:
		quit <- true
	}
}

func TestIngester_idleCloseEmptyTSDB(t *testing.T) {
	ctx := context.Background()
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.ShipInterval = 1 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = 1 * time.Minute

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, i))
	defer services.StopAndAwaitTerminated(ctx, i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	db, err := i.getOrCreateTSDB(userID, true)
	require.NoError(t, err)
	require.NotNil(t, db)

	// Run compaction and shipping.
	i.compactBlocks(context.Background(), true, nil)
	i.shipBlocks(context.Background(), nil)

	// Make sure we can close completely empty TSDB without problems.
	require.Equal(t, tsdbIdleClosed, i.closeAndDeleteUserTSDBIfIdle(userID, 0))

	// Verify that it was closed.
	db, err = i.getTSDB(userID)
	require.ErrorIs(t, err, errNoUserDb)
	require.Nil(t, db)

	// And we can recreate it again, if needed.
	db, err = i.getOrCreateTSDB(userID, true)
	require.NoError(t, err)
	require.NotNil(t, db)
}

func TestIngester_ReadNotFailWhenTSDBIsBeingDeleted(t *testing.T) {

	tc := map[string]struct {
		state tsdbState
	}{
		"closingTsdb": {state: closing},
		"closedTsdb":  {state: closed},
	}
	for name, c := range tc {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cfg := defaultIngesterTestConfig(t)
			cfg.BlocksStorageConfig.TSDB.KeepUserTSDBOpenOnShutdown = true

			// Create ingester
			i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)

			require.NoError(t, services.StartAndAwaitRunning(ctx, i))
			defer services.StopAndAwaitTerminated(ctx, i) //nolint:errcheck

			// Wait until it's ACTIVE
			test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			pushSingleSampleAtTime(t, i, 1*time.Minute.Milliseconds())

			db, err := i.getOrCreateTSDB(userID, true)
			require.NoError(t, err)
			require.NotNil(t, db)

			err = db.Close()
			require.NoError(t, err)

			casSuccess, _ := db.casState(active, c.state)
			require.True(t, casSuccess)

			// Mock request
			ctx = user.InjectOrgID(context.Background(), userID)

			err = i.QueryStream(&client.QueryRequest{EndTimestampMs: 10 * time.Minute.Milliseconds()}, &mockQueryStreamServer{ctx: ctx})
			require.NoError(t, err)

			_, err = i.LabelNames(ctx, &client.LabelNamesRequest{Limit: int64(1)})
			require.NoError(t, err)

			_, err = i.LabelValues(ctx, &client.LabelValuesRequest{Limit: int64(1)})
			require.NoError(t, err)

			_, err = i.MetricsForLabelMatchers(ctx, &client.MetricsForLabelMatchersRequest{Limit: int64(1)})
			require.NoError(t, err)
		})
	}
}

type shipperMock struct {
	mock.Mock
}

// Sync mocks Shipper.Sync()
func (m *shipperMock) Sync(ctx context.Context) (uploaded int, err error) {
	args := m.Called(ctx)
	return args.Int(0), args.Error(1)
}

// Close mocks Shipper.Close()
func (m *shipperMock) Close() error {
	return nil
}

func TestIngester_invalidSamplesDontChangeLastUpdateTime(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)
	sampleTimestamp := int64(model.Now())

	{
		req, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test"), 0, sampleTimestamp)
		_, err = i.Push(ctx, req)
		require.NoError(t, err)
	}

	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	lastUpdate := db.lastUpdate.Load()

	// Wait until 1 second passes.
	test.Poll(t, 1*time.Second, time.Now().Unix()+1, func() any {
		return time.Now().Unix()
	})

	// Push another sample to the same metric and timestamp, with different value. We expect to get error.
	{
		req, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test"), 1, sampleTimestamp)
		_, err = i.Push(ctx, req)
		require.Error(t, err)
	}

	// Make sure last update hasn't changed.
	require.Equal(t, lastUpdate, db.lastUpdate.Load())
}

func TestIngester_flushing(t *testing.T) {
	for name, tc := range map[string]struct {
		setupIngester func(cfg *Config)
		action        func(t *testing.T, i *Ingester, reg *prometheus.Registry)
	}{
		"ingesterShutdown": {
			setupIngester: func(cfg *Config) {
				cfg.BlocksStorageConfig.TSDB.FlushBlocksOnShutdown = true
				cfg.BlocksStorageConfig.TSDB.KeepUserTSDBOpenOnShutdown = true
			},
			action: func(t *testing.T, i *Ingester, reg *prometheus.Registry) {
				pushSingleSampleWithMetadata(t, i)

				// Nothing shipped yet.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 0
				`), "cortex_ingester_shipper_uploads_total"))

				// Shutdown ingester. This triggers flushing of the block.
				require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))

				verifyCompactedHead(t, i, true)

				// Verify that block has been shipped.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 1
				`), "cortex_ingester_shipper_uploads_total"))
			},
		},

		"shutdownHandler": {
			setupIngester: func(cfg *Config) {
				cfg.BlocksStorageConfig.TSDB.FlushBlocksOnShutdown = false
				cfg.BlocksStorageConfig.TSDB.KeepUserTSDBOpenOnShutdown = true
			},

			action: func(t *testing.T, i *Ingester, reg *prometheus.Registry) {
				pushSingleSampleWithMetadata(t, i)

				// Nothing shipped yet.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
		# TYPE cortex_ingester_shipper_uploads_total counter
		cortex_ingester_shipper_uploads_total 0
	`), "cortex_ingester_shipper_uploads_total"))

				i.ShutdownHandler(httptest.NewRecorder(), httptest.NewRequest("POST", "/shutdown", nil))

				verifyCompactedHead(t, i, true)
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
		# TYPE cortex_ingester_shipper_uploads_total counter
		cortex_ingester_shipper_uploads_total 1
	`), "cortex_ingester_shipper_uploads_total"))
			},
		},

		"flushHandler": {
			setupIngester: func(cfg *Config) {
				cfg.BlocksStorageConfig.TSDB.FlushBlocksOnShutdown = false
			},

			action: func(t *testing.T, i *Ingester, reg *prometheus.Registry) {
				pushSingleSampleWithMetadata(t, i)

				// Nothing shipped yet.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 0
				`), "cortex_ingester_shipper_uploads_total"))

				// Using wait=true makes this a synchronous call.
				i.FlushHandler(httptest.NewRecorder(), httptest.NewRequest("POST", "/flush?wait=true", nil))

				verifyCompactedHead(t, i, true)
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 1
				`), "cortex_ingester_shipper_uploads_total"))
			},
		},

		"flushHandlerWithListOfTenants": {
			setupIngester: func(cfg *Config) {
				cfg.BlocksStorageConfig.TSDB.FlushBlocksOnShutdown = false
			},

			action: func(t *testing.T, i *Ingester, reg *prometheus.Registry) {
				pushSingleSampleWithMetadata(t, i)

				// Nothing shipped yet.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 0
				`), "cortex_ingester_shipper_uploads_total"))

				users := url.Values{}
				users.Add(tenantParam, "unknown-user")
				users.Add(tenantParam, "another-unknown-user")

				// Using wait=true makes this a synchronous call.
				i.FlushHandler(httptest.NewRecorder(), httptest.NewRequest("POST", "/flush?wait=true&"+users.Encode(), nil))

				// Still nothing shipped or compacted.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 0
				`), "cortex_ingester_shipper_uploads_total"))
				verifyCompactedHead(t, i, false)

				users = url.Values{}
				users.Add(tenantParam, "different-user")
				users.Add(tenantParam, userID) // Our user
				users.Add(tenantParam, "yet-another-user")

				i.FlushHandler(httptest.NewRecorder(), httptest.NewRequest("POST", "/flush?wait=true&"+users.Encode(), nil))

				verifyCompactedHead(t, i, true)
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 1
				`), "cortex_ingester_shipper_uploads_total"))
			},
		},

		"flushMultipleBlocksWithDataSpanning3Days": {
			setupIngester: func(cfg *Config) {
				cfg.BlocksStorageConfig.TSDB.FlushBlocksOnShutdown = false
			},

			action: func(t *testing.T, i *Ingester, reg *prometheus.Registry) {
				// Pushing 5 samples, spanning over 3 days.
				// First block
				pushSingleSampleAtTime(t, i, 23*time.Hour.Milliseconds())
				pushSingleSampleAtTime(t, i, 24*time.Hour.Milliseconds()-1)

				// Second block
				pushSingleSampleAtTime(t, i, 24*time.Hour.Milliseconds()+1)
				pushSingleSampleAtTime(t, i, 25*time.Hour.Milliseconds())

				// Third block, far in the future.
				pushSingleSampleAtTime(t, i, 50*time.Hour.Milliseconds())

				// Nothing shipped yet.
				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 0
				`), "cortex_ingester_shipper_uploads_total"))

				i.FlushHandler(httptest.NewRecorder(), httptest.NewRequest("POST", "/flush?wait=true", nil))

				verifyCompactedHead(t, i, true)

				require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
					# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
					# TYPE cortex_ingester_shipper_uploads_total counter
					cortex_ingester_shipper_uploads_total 3
				`), "cortex_ingester_shipper_uploads_total"))

				userDB, err := i.getTSDB(userID)
				require.NoError(t, err)
				require.NotNil(t, userDB)

				blocks := userDB.Blocks()
				require.Equal(t, 3, len(blocks))
				require.Equal(t, 23*time.Hour.Milliseconds(), blocks[0].Meta().MinTime)
				require.Equal(t, 24*time.Hour.Milliseconds(), blocks[0].Meta().MaxTime) // Block maxt is exclusive.

				require.Equal(t, 24*time.Hour.Milliseconds()+1, blocks[1].Meta().MinTime)
				require.Equal(t, 26*time.Hour.Milliseconds(), blocks[1].Meta().MaxTime)

				require.Equal(t, 50*time.Hour.Milliseconds()+1, blocks[2].Meta().MaxTime) // Block maxt is exclusive.
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0
			cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 1
			cfg.BlocksStorageConfig.TSDB.ShipInterval = 1 * time.Minute // Long enough to not be reached during the test.

			if tc.setupIngester != nil {
				tc.setupIngester(&cfg)
			}

			// Create ingester
			reg := prometheus.NewPedanticRegistry()
			i, err := prepareIngesterWithBlocksStorage(t, cfg, reg)
			require.NoError(t, err)

			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			t.Cleanup(func() {
				_ = services.StopAndAwaitTerminated(context.Background(), i)
			})

			// Wait until it's ACTIVE
			test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			// mock user's shipper
			tc.action(t, i, reg)
		})
	}
}

func TestIngester_ForFlush(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 1
	cfg.BlocksStorageConfig.TSDB.ShipInterval = 10 * time.Minute // Long enough to not be reached during the test.

	// Create ingester
	reg := prometheus.NewPedanticRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, reg)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push some data.
	pushSingleSampleWithMetadata(t, i)

	// Stop ingester.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))

	// Nothing shipped yet.
	require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
		# TYPE cortex_ingester_shipper_uploads_total counter
		cortex_ingester_shipper_uploads_total 0
	`), "cortex_ingester_shipper_uploads_total"))

	// Restart ingester in "For Flusher" mode. We reuse the same config (esp. same dir)
	reg = prometheus.NewPedanticRegistry()
	i, err = NewForFlusher(i.cfg, i.limits, reg, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))

	// Our single sample should be reloaded from WAL
	verifyCompactedHead(t, i, false)
	i.Flush()

	// Head should be empty after flushing.
	verifyCompactedHead(t, i, true)

	// Verify that block has been shipped.
	require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_ingester_shipper_uploads_total Total number of uploaded TSDB blocks
		# TYPE cortex_ingester_shipper_uploads_total counter
		cortex_ingester_shipper_uploads_total 1
	`), "cortex_ingester_shipper_uploads_total"))

	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
}

func mockUserShipper(t *testing.T, i *Ingester) *shipperMock {
	m := &shipperMock{}
	userDB, err := i.getOrCreateTSDB(userID, false)
	require.NoError(t, err)
	require.NotNil(t, userDB)

	userDB.shipper = m
	return m
}

func Test_Ingester_UserStats(t *testing.T) {
	series := []struct {
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{

		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000},
		{labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "500"), 1, 110000},
		{labels.FromStrings("__name__", "test_2"), 2, 200000},
	}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push series
	ctx := user.InjectOrgID(context.Background(), "test")

	for _, series := range series {
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	// force update statistics
	for _, db := range i.TSDBState.dbs {
		db.ingestedAPISamples.Tick()
		db.ingestedRuleSamples.Tick()
	}

	// Get label names
	res, err := i.UserStats(ctx, &client.UserStatsRequest{})
	require.NoError(t, err)
	assert.InDelta(t, 0.2, res.ApiIngestionRate, 0.0001)
	assert.InDelta(t, float64(0), res.RuleIngestionRate, 0.0001)
	assert.Equal(t, uint64(3), res.NumSeries)
}

func Test_Ingester_AllUserStats(t *testing.T) {
	series := []struct {
		user      string
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{"user-1", labels.FromStrings("__name__", "test_1_1", "route", "get_user", "status", "200"), 1, 100000},
		{"user-1", labels.FromStrings("__name__", "test_1_1", "route", "get_user", "status", "500"), 1, 110000},
		{"user-1", labels.FromStrings("__name__", "test_1_2"), 2, 200000},
		{"user-2", labels.FromStrings("__name__", "test_2_1"), 2, 200000},
		{"user-2", labels.FromStrings("__name__", "test_2_2"), 2, 200000},
	}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})
	for _, series := range series {
		ctx := user.InjectOrgID(context.Background(), series.user)
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	// force update statistics
	for _, db := range i.TSDBState.dbs {
		db.ingestedAPISamples.Tick()
		db.ingestedRuleSamples.Tick()
	}

	// Get label names
	res, err := i.AllUserStats(context.Background(), &client.UserStatsRequest{})
	require.NoError(t, err)

	expect := []*client.UserIDStatsResponse{
		{
			UserId: "user-1",
			Data: &client.UserStatsResponse{
				IngestionRate:     0.2,
				NumSeries:         3,
				ApiIngestionRate:  0.2,
				RuleIngestionRate: 0,
				ActiveSeries:      3,
				LoadedBlocks:      0,
			},
		},
		{
			UserId: "user-2",
			Data: &client.UserStatsResponse{
				IngestionRate:     0.13333333333333333,
				NumSeries:         2,
				ApiIngestionRate:  0.13333333333333333,
				RuleIngestionRate: 0,
				ActiveSeries:      2,
				LoadedBlocks:      0,
			},
		},
	}
	assert.ElementsMatch(t, expect, res.Stats)
}

func Test_Ingester_AllUserStatsHandler(t *testing.T) {
	series := []struct {
		user      string
		lbls      labels.Labels
		value     float64
		timestamp int64
	}{
		{"user-1", labels.FromStrings("__name__", "test_1_1", "route", "get_user", "status", "200"), 1, 100000},
		{"user-1", labels.FromStrings("__name__", "test_1_1", "route", "get_user", "status", "500"), 1, 110000},
		{"user-1", labels.FromStrings("__name__", "test_1_2"), 2, 200000},
		{"user-2", labels.FromStrings("__name__", "test_2_1"), 2, 200000},
		{"user-2", labels.FromStrings("__name__", "test_2_2"), 2, 200000},
	}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})
	for _, series := range series {
		ctx := user.InjectOrgID(context.Background(), series.user)
		req, _ := mockWriteRequest(t, series.lbls, series.value, series.timestamp)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	// Force compaction to test loaded blocks
	compactionCallbackCh := make(chan struct{})
	i.TSDBState.forceCompactTrigger <- requestWithUsersAndCallback{users: nil, callback: compactionCallbackCh}
	<-compactionCallbackCh

	// force update statistics
	for _, db := range i.TSDBState.dbs {
		db.ingestedAPISamples.Tick()
		db.ingestedRuleSamples.Tick()
	}

	// Get label names
	response := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/all_user_stats", nil)
	request.Header.Add("Accept", "application/json")
	i.AllUserStatsHandler(response, request)
	var resp UserStatsByTimeseries
	err = json.Unmarshal(response.Body.Bytes(), &resp)
	require.NoError(t, err)

	expect := UserStatsByTimeseries{
		{
			UserID:            "user-1",
			IngestionRate:     0.2,
			NumSeries:         0,
			APIIngestionRate:  0.2,
			RuleIngestionRate: 0,
			ActiveSeries:      3,
			LoadedBlocks:      1,
		},
		{
			UserID:            "user-2",
			IngestionRate:     0.13333333333333333,
			NumSeries:         0,
			APIIngestionRate:  0.13333333333333333,
			RuleIngestionRate: 0,
			ActiveSeries:      2,
			LoadedBlocks:      1,
		},
	}
	assert.ElementsMatch(t, expect, resp)
}

func TestIngesterCompactIdleBlock(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 1
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = 1 * time.Hour      // Long enough to not be reached during the test.
	cfg.BlocksStorageConfig.TSDB.HeadCompactionIdleTimeout = 1 * time.Second // Testing this.

	r := prometheus.NewRegistry()

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, r)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleWithMetadata(t, i)

	i.compactBlocks(context.Background(), false, nil)
	verifyCompactedHead(t, i, false)
	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="1"} 1

		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="1"} 0

		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 1
    `), memSeriesCreatedTotalName, memSeriesRemovedTotalName, "cortex_ingester_memory_users"))

	// wait one second (plus maximum jitter) -- TSDB is now idle.
	time.Sleep(time.Duration(float64(cfg.BlocksStorageConfig.TSDB.HeadCompactionIdleTimeout) * (1 + compactionIdleTimeoutJitter)))

	i.compactBlocks(context.Background(), false, nil)
	verifyCompactedHead(t, i, true)
	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="1"} 1

		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="1"} 1

		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 1
    `), memSeriesCreatedTotalName, memSeriesRemovedTotalName, "cortex_ingester_memory_users"))

	// Pushing another sample still works.
	pushSingleSampleWithMetadata(t, i)
	verifyCompactedHead(t, i, false)

	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="1"} 2

		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="1"} 1

		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 1
    `), memSeriesCreatedTotalName, memSeriesRemovedTotalName, "cortex_ingester_memory_users"))
}

func TestIngesterCompactAndCloseIdleTSDB(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipInterval = 1 * time.Second // Required to enable shipping.
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 1
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = 1 * time.Second
	cfg.BlocksStorageConfig.TSDB.HeadCompactionIdleTimeout = 1 * time.Second
	cfg.BlocksStorageConfig.TSDB.CloseIdleTSDBInterval = 100 * time.Millisecond

	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.CloseIdleTSDBTimeout = model.Duration(1 * time.Second)

	r := prometheus.NewRegistry()

	// Create ingester
	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", r)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleWithMetadata(t, i)
	i.updateActiveSeries(context.Background())

	require.Equal(t, int64(1), i.TSDBState.seriesCount.Load())

	userMetrics := []string{memSeriesCreatedTotalName, memSeriesRemovedTotalName, "cortex_ingester_active_series"}

	globalMetrics := []string{"cortex_ingester_memory_users", "cortex_ingester_memory_metadata"}
	metricsToCheck := append(userMetrics, globalMetrics...)

	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="1"} 1

		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="1"} 0

		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 1

		# HELP cortex_ingester_active_series Number of currently active series per user.
		# TYPE cortex_ingester_active_series gauge
		cortex_ingester_active_series{user="1"} 1

		# HELP cortex_ingester_memory_metadata The current number of metadata in memory.
		# TYPE cortex_ingester_memory_metadata gauge
		cortex_ingester_memory_metadata 1

		# HELP cortex_ingester_memory_metadata_created_total The total number of metadata that were created per user
		# TYPE cortex_ingester_memory_metadata_created_total counter
		cortex_ingester_memory_metadata_created_total{user="1"} 1
    `), metricsToCheck...))

	// Wait until TSDB has been closed and removed.
	test.Poll(t, 10*time.Second, 0, func() any {
		i.stoppedMtx.Lock()
		defer i.stoppedMtx.Unlock()
		return len(i.TSDBState.dbs)
	})

	require.Greater(t, testutil.ToFloat64(i.TSDBState.idleTsdbChecks.WithLabelValues(string(tsdbIdleClosed))), float64(0))
	i.updateActiveSeries(context.Background())
	require.Equal(t, int64(0), i.TSDBState.seriesCount.Load()) // Flushing removed all series from memory.

	// Verify that user has disappeared from metrics.
	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(""), userMetrics...))

	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 0

		# HELP cortex_ingester_memory_metadata The current number of metadata in memory.
		# TYPE cortex_ingester_memory_metadata gauge
		cortex_ingester_memory_metadata 0
    `), "cortex_ingester_memory_users", "cortex_ingester_memory_metadata"))

	// Pushing another sample will recreate TSDB.
	pushSingleSampleWithMetadata(t, i)
	i.updateActiveSeries(context.Background())

	// User is back.
	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(`
		# HELP cortex_ingester_memory_series_created_total The total number of series that were created per user.
		# TYPE cortex_ingester_memory_series_created_total counter
		cortex_ingester_memory_series_created_total{user="1"} 1

		# HELP cortex_ingester_memory_series_removed_total The total number of series that were removed per user.
		# TYPE cortex_ingester_memory_series_removed_total counter
		cortex_ingester_memory_series_removed_total{user="1"} 0

		# HELP cortex_ingester_memory_users The current number of users in memory.
		# TYPE cortex_ingester_memory_users gauge
		cortex_ingester_memory_users 1

		# HELP cortex_ingester_active_series Number of currently active series per user.
		# TYPE cortex_ingester_active_series gauge
		cortex_ingester_active_series{user="1"} 1

		# HELP cortex_ingester_memory_metadata The current number of metadata in memory.
		# TYPE cortex_ingester_memory_metadata gauge
		cortex_ingester_memory_metadata 1

		# HELP cortex_ingester_memory_metadata_created_total The total number of metadata that were created per user
		# TYPE cortex_ingester_memory_metadata_created_total counter
		cortex_ingester_memory_metadata_created_total{user="1"} 1
    `), metricsToCheck...))
}

// Closing a TSDB deletes the tenant's metrics before the tenant is removed from the ingester.
// A periodic update running in between must not export them again, or they are never deleted.
func TestIngester_PeriodicMetricsUpdateSkipsClosedTSDB(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.ActiveQueriedSeriesMetricsEnabled = true
	cfg.HeadQueriedSeriesMetricsEnabled = true

	r := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, r)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
	})
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	perUserGauges := []string{
		"cortex_ingester_active_series",
		"cortex_ingester_active_native_histogram_series",
		"cortex_ingester_head_metric_names",
		"cortex_ingester_active_queried_series",
		"cortex_ingester_queried_head_series",
	}
	updateMetrics := func() {
		ctx := context.Background()
		i.updateActiveSeries(ctx)
		i.updateActiveQueriedSeries(ctx)
		i.updateHeadQueriedMetrics(ctx)
	}

	pushSingleSampleWithMetadata(t, i)
	updateMetrics()
	require.Equal(t, 1.0, testutil.ToFloat64(i.metrics.activeSeriesPerUser.WithLabelValues(userID)))

	// Reproduce the state closeAndDeleteUserTSDBIfIdle leaves between deleting the tenant's
	// metrics and removing its TSDB from TSDBState.dbs.
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	ok, _ := db.casState(active, closed)
	require.True(t, ok)
	t.Cleanup(func() { db.casState(closed, active) })
	i.metrics.deletePerUserMetrics(userID)

	updateMetrics()
	require.NoError(t, testutil.GatherAndCompare(r, strings.NewReader(""), perUserGauges...))
}

// closeIdleTSDBTestConfig returns an ingester config that compacts, ships and checks idle TSDBs
// every closeIdleInterval, so that a test can observe the close-idle loop within seconds.
func closeIdleTSDBTestConfig(t *testing.T, closeIdleInterval time.Duration) Config {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.ShipInterval = 1 * time.Second // Required to enable shipping.
	cfg.BlocksStorageConfig.TSDB.ShipConcurrency = 1
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = 1 * time.Second
	cfg.BlocksStorageConfig.TSDB.HeadCompactionIdleTimeout = 1 * time.Second
	cfg.BlocksStorageConfig.TSDB.CloseIdleTSDBInterval = closeIdleInterval
	return cfg
}

func startCloseIdleTSDBTestIngester(t *testing.T, cfg Config, limits validation.Limits, tenantLimits validation.TenantLimits) *Ingester {
	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, "", prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
	})

	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})
	return i
}

func pushSingleSampleForUser(t *testing.T, i *Ingester, tenant string) {
	ctx := user.InjectOrgID(context.Background(), tenant)
	req, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test"), 0, util.TimeToMillis(time.Now()))
	_, err := i.Push(ctx, req)
	require.NoError(t, err)
}

func hasTSDB(i *Ingester, tenant string) bool {
	i.stoppedMtx.Lock()
	defer i.stoppedMtx.Unlock()
	_, ok := i.TSDBState.dbs[tenant]
	return ok
}

// waitUntilTSDBCompactedAndShipped waits until the only thing keeping the tenant's TSDB open is
// the close-idle timeout: its head has been compacted and every block has been shipped.
func waitUntilTSDBCompactedAndShipped(t *testing.T, i *Ingester, tenant string) {
	test.Poll(t, 10*time.Second, true, func() any {
		db, err := i.getTSDB(tenant)
		if err != nil || db == nil {
			return false
		}
		return db.Head().NumSeries() == 0 && db.getOldestUnshippedBlockTime() == 0
	})
}

func TestIngesterCloseIdleTSDB_PerTenantTimeout(t *testing.T) {
	const otherUserID = "other-user"
	closeIdleInterval := 100 * time.Millisecond
	cfg := closeIdleTSDBTestConfig(t, closeIdleInterval)

	// The default leaves close-idle disabled; only userID overrides it.
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.CloseIdleTSDBTimeout = 0

	userLimits := limits
	userLimits.CloseIdleTSDBTimeout = model.Duration(1 * time.Second)
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &userLimits})

	i := startCloseIdleTSDBTestIngester(t, cfg, limits, tenantLimits)

	pushSingleSampleForUser(t, i, userID)
	pushSingleSampleForUser(t, i, otherUserID)
	require.Equal(t, int64(2), i.TSDBState.seriesCount.Load())

	// The TSDB of the tenant with the override is closed.
	test.Poll(t, 10*time.Second, false, func() any {
		return hasTSDB(i, userID)
	})
	require.Greater(t, testutil.ToFloat64(i.TSDBState.idleTsdbChecks.WithLabelValues(string(tsdbIdleClosed))), float64(0))

	// The TSDB of the tenant on the default stays open, even once it could be closed.
	waitUntilTSDBCompactedAndShipped(t, i, otherUserID)
	time.Sleep(5 * closeIdleInterval)
	require.True(t, hasTSDB(i, otherUserID))
}

func TestIngesterCloseIdleTSDB_DisabledWhenZero(t *testing.T) {
	closeIdleInterval := 100 * time.Millisecond
	cfg := closeIdleTSDBTestConfig(t, closeIdleInterval)

	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.CloseIdleTSDBTimeout = 0 // Disabled

	i := startCloseIdleTSDBTestIngester(t, cfg, limits, nil)

	pushSingleSampleWithMetadata(t, i)
	require.Equal(t, int64(1), i.TSDBState.seriesCount.Load())

	// Once the head is compacted and shipped, only the disabled timeout keeps the TSDB open.
	waitUntilTSDBCompactedAndShipped(t, i, userID)

	// Let the close-idle loop run several more times: the TSDB must not be closed.
	time.Sleep(5 * closeIdleInterval)
	require.True(t, hasTSDB(i, userID))
	require.Equal(t, float64(0), testutil.ToFloat64(i.TSDBState.idleTsdbChecks.WithLabelValues(string(tsdbIdleClosed))))
}

func TestIngesterCloseIdleTSDB_DisabledWhenTimeoutInvalid(t *testing.T) {
	closeIdleInterval := 100 * time.Millisecond
	cfg := closeIdleTSDBTestConfig(t, closeIdleInterval)

	// An override that queriers would reject: the ingester must ignore it and not close the TSDB,
	// because queriers read the last hour of data only from ingesters.
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.CloseIdleTSDBTimeout = model.Duration(1 * time.Second)
	limits.QueryIngestersWithin = model.Duration(1 * time.Hour)

	i := startCloseIdleTSDBTestIngester(t, cfg, limits, nil)

	pushSingleSampleWithMetadata(t, i)
	waitUntilTSDBCompactedAndShipped(t, i, userID)

	time.Sleep(5 * closeIdleInterval)
	require.True(t, hasTSDB(i, userID))
	require.Equal(t, float64(0), testutil.ToFloat64(i.TSDBState.idleTsdbChecks.WithLabelValues(string(tsdbIdleClosed))))
}

func TestIngesterCloseIdleTSDB_TenantMarkedForDeletionClosedWhenDisabled(t *testing.T) {
	// A long interval keeps the timer out of the way; the test runs the loop itself.
	cfg := closeIdleTSDBTestConfig(t, 1*time.Hour)

	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.CloseIdleTSDBTimeout = 0 // Disabled

	i := startCloseIdleTSDBTestIngester(t, cfg, limits, nil)

	pushSingleSampleWithMetadata(t, i)
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)
	db.deletionMarkFound.Store(true)

	require.NoError(t, i.closeAndDeleteIdleUserTSDBs(context.Background()))

	require.False(t, hasTSDB(i, userID))
	require.Equal(t, float64(1), testutil.ToFloat64(i.TSDBState.idleTsdbChecks.WithLabelValues(string(tsdbTenantMarkedForDeletion))))
}

func TestIngester_closeIdleTSDBTimeout(t *testing.T) {
	for name, tc := range map[string]struct {
		closeIdleTSDBTimeout time.Duration
		queryIngestersWithin time.Duration
		queryStoreAfter      time.Duration
		expected             time.Duration
	}{
		"disabled": {
			closeIdleTSDBTimeout: 0,
			queryIngestersWithin: 1 * time.Hour,
			expected:             0,
		},
		"greater than query_ingesters_within": {
			closeIdleTSDBTimeout: 2 * time.Hour,
			queryIngestersWithin: 1 * time.Hour,
			expected:             2 * time.Hour,
		},
		"equal to query_ingesters_within": {
			closeIdleTSDBTimeout: 1 * time.Hour,
			queryIngestersWithin: 1 * time.Hour,
			expected:             1 * time.Hour,
		},
		"less than query_ingesters_within is disabled": {
			closeIdleTSDBTimeout: 1 * time.Minute,
			queryIngestersWithin: 1 * time.Hour,
			queryStoreAfter:      30 * time.Minute,
			expected:             0,
		},
		"less than query_store_after with query_ingesters_within disabled is disabled": {
			closeIdleTSDBTimeout: 1 * time.Hour,
			queryStoreAfter:      12 * time.Hour,
			expected:             0,
		},
		"query_ingesters_within and query_store_after disabled": {
			closeIdleTSDBTimeout: 1 * time.Minute,
			expected:             1 * time.Minute,
		},
	} {
		t.Run(name, func(t *testing.T) {
			limits := defaultLimitsTestConfig()
			limits.CloseIdleTSDBTimeout = model.Duration(tc.closeIdleTSDBTimeout)
			limits.QueryIngestersWithin = model.Duration(tc.queryIngestersWithin)
			limits.QueryStoreAfter = model.Duration(tc.queryStoreAfter)
			overrides := validation.NewOverrides(limits, nil)

			i := &Ingester{limits: overrides, logger: log.NewNopLogger()}
			require.Equal(t, tc.expected, i.closeIdleTSDBTimeout(userID))
		})
	}
}

func verifyCompactedHead(t *testing.T, i *Ingester, expected bool) {
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)

	h := db.Head()
	require.Equal(t, expected, h.NumSeries() == 0)
}

func pushSingleSampleWithMetadata(t *testing.T, i *Ingester) {
	ctx := user.InjectOrgID(context.Background(), userID)
	req, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test"), 0, util.TimeToMillis(time.Now()))
	req.Metadata = append(req.Metadata, &cortexpb.MetricMetadata{MetricFamilyName: "test", Help: "a help for metric", Unit: "", Type: cortexpb.COUNTER})
	_, err := i.Push(ctx, req)
	require.NoError(t, err)
}

func pushSingleSampleAtTime(t *testing.T, i *Ingester, ts int64) {
	ctx := user.InjectOrgID(context.Background(), userID)
	req, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test"), 0, ts)
	_, err := i.Push(ctx, req)
	require.NoError(t, err)
}

func TestHeadCompactionOnStartup(t *testing.T) {
	// Create a temporary directory for TSDB
	tempDir := t.TempDir()

	// Build TSDB for user, with data covering 24 hours.
	{
		// Number of full chunks, 12 chunks for 24hrs.
		numFullChunks := 12
		chunkRange := 2 * time.Hour.Milliseconds()

		userDir := filepath.Join(tempDir, userID)
		require.NoError(t, os.Mkdir(userDir, 0700))

		db, err := tsdb.Open(userDir, nil, nil, &tsdb.Options{
			RetentionDuration: int64(time.Hour * 25 / time.Millisecond),
			NoLockfile:        true,
			MinBlockDuration:  chunkRange,
			MaxBlockDuration:  chunkRange,
		}, nil)
		require.NoError(t, err)

		db.DisableCompactions()
		head := db.Head()

		l := labels.FromStrings("n", "v")
		for i := range numFullChunks {
			// Not using db.Appender() as it checks for compaction.
			app := head.Appender(context.Background())
			_, err := app.Append(0, l, int64(i)*chunkRange+1, 9.99)
			require.NoError(t, err)
			_, err = app.Append(0, l, int64(i+1)*chunkRange, 9.99)
			require.NoError(t, err)
			require.NoError(t, app.Commit())
		}

		dur := time.Duration(head.MaxTime()-head.MinTime()) * time.Millisecond
		require.True(t, dur > 23*time.Hour)
		require.Equal(t, 0, len(db.Blocks()))
		require.NoError(t, db.Close())
	}

	limits := defaultLimitsTestConfig()

	overrides := validation.NewOverrides(limits, nil)

	ingesterCfg := defaultIngesterTestConfig(t)
	ingesterCfg.BlocksStorageConfig.TSDB.Dir = tempDir
	ingesterCfg.BlocksStorageConfig.Bucket.Backend = "s3"
	ingesterCfg.BlocksStorageConfig.Bucket.S3.Endpoint = "localhost"
	ingesterCfg.BlocksStorageConfig.TSDB.Retention = 2 * 24 * time.Hour // Make sure that no newly created blocks are deleted.

	ingester, err := New(ingesterCfg, overrides, prometheus.NewRegistry(), log.NewNopLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ingester))

	defer services.StopAndAwaitTerminated(context.Background(), ingester) //nolint:errcheck

	db, err := ingester.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)

	h := db.Head()

	dur := time.Duration(h.MaxTime()-h.MinTime()) * time.Millisecond
	require.True(t, dur <= 2*time.Hour)
	require.Equal(t, 11, len(db.Blocks()))
}

func TestIngester_CloseTSDBsOnShutdown(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push some data.
	pushSingleSampleWithMetadata(t, i)

	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)

	// Stop ingester.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))

	// Verify that DB is no longer in memory, but was closed
	db, err = i.getTSDB(userID)
	require.ErrorIs(t, err, errNoUserDb)
	require.Nil(t, db)
}

func TestIngesterNotDeleteUnshippedBlocks(t *testing.T) {
	chunkRange := 2 * time.Hour
	chunkRangeMilliSec := chunkRange.Milliseconds()
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{chunkRange}
	cfg.BlocksStorageConfig.TSDB.Retention = time.Millisecond // Which means delete all but first block.
	cfg.LifecyclerConfig.JoinAfter = 0

	// Create ingester
	reg := prometheus.NewPedanticRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, reg)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_ingester_oldest_unshipped_block_timestamp_seconds Unix timestamp of the oldest TSDB block not shipped to the storage yet. 0 if ingester has no blocks or all blocks have been shipped.
		# TYPE cortex_ingester_oldest_unshipped_block_timestamp_seconds gauge
		cortex_ingester_oldest_unshipped_block_timestamp_seconds 0
	`), "cortex_ingester_oldest_unshipped_block_timestamp_seconds"))

	// Push some data to create 3 blocks.
	ctx := user.InjectOrgID(context.Background(), userID)
	for j := range int64(5) {
		req, _ := mockWriteRequest(t, labels.FromStrings(labels.MetricName, "test"), 0, j*chunkRangeMilliSec)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)
	require.Nil(t, db.Compact(ctx))

	oldBlocks := db.Blocks()
	require.Equal(t, 3, len(oldBlocks))

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
		# HELP cortex_ingester_oldest_unshipped_block_timestamp_seconds Unix timestamp of the oldest TSDB block not shipped to the storage yet. 0 if ingester has no blocks or all blocks have been shipped.
		# TYPE cortex_ingester_oldest_unshipped_block_timestamp_seconds gauge
		cortex_ingester_oldest_unshipped_block_timestamp_seconds %d
	`, oldBlocks[0].Meta().ULID.Time()/1000)), "cortex_ingester_oldest_unshipped_block_timestamp_seconds"))

	// Saying that we have shipped the second block, so only that should get deleted.
	require.Nil(t, shipper.WriteMetaFile(nil, db.shipperMetadataFilePath, &shipper.Meta{
		Version:  shipper.MetaVersion1,
		Uploaded: []ulid.ULID{oldBlocks[1].Meta().ULID},
	}))
	require.NoError(t, db.updateCachedShippedBlocks())

	// Add more samples that could trigger another compaction and hence reload of blocks.
	for j := int64(5); j < 6; j++ {
		req, _ := mockWriteRequest(t, labels.FromStrings(labels.MetricName, "test"), 0, j*chunkRangeMilliSec)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}
	require.Nil(t, db.Compact(ctx))

	// Only the second block should be gone along with a new block.
	newBlocks := db.Blocks()
	require.Equal(t, 3, len(newBlocks))
	require.Equal(t, oldBlocks[0].Meta().ULID, newBlocks[0].Meta().ULID)    // First block remains same.
	require.Equal(t, oldBlocks[2].Meta().ULID, newBlocks[1].Meta().ULID)    // 3rd block becomes 2nd now.
	require.NotEqual(t, oldBlocks[1].Meta().ULID, newBlocks[2].Meta().ULID) // The new block won't match previous 2nd block.

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
		# HELP cortex_ingester_oldest_unshipped_block_timestamp_seconds Unix timestamp of the oldest TSDB block not shipped to the storage yet. 0 if ingester has no blocks or all blocks have been shipped.
		# TYPE cortex_ingester_oldest_unshipped_block_timestamp_seconds gauge
		cortex_ingester_oldest_unshipped_block_timestamp_seconds %d
	`, newBlocks[0].Meta().ULID.Time()/1000)), "cortex_ingester_oldest_unshipped_block_timestamp_seconds"))

	// Shipping 2 more blocks, hence all the blocks from first round.
	require.Nil(t, shipper.WriteMetaFile(nil, db.shipperMetadataFilePath, &shipper.Meta{
		Version:  shipper.MetaVersion1,
		Uploaded: []ulid.ULID{oldBlocks[1].Meta().ULID, newBlocks[0].Meta().ULID, newBlocks[1].Meta().ULID},
	}))
	require.NoError(t, db.updateCachedShippedBlocks())

	// Add more samples that could trigger another compaction and hence reload of blocks.
	for j := int64(6); j < 7; j++ {
		req, _ := mockWriteRequest(t, labels.FromStrings(labels.MetricName, "test"), 0, j*chunkRangeMilliSec)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}
	require.Nil(t, db.Compact(ctx))

	// All blocks from the old blocks should be gone now.
	newBlocks2 := db.Blocks()
	require.Equal(t, 2, len(newBlocks2))

	require.Equal(t, newBlocks[2].Meta().ULID, newBlocks2[0].Meta().ULID) // Block created in last round.
	for _, b := range oldBlocks {
		// Second block is not one among old blocks.
		require.NotEqual(t, b.Meta().ULID, newBlocks2[1].Meta().ULID)
	}

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
		# HELP cortex_ingester_oldest_unshipped_block_timestamp_seconds Unix timestamp of the oldest TSDB block not shipped to the storage yet. 0 if ingester has no blocks or all blocks have been shipped.
		# TYPE cortex_ingester_oldest_unshipped_block_timestamp_seconds gauge
		cortex_ingester_oldest_unshipped_block_timestamp_seconds %d
	`, newBlocks2[0].Meta().ULID.Time()/1000)), "cortex_ingester_oldest_unshipped_block_timestamp_seconds"))
}

func TestIngesterPushErrorDuringForcedCompaction(t *testing.T) {
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push a sample, it should succeed.
	pushSingleSampleWithMetadata(t, i)

	// We mock a flushing by setting the boolean.
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)
	casSuccess, _ := db.casState(active, forceCompacting)
	require.True(t, casSuccess)

	// Ingestion should fail with a 503.
	req, _ := mockWriteRequest(t, labels.FromStrings(labels.MetricName, "test"), 0, util.TimeToMillis(time.Now()))
	ctx := user.InjectOrgID(context.Background(), userID)
	_, err = i.Push(ctx, req)
	require.Equal(t, httpgrpc.Errorf(http.StatusServiceUnavailable, "%s", wrapWithUser(errors.New("forced compaction in progress"), userID).Error()), err)

	// Ingestion is successful after a flush.
	casSuccess, _ = db.casState(forceCompacting, active)
	require.True(t, casSuccess)
	pushSingleSampleWithMetadata(t, i)
}

func TestUserTSDB_compactHead_returnsShippingError(t *testing.T) {
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleWithMetadata(t, i)

	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)

	blockDuration := i.cfg.BlocksStorageConfig.TSDB.BlockRanges[0].Milliseconds()

	// When the TSDB is shipping blocks, compactHead should return the sentinel errTsdbShipping
	// so callers can distinguish it from a genuine compaction failure.
	casSuccess, _ := db.casState(active, activeShipping)
	require.True(t, casSuccess)
	err = db.compactHead(context.Background(), blockDuration)
	require.ErrorIs(t, err, errTsdbShipping)
	casSuccess, _ = db.casState(activeShipping, active)
	require.True(t, casSuccess)

	// For any other non-active state, compactHead returns a generic error (not errTsdbShipping)
	// reporting the current state.
	casSuccess, _ = db.casState(active, closing)
	require.True(t, casSuccess)
	err = db.compactHead(context.Background(), blockDuration)
	require.Error(t, err)
	require.NotErrorIs(t, err, errTsdbShipping)
	require.Contains(t, err.Error(), "not in active state")
	casSuccess, _ = db.casState(closing, active)
	require.True(t, casSuccess)
}

func TestIngester_compactBlocks_shippingIsNotCountedAsFailure(t *testing.T) {
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleWithMetadata(t, i)

	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NotNil(t, db)

	// Simulate blocks shipping being in progress. Forced compaction will fail the CAS to
	// forceCompacting, but this must not be counted as a compaction failure.
	casSuccess, _ := db.casState(active, activeShipping)
	require.True(t, casSuccess)
	t.Cleanup(func() { db.casState(activeShipping, active) })

	require.Equal(t, float64(0), testutil.ToFloat64(i.TSDBState.compactionsFailed))

	i.compactBlocks(context.Background(), true, nil)

	// Compaction was triggered but the shipping skip must not increment the failure counter.
	require.Equal(t, float64(1), testutil.ToFloat64(i.TSDBState.compactionsTriggered))
	require.Equal(t, float64(0), testutil.ToFloat64(i.TSDBState.compactionsFailed))
}

func TestIngesterNoFlushWithInFlightRequest(t *testing.T) {
	registry := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), registry)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), i)
	})

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push few samples.
	for range 5 {
		pushSingleSampleWithMetadata(t, i)
	}

	// Verifying that compaction won't happen when a request is in flight.

	// This mocks a request in flight.
	db, err := i.getTSDB(userID)
	require.NoError(t, err)
	require.NoError(t, db.acquireAppendLock())

	// Flush handler only triggers compactions, but doesn't wait for them to finish. We cannot use ?wait=true here,
	// because it would deadlock -- flush will wait for appendLock to be released.
	i.FlushHandler(httptest.NewRecorder(), httptest.NewRequest("POST", "/flush", nil))

	// Flushing should not have succeeded even after 5 seconds.
	time.Sleep(5 * time.Second)
	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
		# HELP cortex_ingester_tsdb_compactions_total Total number of TSDB compactions that were executed.
		# TYPE cortex_ingester_tsdb_compactions_total counter
		cortex_ingester_tsdb_compactions_total 0
	`), "cortex_ingester_tsdb_compactions_total"))

	// No requests in flight after this.
	db.releaseAppendLock()

	// Let's wait until all head series have been flushed.
	test.Poll(t, 5*time.Second, uint64(0), func() any {
		db, err := i.getTSDB(userID)
		if err != nil || db == nil {
			return false
		}
		return db.Head().NumSeries()
	})

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
		# HELP cortex_ingester_tsdb_compactions_total Total number of TSDB compactions that were executed.
		# TYPE cortex_ingester_tsdb_compactions_total counter
		cortex_ingester_tsdb_compactions_total 1
	`), "cortex_ingester_tsdb_compactions_total"))
}

func TestIngester_PushInstanceLimits(t *testing.T) {
	tests := map[string]struct {
		limits          InstanceLimits
		reqs            map[string][]*cortexpb.WriteRequest
		expectedErr     error
		expectedErrType any
	}{
		"should succeed creating one user and series": {
			limits: InstanceLimits{MaxInMemorySeries: 1, MaxInMemoryTenants: 1},
			reqs: map[string][]*cortexpb.WriteRequest{
				"test": {
					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test"}})},
						[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
						[]*cortexpb.MetricMetadata{
							{MetricFamilyName: "metric_name_1", Help: "a help for metric_name_1", Unit: "", Type: cortexpb.COUNTER},
						},
						nil,
						cortexpb.API),
				},
			},
			expectedErr: nil,
		},

		"should fail creating two series": {
			limits: InstanceLimits{MaxInMemorySeries: 1, MaxInMemoryTenants: 1},

			reqs: map[string][]*cortexpb.WriteRequest{
				"test": {
					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test1"}})},
						[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
						nil,
						nil,
						cortexpb.API),

					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test2"}})}, // another series
						[]cortexpb.Sample{{Value: 1, TimestampMs: 10}},
						nil,
						nil,
						cortexpb.API),
				},
			},

			expectedErr: wrapWithUser(errMaxSeriesLimitReached, "test"),
		},

		"should fail creating two users": {
			limits: InstanceLimits{MaxInMemorySeries: 1, MaxInMemoryTenants: 1},

			reqs: map[string][]*cortexpb.WriteRequest{
				"user1": {
					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test1"}})},
						[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
						nil,
						nil,
						cortexpb.API),
				},

				"user2": {
					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test2"}})}, // another series
						[]cortexpb.Sample{{Value: 1, TimestampMs: 10}},
						nil,
						nil,
						cortexpb.API),
				},
			},
			expectedErr: wrapWithUser(errMaxUsersLimitReached, "user2"),
		},

		"should fail pushing samples in two requests due to rate limit": {
			limits: InstanceLimits{MaxInMemorySeries: 1, MaxInMemoryTenants: 1, MaxIngestionRate: 0.001},

			reqs: map[string][]*cortexpb.WriteRequest{
				"user1": {
					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test1"}})},
						[]cortexpb.Sample{{Value: 1, TimestampMs: 9}},
						nil,
						nil,
						cortexpb.API),

					cortexpb.ToWriteRequest(
						[]labels.Labels{cortexpb.FromLabelAdaptersToLabels([]cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test1"}})},
						[]cortexpb.Sample{{Value: 1, TimestampMs: 10}},
						nil,
						nil,
						cortexpb.API),
				},
			},
			expectedErr: errMaxSamplesPushRateLimitReached,
		},
	}

	defaultInstanceLimits = nil

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			// Create a mocked ingester
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.JoinAfter = 0
			cfg.InstanceLimitsFn = func() *InstanceLimits {
				return &testData.limits
			}

			i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Wait until the ingester is ACTIVE
			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			// Iterate through users in sorted order (by username).
			uids := []string{}
			totalPushes := 0
			for uid, requests := range testData.reqs {
				uids = append(uids, uid)
				totalPushes += len(requests)
			}
			sort.Strings(uids)

			pushIdx := 0
			for _, uid := range uids {
				ctx := user.InjectOrgID(context.Background(), uid)

				for _, req := range testData.reqs[uid] {
					pushIdx++
					_, err := i.Push(ctx, req)

					if pushIdx < totalPushes {
						require.NoError(t, err)
					} else {
						// Last push may expect error.
						if testData.expectedErr != nil {
							assert.Equal(t, testData.expectedErr, err)
						} else if testData.expectedErrType != nil {
							assert.True(t, errors.As(err, testData.expectedErrType), "expected error type %T, got %v", testData.expectedErrType, err)
						} else {
							assert.NoError(t, err)
						}
					}

					// imitate time ticking between each push
					i.ingestionRate.Tick()

					rate := testutil.ToFloat64(i.metrics.ingestionRate)
					require.NotZero(t, rate)
				}
			}
		})
	}
}

func TestIngester_instanceLimitsMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()

	l := InstanceLimits{
		MaxIngestionRate:   10,
		MaxInMemoryTenants: 20,
		MaxInMemorySeries:  30,
	}

	cfg := defaultIngesterTestConfig(t)
	cfg.InstanceLimitsFn = func() *InstanceLimits {
		return &l
	}
	cfg.LifecyclerConfig.JoinAfter = 0

	_, err := prepareIngesterWithBlocksStorage(t, cfg, reg)
	require.NoError(t, err)

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_ingester_instance_limits Instance limits used by this ingester.
		# TYPE cortex_ingester_instance_limits gauge
		cortex_ingester_instance_limits{limit="max_inflight_push_requests"} 0
		cortex_ingester_instance_limits{limit="max_ingestion_rate"} 10
		cortex_ingester_instance_limits{limit="max_series"} 30
		cortex_ingester_instance_limits{limit="max_tenants"} 20
	`), "cortex_ingester_instance_limits"))

	l.MaxInMemoryTenants = 1000
	l.MaxInMemorySeries = 2000

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_ingester_instance_limits Instance limits used by this ingester.
		# TYPE cortex_ingester_instance_limits gauge
		cortex_ingester_instance_limits{limit="max_inflight_push_requests"} 0
		cortex_ingester_instance_limits{limit="max_ingestion_rate"} 10
		cortex_ingester_instance_limits{limit="max_series"} 2000
		cortex_ingester_instance_limits{limit="max_tenants"} 1000
	`), "cortex_ingester_instance_limits"))
}

func TestExpendedPostingsCacheIsolation(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{2 * time.Hour}
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.BlocksStorageConfig.TSDB.PostingsCache = cortex_tsdb.TSDBPostingsCacheConfig{
		SeedSize: 3, // lets make sure all metric names collide
		Head: cortex_tsdb.PostingsCacheConfig{
			Enabled:  true,
			Ttl:      time.Hour,
			MaxBytes: 1024 * 1024 * 1024,
		},
		Blocks: cortex_tsdb.PostingsCacheConfig{
			Enabled:  true,
			Ttl:      time.Hour,
			MaxBytes: 1024 * 1024 * 1024,
		},
	}

	r := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, r)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until the ingester is ACTIVE
	test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	numberOfTenants := 100
	wg := sync.WaitGroup{}

	for k := range 10 {
		wg.Add(numberOfTenants)
		for j := range numberOfTenants {
			go func() {
				defer wg.Done()
				userId := fmt.Sprintf("user%v", j)
				ctx := user.InjectOrgID(context.Background(), userId)
				_, err := i.Push(ctx, cortexpb.ToWriteRequest(
					[]labels.Labels{labels.FromStrings(labels.MetricName, "foo", "userId", userId, "k", strconv.Itoa(k))}, []cortexpb.Sample{{Value: 2, TimestampMs: 4 * 60 * 60 * 1000}}, nil, nil, cortexpb.API))
				require.NoError(t, err)
			}()
		}
		wg.Wait()
	}

	wg.Add(numberOfTenants)
	for j := range numberOfTenants {
		go func() {
			defer wg.Done()
			userId := fmt.Sprintf("user%v", j)
			ctx := user.InjectOrgID(context.Background(), userId)
			s := &mockQueryStreamServer{ctx: ctx}

			err := i.QueryStream(&client.QueryRequest{
				StartTimestampMs: 0,
				EndTimestampMs:   math.MaxInt64,
				Matchers:         []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: "foo"}},
			}, s)
			require.NoError(t, err)
			require.Len(t, s.series, 10)
			require.Len(t, s.series[0].Labels, 3)
			require.Equal(t, userId, cortexpb.FromLabelAdaptersToLabels(s.series[0].Labels).Get("userId"))
		}()
	}
	wg.Wait()
}

func TestExpendedPostingsCacheMatchers(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.ExpandedCachingExpireInterval = time.Second
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{2 * time.Hour}
	cfg.BlocksStorageConfig.TSDB.PostingsCache.Blocks.Enabled = true
	cfg.BlocksStorageConfig.TSDB.PostingsCache.Head.Enabled = true

	limits := defaultLimitsTestConfig()
	limits.QueryIngestersWithin = model.Duration(24 * time.Hour)
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})

	ctx := user.InjectOrgID(context.Background(), userID)

	r := prometheus.NewRegistry()
	ing, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, "", r)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), ing))
	defer services.StopAndAwaitTerminated(context.Background(), ing) //nolint:errcheck

	// Wait until the ingester is ACTIVE
	test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
		return ing.lifecycler.GetState()
	})

	numberOfMetricNames := 10
	seriesPerMetricsNames := 25
	timeStamp := int64(60 * 1000)
	seriesCreated := map[string]labels.Labels{}

	for i := range numberOfMetricNames {
		metricName := fmt.Sprintf("metric_%v", i)
		for j := range seriesPerMetricsNames {
			s := labels.FromStrings(labels.MetricName, metricName, "labelA", fmt.Sprintf("series_%v", j))
			_, err = ing.Push(ctx, cortexpb.ToWriteRequest([]labels.Labels{s}, []cortexpb.Sample{{Value: 2, TimestampMs: timeStamp}}, nil, nil, cortexpb.API))
			seriesCreated[s.String()] = s
			require.NoError(t, err)
		}
	}

	db, err := ing.getTSDB(userID)
	require.NoError(t, err)

	type testCase struct {
		matchers []*client.LabelMatcher
	}

	cases := []testCase{}

	nameMatcher := &client.LabelMatcher{
		Type:  client.EQUAL,
		Name:  labels.MetricName,
		Value: "metric_0",
	}

	for i := range 4 {
		tc := testCase{
			matchers: []*client.LabelMatcher{nameMatcher},
		}

		switch client.MatchType(i) {
		case client.EQUAL | client.NOT_EQUAL:
			tc.matchers = append(tc.matchers, &client.LabelMatcher{
				Type:  client.MatchType(i),
				Name:  "labelA",
				Value: "series_0",
			})
		default:
			tc.matchers = append(tc.matchers, &client.LabelMatcher{
				Type:  client.MatchType(i),
				Name:  "labelA",
				Value: "series_.*",
			})
		}
		cases = append(cases, tc)
	}

	for _, v := range []string{".*", "", ".+"} {
		cases = append(cases,
			testCase{
				matchers: []*client.LabelMatcher{
					nameMatcher,
					{
						Type:  client.REGEX_MATCH,
						Name:  "labelA",
						Value: v,
					},
				},
			},
			testCase{
				matchers: []*client.LabelMatcher{
					nameMatcher,
					{
						Type:  client.REGEX_NO_MATCH,
						Name:  "labelA",
						Value: v,
					},
				},
			},
		)
	}

	ranges := []struct {
		startTs, endTs int64
		hasSamples     bool
	}{
		// Totally in the past
		{
			startTs:    0,
			endTs:      timeStamp / 2,
			hasSamples: false,
		},
		{
			startTs:    timeStamp / 2,
			endTs:      timeStamp,
			hasSamples: true,
		},
		{
			startTs:    timeStamp / 2,
			endTs:      timeStamp * 2,
			hasSamples: true,
		},
		{
			startTs:    timeStamp + 1,
			endTs:      timeStamp * 2,
			hasSamples: false,
		},
	}

	verify := func(t *testing.T, tc testCase, startTs, endTs int64, hasSamples bool) {

		expectedCount := len(seriesCreated)
		matchers, err := client.FromLabelMatchers(ing.matchersCache, tc.matchers)
		require.NoError(t, err)
		for _, s := range seriesCreated {
			for _, m := range matchers {
				if !m.Matches(s.Get(m.Name)) {
					expectedCount--
					break
				}
			}
		}

		seriesResponse, err := ing.MetricsForLabelMatchers(ctx, &client.MetricsForLabelMatchersRequest{
			StartTimestampMs: startTs,
			EndTimestampMs:   endTs,
			MatchersSet: []*client.LabelMatchers{
				{
					Matchers: tc.matchers,
				},
			},
		})
		require.NoError(t, err)
		if hasSamples {
			require.Len(t, seriesResponse.Metric, expectedCount)
		} else {
			require.Len(t, seriesResponse.Metric, 0)
		}

		s := &mockQueryStreamServer{ctx: ctx}
		err = ing.QueryStream(&client.QueryRequest{
			StartTimestampMs: startTs,
			EndTimestampMs:   endTs,
			Matchers:         tc.matchers,
		}, s)
		require.NoError(t, err)
		if hasSamples {
			require.Equal(t, expectedCount, len(s.series))
		} else {
			require.Equal(t, 0, len(s.series))
		}
	}

	for _, tc := range cases {
		var testName strings.Builder
		for _, matcher := range tc.matchers {
			t, _ := matcher.MatcherType()
			testName.WriteString(matcher.Name + t.String() + matcher.Value + "|")

		}
		t.Run(fmt.Sprintf("%v", testName.String()), func(t *testing.T) {
			for _, r := range ranges {
				t.Run(fmt.Sprintf("start=%v,end=%v", r.startTs, r.endTs), func(t *testing.T) {
					db.postingCache.Clear()

					// lets run 2 times to hit the cache
					for range 2 {
						verify(t, tc, r.startTs, r.endTs, r.hasSamples)
					}

					// run the test again with all other ranges
					for _, r1 := range ranges {
						verify(t, tc, r1.startTs, r1.endTs, r1.hasSamples)
					}
				})
			}
		})
	}
}

func TestExpendedPostingsCache(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.ExpandedCachingExpireInterval = time.Second
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{2 * time.Hour}

	runQuery := func(t *testing.T, ctx context.Context, i *Ingester, matchers []*client.LabelMatcher) []client.TimeSeriesChunk {
		s := &mockQueryStreamServer{ctx: ctx}

		err := i.QueryStream(&client.QueryRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   math.MaxInt64,
			Matchers:         matchers,
		}, s)
		require.NoError(t, err)
		return s.series
	}

	tc := map[string]struct {
		cacheConfig               cortex_tsdb.TSDBPostingsCacheConfig
		expectedBlockPostingCall  int
		expectedHeadPostingCall   int
		shouldExpireDueInactivity bool
	}{
		"cacheDisabled": {
			expectedBlockPostingCall: 0,
			expectedHeadPostingCall:  0,
			cacheConfig: cortex_tsdb.TSDBPostingsCacheConfig{
				Head: cortex_tsdb.PostingsCacheConfig{
					Enabled: false,
				},
				Blocks: cortex_tsdb.PostingsCacheConfig{
					Enabled: false,
				},
			},
		},
		"enabled cache on compacted blocks": {
			expectedBlockPostingCall: 1,
			expectedHeadPostingCall:  0,
			cacheConfig: cortex_tsdb.TSDBPostingsCacheConfig{
				Blocks: cortex_tsdb.PostingsCacheConfig{
					Ttl:      time.Hour,
					MaxBytes: 1024 * 1024 * 1024,
					Enabled:  true,
				},
			},
		},
		"enabled cache on head": {
			expectedBlockPostingCall: 0,
			expectedHeadPostingCall:  1,
			cacheConfig: cortex_tsdb.TSDBPostingsCacheConfig{
				Head: cortex_tsdb.PostingsCacheConfig{
					Ttl:      time.Hour,
					MaxBytes: 1024 * 1024 * 1024,
					Enabled:  true,
				},
			},
		},
		"enabled cache on compacted blocks and head": {
			expectedBlockPostingCall: 1,
			expectedHeadPostingCall:  1,
			cacheConfig: cortex_tsdb.TSDBPostingsCacheConfig{
				Blocks: cortex_tsdb.PostingsCacheConfig{
					Ttl:      time.Hour,
					MaxBytes: 1024 * 1024 * 1024,
					Enabled:  true,
				},
				Head: cortex_tsdb.PostingsCacheConfig{
					Ttl:      time.Hour,
					MaxBytes: 1024 * 1024 * 1024,
					Enabled:  true,
				},
			},
		},
		"expire due inactivity": {
			expectedBlockPostingCall:  1,
			expectedHeadPostingCall:   1,
			shouldExpireDueInactivity: true,
			cacheConfig: cortex_tsdb.TSDBPostingsCacheConfig{
				Blocks: cortex_tsdb.PostingsCacheConfig{
					Ttl:      time.Second,
					MaxBytes: 1024 * 1024 * 1024,
					Enabled:  true,
				},
				Head: cortex_tsdb.PostingsCacheConfig{
					Ttl:      time.Second,
					MaxBytes: 1024 * 1024 * 1024,
					Enabled:  true,
				},
			},
		},
	}

	for name, c := range tc {
		t.Run(name, func(t *testing.T) {
			postingsForMatchersCalls := atomic.Int64{}
			cfg.BlocksStorageConfig.TSDB.PostingsCache = c.cacheConfig

			cfg.BlocksStorageConfig.TSDB.PostingsCache.PostingsForMatchers = func(ctx context.Context, ix tsdb.IndexReader, ms ...*labels.Matcher) (index.Postings, error) {
				postingsForMatchersCalls.Add(1)
				return tsdb.PostingsForMatchers(ctx, ix, ms...)
			}
			cfg.LifecyclerConfig.JoinAfter = 0

			ctx := user.InjectOrgID(context.Background(), "test")

			r := prometheus.NewRegistry()
			i, err := prepareIngesterWithBlocksStorage(t, cfg, r)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Wait until the ingester is ACTIVE
			test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			metricNames := []string{"metric1", "metric2"}

			// Generate 4 hours of data so we have 1 block + head
			totalSamples := 4 * 60
			var samples = make([]cortexpb.Sample, 0, totalSamples)

			for i := range totalSamples {
				samples = append(samples, cortexpb.Sample{
					Value:       float64(i),
					TimestampMs: int64(i * 60 * 1000),
				})
			}

			lbls := make([]labels.Labels, 0, len(samples))
			for j := range 10 {
				for i := 0; i < len(samples); i++ {
					lbls = append(lbls, labels.FromStrings(labels.MetricName, metricNames[i%len(metricNames)], "a", fmt.Sprintf("aaa%v", j)))
				}
			}

			for i := len(samples); i < len(lbls); i++ {
				samples = append(samples, samples[i%len(samples)])
			}

			req := cortexpb.ToWriteRequest(lbls, samples, nil, nil, cortexpb.API)
			_, err = i.Push(ctx, req)
			require.NoError(t, err)

			i.compactBlocks(ctx, false, nil)

			extraMatcher := []struct {
				matchers       []*client.LabelMatcher
				expectedLenght int
			}{
				{
					expectedLenght: 10,
					matchers: []*client.LabelMatcher{
						{
							Type:  client.REGEX_MATCH,
							Name:  "a",
							Value: "aaa.*",
						},
					},
				},
				{
					expectedLenght: 1,
					matchers: []*client.LabelMatcher{
						{
							Type:  client.EQUAL,
							Name:  "a",
							Value: "aaa1",
						},
					},
				},
			}

			// Run queries with no cache
			for _, name := range metricNames {
				for _, m := range extraMatcher {
					postingsForMatchersCalls.Store(0)
					require.Len(t, runQuery(t, ctx, i, append(m.matchers, &client.LabelMatcher{Type: client.EQUAL, Name: labels.MetricName, Value: name})), m.expectedLenght)
					// Query block and Head
					require.Equal(t, int64(c.expectedBlockPostingCall+c.expectedHeadPostingCall), postingsForMatchersCalls.Load())
				}
			}

			if c.expectedHeadPostingCall > 0 || c.expectedBlockPostingCall > 0 {
				metric := `
		# HELP cortex_ingester_expanded_postings_cache_requests_total Total number of requests to the cache.
		# TYPE cortex_ingester_expanded_postings_cache_requests_total counter
`
				if c.expectedBlockPostingCall > 0 {
					metric += `
		cortex_ingester_expanded_postings_cache_requests_total{cache="block"} 4
`
				}

				if c.expectedHeadPostingCall > 0 {
					metric += `
		cortex_ingester_expanded_postings_cache_requests_total{cache="head"} 4
`
				}

				err = testutil.GatherAndCompare(r, bytes.NewBufferString(metric), "cortex_ingester_expanded_postings_cache_requests_total")
				require.NoError(t, err)
			}

			// Calling again and it should hit the cache
			for _, name := range metricNames {
				for _, m := range extraMatcher {
					postingsForMatchersCalls.Store(0)
					require.Len(t, runQuery(t, ctx, i, append(m.matchers, &client.LabelMatcher{Type: client.EQUAL, Name: labels.MetricName, Value: name})), m.expectedLenght)
					require.Equal(t, int64(0), postingsForMatchersCalls.Load())
				}
			}

			if c.expectedHeadPostingCall > 0 || c.expectedBlockPostingCall > 0 {
				metric := `
		# HELP cortex_ingester_expanded_postings_cache_hits_total Total number of hit requests to the cache.
		# TYPE cortex_ingester_expanded_postings_cache_hits_total counter
`
				if c.expectedBlockPostingCall > 0 {
					metric += `
		cortex_ingester_expanded_postings_cache_hits_total{cache="block"} 4
`
				}

				if c.expectedHeadPostingCall > 0 {
					metric += `
		cortex_ingester_expanded_postings_cache_hits_total{cache="head"} 4
`
				}

				err = testutil.GatherAndCompare(r, bytes.NewBufferString(metric), "cortex_ingester_expanded_postings_cache_hits_total")
				require.NoError(t, err)
			}

			// Check the number total of series with the first metric name
			require.Len(t, runQuery(t, ctx, i, []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: metricNames[0]}}), 10)
			// Query block and head
			require.Equal(t, postingsForMatchersCalls.Load(), int64(c.expectedBlockPostingCall+c.expectedHeadPostingCall))

			// Adding a metric for the first metric name so we expire all caches for that metric name
			_, err = i.Push(ctx, cortexpb.ToWriteRequest(
				[]labels.Labels{labels.FromStrings(labels.MetricName, metricNames[0], "extra", "1")}, []cortexpb.Sample{{Value: 2, TimestampMs: 4 * 60 * 60 * 1000}}, nil, nil, cortexpb.API))
			require.NoError(t, err)

			for in, name := range metricNames {
				for _, m := range extraMatcher {
					postingsForMatchersCalls.Store(0)

					require.Len(t, runQuery(t, ctx, i, append(m.matchers, &client.LabelMatcher{Type: client.EQUAL, Name: labels.MetricName, Value: name})), m.expectedLenght)

					// first metric name should be expired
					if in == 0 {
						// Query only head as the block is already cached and the head was expired
						require.Equal(t, postingsForMatchersCalls.Load(), int64(c.expectedHeadPostingCall))
					} else {
						require.Equal(t, postingsForMatchersCalls.Load(), int64(0))
					}
				}
			}

			// Check if the new metric name was added
			require.Len(t, runQuery(t, ctx, i, []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: metricNames[0]}}), 11)
			// Query only head as the block is already cached and the head was expired
			require.Equal(t, postingsForMatchersCalls.Load(), int64(c.expectedHeadPostingCall))
			postingsForMatchersCalls.Store(0)
			require.Len(t, runQuery(t, ctx, i, []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: metricNames[0]}}), 11)
			// Return all from the caches
			require.Equal(t, postingsForMatchersCalls.Load(), int64(0))

			// Should never cache head postings there is not matcher for the metric name
			postingsForMatchersCalls.Store(0)
			require.Len(t, runQuery(t, ctx, i, []*client.LabelMatcher{{Type: client.EQUAL, Name: "extra", Value: "1"}}), 1)
			// Query block and head but bypass head
			require.Equal(t, postingsForMatchersCalls.Load(), int64(c.expectedBlockPostingCall))
			if c.cacheConfig.Head.Enabled {
				err = testutil.GatherAndCompare(r, bytes.NewBufferString(`
		# HELP cortex_ingester_expanded_postings_non_cacheable_queries_total Total number of non cacheable queries.
		# TYPE cortex_ingester_expanded_postings_non_cacheable_queries_total counter
        cortex_ingester_expanded_postings_non_cacheable_queries_total{cache="head"} 1
`), "cortex_ingester_expanded_postings_non_cacheable_queries_total")
				require.NoError(t, err)
			}

			postingsForMatchersCalls.Store(0)
			require.Len(t, runQuery(t, ctx, i, []*client.LabelMatcher{{Type: client.EQUAL, Name: "extra", Value: "1"}}), 1)
			// Return cached value from block and bypass head
			require.Equal(t, int64(0), postingsForMatchersCalls.Load())

			if c.shouldExpireDueInactivity {
				test.Poll(t, c.cacheConfig.Blocks.Ttl+c.cacheConfig.Head.Ttl+cfg.BlocksStorageConfig.TSDB.ExpandedCachingExpireInterval, 0, func() any {
					size := 0
					for _, userID := range i.getTSDBUsers() {
						userDB, _ := i.getTSDB(userID)
						size += userDB.postingCache.Size()
					}
					return size
				})
			}
		})
	}
}

func TestIngester_inflightPushRequests(t *testing.T) {
	limits := InstanceLimits{MaxInflightPushRequests: 1}

	// Create a mocked ingester
	cfg := defaultIngesterTestConfig(t)
	cfg.InstanceLimitsFn = func() *InstanceLimits { return &limits }
	cfg.LifecyclerConfig.JoinAfter = 0

	reg := prometheus.NewRegistry()
	i, err := prepareIngesterWithBlocksStorage(t, cfg, reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until the ingester is ACTIVE
	test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), "test")

	startCh := make(chan struct{})

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		count := 150000
		req := generateSamplesForLabel(labels.FromStrings(labels.MetricName, fmt.Sprintf("real-%d", count)), count, 1)
		// Signal that we're going to do the real push now.
		close(startCh)

		_, err := i.Push(ctx, req)
		return err
	})

	g.Go(func() error {
		select {
		case <-ctx.Done():
		// failed to setup
		case <-startCh:
			// we can start the test.
		}

		time.Sleep(10 * time.Millisecond) // Give first goroutine a chance to start pushing...
		req := generateSamplesForLabel(labels.FromStrings(labels.MetricName, "testcase"), 1024, 1)

		_, err := i.Push(ctx, req)
		require.Equal(t, errTooManyInflightPushRequests, err)
		require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_ingester_push_errors_total The total number of push errors per user.
		# TYPE cortex_ingester_push_errors_total counter
		cortex_ingester_push_errors_total{reason="tooManyInflightRequests",user="test"} 1
	`), "cortex_ingester_push_errors_total"))
		return nil
	})

	require.NoError(t, g.Wait())
}

func TestIngester_MaxExemplarsFallBack(t *testing.T) {
	// Create ingester.
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.MaxExemplars = 2

	dir := t.TempDir()
	blocksDir := filepath.Join(dir, "blocks")
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, blocksDir, prometheus.NewRegistry())
	require.NoError(t, err)

	maxExemplars := i.getMaxExemplars("someTenant")
	require.Equal(t, maxExemplars, int64(2))

	// set max exemplars value in limits, and re-initialize the ingester
	limits.MaxExemplars = 5
	i, err = prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, blocksDir, prometheus.NewRegistry())
	require.NoError(t, err)

	// validate this value is picked up now
	maxExemplars = i.getMaxExemplars("someTenant")
	require.Equal(t, maxExemplars, int64(5))
}

func Test_Ingester_QueryExemplar_MaxInflightQueryRequest(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.DefaultLimits.MaxInflightQueryRequests = 1
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	i.inflightQueryRequests.Add(1)

	// Mock request
	ctx := user.InjectOrgID(context.Background(), "test")

	wreq, _ := mockWriteRequest(t, labels.FromStrings("__name__", "test_1", "route", "get_user", "status", "200"), 1, 100000)
	_, err = i.Push(ctx, wreq)
	require.NoError(t, err)

	rreq := &client.ExemplarQueryRequest{}
	_, err = i.QueryExemplars(ctx, rreq)
	require.Error(t, err)
	require.Equal(t, err, errTooManyInflightQueryRequests)
}

func generateSamplesForLabel(l labels.Labels, count int, sampleIntervalInMs int) *cortexpb.WriteRequest {
	var lbls = make([]labels.Labels, 0, count)
	var samples = make([]cortexpb.Sample, 0, count)

	for i := range count {
		samples = append(samples, cortexpb.Sample{
			Value:       float64(i),
			TimestampMs: int64(i * sampleIntervalInMs),
		})
		lbls = append(lbls, l)
	}

	return cortexpb.ToWriteRequest(lbls, samples, nil, nil, cortexpb.API)
}

func Test_Ingester_ModeHandler(t *testing.T) {
	tests := map[string]struct {
		method           string
		requestBody      io.Reader
		requestUrl       string
		initialState     ring.InstanceState
		mode             string
		expectedState    ring.InstanceState
		expectedResponse int
		expectedIsReady  bool
	}{
		"should change to READONLY mode": {
			method:           "POST",
			initialState:     ring.ACTIVE,
			requestUrl:       "/mode?mode=reAdOnLy",
			expectedState:    ring.READONLY,
			expectedResponse: http.StatusOK,
			expectedIsReady:  true,
		},
		"should change mode on GET method": {
			method:           "GET",
			initialState:     ring.ACTIVE,
			requestUrl:       "/mode?mode=READONLY",
			expectedState:    ring.READONLY,
			expectedResponse: http.StatusOK,
			expectedIsReady:  true,
		},
		"should change mode on POST method via body": {
			method:           "POST",
			initialState:     ring.ACTIVE,
			requestUrl:       "/mode",
			requestBody:      strings.NewReader("mode=readonly"),
			expectedState:    ring.READONLY,
			expectedResponse: http.StatusOK,
			expectedIsReady:  true,
		},
		"should change to ACTIVE mode": {
			method:           "POST",
			initialState:     ring.READONLY,
			requestUrl:       "/mode?mode=active",
			expectedState:    ring.ACTIVE,
			expectedResponse: http.StatusOK,
			expectedIsReady:  true,
		},
		"should fail to unknown mode": {
			method:           "POST",
			initialState:     ring.ACTIVE,
			requestUrl:       "/mode?mode=NotSupported",
			expectedState:    ring.ACTIVE,
			expectedResponse: http.StatusBadRequest,
			expectedIsReady:  true,
		},
		"should maintain in readonly": {
			method:           "POST",
			initialState:     ring.READONLY,
			requestUrl:       "/mode?mode=READONLY",
			expectedState:    ring.READONLY,
			expectedResponse: http.StatusOK,
			expectedIsReady:  true,
		},
		"should maintain in active": {
			method:           "POST",
			initialState:     ring.ACTIVE,
			requestUrl:       "/mode?mode=ACTIVE",
			expectedState:    ring.ACTIVE,
			expectedResponse: http.StatusOK,
			expectedIsReady:  true,
		},
		"should fail mode READONLY if LEAVING state": {
			method:           "POST",
			initialState:     ring.LEAVING,
			requestUrl:       "/mode?mode=READONLY",
			expectedState:    ring.LEAVING,
			expectedResponse: http.StatusBadRequest,
			expectedIsReady:  false,
		},
		"should fail with malformatted request": {
			method:           "GET",
			initialState:     ring.ACTIVE,
			requestUrl:       "/mode?mod;e=READONLY",
			expectedResponse: http.StatusBadRequest,
			expectedIsReady:  true,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.LifecyclerConfig.MinReadyDuration = 0
			i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Wait until it's ACTIVE
			test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			if testData.initialState != ring.ACTIVE {
				err = i.lifecycler.ChangeState(context.Background(), testData.initialState)
				require.NoError(t, err)

				// Wait until initial state
				test.Poll(t, 1*time.Second, testData.initialState, func() any {
					return i.lifecycler.GetState()
				})
			}

			response := httptest.NewRecorder()
			request := httptest.NewRequest(testData.method, testData.requestUrl, testData.requestBody)
			if testData.requestBody != nil {
				request.Header.Set("Content-Type", "application/x-www-form-urlencoded; param=value")
			}
			i.ModeHandler(response, request)

			require.Equal(t, testData.expectedResponse, response.Code)
			require.Equal(t, testData.expectedState, i.lifecycler.GetState())
			if testData.expectedIsReady {
				// Wait for instance to own tokens
				test.Poll(t, 1*time.Second, nil, func() any {
					return i.CheckReady(context.Background())
				})
				require.NoError(t, i.CheckReady(context.Background()))
			} else {
				require.NotNil(t, i.CheckReady(context.Background()))
			}
		})
	}
}

func TestIngester_UserTSDB_BlocksToDelete(t *testing.T) {
	tempDir := t.TempDir()
	db, err := tsdb.Open(tempDir, promslog.NewNopLogger(), prometheus.NewPedanticRegistry(), &tsdb.Options{}, nil)
	require.NoError(t, err)

	t.Run("should delete all block beyond block retention period and were shipped", func(t *testing.T) {
		currentTime := time.Now()
		var blocks []*tsdb.Block
		block1 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-3*time.Hour).UnixMilli(), currentTime.Add(-2*time.Hour).UnixMilli())
		blocks = append(blocks, block1)
		block2 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-4*time.Hour).UnixMilli(), currentTime.Add(-3*time.Hour).UnixMilli())
		blocks = append(blocks, block2)
		block3 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-5*time.Hour).UnixMilli(), currentTime.Add(-4*time.Hour).UnixMilli())
		blocks = append(blocks, block3)
		block4 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-6*time.Hour).UnixMilli(), currentTime.Add(-5*time.Hour).UnixMilli())
		blocks = append(blocks, block4)

		shippedBlocks := map[ulid.ULID]struct{}{
			block1.Meta().ULID: {},
			block2.Meta().ULID: {},
			block3.Meta().ULID: {},
			block4.Meta().ULID: {},
		}
		userDB := &userTSDB{
			db:                   db,
			shipper:              &shipperMock{},
			shippedBlocks:        shippedBlocks,
			blockRetentionPeriod: 2 * time.Hour.Milliseconds(),
		}

		blocksToDelete := userDB.blocksToDelete(blocks)
		require.Equal(t, 4, len(blocksToDelete))
		require.Contains(t, blocksToDelete, block1.Meta().ULID)
		require.Contains(t, blocksToDelete, block2.Meta().ULID)
		require.Contains(t, blocksToDelete, block3.Meta().ULID)
		require.Contains(t, blocksToDelete, block4.Meta().ULID)
	})

	t.Run("should not delete not-shipped block even it is beyond block retention period", func(t *testing.T) {
		currentTime := time.Now()
		var blocks []*tsdb.Block
		block1 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-3*time.Hour).UnixMilli(), currentTime.Add(-2*time.Hour).UnixMilli())
		blocks = append(blocks, block1)
		block2 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-4*time.Hour).UnixMilli(), currentTime.Add(-3*time.Hour).UnixMilli())
		blocks = append(blocks, block2)
		block3 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-5*time.Hour).UnixMilli(), currentTime.Add(-4*time.Hour).UnixMilli())
		blocks = append(blocks, block3)
		block4 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-6*time.Hour).UnixMilli(), currentTime.Add(-5*time.Hour).UnixMilli())
		blocks = append(blocks, block4)

		shippedBlocks := map[ulid.ULID]struct{}{
			block1.Meta().ULID: {},
			block2.Meta().ULID: {},
			block3.Meta().ULID: {},
		}
		userDB := &userTSDB{
			db:                   db,
			shipper:              &shipperMock{},
			shippedBlocks:        shippedBlocks,
			blockRetentionPeriod: 2 * time.Hour.Milliseconds(),
		}

		blocksToDelete := userDB.blocksToDelete(blocks)
		require.Equal(t, 3, len(blocksToDelete))
		require.Contains(t, blocksToDelete, block1.Meta().ULID)
		require.Contains(t, blocksToDelete, block2.Meta().ULID)
		require.Contains(t, blocksToDelete, block3.Meta().ULID)
		require.NotContains(t, blocksToDelete, block4.Meta().ULID)
	})

	t.Run("should not delete any block not reaching block retention period and not shipped", func(t *testing.T) {
		currentTime := time.Now()
		var blocks []*tsdb.Block
		block1 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-1*time.Hour).UnixMilli(), currentTime.Add(0).UnixMilli())
		blocks = append(blocks, block1)
		block2 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-1*time.Hour).UnixMilli(), currentTime.Add(0).UnixMilli())
		blocks = append(blocks, block2)
		block3 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-2*time.Hour).UnixMilli(), currentTime.Add(-1*time.Hour).UnixMilli())
		blocks = append(blocks, block3)
		block4 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-2*time.Hour).UnixMilli(), currentTime.Add(-1*time.Hour).UnixMilli())
		blocks = append(blocks, block4)

		shippedBlocks := map[ulid.ULID]struct{}{}
		userDB := &userTSDB{
			db:                   db,
			shipper:              &shipperMock{},
			shippedBlocks:        shippedBlocks,
			blockRetentionPeriod: 2 * time.Hour.Milliseconds(),
		}

		blocksToDelete := userDB.blocksToDelete(blocks)
		require.Equal(t, 0, len(blocksToDelete))
		require.NotContains(t, blocksToDelete, block1.Meta().ULID)
		require.NotContains(t, blocksToDelete, block2.Meta().ULID)
		require.NotContains(t, blocksToDelete, block3.Meta().ULID)
		require.NotContains(t, blocksToDelete, block4.Meta().ULID)
	})

	t.Run("should not delete block not reaching block retention period", func(t *testing.T) {
		currentTime := time.Now()
		var blocks []*tsdb.Block
		block1 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-1*time.Hour).UnixMilli(), currentTime.Add(0).UnixMilli())
		blocks = append(blocks, block1)
		block2 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-4*time.Hour).UnixMilli(), currentTime.Add(-3*time.Hour).UnixMilli())
		blocks = append(blocks, block2)
		block3 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-5*time.Hour).UnixMilli(), currentTime.Add(-4*time.Hour).UnixMilli())
		blocks = append(blocks, block3)
		block4 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-6*time.Hour).UnixMilli(), currentTime.Add(-5*time.Hour).UnixMilli())
		blocks = append(blocks, block4)

		shippedBlocks := map[ulid.ULID]struct{}{
			block2.Meta().ULID: {},
			block3.Meta().ULID: {},
			block4.Meta().ULID: {},
		}
		userDB := &userTSDB{
			db:                   db,
			shipper:              &shipperMock{},
			shippedBlocks:        shippedBlocks,
			blockRetentionPeriod: 2 * time.Hour.Milliseconds(),
		}

		blocksToDelete := userDB.blocksToDelete(blocks)
		require.Equal(t, 3, len(blocksToDelete))
		require.NotContains(t, blocksToDelete, block1.Meta().ULID)
		require.Contains(t, blocksToDelete, block2.Meta().ULID)
		require.Contains(t, blocksToDelete, block3.Meta().ULID)
		require.Contains(t, blocksToDelete, block4.Meta().ULID)
	})

	t.Run("should not delete block not reaching block retention period even it is shipped", func(t *testing.T) {
		currentTime := time.Now()
		var blocks []*tsdb.Block
		block1 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-2*time.Hour).UnixMilli(), currentTime.Add(-1*time.Hour).UnixMilli())
		blocks = append(blocks, block1)
		block2 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-4*time.Hour).UnixMilli(), currentTime.Add(-3*time.Hour).UnixMilli())
		blocks = append(blocks, block2)
		block3 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-5*time.Hour).UnixMilli(), currentTime.Add(-4*time.Hour).UnixMilli())
		blocks = append(blocks, block3)
		block4 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-6*time.Hour).UnixMilli(), currentTime.Add(-5*time.Hour).UnixMilli())
		blocks = append(blocks, block4)

		shippedBlocks := map[ulid.ULID]struct{}{
			block1.Meta().ULID: {},
			block2.Meta().ULID: {},
			block3.Meta().ULID: {},
			block4.Meta().ULID: {},
		}
		userDB := &userTSDB{
			db:                   db,
			shipper:              &shipperMock{},
			shippedBlocks:        shippedBlocks,
			blockRetentionPeriod: 2 * time.Hour.Milliseconds(),
		}

		blocksToDelete := userDB.blocksToDelete(blocks)
		require.Equal(t, 3, len(blocksToDelete))
		require.NotContains(t, blocksToDelete, block1.Meta().ULID)
		require.Contains(t, blocksToDelete, block2.Meta().ULID)
		require.Contains(t, blocksToDelete, block3.Meta().ULID)
		require.Contains(t, blocksToDelete, block4.Meta().ULID)
	})

	t.Run("should delete all block beyond block retention period if there is no shipper", func(t *testing.T) {
		currentTime := time.Now()
		var blocks []*tsdb.Block
		block1 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-3*time.Hour).UnixMilli(), currentTime.Add(-2*time.Hour).UnixMilli())
		blocks = append(blocks, block1)
		block2 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-4*time.Hour).UnixMilli(), currentTime.Add(-3*time.Hour).UnixMilli())
		blocks = append(blocks, block2)
		block3 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-5*time.Hour).UnixMilli(), currentTime.Add(-4*time.Hour).UnixMilli())
		blocks = append(blocks, block3)
		block4 := CreateBlock(t, context.Background(), tempDir, currentTime.Add(-6*time.Hour).UnixMilli(), currentTime.Add(-5*time.Hour).UnixMilli())
		blocks = append(blocks, block4)
		userDB := &userTSDB{
			db:                   db,
			blockRetentionPeriod: 2 * time.Hour.Milliseconds(),
		}

		blocksToDelete := userDB.blocksToDelete(blocks)
		require.Equal(t, 4, len(blocksToDelete))
		require.Contains(t, blocksToDelete, block1.Meta().ULID)
		require.Contains(t, blocksToDelete, block2.Meta().ULID)
		require.Contains(t, blocksToDelete, block3.Meta().ULID)
		require.Contains(t, blocksToDelete, block4.Meta().ULID)
	})
}

func TestIngester_UpdateLabelSetMetrics(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{2 * time.Hour}
	reg := prometheus.NewRegistry()
	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	userID := "1"
	ctx := user.InjectOrgID(context.Background(), userID)

	limits.LimitsPerLabelSet = []validation.LimitsPerLabelSet{
		{
			LabelSet: labels.FromMap(map[string]string{
				"foo": "bar",
			}),
			Limits: validation.LimitsPerLabelSetEntry{
				MaxSeries: 1,
			},
		},
		{
			LabelSet: labels.EmptyLabels(),
		},
	}
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})

	dir := t.TempDir()
	chunksDir := filepath.Join(dir, "chunks")
	blocksDir := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(chunksDir, os.ModePerm))
	require.NoError(t, os.Mkdir(blocksDir, os.ModePerm))

	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, blocksDir, reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})
	// Add user ID.
	wreq := &cortexpb.WriteRequest{
		Timeseries: []cortexpb.PreallocTimeseries{
			{TimeSeries: &cortexpb.TimeSeries{
				Labels:  cortexpb.FromLabelsToLabelAdapters(labels.FromMap(map[string]string{model.MetricNameLabel: "test", "foo": "bar"})),
				Samples: []cortexpb.Sample{{Value: 0, TimestampMs: 1}},
			}},
		},
	}
	_, err = i.Push(ctx, wreq)
	require.NoError(t, err)

	// Push one more series will trigger throttle by label set.
	wreq = &cortexpb.WriteRequest{
		Timeseries: []cortexpb.PreallocTimeseries{
			{TimeSeries: &cortexpb.TimeSeries{
				Labels:  cortexpb.FromLabelsToLabelAdapters(labels.FromMap(map[string]string{model.MetricNameLabel: "test2", "foo": "bar"})),
				Samples: []cortexpb.Sample{{Value: 0, TimestampMs: 0}},
			}},
		},
	}
	_, err = i.Push(ctx, wreq)
	require.Error(t, err)
	require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_discarded_samples_per_labelset_total The total number of samples that were discarded for each labelset.
		# TYPE cortex_discarded_samples_per_labelset_total counter
		cortex_discarded_samples_per_labelset_total{labelset="{foo=\"bar\"}",reason="per_labelset_series_limit",user="1"} 1
		# HELP cortex_discarded_samples_total The total number of samples that were discarded.
		# TYPE cortex_discarded_samples_total counter
		cortex_discarded_samples_total{reason="per_labelset_series_limit",user="1"} 1
	`), "cortex_discarded_samples_total", "cortex_discarded_samples_per_labelset_total"))

	// Expect per labelset validate metrics cleaned up.
	i.closeAllTSDB()
	i.updateLabelSetMetrics()
	require.NoError(t, testutil.GatherAndCompare(reg, bytes.NewBufferString(`
		# HELP cortex_discarded_samples_total The total number of samples that were discarded.
		# TYPE cortex_discarded_samples_total counter
		cortex_discarded_samples_total{reason="per_labelset_series_limit",user="1"} 1
	`), "cortex_discarded_samples_total", "cortex_discarded_samples_per_labelset_total"))
}

func TestIngesterPanicHandling(t *testing.T) {
	ctx := context.Background()
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.KeepUserTSDBOpenOnShutdown = true

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	// Induce panic in matchers cache calls
	i.matchersCache = &panickingMatchersCache{}

	require.NoError(t, services.StartAndAwaitRunning(ctx, i))
	defer services.StopAndAwaitTerminated(ctx, i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	pushSingleSampleAtTime(t, i, 1*time.Minute.Milliseconds())

	ctx = user.InjectOrgID(context.Background(), userID)
	checkRuntimeError := func(err error) {
		var re runtime.Error
		ok := errors.As(err, &re)
		require.True(t, ok, "expected runtime.Error")
	}

	err = i.QueryStream(&client.QueryRequest{
		StartTimestampMs: 0,
		EndTimestampMs:   math.MaxInt64,
		Matchers:         []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: "foo"}},
	}, &mockQueryStreamServer{ctx: ctx})
	require.Error(t, err)
	checkRuntimeError(err)

	_, err = i.LabelNames(ctx, &client.LabelNamesRequest{
		Matchers: &client.LabelMatchers{
			Matchers: []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: "foo"}},
		},
		Limit: int64(1),
	})
	require.Error(t, err)
	checkRuntimeError(err)

	_, err = i.LabelValues(ctx, &client.LabelValuesRequest{
		Matchers: &client.LabelMatchers{
			Matchers: []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: "foo"}},
		},
		Limit: int64(1),
	})
	require.Error(t, err)
	checkRuntimeError(err)

	_, err = i.MetricsForLabelMatchers(ctx, &client.MetricsForLabelMatchersRequest{
		MatchersSet: []*client.LabelMatchers{{
			Matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "unknown"},
			},
		}},
		Limit: int64(1),
	})
	require.Error(t, err)
	checkRuntimeError(err)
}

// mockTenantLimits exposes per-tenant limits based on a provided map
type mockTenantLimits struct {
	limits map[string]*validation.Limits
	m      sync.Mutex
}

// newMockTenantLimits creates a new mockTenantLimits that returns per-tenant limits based on
// the given map
func newMockTenantLimits(limits map[string]*validation.Limits) *mockTenantLimits {
	return &mockTenantLimits{
		limits: limits,
	}
}

func (l *mockTenantLimits) ByUserID(userID string) *validation.Limits {
	l.m.Lock()
	defer l.m.Unlock()
	return l.limits[userID]
}

func (l *mockTenantLimits) AllByUserID() map[string]*validation.Limits {
	l.m.Lock()
	defer l.m.Unlock()
	return l.limits
}

func (l *mockTenantLimits) setLimits(userID string, limits *validation.Limits) {
	l.m.Lock()
	defer l.m.Unlock()
	l.limits[userID] = limits
}

func CreateBlock(t *testing.T, ctx context.Context, dir string, mint, maxt int64) *tsdb.Block {
	headOpts := tsdb.DefaultHeadOptions()
	headOpts.ChunkDirRoot = filepath.Join(dir, "chunks")
	headOpts.ChunkRange = 10000000000
	h, err := tsdb.NewHead(nil, nil, nil, nil, headOpts, nil)
	require.NoError(t, err)
	defer func() {
		runutil.CloseWithErrCapture(&err, h, "TSDB Head")
		e := os.RemoveAll(headOpts.ChunkDirRoot)
		require.NoError(t, e)
	}()

	app := h.Appender(ctx)

	var ref storage.SeriesRef
	start := (maxt-mint)/2 + mint
	_, err = app.Append(ref, labels.FromStrings("test_label", "test_value"), start, float64(1))
	require.NoError(t, err)
	err = app.Commit()
	require.NoError(t, err)

	logger := promslog.NewNopLogger()
	c, err := tsdb.NewLeveledCompactor(ctx, nil, logger, []int64{maxt - mint}, nil, nil)
	require.NoError(t, err)

	ids, err := c.Write(dir, h, mint, maxt, nil)
	require.NoError(t, err)
	blockId := ids[0]

	blockDir := filepath.Join(dir, blockId.String())
	block, err := tsdb.OpenBlock(logger, blockDir, nil, nil)
	require.NoError(t, err)

	return block
}

type panickingMatchersCache struct{}

func (*panickingMatchersCache) GetOrSet(_ storecache.ConversionLabelMatcher, _ storecache.NewItemFunc) (*labels.Matcher, error) {
	var a []int
	a[1] = 2 // index out of range
	return nil, nil
}

func TestIngester_ActiveQueriedSeries(t *testing.T) {
	registry := prometheus.NewRegistry()

	// Create ingester config with active queried series enabled
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.ActiveQueriedSeriesMetricsEnabled = true
	cfg.ActiveQueriedSeriesMetricsUpdatePeriod = 5 * time.Second
	cfg.ActiveQueriedSeriesMetricsWindowDuration = 5 * time.Second
	cfg.ActiveQueriedSeriesMetricsSampleRate = 1.0 // Sample all queries
	cfg.ActiveQueriedSeriesMetricsWindows = cortex_tsdb.DurationList{5 * time.Second, 10 * time.Second}

	// Create ingester
	i, err := prepareIngesterWithBlocksStorage(t, cfg, registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	ctx := user.InjectOrgID(context.Background(), "test-user")

	// Wait until the ingester is ACTIVE
	test.Poll(t, 100*time.Millisecond, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	// Push some sample data
	now := time.Now()
	for idx := range 10 {
		req := &cortexpb.WriteRequest{}
		for seriesIdx := range 5 {
			req.Timeseries = append(req.Timeseries, cortexpb.PreallocTimeseries{
				TimeSeries: &cortexpb.TimeSeries{
					Labels: []cortexpb.LabelAdapter{
						{Name: labels.MetricName, Value: "test_metric"},
						{Name: "series", Value: fmt.Sprintf("series_%d", seriesIdx)},
					},
					Samples: []cortexpb.Sample{
						{Value: float64(idx), TimestampMs: now.Add(time.Duration(idx) * time.Second).UnixMilli()},
					},
				},
			})
		}
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	// Verify initial state - no queries run yet, so metric should be 0 or not exist
	metricsBefore := fetchMetrics(t, registry, "cortex_ingester_active_queried_series")
	t.Logf("Metrics before query: %v", metricsBefore)

	// Run a query to trigger active queried series tracking
	matcher := &client.LabelMatcher{
		Type:  client.REGEX_MATCH,
		Name:  labels.MetricName,
		Value: ".*",
	}

	req := &client.QueryRequest{
		StartTimestampMs: now.Add(-1 * time.Hour).UnixMilli(),
		EndTimestampMs:   now.Add(1 * time.Hour).UnixMilli(),
		Matchers:         []*client.LabelMatcher{matcher},
	}

	s := &mockQueryStreamServer{ctx: ctx}
	err = i.QueryStream(req, s)
	require.NoError(t, err)
	require.NotEmpty(t, s.series, "Query should return some series")
	t.Logf("Query returned %d series", len(s.series))

	// Wait a bit for the async updates to be processed by the worker goroutines
	time.Sleep(100 * time.Millisecond)

	// Manually trigger the update of active queried series metrics
	// This simulates the periodic update that would normally happen
	i.updateActiveQueriedSeries(context.Background())

	// Check that the metric was updated
	metricsAfter := fetchMetrics(t, registry, "cortex_ingester_active_queried_series")
	t.Logf("Metrics after query: %v", metricsAfter)

	// Verify the metric exists and has a reasonable value
	found := false
	for _, metric := range metricsAfter {
		if strings.Contains(metric, "cortex_ingester_active_queried_series") &&
			strings.Contains(metric, `user="test-user"`) {
			found = true
			t.Logf("Found active queried series metric: %s", metric)

			// Extract the value from the metric line
			// Format: cortex_ingester_active_queried_series{user="test-user",window="5s"} VALUE
			parts := strings.Fields(metric)
			if len(parts) >= 2 {
				value := parts[len(parts)-1]
				t.Logf("Metric value: %s", value)
				// Value should be greater than 0 since we queried series
				assert.NotEqual(t, "0", value, "Active queried series should be greater than 0 after running a query")
			}
		}
	}
	assert.True(t, found, "Should find cortex_ingester_active_queried_series metric for test-user")

	// Run another query with a more specific matcher to verify tracking
	specificMatcher := &client.LabelMatcher{
		Type:  client.EQUAL,
		Name:  "series",
		Value: "series_0",
	}
	req2 := &client.QueryRequest{
		StartTimestampMs: now.Add(-1 * time.Hour).UnixMilli(),
		EndTimestampMs:   now.Add(1 * time.Hour).UnixMilli(),
		Matchers:         []*client.LabelMatcher{matcher, specificMatcher},
	}

	s2 := &mockQueryStreamServer{ctx: ctx}
	err = i.QueryStream(req2, s2)
	require.NoError(t, err)
	t.Logf("Second query returned %d series", len(s2.series))

	// Wait a bit for the async updates to be processed
	time.Sleep(100 * time.Millisecond)

	// Update metrics again
	i.updateActiveQueriedSeries(context.Background())

	// Verify metrics are still present
	finalMetrics := fetchMetrics(t, registry, "cortex_ingester_active_queried_series")
	t.Logf("Final metrics: %v", finalMetrics)

	foundFinal := false
	for _, metric := range finalMetrics {
		if strings.Contains(metric, "cortex_ingester_active_queried_series") &&
			strings.Contains(metric, `user="test-user"`) {
			foundFinal = true
			break
		}
	}
	assert.True(t, foundFinal, "Active queried series metric should still be present after second query")
}

// fetchMetrics is a helper function to fetch metrics from a registry that match a prefix
func fetchMetrics(t *testing.T, registry *prometheus.Registry, prefix string) []string {
	metricFamilies, err := registry.Gather()
	require.NoError(t, err)

	var metrics []string
	for _, mf := range metricFamilies {
		if strings.HasPrefix(mf.GetName(), prefix) {
			for _, m := range mf.GetMetric() {
				var labels []string
				for _, label := range m.GetLabel() {
					labels = append(labels, fmt.Sprintf(`%s="%s"`, label.GetName(), label.GetValue()))
				}
				labelStr := strings.Join(labels, ",")

				var value string
				if m.Counter != nil {
					value = fmt.Sprintf("%v", m.Counter.GetValue())
				} else if m.Gauge != nil {
					value = fmt.Sprintf("%v", m.Gauge.GetValue())
				}

				metricLine := fmt.Sprintf("%s{%s} %s", mf.GetName(), labelStr, value)
				metrics = append(metrics, metricLine)
			}
		}
	}
	return metrics
}

func TestIngester_checkRegexMatcherLimits(t *testing.T) {
	const userID = "test-user"

	// Helper to validate matchers are truly unoptimized when we expect them to be
	validateUnoptimized := func(t *testing.T, testName string, matchers []*labels.Matcher, shouldBeUnoptimized bool) {
		t.Helper()
		for _, m := range matchers {
			if m.Type == labels.MatchRegexp {
				isUnopt := isRegexUnOptimized(m)
				if shouldBeUnoptimized && !isUnopt {
					t.Fatalf("Test %q: matcher %q is optimized but should be unoptimized for this test", testName, m.String())
				}
			}
		}
	}

	tests := map[string]struct {
		maxPatternLength     int
		maxCardinality       int
		maxTotalValueLength  int
		labelValues          map[string][]string // label name -> values
		matchers             []*labels.Matcher
		expectError          bool
		expectedErrSubstring string
	}{
		// Pattern length tests
		"no limits, any pattern should succeed": {
			maxPatternLength: 0,
			matchers:         []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", strings.Repeat("(a|b)", 200))}, // Unoptimized: 800 chars
			expectError:      false,
		},
		"pattern length below limit should succeed": {
			maxPatternLength: 100,
			matchers:         []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+")}, // Unoptimized: 16 chars
			expectError:      false,
		},
		"pattern length exceeds limit should fail": {
			maxPatternLength:     50,
			matchers:             []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", strings.Repeat("(x|y)", 20))}, // Unoptimized: 100 chars
			expectError:          true,
			expectedErrSubstring: "regex pattern length 100 exceeds limit 50",
		},
		"pattern length limit should not apply to .* (optimized)": {
			maxPatternLength: 10,
			matchers:         []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", ".*")},
			expectError:      false,
		},
		"pattern length limit should not apply to .+ (optimized)": {
			maxPatternLength: 10,
			matchers:         []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", ".+")},
			expectError:      false,
		},
		"pattern length limit should not apply to optimized prefix match": {
			maxPatternLength: 10,
			matchers:         []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "very_long_prefix.*")},
			expectError:      false,
		},

		// Cardinality tests
		"cardinality below limit should succeed": {
			maxCardinality: 10,
			labelValues:    map[string][]string{"status": {"val1", "val2", "val3"}},
			matchers:       []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+")}, // Unoptimized
			expectError:    false,
		},
		"cardinality exceeds limit should fail": {
			maxCardinality:       3,
			labelValues:          map[string][]string{"status": {"val1", "val2", "val3", "val4", "val5"}},
			matchers:             []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+")}, // Unoptimized
			expectError:          true,
			expectedErrSubstring: "cardinality 5 which exceeds limit 3",
		},
		"cardinality limit should not apply to .* (optimized)": {
			maxCardinality: 3,
			labelValues:    map[string][]string{"status": {"val1", "val2", "val3", "val4", "val5"}},
			matchers:       []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", ".*")},
			expectError:    false,
		},
		"cardinality limit should not apply to optimized regex": {
			maxCardinality: 3,
			labelValues:    map[string][]string{"status": {"value1", "value2", "value3", "value4", "value5"}},
			matchers:       []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "value.*")},
			expectError:    false,
		},

		// Total value length tests
		"total value length below limit should succeed": {
			maxTotalValueLength: 1000,
			labelValues:         map[string][]string{"status": {"val1", "val2", "val3"}},
			matchers:            []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+")}, // Unoptimized
			expectError:         false,
		},
		"total value length exceeds limit should fail": {
			maxTotalValueLength:  50,
			labelValues:          map[string][]string{"status": {"value1234567890a", "value1234567890b", "value1234567890c", "value1234567890d"}}, // 4*16=64 bytes > 50
			matchers:             []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+")},                       // Unoptimized
			expectError:          true,
			expectedErrSubstring: "total value length 64 bytes",
		},
		"total value length limit should not apply to .+ (optimized)": {
			maxTotalValueLength: 50,
			labelValues:         map[string][]string{"status": {"value1234567890", "value1234567890", "value1234567890", "value1234567890", "value1234567890"}},
			matchers:            []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", ".+")},
			expectError:         false,
		},

		// Multiple matchers
		"multiple matchers, one exceeds limit should fail": {
			maxCardinality: 3,
			labelValues: map[string][]string{
				"status": {"val1", "val2"},
				"host":   {"host1", "host2", "host3", "host4", "host5"},
			},
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+"), // Unoptimized
				labels.MustNewMatcher(labels.MatchRegexp, "host", "[a-zA-Z]+[0-9]+"),   // Unoptimized
			},
			expectError:          true,
			expectedErrSubstring: "cardinality 5 which exceeds limit 3",
		},
		"multiple matchers, mix of optimized and unoptimized": {
			maxCardinality: 3,
			labelValues: map[string][]string{
				"status": {"val1", "val2", "val3", "val4", "val5"},
				"host":   {"host1", "host2"},
			},
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "status", ".*"),            // Optimized - should not be checked
				labels.MustNewMatcher(labels.MatchRegexp, "host", "[a-zA-Z]+[0-9]+"), // Unoptimized
			},
			expectError: false,
		},

		// Non-regex matchers should not be affected
		"equal matcher should not be checked": {
			maxCardinality: 1,
			labelValues:    map[string][]string{"status": {"val1", "val2", "val3"}},
			matchers:       []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "status", "val1")},
			expectError:    false,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			// Create ingester with custom per-tenant limits
			cfg := defaultIngesterTestConfig(t)
			cfg.EnableRegexMatcherLimits = true // Enable the feature flag
			limits := defaultLimitsTestConfig()
			limits.MaxRegexPatternLength = testData.maxPatternLength
			limits.MaxLabelCardinalityForUnoptimizedRegex = testData.maxCardinality
			limits.MaxTotalLabelValueLengthForUnoptimizedRegex = testData.maxTotalValueLength

			tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})
			registry := prometheus.NewRegistry()

			i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, t.TempDir(), registry)
			require.NoError(t, err)
			require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			// Wait until it's ACTIVE
			test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
				return i.lifecycler.GetState()
			})

			// Validate that matchers requiring TSDB queries are truly unoptimized
			// Only validate if the test expects an error (which means we need unoptimized matchers to trigger the limit)
			// or if the test name doesn't indicate it's testing optimized patterns
			needsUnoptimized := testData.expectError && len(testData.labelValues) > 0
			if needsUnoptimized {
				validateUnoptimized(t, testName, testData.matchers, true)
			}

			// Push series with label values
			ctx := user.InjectOrgID(context.Background(), userID)
			timestamp := int64(123000)

			for labelName, values := range testData.labelValues {
				for idx, labelValue := range values {
					lbls := labels.FromStrings(labels.MetricName, "test_metric", labelName, labelValue, "id", strconv.Itoa(idx))
					req, _ := mockWriteRequest(t, lbls, float64(idx), timestamp)
					_, err := i.Push(ctx, req)
					require.NoError(t, err)
				}
			}

			// Get the TSDB for the user
			db, err := i.getOrCreateTSDB(userID, false)
			require.NoError(t, err)
			require.NotNil(t, db)

			// Call checkRegexMatcherLimits directly
			err = i.checkRegexMatcherLimits(ctx, userID, db, testData.matchers, 0, math.MaxInt64)

			if testData.expectError {
				require.Error(t, err)
				require.Contains(t, err.Error(), testData.expectedErrSubstring)

				// Verify it's a LimitError (won't be retried, won't be marked as partial data)
				require.True(t, validation.IsLimitError(err), "expected error to be a validation.LimitError")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
func TestIngester_DiscardOutOfOrderFlagIntegration(t *testing.T) {
	registry := prometheus.NewRegistry()
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0

	limits := defaultLimitsTestConfig()
	limits.EnableNativeHistograms = true
	limits.OutOfOrderTimeWindow = model.Duration(60 * time.Minute)

	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", registry)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	// Wait until it's ACTIVE
	test.Poll(t, time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), "test-user")

	// Create labels for our test metric
	metricLabels := labels.FromStrings(labels.MetricName, "test_metric", "job", "test")

	currentTime := time.Now().UnixMilli()
	olderTime := currentTime - 60000 // 1 minute earlier (within OOO window)

	// First, push a sample with current timestamp with discardOutOfOrder=true
	req1 := cortexpb.ToWriteRequest(
		[]labels.Labels{metricLabels},
		[]cortexpb.Sample{{Value: 100, TimestampMs: currentTime}},
		nil, nil, cortexpb.RULE)
	req1.DiscardOutOfOrder = true

	_, err = i.Push(ctx, req1)
	require.NoError(t, err, "First sample push should succeed")

	// Now try to push a sample with older timestamp with discardOutOfOrder=true
	// This should be discarded because DiscardOutOfOrder is true
	req2 := cortexpb.ToWriteRequest(
		[]labels.Labels{metricLabels},
		[]cortexpb.Sample{{Value: 50, TimestampMs: olderTime}},
		nil, nil, cortexpb.RULE)
	req2.DiscardOutOfOrder = true

	_, _ = i.Push(ctx, req2)

	// Query back the data to ensure only the first (current time) sample was stored
	s := &mockQueryStreamServer{ctx: ctx}
	err = i.QueryStream(&client.QueryRequest{
		StartTimestampMs: olderTime - 1000,
		EndTimestampMs:   currentTime + 1000,
		Matchers: []*client.LabelMatcher{
			{Type: client.EQUAL, Name: labels.MetricName, Value: "test_metric"},
		},
	}, s)
	require.NoError(t, err)

	// Verify we only have one series with one sample (the current time sample)
	require.Len(t, s.series, 1, "Should have exactly one series")

	// Convert chunks to samples to verify content
	series := s.series[0]
	require.Len(t, series.Chunks, 1, "Should have exactly one chunk")

	chunk := series.Chunks[0]
	chunkData, err := chunkenc.FromData(chunkenc.EncXOR, chunk.Data)
	require.NoError(t, err)

	iter := chunkData.Iterator(nil)
	sampleCount := 0
	for iter.Next() != chunkenc.ValNone {
		ts, val := iter.At()
		require.Equal(t, currentTime, ts, "Sample timestamp should match current time")
		require.Equal(t, 100.0, val, "Sample value should match first push")
		sampleCount++
	}
	require.NoError(t, iter.Err())
	require.Equal(t, 1, sampleCount, "Should have exactly one sample stored")
}

func TestWrappedTSDBIngestErrWithHeadMaxTime(t *testing.T) {
	lbls := cortexpb.FromLabelsToLabelAdapters(labels.FromStrings(labels.MetricName, "test"))

	// The error message should include both the sample timestamp and the TSDB head max time.
	err := wrappedTSDBIngestErrWithHeadMaxTime(storage.ErrOutOfBounds, model.Time(1575043969), model.Time(1575043969+60000), lbls)
	require.Error(t, err)
	require.Equal(t, `err: out of bounds. timestamp=1970-01-19T05:30:43.969Z, tsdbHeadMaxTimestamp=1970-01-19T05:31:43.969Z, series={__name__="test"}`, err.Error())

	err = wrappedTSDBIngestErrWithHeadMaxTime(storage.ErrTooOldSample, model.Time(1575043969), model.Time(1575043969+60000), lbls)
	require.Error(t, err)
	require.Equal(t, `err: too old sample. timestamp=1970-01-19T05:30:43.969Z, tsdbHeadMaxTimestamp=1970-01-19T05:31:43.969Z, series={__name__="test"}`, err.Error())

	// When the TSDB head max time is unset (empty head), fall back to the error message
	// without the head max time.
	err = wrappedTSDBIngestErrWithHeadMaxTime(storage.ErrOutOfBounds, model.Time(1575043969), model.Time(math.MinInt64), lbls)
	require.Error(t, err)
	require.Equal(t, `err: out of bounds. timestamp=1970-01-19T05:30:43.969Z, series={__name__="test"}`, err.Error())

	// A nil ingest error returns nil.
	require.NoError(t, wrappedTSDBIngestErrWithHeadMaxTime(nil, model.Time(1575043969), model.Time(1575043969), lbls))
}

func TestIngester_checkRegexMatcherLimits_ContextCanceled(t *testing.T) {
	const userID = "test-user"

	cfg := defaultIngesterTestConfig(t)
	cfg.EnableRegexMatcherLimits = true
	limits := defaultLimitsTestConfig()
	limits.MaxLabelCardinalityForUnoptimizedRegex = 3
	tenantLimits := newMockTenantLimits(map[string]*validation.Limits{userID: &limits})

	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, t.TempDir(), prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)
	for idx := range 5 {
		lbls := labels.FromStrings(labels.MetricName, "test_metric", "status", "val"+strconv.Itoa(idx))
		req, _ := mockWriteRequest(t, lbls, float64(idx), 123000)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	db, err := i.getOrCreateTSDB(userID, false)
	require.NoError(t, err)

	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "status", "[a-zA-Z]+[0-9]+")}
	require.True(t, isRegexUnOptimized(matchers[0]))

	// With a live context the cardinality limit is enforced.
	err = i.checkRegexMatcherLimits(ctx, userID, db, matchers, 0, math.MaxInt64)
	require.True(t, validation.IsLimitError(err), "expected a limit error, got %v", err)

	// A canceled request stops before listing label values and reports the cancellation,
	// instead of being evaluated (or skipped) as if it were still running.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = i.checkRegexMatcherLimits(canceledCtx, userID, db, matchers, 0, math.MaxInt64)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, validation.IsLimitError(err))
}

func TestIngester_QueryExemplars_ContextCanceled(t *testing.T) {
	const userID = "test-user"

	cfg := defaultIngesterTestConfig(t)
	limits := defaultLimitsTestConfig()
	limits.MaxExemplars = 10

	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

	test.Poll(t, 1*time.Second, ring.ACTIVE, func() any {
		return i.lifecycler.GetState()
	})

	ctx := user.InjectOrgID(context.Background(), userID)
	_, err = i.Push(ctx, &cortexpb.WriteRequest{
		Timeseries: []cortexpb.PreallocTimeseries{{
			TimeSeries: &cortexpb.TimeSeries{
				Labels:  []cortexpb.LabelAdapter{{Name: labels.MetricName, Value: "test_metric"}},
				Samples: []cortexpb.Sample{{Value: 1, TimestampMs: 1000}},
				Exemplars: []cortexpb.Exemplar{{
					Labels:      []cortexpb.LabelAdapter{{Name: "traceID", Value: "123"}},
					TimestampMs: 1000,
					Value:       1,
				}},
			},
		}},
		Source: cortexpb.API,
	})
	require.NoError(t, err)

	req := &client.ExemplarQueryRequest{
		StartTimestampMs: math.MinInt64,
		EndTimestampMs:   math.MaxInt64,
		Matchers: []*client.LabelMatchers{
			{Matchers: []*client.LabelMatcher{{Type: client.EQUAL, Name: labels.MetricName, Value: "test_metric"}}},
		},
	}

	res, err := i.QueryExemplars(ctx, req)
	require.NoError(t, err)
	require.Len(t, res.Timeseries, 1)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	res, err = i.QueryExemplars(canceledCtx, req)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, res)
}

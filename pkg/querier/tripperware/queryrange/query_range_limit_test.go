package queryrange

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/promql-engine/logicalplan"
	"github.com/thanos-io/thanos/pkg/querysharding"
	"github.com/weaveworks/common/httpgrpc"
	"github.com/weaveworks/common/middleware"
	"github.com/weaveworks/common/user"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/chunk/cache"
	"github.com/cortexproject/cortex/pkg/querier/tripperware"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const (
	limitTestDay       = 24 * time.Hour
	limitTestQueryPath = "/api/v1/query_range?start=0&end=100800&step=3600&query=up"
)

// limitTestSeries is the label-sorted result a querier returns for each daily split: series a and b
// on the first day, series b and c on the second day.
var limitTestSeries = [][]string{{"a", "b"}, {"b", "c"}}

type limitTestQuerier struct {
	requests *atomic.Int64

	mu              sync.Mutex
	forwardedLimits []string
}

func (q *limitTestQuerier) reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.requests.Store(0)
	q.forwardedLimits = nil
}

func (q *limitTestQuerier) limits() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.forwardedLimits)
}

// newLimitTestServer returns a fake querier which honors the limit parameter like the querier
// API does: it truncates its label-sorted matrix and adds the truncation warning.
func newLimitTestServer(t *testing.T, q *limitTestQuerier) *httptest.Server {
	return httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q.requests.Inc()
				start, err := util.ParseTime(r.FormValue("start"))
				require.NoError(t, err)
				day := 0
				if start >= limitTestDay.Milliseconds() {
					day = 1
				}

				limitParam := r.FormValue(util.QueryLimitParam)
				q.mu.Lock()
				q.forwardedLimits = append(q.forwardedLimits, limitParam)
				q.mu.Unlock()
				series := limitTestSeries[day]
				truncated := false
				if limitParam != "" {
					limit, err := strconv.Atoi(limitParam)
					require.NoError(t, err)
					if limit > 0 && len(series) > limit {
						series = series[:limit]
						truncated = true
					}
				}

				ts := int64(day) * int64(limitTestDay/time.Second)
				streams := make([]string, 0, len(series))
				for _, job := range series {
					streams = append(streams, fmt.Sprintf(`{"metric":{"job":%q},"values":[[%d,"1"]]}`, job, ts))
				}
				warnings := ""
				if truncated {
					warnings = fmt.Sprintf(`,"warnings":[%q]`, util.QueryResultsTruncatedWarning)
				}
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}%s}`, strings.Join(streams, ","), warnings)
			}),
		),
	)
}

func newLimitTestTripperware(t *testing.T, cfg Config) tripperware.Tripperware {
	return newLimitTestTripperwareWithLimits(t, cfg, mockLimits{})
}

func newLimitTestTripperwareWithLimits(t *testing.T, cfg Config, limits mockLimits) tripperware.Tripperware {
	qa := querysharding.NewQueryAnalyzer()
	queryRangeMiddlewares, _, err := Middlewares(cfg,
		log.NewNopLogger(),
		limits,
		PrometheusResponseExtractor{},
		nil,
		qa,
		PrometheusCodec,
		ShardedPrometheusCodec,
		5*time.Minute,
		time.Minute,
		false,
		logicalplan.DefaultOptimizers,
		nil,
	)
	require.NoError(t, err)

	return tripperware.NewQueryTripperware(log.NewNopLogger(), nil, nil, queryRangeMiddlewares, nil, PrometheusCodec, nil,
		validation.NewOverrides(validation.Limits{}, nil), qa, time.Minute, 0, 0)
}

type limitTestResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
	Warnings []string `json:"warnings"`
}

func doLimitTestQuery(t *testing.T, tw tripperware.Tripperware, downstream http.RoundTripper, path string) (limitTestResponse, error) {
	return doLimitTestQueryWithHeader(t, tw, downstream, path, nil)
}

func doLimitTestQueryWithHeader(t *testing.T, tw tripperware.Tripperware, downstream http.RoundTripper, path string, header http.Header) (limitTestResponse, error) {
	req, err := http.NewRequest(http.MethodPost, path, http.NoBody)
	require.NoError(t, err)
	maps.Copy(req.Header, header)
	ctx := user.InjectOrgID(context.Background(), "1")
	req = req.WithContext(ctx)
	require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

	var promResp limitTestResponse
	resp, err := tw(downstream).RoundTrip(req)
	if err != nil {
		return promResp, err
	}
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, &promResp))
	require.Equal(t, tripperware.StatusSuccess, promResp.Status)
	return promResp, nil
}

func TestRoundTripWithLimit(t *testing.T) {
	querier := &limitTestQuerier{requests: atomic.NewInt64(0)}
	s := newLimitTestServer(t, querier)
	defer s.Close()
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	downstream := singleHostRoundTripper{host: u.Host, next: http.DefaultTransport}

	tw := newLimitTestTripperware(t, Config{SplitQueriesByInterval: limitTestDay})

	for _, tc := range []struct {
		name            string
		limit           string
		expectedSeries  []string
		expectedSamples map[string]int
		expectedWarning bool
		expectedErr     string
	}{
		{name: "no limit", expectedSeries: []string{"a", "b", "c"}, expectedSamples: map[string]int{"a": 1, "b": 2, "c": 1}},
		{name: "limit 0 means no limit", limit: "0", expectedSeries: []string{"a", "b", "c"}},
		{name: "limit equal to merged series", limit: "3", expectedSeries: []string{"a", "b", "c"}},
		// Each split returns its first 2 series: (a, b) and (b, c). The merged result keeps a and b
		// with the samples of b from both days, which is the same as truncating the full result.
		{name: "limit lower than merged series", limit: "2", expectedSeries: []string{"a", "b"}, expectedSamples: map[string]int{"a": 1, "b": 2}, expectedWarning: true},
		{name: "limit lower than split series", limit: "1", expectedSeries: []string{"a"}, expectedSamples: map[string]int{"a": 1}, expectedWarning: true},
		{name: "invalid limit", limit: "invalid", expectedErr: `invalid parameter "limit"; cannot parse "invalid" to a valid limit`},
		{name: "negative limit", limit: "-1", expectedErr: `invalid parameter "limit"; limit must be non-negative`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			querier.reset()
			path := limitTestQueryPath
			if tc.limit != "" {
				path += "&limit=" + tc.limit
			}

			resp, err := doLimitTestQuery(t, tw, downstream, path)
			if tc.expectedErr != "" {
				require.Error(t, err)
				httpResp, ok := httpgrpc.HTTPResponseFromError(err)
				require.True(t, ok)
				require.Equal(t, int32(http.StatusBadRequest), httpResp.Code)
				require.Contains(t, err.Error(), tc.expectedErr)
				require.Zero(t, querier.requests.Load())
				return
			}
			require.NoError(t, err)
			require.Equal(t, int64(2), querier.requests.Load())

			// A positive limit is forwarded to every split so queriers return smaller responses.
			expectedForwarded := ""
			if tc.limit != "" && tc.limit != "0" {
				expectedForwarded = tc.limit
			}
			require.Equal(t, []string{expectedForwarded, expectedForwarded}, querier.limits())

			series := make([]string, 0, len(resp.Data.Result))
			for _, r := range resp.Data.Result {
				series = append(series, r.Metric["job"])
				if expected, ok := tc.expectedSamples[r.Metric["job"]]; ok {
					require.Len(t, r.Values, expected, "series %s", r.Metric["job"])
				}
			}
			require.Equal(t, tc.expectedSeries, series)
			if tc.expectedWarning {
				require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)
			} else {
				require.Empty(t, resp.Warnings)
			}
		})
	}
}

func TestRoundTripWithLimitAndResultsCache(t *testing.T) {
	querier := &limitTestQuerier{requests: atomic.NewInt64(0)}
	s := newLimitTestServer(t, querier)
	defer s.Close()
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	downstream := singleHostRoundTripper{host: u.Host, next: http.DefaultTransport}

	tw := newLimitTestTripperware(t, Config{
		SplitQueriesByInterval: limitTestDay,
		CacheResults:           true,
		CacheConfig:            cache.Config{Cache: cache.NewMockCache()},
	})

	query := func(t *testing.T, path string, header http.Header) limitTestResponse {
		resp, err := doLimitTestQueryWithHeader(t, tw, downstream, path, header)
		require.NoError(t, err)
		return resp
	}

	// Cache miss: the limit is not forwarded, so the full results of both splits are cached, and the
	// merged response is truncated.
	resp := query(t, limitTestQueryPath+"&limit=1", nil)
	require.Len(t, resp.Data.Result, 1)
	require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)
	require.Equal(t, int64(2), querier.requests.Load())
	require.Equal(t, []string{"", ""}, querier.limits())

	// Cache hit without limit: the cached results are complete.
	resp = query(t, limitTestQueryPath, nil)
	require.Len(t, resp.Data.Result, 3)
	require.Empty(t, resp.Warnings)
	require.Equal(t, int64(2), querier.requests.Load())

	// Cache hit with a different limit is truncated from the full cached results.
	resp = query(t, limitTestQueryPath+"&limit=2", nil)
	require.Len(t, resp.Data.Result, 2)
	require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)
	require.Equal(t, int64(2), querier.requests.Load())

	// A request which disables the cache forwards the limit to queriers.
	resp = query(t, limitTestQueryPath+"&limit=2", http.Header{"Cache-Control": []string{"no-store"}})
	require.Len(t, resp.Data.Result, 2)
	require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)
	require.Equal(t, int64(4), querier.requests.Load())
	require.Equal(t, []string{"", "", "2", "2"}, querier.limits())
}

// TestRoundTripWithLimitLabelsOrder covers series whose order differs between labels.Compare, used
// by queriers to sort matrices, and their byte encoding: {job="a",pod="x"} comes before
// {job="ab",pod="x"} with labels.Compare, but after it when comparing labels.Bytes.
func TestRoundTripWithLimitLabelsOrder(t *testing.T) {
	// Series a only has samples on the first day, series ab on both days.
	dayResponses := []string{
		`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"a","pod":"x"},"values":[[0,"1"]]},{"metric":{"job":"ab","pod":"x"},"values":[[0,"2"]]}]}}`,
		`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"ab","pod":"x"},"values":[[86400,"3"]]}]}}`,
	}

	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				start, err := util.ParseTime(r.FormValue("start"))
				require.NoError(t, err)
				day := 0
				if start >= limitTestDay.Milliseconds() {
					day = 1
				}

				resp := dayResponses[day]
				// Behave like the querier: keep the first series of its labels.Compare sorted matrix.
				if r.FormValue(util.QueryLimitParam) == "1" && day == 0 {
					resp = fmt.Sprintf(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"a","pod":"x"},"values":[[0,"1"]]}]},"warnings":[%q]}`, util.QueryResultsTruncatedWarning)
				}
				_, _ = w.Write([]byte(resp))
			}),
		),
	)
	defer s.Close()
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	downstream := singleHostRoundTripper{host: u.Host, next: http.DefaultTransport}

	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{name: "limit forwarded to queriers", cfg: Config{SplitQueriesByInterval: limitTestDay}},
		{
			name: "results cache, limit applied to the merged response",
			cfg:  Config{SplitQueriesByInterval: limitTestDay, CacheResults: true, CacheConfig: cache.Config{Cache: cache.NewMockCache()}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tw := newLimitTestTripperware(t, tc.cfg)
			resp, err := doLimitTestQuery(t, tw, downstream, limitTestQueryPath+"&limit=1")
			require.NoError(t, err)

			// Prometheus returns the first series in labels.Compare order, with all its samples.
			require.Len(t, resp.Data.Result, 1)
			require.Equal(t, map[string]string{"job": "a", "pod": "x"}, resp.Data.Result[0].Metric)
			require.Len(t, resp.Data.Result[0].Values, 1)
			require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)
		})
	}
}

// TestRoundTripWithLimitAndRecentSplit covers a split range query whose older split goes through the
// results cache, while its most recent split is too recent to be cached.
func TestRoundTripWithLimitAndRecentSplit(t *testing.T) {
	const step = time.Hour
	now := time.Now()
	todayStart := now.Truncate(limitTestDay)
	start := todayStart.Add(-limitTestDay)

	// The older split returns series b and c. The recent split returns series a, b and c, and a only
	// exists in the recent split.
	olderSeries := []string{"b", "c"}
	recentSeries := []string{"a", "b", "c"}

	querier := &limitTestQuerier{requests: atomic.NewInt64(0)}
	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				querier.requests.Inc()
				splitStart, err := util.ParseTime(r.FormValue("start"))
				require.NoError(t, err)
				series := olderSeries
				if splitStart >= todayStart.UnixMilli() {
					series = recentSeries
				}

				limitParam := r.FormValue(util.QueryLimitParam)
				querier.mu.Lock()
				querier.forwardedLimits = append(querier.forwardedLimits, limitParam)
				querier.mu.Unlock()
				truncated := false
				if limitParam != "" {
					limit, err := strconv.Atoi(limitParam)
					require.NoError(t, err)
					if len(series) > limit {
						series = series[:limit]
						truncated = true
					}
				}

				streams := make([]string, 0, len(series))
				for _, job := range series {
					streams = append(streams, fmt.Sprintf(`{"metric":{"job":%q},"values":[[%d,"1"]]}`, job, splitStart/1000))
				}
				warnings := ""
				if truncated {
					warnings = fmt.Sprintf(`,"warnings":[%q]`, util.QueryResultsTruncatedWarning)
				}
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}%s}`, strings.Join(streams, ","), warnings)
			}),
		),
	)
	defer s.Close()
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	downstream := singleHostRoundTripper{host: u.Host, next: http.DefaultTransport}

	// Requests starting today are too recent to be cached, older ones are cached.
	tw := newLimitTestTripperwareWithLimits(t, Config{
		SplitQueriesByInterval: limitTestDay,
		CacheResults:           true,
		CacheConfig:            cache.Config{Cache: cache.NewMockCache()},
	}, mockLimits{maxCacheFreshness: now.Sub(todayStart) + step})

	path := fmt.Sprintf("/api/v1/query_range?start=%d&end=%d&step=%d&query=up", start.Unix(), now.Unix(), int(step.Seconds()))

	// The limit is only forwarded to the recent split, which bypasses the cache. The older split
	// returns its full results, which are cached.
	resp, err := doLimitTestQuery(t, tw, downstream, path+"&limit=2")
	require.NoError(t, err)
	require.Equal(t, []string{"", "2"}, sortedLimits(querier.limits()))
	require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)

	// The merged result keeps the first 2 series in labels order: a from the recent split, and b with
	// its samples from both splits.
	series := map[string]int{}
	order := make([]string, 0, len(resp.Data.Result))
	for _, r := range resp.Data.Result {
		order = append(order, r.Metric["job"])
		series[r.Metric["job"]] = len(r.Values)
	}
	require.Equal(t, []string{"a", "b"}, order)
	require.Equal(t, map[string]int{"a": 1, "b": 2}, series)

	// The older split was cached with its full results.
	querier.reset()
	resp, err = doLimitTestQuery(t, tw, downstream, path)
	require.NoError(t, err)
	require.Len(t, resp.Data.Result, 3)
	require.Empty(t, resp.Warnings)
	require.Equal(t, int64(1), querier.requests.Load())
	require.Equal(t, []string{""}, querier.limits())
}

func sortedLimits(limits []string) []string {
	slices.Sort(limits)
	return limits
}

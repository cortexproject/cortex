package queryrange

import (
	"context"
	"fmt"
	"io"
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
	qa := querysharding.NewQueryAnalyzer()
	queryRangeMiddlewares, _, err := Middlewares(cfg,
		log.NewNopLogger(),
		mockLimits{},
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
	req, err := http.NewRequest(http.MethodPost, path, http.NoBody)
	require.NoError(t, err)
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

func TestRoundTripWithLimitBypassesResultsCache(t *testing.T) {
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

	resultLen := func(t *testing.T, path string) int {
		resp, err := doLimitTestQuery(t, tw, downstream, path)
		require.NoError(t, err)
		return len(resp.Data.Result)
	}

	// A limited request bypasses the cache, so its truncated results are not stored.
	require.Equal(t, 1, resultLen(t, limitTestQueryPath+"&limit=1"))
	require.Equal(t, int64(2), querier.requests.Load())

	// The request without limit misses the cache and stores the full results.
	require.Equal(t, 3, resultLen(t, limitTestQueryPath))
	require.Equal(t, int64(4), querier.requests.Load())

	// The request without limit is now served from the cache.
	require.Equal(t, 3, resultLen(t, limitTestQueryPath))
	require.Equal(t, int64(4), querier.requests.Load())

	// A limited request still bypasses the cache and queries the queriers.
	require.Equal(t, 2, resultLen(t, limitTestQueryPath+"&limit=2"))
	require.Equal(t, int64(6), querier.requests.Load())
	require.Equal(t, []string{"1", "1", "", "", "2", "2"}, querier.limits())
}

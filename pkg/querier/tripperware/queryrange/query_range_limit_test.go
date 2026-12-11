package queryrange

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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

	"github.com/cortexproject/cortex/pkg/querier/tripperware"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

func TestRoundTripWithLimit(t *testing.T) {
	const day = 24 * time.Hour

	// The query is split by day. The first split returns series a and b, the second one returns
	// series b and c, so the merged response has 3 series.
	firstDayResponse := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"a"},"values":[[0,"1"]]},{"metric":{"job":"b"},"values":[[0,"2"]]}]}}`
	secondDayResponse := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"b"},"values":[[86400,"3"]]},{"metric":{"job":"c"},"values":[[86400,"4"]]}]}}`

	downstreamRequests := atomic.NewInt64(0)
	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				downstreamRequests.Add(1)
				// The limit must never be forwarded to queriers since it has to be applied on the merged result.
				if r.FormValue(util.QueryLimitParam) != "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				start, err := util.ParseTime(r.FormValue("start"))
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if start < day.Milliseconds() {
					_, _ = w.Write([]byte(firstDayResponse))
					return
				}
				_, _ = w.Write([]byte(secondDayResponse))
			}),
		),
	)
	defer s.Close()

	u, err := url.Parse(s.URL)
	require.NoError(t, err)

	downstream := singleHostRoundTripper{
		host: u.Host,
		next: http.DefaultTransport,
	}

	qa := querysharding.NewQueryAnalyzer()
	queryRangeMiddlewares, _, err := Middlewares(Config{SplitQueriesByInterval: day},
		log.NewNopLogger(),
		mockLimits{},
		nil,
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

	tw := tripperware.NewQueryTripperware(log.NewNopLogger(),
		nil,
		nil,
		queryRangeMiddlewares,
		nil,
		PrometheusCodec,
		nil,
		validation.NewOverrides(validation.Limits{}, nil),
		qa,
		time.Minute,
		0,
		0,
	)

	const queryPath = "/api/v1/query_range?start=0&end=100800&step=3600&query=up"

	for _, tc := range []struct {
		name               string
		limit              string
		expectedSeries     int
		expectedTruncation bool
		expectedErr        string
	}{
		{name: "no limit", expectedSeries: 3},
		{name: "limit 0 means no limit", limit: "0", expectedSeries: 3},
		{name: "limit equal to merged series", limit: "3", expectedSeries: 3},
		{name: "limit lower than merged series", limit: "2", expectedSeries: 2, expectedTruncation: true},
		{name: "invalid limit", limit: "invalid", expectedErr: `invalid parameter "limit"; cannot parse "invalid" to a valid limit`},
		{name: "negative limit", limit: "-1", expectedErr: `invalid parameter "limit"; limit must be non-negative`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			downstreamRequests.Store(0)
			path := queryPath
			if tc.limit != "" {
				path += "&limit=" + tc.limit
			}
			req, err := http.NewRequest(http.MethodPost, path, http.NoBody)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "1")
			req = req.WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			if tc.expectedErr != "" {
				require.Error(t, err)
				httpResp, ok := httpgrpc.HTTPResponseFromError(err)
				require.True(t, ok)
				require.Equal(t, int32(http.StatusBadRequest), httpResp.Code)
				require.Contains(t, err.Error(), tc.expectedErr)
				require.Zero(t, downstreamRequests.Load())
				return
			}
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, int64(2), downstreamRequests.Load())

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			var promResp struct {
				Status string `json:"status"`
				Data   struct {
					Result []map[string]any `json:"result"`
				} `json:"data"`
				Warnings []string `json:"warnings"`
			}
			require.NoError(t, json.Unmarshal(body, &promResp))
			require.Equal(t, tripperware.StatusSuccess, promResp.Status)
			require.Len(t, promResp.Data.Result, tc.expectedSeries)
			if tc.expectedTruncation {
				require.Equal(t, []string{util.QueryResultsTruncatedWarning}, promResp.Warnings)
			} else {
				require.Empty(t, promResp.Warnings)
			}
		})
	}
}

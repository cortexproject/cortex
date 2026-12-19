package instantquery

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/promql-engine/logicalplan"
	thanosquerysharding "github.com/thanos-io/thanos/pkg/querysharding"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/weaveworks/common/httpgrpc"
	"github.com/weaveworks/common/middleware"
	"github.com/weaveworks/common/user"
	"go.uber.org/atomic"

	cortexparser "github.com/cortexproject/cortex/pkg/parser"
	"github.com/cortexproject/cortex/pkg/querier/tripperware"
	"github.com/cortexproject/cortex/pkg/querysharding"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

func TestRoundTripWithLimit(t *testing.T) {
	// Each shard returns 2 different series, so the merged response has 4 series.
	shardResponses := []string{
		`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1,"1"]},{"metric":{"job":"b"},"value":[1,"2"]}]}}`,
		`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"c"},"value":[1,"3"]},{"metric":{"job":"d"},"value":[1,"4"]}]}}`,
	}

	downstreamRequests := atomic.NewInt64(0)
	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				downstreamRequests.Add(1)
				// Sharded instant queries must not forward the limit: each shard would keep an arbitrary
				// subset of its unsorted result, which might not be the one kept after the merge.
				if r.FormValue(util.QueryLimitParam) != "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				expr, err := cortexparser.ParseExpr(r.FormValue("query"))
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				shardIndex := int64(0)
				parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
					if selector, ok := n.(*parser.VectorSelector); ok {
						for _, matcher := range selector.LabelMatchers {
							if matcher.Name != querysharding.CortexShardByLabel {
								continue
							}
							decoded, err := base64.StdEncoding.DecodeString(matcher.Value)
							if err != nil {
								return err
							}
							shardInfo := storepb.ShardInfo{}
							if err := shardInfo.Unmarshal(decoded); err != nil {
								return err
							}
							shardIndex = shardInfo.ShardIndex
						}
					}
					return nil
				})
				_, _ = w.Write([]byte(shardResponses[shardIndex]))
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

	const shardSize = 2
	qa := thanosquerysharding.NewQueryAnalyzer()
	instantQueryMiddleware, err := Middlewares(
		log.NewNopLogger(),
		mockLimitsShard{shardSize: shardSize},
		testInstantQueryCodec,
		qa,
		5*time.Minute,
		time.Minute,
		false,
		logicalplan.DefaultOptimizers,
	)
	require.NoError(t, err)

	tw := tripperware.NewQueryTripperware(log.NewNopLogger(),
		nil,
		nil,
		nil,
		instantQueryMiddleware,
		testInstantQueryCodec,
		testInstantQueryCodec,
		validation.NewOverrides(validation.Limits{}, nil),
		qa,
		time.Minute,
		0,
		0,
	)

	const queryPath = "/api/v1/query?time=1&query=sum+by+%28job%29+%28up%29"

	for _, tc := range []struct {
		name               string
		limit              string
		expectedSeries     int
		expectedTruncation bool
		expectedErr        string
	}{
		{name: "no limit", expectedSeries: 4},
		{name: "limit 0 means no limit", limit: "0", expectedSeries: 4},
		{name: "limit equal to merged series", limit: "4", expectedSeries: 4},
		{name: "limit lower than a single shard result", limit: "1", expectedSeries: 1, expectedTruncation: true},
		{name: "limit lower than merged series", limit: "3", expectedSeries: 3, expectedTruncation: true},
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
			require.Equal(t, int64(shardSize), downstreamRequests.Load())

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

func TestRoundTripWithLimitNotSharded(t *testing.T) {
	response := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1,"1"]}]},"warnings":["results truncated due to limit"]}`

	forwardedLimit := atomic.NewString("")
	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				forwardedLimit.Store(r.FormValue(util.QueryLimitParam))
				_, _ = w.Write([]byte(response))
			}),
		),
	)
	defer s.Close()

	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	downstream := singleHostRoundTripper{host: u.Host, next: http.DefaultTransport}

	qa := thanosquerysharding.NewQueryAnalyzer()
	instantQueryMiddleware, err := Middlewares(log.NewNopLogger(), mockLimitsShard{}, testInstantQueryCodec, qa, 5*time.Minute, time.Minute, false, logicalplan.DefaultOptimizers)
	require.NoError(t, err)
	tw := tripperware.NewQueryTripperware(log.NewNopLogger(), nil, nil, nil, instantQueryMiddleware, testInstantQueryCodec, testInstantQueryCodec,
		validation.NewOverrides(validation.Limits{}, nil), qa, time.Minute, 0, 0)

	req, err := http.NewRequest(http.MethodPost, "/api/v1/query?time=1&query=sum+by+%28job%29+%28up%29&limit=1", http.NoBody)
	require.NoError(t, err)
	ctx := user.InjectOrgID(context.Background(), "1")
	req = req.WithContext(ctx)
	require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

	resp, err := tw(downstream).RoundTrip(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// Without vertical sharding there is a single querier response, so the limit is forwarded.
	require.Equal(t, "1", forwardedLimit.Load())

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var promResp struct {
		Data struct {
			Result []map[string]any `json:"result"`
		} `json:"data"`
		Warnings []string `json:"warnings"`
	}
	require.NoError(t, json.Unmarshal(body, &promResp))
	require.Len(t, promResp.Data.Result, 1)
	require.Equal(t, []string{util.QueryResultsTruncatedWarning}, promResp.Warnings)
}

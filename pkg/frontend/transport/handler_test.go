package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/pkg/errors"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/httpgrpc"
	"github.com/weaveworks/common/middleware"
	"github.com/weaveworks/common/user"
	"google.golang.org/grpc/codes"

	"github.com/cortexproject/cortex/pkg/engine"
	"github.com/cortexproject/cortex/pkg/querier"
	querier_stats "github.com/cortexproject/cortex/pkg/querier/stats"
	"github.com/cortexproject/cortex/pkg/querier/tenantfederation"
	util_api "github.com/cortexproject/cortex/pkg/util/api"
	"github.com/cortexproject/cortex/pkg/util/limiter"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
	"github.com/cortexproject/cortex/pkg/util/requestmeta"
	"github.com/cortexproject/cortex/pkg/util/users"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestWriteError(t *testing.T) {
	for _, test := range []struct {
		status            int
		err               error
		additionalHeaders http.Header
		expectedErrResp   util_api.Response
	}{
		{
			http.StatusInternalServerError,
			errors.New("unknown"),
			http.Header{"User-Agent": []string{"Golang"}},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrServer,
				Error:     "unknown",
			},
		},
		{
			http.StatusInternalServerError,
			errors.New("unknown"),
			nil,
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrServer,
				Error:     "unknown",
			},
		},
		{
			http.StatusGatewayTimeout,
			context.DeadlineExceeded,
			nil,
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrTimeout,
				Error:     "",
			},
		},
		{
			StatusClientClosedRequest,
			context.Canceled,
			nil,
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrCanceled,
				Error:     "",
			},
		},
		{
			StatusClientClosedRequest,
			context.Canceled,
			http.Header{"User-Agent": []string{"Golang"}},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrCanceled,
				Error:     "",
			},
		},
		{
			StatusClientClosedRequest,
			context.Canceled,
			http.Header{"User-Agent": []string{"Golang"}, "Content-Type": []string{"application/json"}},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrCanceled,
				Error:     "",
			},
		},
		{http.StatusBadRequest,
			httpgrpc.Errorf(http.StatusBadRequest, ""),
			http.Header{},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrBadData,
				Error:     "",
			},
		},
		{
			http.StatusRequestEntityTooLarge,
			errors.New("http: request body too large"),
			http.Header{},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrBadData,
				Error:     "http: request body too large",
			},
		},
		{
			http.StatusUnprocessableEntity,
			httpgrpc.Errorf(http.StatusUnprocessableEntity, "limit hit"),
			http.Header{},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrExec,
				Error:     "limit hit",
			},
		},
		{
			http.StatusUnprocessableEntity,
			httpgrpc.Errorf(int(codes.PermissionDenied), "permission denied"),
			http.Header{},
			util_api.Response{
				Status:    "error",
				ErrorType: v1.ErrBadData,
				Error:     "permission denied",
			},
		},
	} {
		t.Run(test.err.Error(), func(t *testing.T) {
			w := httptest.NewRecorder()
			writeError(util_log.Logger, w, test.err, test.additionalHeaders)
			require.Equal(t, test.status, w.Result().StatusCode)
			expectedAdditionalHeaders := test.additionalHeaders
			if expectedAdditionalHeaders != nil {
				for key, value := range w.Header() {
					if values, ok := expectedAdditionalHeaders[key]; ok {
						require.Equal(t, values, value)
					}
				}
			}
			data, err := io.ReadAll(w.Result().Body)
			require.NoError(t, err)
			var res util_api.Response
			err = json.Unmarshal(data, &res)
			require.NoError(t, err)
			resp, ok := httpgrpc.HTTPResponseFromError(test.err)
			if ok {
				require.Equal(t, string(resp.Body), res.Error)
			} else {
				require.Equal(t, test.err.Error(), res.Error)

			}
		})
	}
}

func TestHandler_ServeHTTP(t *testing.T) {
	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})
	userID := "12345"
	tenantFederationCfg := tenantfederation.Config{}
	for _, tt := range []struct {
		name                       string
		cfg                        HandlerConfig
		expectedMetrics            int
		expectedStatusCode         int
		roundTripperFunc           roundTripperFunc
		additionalMetricsCheckFunc func(h *Handler)
	}{
		{
			name:               "test handler with stats enabled",
			cfg:                HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics:    6,
			roundTripperFunc:   roundTripper,
			expectedStatusCode: http.StatusOK,
		},
		{
			name:               "test handler with stats disabled",
			cfg:                HandlerConfig{QueryStatsEnabled: false},
			expectedMetrics:    0,
			roundTripperFunc:   roundTripper,
			expectedStatusCode: http.StatusOK,
		},
		{
			name:            "test handler with reasonResponseTooLarge",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusRequestEntityTooLarge,
					Body:       io.NopCloser(strings.NewReader("{}")),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonResponseBodySizeExceeded, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusRequestEntityTooLarge,
		},
		{
			name:            "test handler with reasonTooManyRequests",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Body:       io.NopCloser(strings.NewReader("{}")),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonTooManyRequests, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:            "test handler with reasonTooManySamples",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitTooManySamples)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonTooManySamples, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonTooLongRange",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitTimeRangeExceeded)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonTimeRangeExceeded, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonFetchedSeriesExceeded",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitSeriesFetched)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonFetchedSeriesExceeded, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonFetchedChunksExceeded",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitChunksFetched)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonFetchedChunksExceeded, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonFetchedChunkBytesExceeded",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitChunkBytesFetched)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonFetchedChunkBytesExceeded, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonFetchedDataBytesExceeded",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitDataBytesFetched)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonFetchedDataBytesExceeded, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonSeriesLimitStoreGateway",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitSeriesStoreGateway)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonSeriesLimitStoreGateway, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonChunksLimitStoreGateway",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitChunksStoreGateway)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonChunksLimitStoreGateway, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonBytesLimitStoreGateway",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader(limitBytesStoreGateway)),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonBytesLimitStoreGateway, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test handler with reasonResourceExhausted",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resourceLimitReachedErr := limiter.ErrResourceLimitReached
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       io.NopCloser(strings.NewReader(resourceLimitReachedErr.Error())),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonResourceExhausted, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusServiceUnavailable,
		},
		{
			name:            "test handler with reasonQueryTooExpensive",
			cfg:             HandlerConfig{QueryStatsEnabled: true},
			expectedMetrics: 6,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnprocessableEntity,
					Body:       io.NopCloser(strings.NewReader("query timed out: query spent too long in evaluation - consider simplifying your query")),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.rejectedQueries.WithLabelValues(reasonQueryTooExpensive, requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusUnprocessableEntity,
		},
		{
			name:            "test cortex_slow_queries_total",
			cfg:             HandlerConfig{QueryStatsEnabled: true, LogQueriesLongerThan: time.Second * 2},
			expectedMetrics: 7,
			roundTripperFunc: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				time.Sleep(time.Second * 4)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("mock")),
				}, nil
			}),
			additionalMetricsCheckFunc: func(h *Handler) {
				v := promtest.ToFloat64(h.slowQueries.WithLabelValues(requestmeta.SourceAPI, userID))
				assert.Equal(t, float64(1), v)
			},
			expectedStatusCode: http.StatusOK,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			handler := NewHandler(tt.cfg, tenantFederationCfg, nil, tt.roundTripperFunc, log.NewNopLogger(), reg)

			ctx := user.InjectOrgID(context.Background(), userID)
			req := httptest.NewRequest("GET", "/", nil)
			req = req.WithContext(ctx)
			resp := httptest.NewRecorder()

			handler.ServeHTTP(resp, req)
			_, _ = io.ReadAll(resp.Body)
			require.Equal(t, resp.Code, tt.expectedStatusCode)

			count, err := promtest.GatherAndCount(
				reg,
				"cortex_query_seconds_total",
				"cortex_query_fetched_series_total",
				"cortex_query_samples_total",
				"cortex_query_fetched_chunks_bytes_total",
				"cortex_query_samples_scanned_total",
				"cortex_query_peak_samples",
				"cortex_slow_queries_total",
			)

			assert.NoError(t, err)
			assert.Equal(t, tt.expectedMetrics, count)

			if tt.additionalMetricsCheckFunc != nil {
				tt.additionalMetricsCheckFunc(handler)
			}
		})
	}
}

func TestReportQueryStatsFormat(t *testing.T) {
	outputBuf := bytes.NewBuffer(nil)
	logger := log.NewSyncLogger(log.NewLogfmtLogger(outputBuf))
	userID := "fake"
	req, _ := http.NewRequest(http.MethodGet, "http://localhost:8080/prometheus/api/v1/query", nil)
	resp := &http.Response{ContentLength: 1000}
	responseTime := time.Second
	statusCode := http.StatusOK

	type testCase struct {
		queryString               url.Values
		queryStats                *querier_stats.QueryStats
		header                    http.Header
		responseErr               error
		expectedLog               string
		enabledRulerQueryStatsLog bool
		source                    string
	}

	tests := map[string]testCase{
		"should not include query and header details if empty": {
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0`,
			source:      requestmeta.SourceAPI,
		},
		"should include query length and string at the end": {
			queryString: url.Values(map[string][]string{"query": {"up"}}),
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 query_length=2 param_query=up`,
			source:      requestmeta.SourceAPI,
		},
		"should include query stats": {
			queryStats: &querier_stats.QueryStats{
				QueryResponseSeries:  100,
				WallTime:             3 * time.Second,
				QueryStorageWallTime: 100 * time.Minute,
				FetchedSeriesCount:   100,
				FetchedChunksCount:   200,
				FetchedSamplesCount:  300,
				FetchedChunkBytes:    1024,
				FetchedDataBytes:     2048,
				SplitQueries:         10,
			},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=3 response_series_count=100 fetched_series_count=100 fetched_chunks_count=200 fetched_samples_count=300 fetched_chunks_bytes=1024 fetched_data_bytes=2048 split_queries=10 status_code=200 response_size=1000 samples_scanned=0 query_storage_wall_time_seconds=6000`,
			source:      requestmeta.SourceAPI,
		},
		"should include user agent": {
			header:      http.Header{"User-Agent": []string{"Grafana"}},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 user_agent=Grafana`,
			source:      requestmeta.SourceAPI,
		},
		"should include grafana user header": {
			header:      http.Header{"X-Grafana-User": []string{"admin"}},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 X-Grafana-User=admin`,
			source:      requestmeta.SourceAPI,
		},
		"should include engine type": {
			header:      http.Header{http.CanonicalHeaderKey(engine.TypeHeader): []string{string(engine.Thanos)}},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 engine_type=thanos`,
			source:      requestmeta.SourceAPI,
		},
		"should include block store type": {
			header:      http.Header{http.CanonicalHeaderKey(querier.BlockStoreTypeHeader): []string{"parquet"}},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 block_store_type=parquet`,
			source:      requestmeta.SourceAPI,
		},
		"should include response error": {
			responseErr: errors.New("foo_err"),
			expectedLog: `level=error msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 error=foo_err`,
			source:      requestmeta.SourceAPI,
		},
		"should include query priority": {
			queryString: url.Values(map[string][]string{"query": {"up"}}),
			queryStats: &querier_stats.QueryStats{
				Priority:         99,
				PriorityAssigned: true,
			},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 query_length=2 priority=99 param_query=up`,
			source:      requestmeta.SourceAPI,
		},
		"should include data fetch min and max time": {
			queryString: url.Values(map[string][]string{"query": {"up"}}),
			queryStats: &querier_stats.QueryStats{
				DataSelectMaxTime: 1704153600000,
				DataSelectMinTime: 1704067200000,
			},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0 data_select_max_time=1704153600 data_select_min_time=1704067200 query_length=2 param_query=up`,
			source:      requestmeta.SourceAPI,
		},
		"should include query stats with store gateway stats": {
			queryStats: &querier_stats.QueryStats{
				QueryResponseSeries:              100,
				WallTime:                         3 * time.Second,
				QueryStorageWallTime:             100 * time.Minute,
				FetchedSeriesCount:               100,
				FetchedChunksCount:               200,
				FetchedSamplesCount:              300,
				FetchedChunkBytes:                1024,
				FetchedDataBytes:                 2048,
				SplitQueries:                     10,
				StoreGatewayTouchedPostingsCount: 20,
				StoreGatewayTouchedPostingBytes:  200,
			},
			expectedLog: `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=3 response_series_count=100 fetched_series_count=100 fetched_chunks_count=200 fetched_samples_count=300 fetched_chunks_bytes=1024 fetched_data_bytes=2048 split_queries=10 status_code=200 response_size=1000 samples_scanned=0 store_gateway_touched_postings_count=20 store_gateway_touched_posting_bytes=200 query_storage_wall_time_seconds=6000`,
			source:      requestmeta.SourceAPI,
		},
		"should not report a log": {
			expectedLog:               ``,
			source:                    requestmeta.SourceRuler,
			enabledRulerQueryStatsLog: false,
		},
		"should report a log": {
			expectedLog:               `level=info msg="query stats" component=query-frontend method=GET path=/prometheus/api/v1/query response_time=1s query_wall_time_seconds=0 response_series_count=0 fetched_series_count=0 fetched_chunks_count=0 fetched_samples_count=0 fetched_chunks_bytes=0 fetched_data_bytes=0 split_queries=0 status_code=200 response_size=1000 samples_scanned=0`,
			source:                    requestmeta.SourceRuler,
			enabledRulerQueryStatsLog: true,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true, EnabledRulerQueryStatsLog: testData.enabledRulerQueryStatsLog}, tenantfederation.Config{}, nil, http.DefaultTransport, logger, nil)
			req.Header = testData.header
			req = req.WithContext(requestmeta.ContextWithRequestSource(context.Background(), testData.source))
			handler.reportQueryStats(req, testData.source, userID, testData.queryString, responseTime, testData.queryStats, testData.responseErr, statusCode, resp)
			data, err := io.ReadAll(outputBuf)
			require.NoError(t, err)
			if testData.expectedLog == "" {
				require.Empty(t, string(data))
			} else {
				require.Equal(t, testData.expectedLog+"\n", string(data))
			}
		})
	}
}

func TestReportSlowQueryFormat(t *testing.T) {
	responseTime := time.Second

	type testCase struct {
		queryString url.Values
		queryStats  *querier_stats.QueryStats
		header      http.Header
		source      string
		expectedLog string
	}

	tests := map[string]testCase{
		"should log only base fields when stats and headers are empty": {
			source:      requestmeta.SourceAPI,
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000`,
		},
		"should log only base fields when stats is nil": {
			source:      requestmeta.SourceAPI,
			queryStats:  nil,
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000`,
		},
		"should include the query string at the end": {
			source:      requestmeta.SourceAPI,
			queryString: url.Values(map[string][]string{"query": {"up"}}),
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000 param_query=up`,
		},
		"should include grafana dashboard and panel id": {
			source: requestmeta.SourceAPI,
			header: http.Header{
				"X-Dashboard-Uid": []string{"dashboard-1"},
				"X-Panel-Id":      []string{"panel-1"},
			},
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000 X-Dashboard-Uid=dashboard-1 X-Panel-Id=panel-1`,
		},
		"should include grafana user header": {
			source: requestmeta.SourceAPI,
			header: http.Header{
				"X-Dashboard-Uid": []string{"dashboard-1"},
				"X-Panel-Id":      []string{"panel-1"},
				"X-Grafana-User":  []string{"admin"},
			},
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000 X-Dashboard-Uid=dashboard-1 X-Panel-Id=panel-1 X-Grafana-User=admin`,
		},
		"should include user agent, engine type and block store type headers": {
			source: requestmeta.SourceAPI,
			header: http.Header{
				"User-Agent": []string{"Grafana"},
				http.CanonicalHeaderKey(engine.TypeHeader):            []string{string(engine.Thanos)},
				http.CanonicalHeaderKey(querier.BlockStoreTypeHeader): []string{"parquet"},
			},
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000 user_agent=Grafana engine_type=thanos block_store_type=parquet`,
		},
		"should include query stats fields when set": {
			source: requestmeta.SourceAPI,
			queryStats: &querier_stats.QueryStats{
				WallTime:             3 * time.Second,
				QueryStorageWallTime: 100 * time.Minute,
				FetchedSeriesCount:   100,
				FetchedChunksCount:   200,
				FetchedSamplesCount:  300,
				ScannedSamples:       400,
				FetchedChunkBytes:    1024,
				FetchedDataBytes:     2048,
				SplitQueries:         10,
			},
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000 query_wall_time_seconds=3 query_storage_wall_time_seconds=6000 fetched_series_count=100 fetched_chunks_count=200 fetched_samples_count=300 samples_scanned=400 fetched_chunks_bytes=1024 fetched_data_bytes=2048 split_queries=10`,
		},
		"should not include query stats fields that are zero": {
			source: requestmeta.SourceAPI,
			queryStats: &querier_stats.QueryStats{
				WallTime:           3 * time.Second,
				FetchedSeriesCount: 100,
			},
			expectedLog: `level=info msg="slow query detected" method=GET host=localhost:8080 path=/prometheus/api/v1/query source=api time_taken_ms=1000 query_wall_time_seconds=3 fetched_series_count=100`,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			outputBuf := bytes.NewBuffer(nil)
			logger := log.NewSyncLogger(log.NewLogfmtLogger(outputBuf))
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, tenantfederation.Config{}, nil, http.DefaultTransport, logger, nil)

			req, _ := http.NewRequest(http.MethodGet, "http://localhost:8080/prometheus/api/v1/query", nil)
			req.Header = testData.header
			req = req.WithContext(requestmeta.ContextWithRequestSource(context.Background(), testData.source))

			handler.reportSlowQuery(req, testData.queryString, responseTime, testData.source, testData.queryStats)

			data, err := io.ReadAll(outputBuf)
			require.NoError(t, err)
			require.Equal(t, testData.expectedLog+"\n", string(data))
		})
	}
}

func TestReportQueryStatsRejectionReason(t *testing.T) {
	outputBuf := bytes.NewBuffer(nil)
	logger := log.NewSyncLogger(log.NewLogfmtLogger(outputBuf))
	userID := "fake"
	req, _ := http.NewRequest(http.MethodGet, "http://localhost:8080/prometheus/api/v1/query", nil)
	resp := &http.Response{ContentLength: 0}
	responseTime := time.Second

	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, tenantfederation.Config{}, nil, http.DefaultTransport, logger, nil)
	req = req.WithContext(requestmeta.ContextWithRequestSource(context.Background(), requestmeta.SourceAPI))

	queryErr := httpgrpc.Errorf(http.StatusUnprocessableEntity, "%s", `query timed out: query spent too long in evaluation - consider simplifying your query`)
	handler.reportQueryStats(req, requestmeta.SourceAPI, userID, nil, responseTime, &querier_stats.QueryStats{}, queryErr, http.StatusUnprocessableEntity, resp)

	data, err := io.ReadAll(outputBuf)
	require.NoError(t, err)
	logLine := string(data)
	assert.Contains(t, logLine, "reason=query_too_expensive")
	assert.Contains(t, logLine, "status_code=422")
}

func Test_ExtractTenantIDs(t *testing.T) {
	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	tests := []struct {
		name               string
		orgId              string
		expectedStatusCode int
	}{
		{
			name:               "invalid tenantID",
			orgId:              "aaa\\/",
			expectedStatusCode: http.StatusBadRequest,
		},
		{
			name:               "valid tenantID",
			orgId:              "user-1",
			expectedStatusCode: http.StatusOK,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, tenantfederation.Config{}, nil, roundTripper, log.NewNopLogger(), nil)
			handlerWithAuth := middleware.Merge(middleware.AuthenticateUser).Wrap(handler)

			req := httptest.NewRequest("GET", "http://fake", nil)
			req.Header.Set("X-Scope-OrgId", test.orgId)
			resp := httptest.NewRecorder()

			handlerWithAuth.ServeHTTP(resp, req)
			require.Equal(t, test.expectedStatusCode, resp.Code)
		})
	}
}

func TestHandler_TenantResolver(t *testing.T) {
	// The default resolver rejects the regex.
	users.WithDefaultResolver(users.NewMultiResolver())

	var resolvedTenantIDs []string
	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		var err error
		resolvedTenantIDs, err = users.TenantIDs(req.Context())
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	cfg := tenantfederation.Config{Enabled: true, RegexMatcherEnabled: true}
	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, cfg, tenantfederation.NewRegexValidator(), roundTripper, log.NewNopLogger(), nil)
	handlerWithAuth := middleware.Merge(middleware.AuthenticateUser).Wrap(handler)

	req := httptest.NewRequest("GET", "http://fake", nil)
	req.Header.Set("X-Scope-OrgId", "user-.+")
	resp := httptest.NewRecorder()

	handlerWithAuth.ServeHTTP(resp, req)
	require.Equal(t, http.StatusOK, resp.Code)
	require.Equal(t, []string{"user-.+"}, resolvedTenantIDs)
}

func Test_TenantFederation_MaxTenant(t *testing.T) {
	// set a multi tenant resolver
	users.WithDefaultResolver(users.NewMultiResolver())

	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	tests := []struct {
		name               string
		cfg                tenantfederation.Config
		orgId              string
		expectedStatusCode int
		expectedErrMsg     string
	}{
		{
			name: "one tenant",
			cfg: tenantfederation.Config{
				Enabled:   true,
				MaxTenant: 0,
			},
			orgId:              "org1",
			expectedStatusCode: http.StatusOK,
		},
		{
			name: "less than max tenant",
			cfg: tenantfederation.Config{
				Enabled:   true,
				MaxTenant: 3,
			},
			orgId:              "org1|org2",
			expectedStatusCode: http.StatusOK,
		},
		{
			name: "equal to max tenant",
			cfg: tenantfederation.Config{
				Enabled:   true,
				MaxTenant: 2,
			},
			orgId:              "org1|org2",
			expectedStatusCode: http.StatusOK,
		},
		{
			name: "exceeds max tenant",
			cfg: tenantfederation.Config{
				Enabled:   true,
				MaxTenant: 2,
			},
			orgId:              "org1|org2|org3",
			expectedStatusCode: http.StatusBadRequest,
			expectedErrMsg:     "too many tenants, max: 2, actual: 3",
		},
		{
			name: "no org Id",
			cfg: tenantfederation.Config{
				Enabled:   true,
				MaxTenant: 0,
			},
			orgId:              "",
			expectedStatusCode: http.StatusUnauthorized,
			expectedErrMsg:     "no org id",
		},
		{
			name: "no limit",
			cfg: tenantfederation.Config{
				Enabled:   true,
				MaxTenant: 0,
			},
			orgId:              "org1|org2|org3",
			expectedStatusCode: http.StatusOK,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, test.cfg, nil, roundTripper, log.NewNopLogger(), nil)
			handlerWithAuth := middleware.Merge(middleware.AuthenticateUser).Wrap(handler)

			req := httptest.NewRequest("GET", "http://fake", nil)
			req.Header.Set("X-Scope-OrgId", test.orgId)
			resp := httptest.NewRecorder()

			handlerWithAuth.ServeHTTP(resp, req)

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, test.expectedStatusCode, resp.Code)

			if test.expectedErrMsg != "" {
				require.Contains(t, string(body), test.expectedErrMsg)

				if strings.Contains(test.expectedErrMsg, "too many tenants") {
					v := promtest.ToFloat64(handler.rejectedQueries.WithLabelValues(reasonTooManyTenants, requestmeta.SourceAPI, test.orgId))
					assert.Equal(t, float64(1), v)
				}
			}
		})
	}
}

func TestHandlerMetricsCleanup(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, tenantfederation.Config{}, nil, http.DefaultTransport, log.NewNopLogger(), reg)

	user1 := "user1"
	user2 := "user2"
	source := "api"

	// Simulate activity for user1
	handler.querySeconds.WithLabelValues(source, user1).Add(1.0)
	handler.queryFetchedSeries.WithLabelValues(source, user1).Add(100)
	handler.queryFetchedSamples.WithLabelValues(source, user1).Add(1000)
	handler.queryScannedSamples.WithLabelValues(source, user1).Add(2000)
	handler.queryPeakSamples.WithLabelValues(source, user1).Observe(500)
	handler.queryRangeLength.WithLabelValues(source, user1).Observe(3600)
	handler.queryChunkBytes.WithLabelValues(source, user1).Add(1024)
	handler.queryDataBytes.WithLabelValues(source, user1).Add(2048)
	handler.rejectedQueries.WithLabelValues(reasonTooManySamples, source, user1).Add(5)
	handler.getOrCreateSlowQueryMetric().WithLabelValues(source, user1).Add(5)

	// Simulate activity for user2
	handler.querySeconds.WithLabelValues(source, user2).Add(2.0)
	handler.queryFetchedSeries.WithLabelValues(source, user2).Add(200)
	handler.queryFetchedSamples.WithLabelValues(source, user2).Add(2000)
	handler.queryScannedSamples.WithLabelValues(source, user2).Add(4000)
	handler.queryPeakSamples.WithLabelValues(source, user2).Observe(1000)
	handler.queryRangeLength.WithLabelValues(source, user2).Observe(3600)
	handler.queryChunkBytes.WithLabelValues(source, user2).Add(2048)
	handler.queryDataBytes.WithLabelValues(source, user2).Add(4096)
	handler.rejectedQueries.WithLabelValues(reasonTooManySamples, source, user2).Add(10)
	handler.getOrCreateSlowQueryMetric().WithLabelValues(source, user2).Add(10)

	// Verify initial state - both users should have metrics
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_seconds_total Total amount of wall clock time spend processing queries.
		# TYPE cortex_query_seconds_total counter
		cortex_query_seconds_total{source="api",user="user1"} 1
		cortex_query_seconds_total{source="api",user="user2"} 2
		# HELP cortex_query_fetched_series_total Number of series fetched to execute a query.
		# TYPE cortex_query_fetched_series_total counter
		cortex_query_fetched_series_total{source="api",user="user1"} 100
		cortex_query_fetched_series_total{source="api",user="user2"} 200
		# HELP cortex_query_samples_total Number of samples fetched to execute a query.
		# TYPE cortex_query_samples_total counter
		cortex_query_samples_total{source="api",user="user1"} 1000
		cortex_query_samples_total{source="api",user="user2"} 2000
		# HELP cortex_query_samples_scanned_total Number of samples scanned to execute a query.
		# TYPE cortex_query_samples_scanned_total counter
		cortex_query_samples_scanned_total{source="api",user="user1"} 2000
		cortex_query_samples_scanned_total{source="api",user="user2"} 4000
		# HELP cortex_query_peak_samples Highest count of samples considered to execute a query.
		# TYPE cortex_query_peak_samples histogram
		cortex_query_peak_samples_bucket{source="api",user="user1",le="+Inf"} 1
		cortex_query_peak_samples_sum{source="api",user="user1"} 500
		cortex_query_peak_samples_count{source="api",user="user1"} 1
		cortex_query_peak_samples_bucket{source="api",user="user2",le="+Inf"} 1
		cortex_query_peak_samples_sum{source="api",user="user2"} 1000
		cortex_query_peak_samples_count{source="api",user="user2"} 1
		# HELP cortex_query_fetched_chunks_bytes_total Size of all chunks fetched to execute a query in bytes.
		# TYPE cortex_query_fetched_chunks_bytes_total counter
		cortex_query_fetched_chunks_bytes_total{source="api",user="user1"} 1024
		cortex_query_fetched_chunks_bytes_total{source="api",user="user2"} 2048
		# HELP cortex_query_fetched_data_bytes_total Size of all data fetched to execute a query in bytes.
		# TYPE cortex_query_fetched_data_bytes_total counter
		cortex_query_fetched_data_bytes_total{source="api",user="user1"} 2048
		cortex_query_fetched_data_bytes_total{source="api",user="user2"} 4096
		# HELP cortex_rejected_queries_total The total number of queries that were rejected.
		# TYPE cortex_rejected_queries_total counter
		cortex_rejected_queries_total{reason="too_many_samples",source="api",user="user1"} 5
		cortex_rejected_queries_total{reason="too_many_samples",source="api",user="user2"} 10
		# HELP cortex_slow_queries_total The total number of slow queries.
		# TYPE cortex_slow_queries_total counter
		cortex_slow_queries_total{source="api",user="user1"} 5
		cortex_slow_queries_total{source="api",user="user2"} 10
	`), "cortex_query_seconds_total", "cortex_query_fetched_series_total", "cortex_query_samples_total",
		"cortex_query_samples_scanned_total", "cortex_query_peak_samples", "cortex_query_fetched_chunks_bytes_total",
		"cortex_query_fetched_data_bytes_total", "cortex_rejected_queries_total", "cortex_slow_queries_total"))

	require.Equal(t, 2, promtest.CollectAndCount(handler.queryRangeLength))

	// Clean up metrics for user1
	handler.cleanupMetricsForInactiveUser(user1)

	// Only user2 should remain for cortex_query_range_length_seconds.
	require.Equal(t, 1, promtest.CollectAndCount(handler.queryRangeLength))

	// Verify final state - only user2 should have metrics
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_seconds_total Total amount of wall clock time spend processing queries.
		# TYPE cortex_query_seconds_total counter
		cortex_query_seconds_total{source="api",user="user2"} 2
		# HELP cortex_query_fetched_series_total Number of series fetched to execute a query.
		# TYPE cortex_query_fetched_series_total counter
		cortex_query_fetched_series_total{source="api",user="user2"} 200
		# HELP cortex_query_samples_total Number of samples fetched to execute a query.
		# TYPE cortex_query_samples_total counter
		cortex_query_samples_total{source="api",user="user2"} 2000
		# HELP cortex_query_samples_scanned_total Number of samples scanned to execute a query.
		# TYPE cortex_query_samples_scanned_total counter
		cortex_query_samples_scanned_total{source="api",user="user2"} 4000
		# HELP cortex_query_peak_samples Highest count of samples considered to execute a query.
		# TYPE cortex_query_peak_samples histogram
		cortex_query_peak_samples_bucket{source="api",user="user2",le="+Inf"} 1
		cortex_query_peak_samples_sum{source="api",user="user2"} 1000
		cortex_query_peak_samples_count{source="api",user="user2"} 1
		# HELP cortex_query_fetched_chunks_bytes_total Size of all chunks fetched to execute a query in bytes.
		# TYPE cortex_query_fetched_chunks_bytes_total counter
		cortex_query_fetched_chunks_bytes_total{source="api",user="user2"} 2048
		# HELP cortex_query_fetched_data_bytes_total Size of all data fetched to execute a query in bytes.
		# TYPE cortex_query_fetched_data_bytes_total counter
		cortex_query_fetched_data_bytes_total{source="api",user="user2"} 4096
		# HELP cortex_rejected_queries_total The total number of queries that were rejected.
		# TYPE cortex_rejected_queries_total counter
		cortex_rejected_queries_total{reason="too_many_samples",source="api",user="user2"} 10
		# HELP cortex_slow_queries_total The total number of slow queries.
		# TYPE cortex_slow_queries_total counter
		cortex_slow_queries_total{source="api",user="user2"} 10
	`), "cortex_query_seconds_total", "cortex_query_fetched_series_total", "cortex_query_samples_total",
		"cortex_query_samples_scanned_total", "cortex_query_peak_samples", "cortex_query_fetched_chunks_bytes_total",
		"cortex_query_fetched_data_bytes_total", "cortex_rejected_queries_total", "cortex_slow_queries_total"))
}

func TestHandler_RemoteReadRequest_DoesNotParseQueryString(t *testing.T) {
	// Create a mock round tripper that captures the request
	var capturedRequest *http.Request
	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		capturedRequest = req
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	// Use a larger MaxBodySize to avoid the "request body too large" error
	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 10 * 1024 * 1024}, tenantfederation.Config{}, nil, roundTripper, log.NewNopLogger(), nil)
	handlerWithAuth := middleware.Merge(middleware.AuthenticateUser).Wrap(handler)

	// Create a remote read request with a body that would be corrupted by parseRequestQueryString
	originalBody := "snappy-compressed-data"
	req := httptest.NewRequest("POST", "http://fake/api/v1/read", strings.NewReader(originalBody))
	req.Header.Set("X-Scope-OrgId", "user-1")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")

	resp := httptest.NewRecorder()
	handlerWithAuth.ServeHTTP(resp, req)

	// Verify the request was successful
	require.Equal(t, http.StatusOK, resp.Code)

	// Verify that the original request body was preserved and not corrupted
	require.NotNil(t, capturedRequest)
	bodyBytes, err := io.ReadAll(capturedRequest.Body)
	require.NoError(t, err)
	require.Equal(t, originalBody, string(bodyBytes))

	// Verify that the request body is still readable (not replaced with empty buffer)
	require.NotEmpty(t, string(bodyBytes))
}

func TestHandler_QueryRangeLengthMetric(t *testing.T) {
	userID := "12345"

	for _, tt := range []struct {
		name            string
		method          string
		path            string
		params          url.Values
		statusCode      int
		expectedCount   uint64
		expectedSeconds float64
	}{
		{
			name:            "range query with unix timestamps",
			method:          http.MethodGet,
			path:            "/api/v1/query_range",
			params:          url.Values{"query": {"up"}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"60"}},
			expectedCount:   1,
			expectedSeconds: 3600,
		},
		{
			name:            "range query with RFC3339 timestamps",
			method:          http.MethodGet,
			path:            "/api/v1/query_range",
			params:          url.Values{"query": {"up"}, "start": {"2026-11-01T00:00:00Z"}, "end": {"2026-11-08T00:00:00Z"}, "step": {"60"}},
			expectedCount:   1,
			expectedSeconds: (7 * 24 * time.Hour).Seconds(),
		},
		{
			name:            "range query sent as POST form",
			method:          http.MethodPost,
			path:            "/api/v1/query_range",
			params:          url.Values{"query": {"up"}, "start": {"1700000000.5"}, "end": {"1700000060"}, "step": {"15"}},
			expectedCount:   1,
			expectedSeconds: 59.5,
		},
		{
			name:            "very long range is reported without time.Duration overflow",
			method:          http.MethodGet,
			path:            "/api/v1/query_range",
			params:          url.Values{"query": {"up"}, "start": {"-5000000000"}, "end": {"9000000000"}, "step": {"60"}},
			expectedCount:   1,
			expectedSeconds: 14000000000,
		},
		{
			name:            "rejected range query is still observed",
			method:          http.MethodGet,
			path:            "/api/v1/query_range",
			params:          url.Values{"query": {"up"}, "start": {"1700000000"}, "end": {"1700086400"}, "step": {"60"}},
			statusCode:      http.StatusUnprocessableEntity,
			expectedCount:   1,
			expectedSeconds: 86400,
		},
		{
			name:   "instant query is not observed",
			method: http.MethodGet,
			path:   "/api/v1/query",
			params: url.Values{"query": {"up"}, "time": {"1700000000"}},
		},
		{
			name:   "range query with invalid start is not observed",
			method: http.MethodGet,
			path:   "/api/v1/query_range",
			params: url.Values{"query": {"up"}, "start": {"invalid"}, "end": {"1700003600"}, "step": {"60"}},
		},
		{
			name:   "range query with end before start is not observed",
			method: http.MethodGet,
			path:   "/api/v1/query_range",
			params: url.Values{"query": {"up"}, "start": {"1700003600"}, "end": {"1700000000"}, "step": {"60"}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			statusCode := tt.statusCode
			if statusCode == 0 {
				statusCode = http.StatusOK
			}
			roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: statusCode,
					Body:       io.NopCloser(strings.NewReader("{}")),
				}, nil
			})
			reg := prometheus.NewPedanticRegistry()
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1 << 20}, tenantfederation.Config{}, nil, roundTripper, log.NewNopLogger(), reg)

			var req *http.Request
			if tt.method == http.MethodPost {
				req = httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.params.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			} else {
				req = httptest.NewRequest(http.MethodGet, tt.path+"?"+tt.params.Encode(), nil)
			}
			req = req.WithContext(user.InjectOrgID(context.Background(), userID))
			resp := httptest.NewRecorder()

			handler.ServeHTTP(resp, req)
			require.Equal(t, statusCode, resp.Code)

			if tt.expectedCount == 0 {
				assert.Equal(t, 0, promtest.CollectAndCount(handler.queryRangeLength))
				return
			}

			metricFamilies, err := reg.Gather()
			require.NoError(t, err)
			var found bool
			for _, mf := range metricFamilies {
				if mf.GetName() != "cortex_query_range_length_seconds" {
					continue
				}
				require.Len(t, mf.GetMetric(), 1)
				h := mf.GetMetric()[0].GetHistogram()
				assert.Equal(t, tt.expectedCount, h.GetSampleCount())
				assert.Equal(t, tt.expectedSeconds, h.GetSampleSum())
				found = true
			}
			require.True(t, found, "cortex_query_range_length_seconds not found")
		})
	}
}

func TestHandler_QueryRangeLengthMetricNativeHistogram(t *testing.T) {
	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})
	reg := prometheus.NewPedanticRegistry()
	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1 << 20}, tenantfederation.Config{}, nil, roundTripper, log.NewNopLogger(), reg)

	// 5m, 1h and 3d range queries.
	for _, rangeSeconds := range []int64{300, 3600, 3 * 86400} {
		params := url.Values{"query": {"up"}, "start": {"1700000000"}, "end": {strconv.FormatInt(1700000000+rangeSeconds, 10)}, "step": {"60"}}
		req := httptest.NewRequest(http.MethodGet, "/api/v1/query_range?"+params.Encode(), nil)
		req = req.WithContext(user.InjectOrgID(context.Background(), "user1"))
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		require.Equal(t, http.StatusOK, resp.Code)
	}

	mfs, err := reg.Gather()
	require.NoError(t, err)

	var h *dto.Histogram
	for _, mf := range mfs {
		if mf.GetName() == "cortex_query_range_length_seconds" {
			require.Len(t, mf.GetMetric(), 1)
			h = mf.GetMetric()[0].GetHistogram()
		}
	}
	require.NotNil(t, h, "cortex_query_range_length_seconds not found")

	// Native histogram only: no classic buckets are exposed.
	assert.Empty(t, h.GetBucket())
	assert.Equal(t, int32(3), h.GetSchema())
	assert.Equal(t, uint64(3), h.GetSampleCount())
	assert.Equal(t, float64(263100), h.GetSampleSum())

	// Each observation lands in its own native bucket.
	var populated int
	var total, count int64
	for _, delta := range h.GetPositiveDelta() {
		count += delta
		if count > 0 {
			populated++
			total += count
		}
	}
	assert.Equal(t, 3, populated)
	assert.Equal(t, int64(3), total)
}

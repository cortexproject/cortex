package querier

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/user"

	"github.com/cortexproject/cortex/pkg/chunk"
	promchunk "github.com/cortexproject/cortex/pkg/chunk/encoding"
	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/querier/batch"
	"github.com/cortexproject/cortex/pkg/querier/partialdata"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/chunkcompat"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const (
	mint, maxt = 0, 10
)

func TestDistributorQuerier_SelectShouldHonorQueryIngestersWithin(t *testing.T) {

	now := time.Now()

	tests := map[string]struct {
		querySeries          bool
		queryIngestersWithin time.Duration
		queryMinT            int64
		queryMaxT            int64
		expectedMinT         int64
		expectedMaxT         int64
	}{
		"should not manipulate query time range if queryIngestersWithin is disabled": {
			queryIngestersWithin: 0,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-30 * time.Minute)),
			expectedMinT:         util.TimeToMillis(now.Add(-100 * time.Minute)),
			expectedMaxT:         util.TimeToMillis(now.Add(-30 * time.Minute)),
		},
		"should not manipulate query time range if queryIngestersWithin is enabled but query min time is newer": {
			queryIngestersWithin: time.Hour,
			queryMinT:            util.TimeToMillis(now.Add(-50 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-30 * time.Minute)),
			expectedMinT:         util.TimeToMillis(now.Add(-50 * time.Minute)),
			expectedMaxT:         util.TimeToMillis(now.Add(-30 * time.Minute)),
		},
		"should manipulate query time range if queryIngestersWithin is enabled and query min time is older": {
			queryIngestersWithin: time.Hour,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-30 * time.Minute)),
			expectedMinT:         util.TimeToMillis(now.Add(-60 * time.Minute)),
			expectedMaxT:         util.TimeToMillis(now.Add(-30 * time.Minute)),
		},
		"should skip the query if the query max time is older than queryIngestersWithin": {
			queryIngestersWithin: time.Hour,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-90 * time.Minute)),
			expectedMinT:         0,
			expectedMaxT:         0,
		},
		"should manipulate query time range if queryIngestersWithin is enabled": {
			querySeries:          true,
			queryIngestersWithin: time.Hour,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-30 * time.Minute)),
			expectedMinT:         util.TimeToMillis(now.Add(-60 * time.Minute)),
			expectedMaxT:         util.TimeToMillis(now.Add(-30 * time.Minute)),
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			distributor := &MockDistributor{}
			distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)
			distributor.On("MetricsForLabelMatchersStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]labels.Labels{}, nil)

			ctx := user.InjectOrgID(context.Background(), "test")

			limits := DefaultLimitsConfig()
			limits.QueryIngestersWithin = model.Duration(testData.queryIngestersWithin)
			overrides := validation.NewOverrides(limits, nil)

			queryable := newDistributorQueryable(distributor, true, nil, nil, 1, overrides, nil)
			querier, err := queryable.Querier(testData.queryMinT, testData.queryMaxT)
			require.NoError(t, err)

			start, end, err := validateQueryTimeRange(ctx, "test", testData.queryMinT, testData.queryMaxT, overrides, 0)
			require.NoError(t, err)
			// Select hints are passed by Prometheus when querying /series.
			var hints *storage.SelectHints
			if testData.querySeries {
				hints = &storage.SelectHints{
					Start: start,
					End:   end,
					Func:  "series",
				}
			}

			seriesSet := querier.Select(ctx, true, hints)
			require.NoError(t, seriesSet.Err())

			if testData.expectedMinT == 0 && testData.expectedMaxT == 0 {
				assert.Len(t, distributor.Calls, 0)
			} else {
				require.Len(t, distributor.Calls, 1)
				assert.InDelta(t, testData.expectedMinT, int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), float64(15*time.Second.Milliseconds()))
				assert.Equal(t, testData.expectedMaxT, int64(distributor.Calls[0].Arguments.Get(2).(model.Time)))
			}
		})
	}
}

func TestDistributorQuerier_MetadataShouldHonorQueryIngestersWithin(t *testing.T) {
	now := time.Now()
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "up")}

	tests := map[string]struct {
		queryIngestersWithin time.Duration
		queryMinT            int64
		queryMaxT            int64
		expectedMinT         int64
		expectedMaxT         int64
		expectedSkipped      bool
	}{
		"should not clamp when queryIngestersWithin is disabled": {
			queryIngestersWithin: 0,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-30 * time.Minute)),
			expectedMinT:         util.TimeToMillis(now.Add(-100 * time.Minute)),
			expectedMaxT:         util.TimeToMillis(now.Add(-30 * time.Minute)),
		},
		"should clamp minT when queryIngestersWithin is enabled and minT is older": {
			queryIngestersWithin: time.Hour,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-30 * time.Minute)),
			expectedMinT:         util.TimeToMillis(now.Add(-60 * time.Minute)),
			expectedMaxT:         util.TimeToMillis(now.Add(-30 * time.Minute)),
		},
		"should skip metadata call when maxT is older than queryIngestersWithin": {
			queryIngestersWithin: time.Hour,
			queryMinT:            util.TimeToMillis(now.Add(-100 * time.Minute)),
			queryMaxT:            util.TimeToMillis(now.Add(-90 * time.Minute)),
			expectedSkipped:      true,
		},
	}

	for testName, tc := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			ctx := user.InjectOrgID(context.Background(), "test")

			limits := DefaultLimitsConfig()
			limits.QueryIngestersWithin = model.Duration(tc.queryIngestersWithin)
			overrides := validation.NewOverrides(limits, nil)

			for _, op := range []string{"label_values", "label_names", "label_names_with_matchers"} {
				t.Run(op, func(t *testing.T) {
					distributor := &MockDistributor{}
					distributor.On("LabelValuesForLabelNameStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)
					distributor.On("LabelNamesStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{}, nil)
					distributor.On("MetricsForLabelMatchersStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]labels.Labels{}, nil)

					labelNamesWithMatchers := op != "label_names_with_matchers"
					queryable := newDistributorQueryable(distributor, labelNamesWithMatchers, nil, nil, 1, overrides, func() time.Time { return now })
					q, err := queryable.Querier(tc.queryMinT, tc.queryMaxT)
					require.NoError(t, err)

					switch op {
					case "label_values":
						_, _, err = q.LabelValues(ctx, labels.MetricName, nil)
					case "label_names":
						_, _, err = q.LabelNames(ctx, nil)
					case "label_names_with_matchers":
						_, _, err = q.LabelNames(ctx, nil, matchers...)
					}
					require.NoError(t, err)

					if tc.expectedSkipped {
						assert.Empty(t, distributor.Calls)
					} else {
						require.Len(t, distributor.Calls, 1)
						assert.Equal(t, tc.expectedMinT, int64(distributor.Calls[0].Arguments.Get(1).(model.Time)))
						assert.Equal(t, tc.expectedMaxT, int64(distributor.Calls[0].Arguments.Get(2).(model.Time)))
					}
				})
			}
		})
	}
}

func TestDistributorQuerier_SelectWithoutTenantIDReturnsError(t *testing.T) {
	t.Parallel()

	distributor := &MockDistributor{}
	overrides := validation.NewOverrides(DefaultLimitsConfig(), nil)
	queryable := newDistributorQueryable(distributor, true, nil, nil, 1, overrides, nil)

	q, err := queryable.Querier(1000, 2000)
	require.NoError(t, err)

	ss := q.Select(context.Background(), true, &storage.SelectHints{Start: 1000, End: 2000})
	require.False(t, ss.Next())
	require.ErrorIs(t, ss.Err(), user.ErrNoOrgID)
	assert.Empty(t, distributor.Calls)
}

func TestDistributorQueryableFilter(t *testing.T) {
	t.Parallel()

	d := &MockDistributor{}

	limits := DefaultLimitsConfig()
	limits.QueryIngestersWithin = model.Duration(1 * time.Hour)
	overrides := validation.NewOverrides(limits, nil)

	dq := newDistributorQueryable(d, true, nil, nil, 1, overrides, nil)

	now := time.Now()

	queryMinT := util.TimeToMillis(now.Add(-5 * time.Minute))
	queryMaxT := util.TimeToMillis(now)

	require.True(t, dq.UseQueryable(now, "test", queryMinT, queryMaxT))
	require.True(t, dq.UseQueryable(now.Add(time.Hour), "test", queryMinT, queryMaxT))

	// Same query, hour+1ms later, is not sent to ingesters.
	require.False(t, dq.UseQueryable(now.Add(time.Hour).Add(1*time.Millisecond), "test", queryMinT, queryMaxT))
}

func TestIngesterStreaming(t *testing.T) {
	t.Parallel()

	now := time.Now()

	for _, enc := range encodings {
		for _, partialDataEnabled := range []bool{false, true} {
			promChunk := util.GenerateChunk(t, time.Second, model.TimeFromUnix(now.Unix()), 10, enc)
			clientChunks, err := chunkcompat.ToChunks([]chunk.Chunk{promChunk})
			require.NoError(t, err)

			d := &MockDistributor{}
			queryResponse := &client.QueryStreamResponse{
				Chunkseries: []client.TimeSeriesChunk{
					{
						Labels: []cortexpb.LabelAdapter{
							{Name: "bar", Value: "baz"},
						},
						Chunks: clientChunks,
					},
					{
						Labels: []cortexpb.LabelAdapter{
							{Name: "foo", Value: "bar"},
						},
						Chunks: clientChunks,
					},
				},
			}
			var partialDataErr error
			if partialDataEnabled {
				partialDataErr = partialdata.ErrPartialData
			}
			d.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(queryResponse, partialDataErr)

			ctx := user.InjectOrgID(context.Background(), "0")

			limits := DefaultLimitsConfig()
			limits.QueryIngestersWithin = model.Duration(0) // Disable time filtering for this test
			overrides := validation.NewOverrides(limits, nil)

			queryable := newDistributorQueryable(d, true, batch.NewChunkMergeIterator, func(string) bool {
				return partialDataEnabled
			}, 1, overrides, nil)
			querier, err := queryable.Querier(mint, maxt)
			require.NoError(t, err)

			seriesSet := querier.Select(ctx, true, &storage.SelectHints{Start: mint, End: maxt})
			require.NoError(t, seriesSet.Err())

			require.True(t, seriesSet.Next())
			series := seriesSet.At()
			require.Equal(t, labels.FromStrings("bar", "baz"), series.Labels())
			chkIter := series.Iterator(nil)
			require.Equal(t, enc.ChunkValueType(), chkIter.Next())

			require.True(t, seriesSet.Next())
			series = seriesSet.At()
			require.Equal(t, labels.FromStrings("foo", "bar"), series.Labels())
			chkIter = series.Iterator(chkIter)
			require.Equal(t, enc.ChunkValueType(), chkIter.Next())

			require.False(t, seriesSet.Next())
			require.NoError(t, seriesSet.Err())

			if partialDataEnabled {
				require.Contains(t, seriesSet.Warnings(), partialdata.ErrPartialData.Error())
			}
		}
	}
}

func TestDistributorQuerier_Retry(t *testing.T) {
	ctx := user.InjectOrgID(context.Background(), "0")

	tests := map[string]struct {
		api           string
		errors        []error
		isPartialData bool
		isError       bool
	}{
		"Select - should retry": {
			api: "Select",
			errors: []error{
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
				nil,
			},
			isError:       false,
			isPartialData: false,
		},
		"Select - should return partial data after all retries": {
			api: "Select",
			errors: []error{
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
			},
			isError:       false,
			isPartialData: true,
		},
		"Select - should not retry on other error": {
			api: "Select",
			errors: []error{
				fmt.Errorf("new error"),
				partialdata.ErrPartialData,
			},
			isError:       true,
			isPartialData: false,
		},
		"LabelNames - should retry": {
			api: "LabelNames",
			errors: []error{
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
				nil,
			},
			isError:       false,
			isPartialData: false,
		},
		"LabelNames - should return partial data after all retries": {
			api: "LabelNames",
			errors: []error{
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
			},
			isError:       false,
			isPartialData: true,
		},
		"LabelNames - should not retry on other error": {
			api: "LabelNames",
			errors: []error{
				fmt.Errorf("new error"),
				partialdata.ErrPartialData,
			},
			isError:       true,
			isPartialData: false,
		},
		"LabelValues - should retry": {
			api: "LabelValues",
			errors: []error{
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
				nil,
			},
			isError:       false,
			isPartialData: false,
		},
		"LabelValues - should return partial data after all retries": {
			api: "LabelValues",
			errors: []error{
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
				partialdata.ErrPartialData,
			},
			isError:       false,
			isPartialData: true,
		},
		"LabelValues - should not retry on other error": {
			api: "LabelValues",
			errors: []error{
				fmt.Errorf("new error"),
				partialdata.ErrPartialData,
			},
			isError:       true,
			isPartialData: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			d := &MockDistributor{}

			switch tc.api {
			case "Select":
				promChunk := util.GenerateChunk(t, time.Second, model.TimeFromUnix(time.Now().Unix()), 10, promchunk.PrometheusXorChunk)
				clientChunks, err := chunkcompat.ToChunks([]chunk.Chunk{promChunk})
				require.NoError(t, err)

				for _, err := range tc.errors {
					d.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{
						Chunkseries: []client.TimeSeriesChunk{
							{
								Labels: []cortexpb.LabelAdapter{
									{Name: "foo", Value: "bar"},
								},
								Chunks: clientChunks,
							},
						},
					}, err).Once()
				}
			case "LabelNames":
				res := []string{"foo"}
				for _, err := range tc.errors {
					d.On("LabelNamesStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(res, err).Once()
				}
			case "LabelValues":
				res := []string{"foo"}
				for _, err := range tc.errors {
					d.On("LabelValuesForLabelNameStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(res, err).Once()
				}
			}

			ingesterQueryMaxAttempts := 3

			limits := DefaultLimitsConfig()
			limits.QueryIngestersWithin = model.Duration(0)
			overrides := validation.NewOverrides(limits, nil)

			queryable := newDistributorQueryable(d, true, batch.NewChunkMergeIterator, func(string) bool {
				return true
			}, ingesterQueryMaxAttempts, overrides, nil)
			querier, err := queryable.Querier(mint, maxt)
			require.NoError(t, err)

			if tc.api == "Select" {
				seriesSet := querier.Select(ctx, true, &storage.SelectHints{Start: mint, End: maxt})
				if tc.isError {
					require.Error(t, seriesSet.Err())
					return
				}
				require.NoError(t, seriesSet.Err())

				if tc.isPartialData {
					require.Contains(t, seriesSet.Warnings(), partialdata.ErrPartialData.Error())
				}
			} else {
				var annots annotations.Annotations
				var err error
				switch tc.api {
				case "LabelNames":
					_, annots, err = querier.LabelNames(ctx, nil, labels.MustNewMatcher(labels.MatchEqual, "foo", "bar"))
				case "LabelValues":
					_, annots, err = querier.LabelValues(ctx, "foo", nil, labels.MustNewMatcher(labels.MatchEqual, "foo", "bar"))
				}

				if tc.isError {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)

				if tc.isPartialData {
					warnings, _ := annots.AsStrings("", 1, 0)
					require.Contains(t, warnings, partialdata.ErrPartialData.Error())
				}
			}
		})
	}
}

// TestDistributorQuerier_Select_CancelledContext_NoRetry verifies that with
// ingesterQueryMaxAttempts=1, a cancelled context does not panic because the
// direct code path (no retry loop) is used.
func TestDistributorQuerier_Select_CancelledContext_NoRetry(t *testing.T) {
	t.Parallel()

	ctx := user.InjectOrgID(context.Background(), "0")
	ctx, cancel := context.WithCancel(ctx)
	cancel()

	d := &MockDistributor{}
	d.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, context.Canceled)

	ingesterQueryMaxAttempts := 1
	limits := DefaultLimitsConfig()
	overrides := validation.NewOverrides(limits, nil)
	queryable := newDistributorQueryable(d, true, batch.NewChunkMergeIterator, func(string) bool {
		return true
	}, ingesterQueryMaxAttempts, overrides, nil)
	querier, err := queryable.Querier(mint, maxt)
	require.NoError(t, err)

	require.NotPanics(t, func() {
		seriesSet := querier.Select(ctx, true, &storage.SelectHints{Start: mint, End: maxt})
		_ = seriesSet.Err()
	})
}

// TestDistributorQuerier_Select_CancelledContext reproduces the panic described
// in https://github.com/cortexproject/cortex/issues/7364.
//
// When ingesterQueryMaxAttempts > 1 and the context is cancelled before the
// retry loop starts (e.g. query timeout or another querier goroutine failing),
// backoff.Ongoing() returns false immediately. queryWithRetry now propagates
// ctx.Err() so callers always see a non-nil error.
func TestDistributorQuerier_Select_CancelledContext(t *testing.T) {
	t.Parallel()

	// Create a context that is already cancelled.
	ctx := user.InjectOrgID(context.Background(), "0")
	ctx, cancel := context.WithCancel(ctx)
	cancel()

	d := &MockDistributor{}
	// No mock expectations needed — QueryStream should never be called
	// because the context is already cancelled.

	ingesterQueryMaxAttempts := 2
	limits := DefaultLimitsConfig()
	overrides := validation.NewOverrides(limits, nil)
	queryable := newDistributorQueryable(d, true, batch.NewChunkMergeIterator, func(string) bool {
		return true
	}, ingesterQueryMaxAttempts, overrides, nil)
	querier, err := queryable.Querier(mint, maxt)
	require.NoError(t, err)

	seriesSet := querier.Select(ctx, true, &storage.SelectHints{Start: mint, End: maxt})
	require.ErrorIs(t, seriesSet.Err(), context.Canceled)
}

// TestDistributorQuerier_Labels_CancelledContext verifies that labelsWithRetry
// propagates ctx.Err() when the context is cancelled before the retry loop
// executes.
func TestDistributorQuerier_Labels_CancelledContext(t *testing.T) {
	t.Parallel()

	ctx := user.InjectOrgID(context.Background(), "0")
	ctx, cancel := context.WithCancel(ctx)
	cancel()

	d := &MockDistributor{}

	ingesterQueryMaxAttempts := 2
	limits := DefaultLimitsConfig()
	overrides := validation.NewOverrides(limits, nil)
	queryable := newDistributorQueryable(d, true, batch.NewChunkMergeIterator, func(string) bool {
		return true
	}, ingesterQueryMaxAttempts, overrides, nil)
	querier, err := queryable.Querier(mint, maxt)
	require.NoError(t, err)

	t.Run("LabelNames", func(t *testing.T) {
		_, _, err := querier.LabelNames(ctx, nil)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("LabelValues", func(t *testing.T) {
		_, _, err := querier.LabelValues(ctx, "foo", nil)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestDistributorQuerier_LabelNames(t *testing.T) {
	t.Parallel()

	someMatchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "foo", "bar")}
	labelNames := []string{"foo", "job"}

	for _, labelNamesWithMatchers := range []bool{false, true} {
		for _, partialDataEnabled := range []bool{false, true} {
			labelNamesWithMatchers := labelNamesWithMatchers
			t.Run("with matchers", func(t *testing.T) {
				t.Parallel()

				metrics := []labels.Labels{
					labels.FromStrings("foo", "bar"),
					labels.FromStrings("job", "baz"),
					labels.FromStrings("job", "baz", "foo", "boom"),
				}
				d := &MockDistributor{}

				var partialDataErr error
				if partialDataEnabled {
					partialDataErr = partialdata.ErrPartialData
				}
				if labelNamesWithMatchers {
					d.On("LabelNamesStream", mock.Anything, model.Time(mint), model.Time(maxt), mock.Anything, someMatchers).
						Return(labelNames, partialDataErr)
				} else {
					d.On("MetricsForLabelMatchersStream", mock.Anything, model.Time(mint), model.Time(maxt), mock.Anything, someMatchers).
						Return(metrics, partialDataErr)
				}

				limits := DefaultLimitsConfig()
				overrides := validation.NewOverrides(limits, nil)

				queryable := newDistributorQueryable(d, labelNamesWithMatchers, nil, func(string) bool {
					return partialDataEnabled
				}, 1, overrides, nil)
				querier, err := queryable.Querier(mint, maxt)
				require.NoError(t, err)

				ctx := context.Background()
				names, warnings, err := querier.LabelNames(ctx, nil, someMatchers...)
				require.NoError(t, err)
				if partialDataEnabled {
					assert.Contains(t, warnings, partialdata.ErrPartialData.Error())
				} else {
					assert.Empty(t, warnings)
				}
				assert.Equal(t, labelNames, names)
			})
		}
	}
}
func TestDistributorQuerier_QueryIngestersWithinBoundary(t *testing.T) {
	t.Parallel()

	now := time.Now()
	lookback := 1 * time.Hour

	tests := map[string]struct {
		queryMinT    int64
		queryMaxT    int64
		expectedMinT int64
		expectedMaxT int64
		description  string
	}{
		"query exactly at lookback boundary": {
			queryMinT:    util.TimeToMillis(now.Add(-lookback)),
			queryMaxT:    util.TimeToMillis(now),
			expectedMinT: util.TimeToMillis(now.Add(-lookback)),
			expectedMaxT: util.TimeToMillis(now),
			description:  "should not manipulate when minT is exactly at boundary",
		},
		"query 1ms before lookback boundary": {
			queryMinT:    util.TimeToMillis(now.Add(-lookback - time.Millisecond)),
			queryMaxT:    util.TimeToMillis(now),
			expectedMinT: util.TimeToMillis(now.Add(-lookback)),
			expectedMaxT: util.TimeToMillis(now),
			description:  "should manipulate when minT is 1ms before boundary",
		},
		"query 1ms after lookback boundary": {
			queryMinT:    util.TimeToMillis(now.Add(-lookback + time.Millisecond)),
			queryMaxT:    util.TimeToMillis(now),
			expectedMinT: util.TimeToMillis(now.Add(-lookback + time.Millisecond)),
			expectedMaxT: util.TimeToMillis(now),
			description:  "should not manipulate when minT is 1ms after boundary",
		},
		"maxT well before lookback boundary": {
			queryMinT:    util.TimeToMillis(now.Add(-2 * lookback)),
			queryMaxT:    util.TimeToMillis(now.Add(-lookback - 10*time.Second)),
			expectedMinT: 0,
			expectedMaxT: 0,
			description:  "should skip query when maxT is well before boundary",
		},
		"maxT 1ms before lookback boundary": {
			queryMinT:    util.TimeToMillis(now.Add(-2 * lookback)),
			queryMaxT:    util.TimeToMillis(now.Add(-lookback - time.Millisecond)),
			expectedMinT: 0,
			expectedMaxT: 0,
			description:  "should skip query when maxT is before boundary",
		},
		"maxT well after lookback boundary": {
			queryMinT:    util.TimeToMillis(now.Add(-2 * lookback)),
			queryMaxT:    util.TimeToMillis(now.Add(-lookback + 10*time.Second)),
			expectedMinT: util.TimeToMillis(now.Add(-lookback)),
			expectedMaxT: util.TimeToMillis(now.Add(-lookback + 10*time.Second)),
			description:  "should manipulate when maxT is well after boundary",
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			distributor := &MockDistributor{}
			distributor.On("QueryStream", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&client.QueryStreamResponse{}, nil)

			ctx := user.InjectOrgID(context.Background(), "test")

			limits := DefaultLimitsConfig()
			limits.QueryIngestersWithin = model.Duration(lookback)
			overrides := validation.NewOverrides(limits, nil)

			queryable := newDistributorQueryable(distributor, true, nil, nil, 1, overrides, func() time.Time { return now })
			querier, err := queryable.Querier(testData.queryMinT, testData.queryMaxT)
			require.NoError(t, err)

			seriesSet := querier.Select(ctx, true, nil)
			require.NoError(t, seriesSet.Err())

			if testData.expectedMinT == 0 && testData.expectedMaxT == 0 {
				assert.Len(t, distributor.Calls, 0, testData.description)
			} else {
				require.Len(t, distributor.Calls, 1, testData.description)
				assert.Equal(t, testData.expectedMinT, int64(distributor.Calls[0].Arguments.Get(1).(model.Time)), testData.description)
				assert.Equal(t, testData.expectedMaxT, int64(distributor.Calls[0].Arguments.Get(2).(model.Time)), testData.description)
			}
		})
	}
}

func BenchmarkIngesterStreamingSelect(b *testing.B) {
	// Simulate a realistic ingester response: 100 series, each with labels and chunk data
	// that reference a shared backing buffer (mimicking gRPC unmarshal behavior).
	// This benchmark measures the allocations in the streamingSelect hot path.
	const numSeries = 100
	const chunkDataSize = 1024

	// Build a single large buffer to simulate the gRPC receive buffer.
	// All label strings and chunk data will be slices into this buffer.
	bufSize := numSeries * (chunkDataSize + 200) // 200 bytes for label strings per series
	buf := make([]byte, bufSize)
	for i := range buf {
		buf[i] = byte(i % 256)
	}

	buildResponse := func() *client.QueryStreamResponse {
		offset := 0
		series := make([]client.TimeSeriesChunk, numSeries)
		for i := range series {
			// Labels that reference the shared buffer (simulating protobuf unmarshal)
			nameStr := string(buf[offset : offset+10])
			offset += 10
			valueStr := string(buf[offset : offset+20])
			offset += 20

			// Chunk data that references the shared buffer
			chunkData := buf[offset : offset+chunkDataSize]
			offset += chunkDataSize

			series[i] = client.TimeSeriesChunk{
				Labels: []cortexpb.LabelAdapter{
					{Name: "__name__", Value: nameStr},
					{Name: "instance", Value: valueStr},
				},
				Chunks: []client.Chunk{
					{
						StartTimestampMs: 0,
						EndTimestampMs:   1000,
						Data:             chunkData,
					},
				},
			}
		}
		return &client.QueryStreamResponse{Chunkseries: series}
	}

	b.Run("with_detach", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			resp := buildResponse()
			for _, result := range resp.Chunkseries {
				_ = cortexpb.FromLabelAdaptersToLabelsWithCopy(result.Labels)
				_ = detachChunksFromBuffer(result.Chunks)
			}
		}
	})

	b.Run("without_detach", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			resp := buildResponse()
			for _, result := range resp.Chunkseries {
				_ = cortexpb.FromLabelAdaptersToLabels(result.Labels)
			}
		}
	})
}

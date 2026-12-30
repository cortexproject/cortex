package tripperware

import (
	"context"
	"math"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	promqlparser "github.com/prometheus/prometheus/promql/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	ingester_client "github.com/cortexproject/cortex/pkg/ingester/client"
)

var (
	testHistogram1 = SampleHistogram{
		Count: 13.5,
		Sum:   3897.1,
		Buckets: []HistogramBucket{
			{
				Boundaries: 1,
				Lower:      -4870.992343051145,
				Upper:      -4466.7196729968955,
				Count:      1,
			},
			{
				Boundaries: 1,
				Lower:      -861.0779292198035,
				Upper:      -789.6119426088657,
				Count:      2,
			},
			{
				Boundaries: 1,
				Lower:      -558.3399591246119,
				Upper:      -512,
				Count:      3,
			},
			{
				Boundaries: 0,
				Lower:      2048,
				Upper:      2233.3598364984477,
				Count:      1.5,
			},
			{
				Boundaries: 0,
				Lower:      2896.3093757400984,
				Upper:      3158.4477704354626,
				Count:      2.5,
			},
			{
				Boundaries: 0,
				Lower:      4466.7196729968955,
				Upper:      4870.992343051145,
				Count:      3.5,
			},
		},
	}

	testHistogram2 = SampleHistogram{
		Count: 10,
		Sum:   100,
	}
)

func TestMergeSampleStreams(t *testing.T) {
	t.Parallel()
	lbls := labels.FromMap(map[string]string{
		"foo":     "bar",
		"cluster": "test",
	})
	lbls1 := labels.FromMap(map[string]string{
		"foo":     "zoo",
		"cluster": "test",
	})
	for _, tc := range []struct {
		name           string
		sampleStreams  []SampleStream
		expectedOutput map[string]SampleStream
	}{
		{
			name: "one sample stream",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
					},
				},
			},
		},
		{
			name: "one sample stream with histograms",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
					},
				},
			},
		},
		{
			name: "one sample stream with both samples and histograms",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
					},
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
					},
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
					},
				},
			},
		},
		{
			name: "two sample streams with only one metric",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 1, TimestampMs: 1},
						{Value: 4, TimestampMs: 4},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
						{Value: 4, TimestampMs: 4},
					},
				},
			},
		},
		{
			name: "two sample streams with only one metric, histograms",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 2},
						{Histogram: testHistogram1, TimestampMs: 3},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 1},
						{Histogram: testHistogram1, TimestampMs: 4},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 2},
						{Histogram: testHistogram1, TimestampMs: 3},
						{Histogram: testHistogram1, TimestampMs: 4},
					},
				},
			},
		},
		{
			name: "two sample streams with only one metric, samples and histograms",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
					},
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 2},
						{Histogram: testHistogram1, TimestampMs: 3},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 1, TimestampMs: 1},
						{Value: 4, TimestampMs: 4},
					},
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 1},
						{Histogram: testHistogram1, TimestampMs: 4},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
						{Value: 4, TimestampMs: 4},
					},
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 2},
						{Histogram: testHistogram1, TimestampMs: 3},
						{Histogram: testHistogram1, TimestampMs: 4},
					},
				},
			},
		},
		{
			name: "two sample streams with two metrics",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 1, TimestampMs: 1},
						{Value: 4, TimestampMs: 4},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls1),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 1, TimestampMs: 1},
						{Value: 4, TimestampMs: 4},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls1),
					Samples: []cortexpb.Sample{
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 2, TimestampMs: 2},
						{Value: 3, TimestampMs: 3},
						{Value: 4, TimestampMs: 4},
					},
				},
				ingester_client.LabelsToKeyString(lbls1): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls1),
					Samples: []cortexpb.Sample{
						{Value: 0, TimestampMs: 0},
						{Value: 1, TimestampMs: 1},
						{Value: 4, TimestampMs: 4},
					},
				},
			},
		},
		{
			name: "two sample streams with two metrics, histograms",
			sampleStreams: []SampleStream{
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 2},
						{Histogram: testHistogram1, TimestampMs: 3},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram2, TimestampMs: 1},
						{Histogram: testHistogram2, TimestampMs: 4},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls1),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 1},
						{Histogram: testHistogram1, TimestampMs: 4},
					},
				},
				{
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls1),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram2, TimestampMs: 2},
						{Histogram: testHistogram2, TimestampMs: 3},
					},
				},
			},
			expectedOutput: map[string]SampleStream{
				ingester_client.LabelsToKeyString(lbls): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 2},
						{Histogram: testHistogram1, TimestampMs: 3},
						{Histogram: testHistogram2, TimestampMs: 4},
					},
				},
				ingester_client.LabelsToKeyString(lbls1): {
					Labels: cortexpb.FromLabelsToLabelAdapters(lbls1),
					Histograms: []SampleHistogramPair{
						{Histogram: testHistogram1, TimestampMs: 0},
						{Histogram: testHistogram1, TimestampMs: 1},
						{Histogram: testHistogram1, TimestampMs: 4},
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			output := make(map[string]SampleStream)
			mergeSampleStreams(output, tc.sampleStreams)
			assert.Equal(t, tc.expectedOutput, output)
		})
	}
}

func TestSliceSamples(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		samples         []cortexpb.Sample
		minTs           int64
		expectedSamples []cortexpb.Sample
	}{
		{
			name:            "empty samples",
			samples:         nil,
			expectedSamples: nil,
		},
		{
			name: "minTs smaller than first sample's timestamp",
			samples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 1},
			},
			minTs: 0,
			expectedSamples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 1},
			},
		},
		{
			name: "input samples are not sorted, return all samples",
			samples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 3}, {Value: 0, TimestampMs: 1},
			},
			minTs: 2,
			expectedSamples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 3}, {Value: 0, TimestampMs: 1},
			},
		},
		{
			name: "minTs greater than the last sample's timestamp",
			samples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 1}, {Value: 0, TimestampMs: 2},
			},
			minTs:           3,
			expectedSamples: []cortexpb.Sample{},
		},
		{
			name: "input samples not sorted, minTs greater than the last sample's timestamp",
			samples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 0}, {Value: 0, TimestampMs: 3}, {Value: 0, TimestampMs: 1},
			},
			minTs:           2,
			expectedSamples: []cortexpb.Sample{},
		},
		{
			name: "input samples are sorted",
			samples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 2}, {Value: 0, TimestampMs: 3}, {Value: 0, TimestampMs: 4},
			},
			minTs: 1,
			expectedSamples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 2}, {Value: 0, TimestampMs: 3}, {Value: 0, TimestampMs: 4},
			},
		},
		{
			name: "input samples are sorted, get sliced samples",
			samples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 1}, {Value: 0, TimestampMs: 2}, {Value: 0, TimestampMs: 3},
			},
			minTs: 2,
			expectedSamples: []cortexpb.Sample{
				{Value: 0, TimestampMs: 3},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			actual := sliceSamples(tc.samples, tc.minTs)
			assert.Equal(t, tc.expectedSamples, actual)
		})
	}
}

func TestSliceHistograms(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		histograms         []SampleHistogramPair
		minTs              int64
		expectedHistograms []SampleHistogramPair
	}{
		{name: "empty histograms"},
		{
			name: "minTs smaller than first histogram's timestamp",
			histograms: []SampleHistogramPair{
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
			},
			minTs: 0,
			expectedHistograms: []SampleHistogramPair{
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
			},
		},
		{
			name: "input histograms are not sorted, return all histograms",
			histograms: []SampleHistogramPair{
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
			},
			minTs: 2,
			expectedHistograms: []SampleHistogramPair{
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
			},
		},
		{
			name: "minTs greater than the last histogram's timestamp",
			histograms: []SampleHistogramPair{
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 2,
					Histogram:   testHistogram1,
				},
			},
			minTs:              3,
			expectedHistograms: []SampleHistogramPair{},
		},
		{
			name: "input histograms not sorted, minTs greater than the last histogram's timestamp",
			histograms: []SampleHistogramPair{
				{
					TimestampMs: 0,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
			},
			minTs:              2,
			expectedHistograms: []SampleHistogramPair{},
		},
		{
			name: "input histograms are sorted",
			histograms: []SampleHistogramPair{
				{
					TimestampMs: 2,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 4,
					Histogram:   testHistogram1,
				},
			},
			minTs: 1,
			expectedHistograms: []SampleHistogramPair{
				{
					TimestampMs: 2,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 4,
					Histogram:   testHistogram1,
				},
			},
		},
		{
			name: "input histograms are sorted, get sliced histograms",
			histograms: []SampleHistogramPair{
				{
					TimestampMs: 1,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 2,
					Histogram:   testHistogram1,
				},
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
			},
			minTs: 2,
			expectedHistograms: []SampleHistogramPair{
				{
					TimestampMs: 3,
					Histogram:   testHistogram1,
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			actual := sliceHistograms(tc.histograms, tc.minTs)
			assert.Equal(t, tc.expectedHistograms, actual)
		})
	}
}

func Test_sortPlanForQuery(t *testing.T) {
	tc := []struct {
		query        string
		expectedPlan sortPlan
		err          bool
	}{
		{
			query:        "invalid(10, up)",
			expectedPlan: mergeOnly,
			err:          true,
		},
		{
			query:        "topk(10, up)",
			expectedPlan: mergeOnly,
			err:          false,
		},
		{
			query:        "bottomk(10, up)",
			expectedPlan: mergeOnly,
			err:          false,
		},
		{
			query:        "limitk(10, up)",
			expectedPlan: mergeOnly,
			err:          false,
		},
		{
			query:        "limit_ratio(0.1, up)",
			expectedPlan: mergeOnly,
			err:          false,
		},
		{
			query:        "1 + topk(10, up)",
			expectedPlan: sortByLabels,
			err:          false,
		},
		{
			query:        "1 + sort_desc(sum by (job) (up) )",
			expectedPlan: sortByValuesDesc,
			err:          false,
		},
		{
			query:        "sort(topk by (job) (10, up))",
			expectedPlan: sortByValuesAsc,
			err:          false,
		},
		{
			query:        "1 + sort_by_label_desc(sum by (job) (up) )",
			expectedPlan: sortByValuesDesc,
			err:          false,
		},
		{
			query:        "sort_by_label(topk by (job) (10, up))",
			expectedPlan: sortByValuesAsc,
			err:          false,
		},
		{
			query:        "topk(5, up) by (job) + sort_desc(up)",
			expectedPlan: sortByValuesDesc,
			err:          false,
		},
		{
			query:        "sort(up) + topk(5, up) by (job)",
			expectedPlan: sortByValuesAsc,
			err:          false,
		},
		{
			query:        "sum(up) by (job)",
			expectedPlan: sortByLabels,
			err:          false,
		},
		{
			query:        "(sort(sum by (job) (up)))",
			expectedPlan: sortByValuesAsc,
		},
		{
			query:        "--sort_desc(sum by (job) (up))",
			expectedPlan: sortByValuesDesc,
		},
		{
			query:        "-sort(sum by (job) (up))",
			expectedPlan: sortByValuesDesc,
		},
		{
			query:        "(sort(sum by (job) (up))) + 1",
			expectedPlan: sortByValuesAsc,
		},
		{
			query:        "1 + (sort_desc(sum by (job) (up)))",
			expectedPlan: sortByValuesDesc,
		},
		{
			query:        "(topk(10, up))",
			expectedPlan: mergeOnly,
		},
	}

	for _, tc := range tc {
		t.Run(tc.query, func(t *testing.T) {
			promqlparser.EnableExperimentalFunctions = true
			p, err := sortPlanForQuery(tc.query)
			if tc.err {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.expectedPlan, p)
			}
		})
	}
}

func Test_hasUnmergeableSortOrder(t *testing.T) {
	for query, expected := range map[string]bool{
		"sort(sum by (job) (up))":                          false,
		"1 + sort_desc(sum by (job) (up))":                 false,
		"sort(sum by (job) (up)) + 1":                      false,
		"sort(sum by (job) (up)) - 1":                      false,
		"sort_desc(sum by (job) (up)) > 0.5":               false,
		"sum by (job) (up) * 2":                            false,
		"0 - sort(sum by (job) (up))":                      true,
		"100 - sort_desc(sum by (job) (up))":               true,
		"sort(sum by (job) (up)) * -1":                     true,
		"sort(sum by (job) (up)) > bool 0.5":               true,
		"sort(sum by (job) (up)) + sum by (job) (up)":      true,
		"sum by (job) (up) - sort_desc(sum by (job) (up))": true,
		"(sort(sum by (job) (up)))":                        false,
		"(sort(sum by (job) (up))) + 1":                    false,
		"--sort(sum by (job) (up))":                        false,
		"-sort(sum by (job) (up))":                         true,
		"-sort_desc(sum by (job) (up))":                    true,
		"-(sort(sum by (job) (up)))":                       true,
		"(sort(sum by (job) (up))) * -1":                   true,
		"(0 - sort(sum by (job) (up)))":                    true,
		"-(sort(sum by (job) (up)) + 1)":                   true,
		"1 + -sort(sum by (job) (up))":                     true,
	} {
		t.Run(query, func(t *testing.T) {
			assert.Equal(t, expected, hasUnmergeableSortOrder(query))
		})
	}
}

func TestVectorMergeSortNaNLast(t *testing.T) {
	vector := func(vals map[string]float64) *PrometheusResponse {
		samples := make([]Sample, 0, len(vals))
		for job, v := range vals {
			samples = append(samples, Sample{
				Labels: cortexpb.FromLabelsToLabelAdapters(labels.FromStrings("job", job)),
				Sample: &cortexpb.Sample{Value: v},
			})
		}
		return &PrometheusResponse{Data: PrometheusData{Result: PrometheusQueryResult{Result: &PrometheusQueryResult_Vector{Vector: &Vector{Samples: samples}}}}}
	}
	shards := []*PrometheusResponse{
		vector(map[string]float64{"a": math.NaN(), "d": 3}),
		vector(map[string]float64{"b": 1, "c": 2, "e": math.NaN()}),
	}
	for query, expected := range map[string][]string{
		"sort(sum by (job) (up))":      {"b", "c", "d", "a", "e"},
		"sort_desc(sum by (job) (up))": {"d", "c", "b", "a", "e"},
	} {
		t.Run(query, func(t *testing.T) {
			for range 20 {
				res, err := vectorMerge(context.Background(), &PrometheusRequest{Query: query}, shards)
				assert.NoError(t, err)
				jobs := make([]string, 0, len(res.Samples))
				for _, s := range res.Samples {
					jobs = append(jobs, cortexpb.FromLabelAdaptersToLabels(s.Labels).Get("job"))
				}
				assert.Equal(t, expected, jobs)
			}
		})
	}
}

func TestVectorMergeSortWrapped(t *testing.T) {
	vector := func(vals map[string]float64) *PrometheusResponse {
		samples := make([]Sample, 0, len(vals))
		for job, v := range vals {
			samples = append(samples, Sample{
				Labels: cortexpb.FromLabelsToLabelAdapters(labels.FromStrings("job", job)),
				Sample: &cortexpb.Sample{Value: v},
			})
		}
		return &PrometheusResponse{Data: PrometheusData{Result: PrometheusQueryResult{Result: &PrometheusQueryResult_Vector{Vector: &Vector{Samples: samples}}}}}
	}
	// Label order is a, b, c. Value order is b, c, a.
	shards := []*PrometheusResponse{
		vector(map[string]float64{"a": 3}),
		vector(map[string]float64{"b": 1, "c": 2}),
	}
	for _, query := range []string{
		"sort(sum by (job) (up))",
		"(sort(sum by (job) (up)))",
		"--sort(sum by (job) (up))",
		"(sort(sum by (job) (up))) + 1",
	} {
		t.Run(query, func(t *testing.T) {
			require.False(t, hasUnmergeableSortOrder(query), "query is expected to be sharded")
			res, err := vectorMerge(context.Background(), &PrometheusRequest{Query: query}, shards)
			require.NoError(t, err)
			jobs := make([]string, 0, len(res.Samples))
			for _, s := range res.Samples {
				jobs = append(jobs, cortexpb.FromLabelAdaptersToLabels(s.Labels).Get("job"))
			}
			assert.Equal(t, []string{"b", "c", "a"}, jobs)
		})
	}
}

func TestMinTime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		resp     *PrometheusResponse
		expected int64
	}{
		{
			name: "empty matrix",
			resp: &PrometheusResponse{
				Data: PrometheusData{
					ResultType: "matrix",
					Result: PrometheusQueryResult{
						Result: &PrometheusQueryResult_Matrix{
							Matrix: &Matrix{SampleStreams: []SampleStream{}},
						},
					},
				},
			},
			expected: -1,
		},
		{
			name: "float samples only",
			resp: &PrometheusResponse{
				Data: PrometheusData{
					ResultType: "matrix",
					Result: PrometheusQueryResult{
						Result: &PrometheusQueryResult_Matrix{
							Matrix: &Matrix{SampleStreams: []SampleStream{
								{
									Labels:  cortexpb.FromLabelsToLabelAdapters(labels.FromMap(map[string]string{"foo": "bar"})),
									Samples: []cortexpb.Sample{{TimestampMs: 1000}, {TimestampMs: 2000}},
								},
							}},
						},
					},
				},
			},
			expected: 1000,
		},
		{
			name: "histograms only",
			resp: &PrometheusResponse{
				Data: PrometheusData{
					ResultType: "matrix",
					Result: PrometheusQueryResult{
						Result: &PrometheusQueryResult_Matrix{
							Matrix: &Matrix{SampleStreams: []SampleStream{
								{
									Labels:     cortexpb.FromLabelsToLabelAdapters(labels.FromMap(map[string]string{"foo": "bar"})),
									Histograms: []SampleHistogramPair{{TimestampMs: 3000, Histogram: testHistogram1}, {TimestampMs: 4000, Histogram: testHistogram1}},
								},
							}},
						},
					},
				},
			},
			expected: 3000,
		},
		{
			name: "both samples and histograms - samples first",
			resp: &PrometheusResponse{
				Data: PrometheusData{
					ResultType: "matrix",
					Result: PrometheusQueryResult{
						Result: &PrometheusQueryResult_Matrix{
							Matrix: &Matrix{SampleStreams: []SampleStream{
								{
									Labels:     cortexpb.FromLabelsToLabelAdapters(labels.FromMap(map[string]string{"foo": "bar"})),
									Samples:    []cortexpb.Sample{{TimestampMs: 1000}},
									Histograms: []SampleHistogramPair{{TimestampMs: 5000, Histogram: testHistogram1}},
								},
							}},
						},
					},
				},
			},
			expected: 1000,
		},
		{
			name: "stream with empty samples and empty histograms",
			resp: &PrometheusResponse{
				Data: PrometheusData{
					ResultType: "matrix",
					Result: PrometheusQueryResult{
						Result: &PrometheusQueryResult_Matrix{
							Matrix: &Matrix{SampleStreams: []SampleStream{
								{
									Labels: cortexpb.FromLabelsToLabelAdapters(labels.FromMap(map[string]string{"foo": "bar"})),
								},
							}},
						},
					},
				},
			},
			expected: -1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.expected, tc.resp.minTime())
		})
	}
}

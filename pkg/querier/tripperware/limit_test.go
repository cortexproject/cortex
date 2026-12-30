package tripperware

import (
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/util"
)

func TestTruncateResponse(t *testing.T) {
	newVectorResponse := func(n int, warnings ...string) *PrometheusResponse {
		samples := make([]Sample, n)
		return &PrometheusResponse{
			Status:   StatusSuccess,
			Data:     PrometheusData{ResultType: "vector", Result: PrometheusQueryResult{Result: &PrometheusQueryResult_Vector{Vector: &Vector{Samples: samples}}}},
			Warnings: warnings,
		}
	}
	newMatrixResponse := func(n int) *PrometheusResponse {
		streams := make([]SampleStream, n)
		return &PrometheusResponse{
			Status: StatusSuccess,
			Data:   PrometheusData{ResultType: "matrix", Result: PrometheusQueryResult{Result: &PrometheusQueryResult_Matrix{Matrix: &Matrix{SampleStreams: streams}}}},
		}
	}
	resultLen := func(resp *PrometheusResponse) int {
		switch v := resp.Data.Result.Result.(type) {
		case *PrometheusQueryResult_Vector:
			return len(v.Vector.Samples)
		case *PrometheusQueryResult_Matrix:
			return len(v.Matrix.SampleStreams)
		}
		return -1
	}

	tests := []struct {
		name             string
		resp             *PrometheusResponse
		limit            int
		expectedLen      int
		expectedWarnings []string
	}{
		{name: "vector without limit", resp: newVectorResponse(3), limit: 0, expectedLen: 3},
		{name: "vector limit greater than result", resp: newVectorResponse(3), limit: 4, expectedLen: 3},
		{name: "vector limit equal to result", resp: newVectorResponse(3), limit: 3, expectedLen: 3},
		{name: "vector truncated", resp: newVectorResponse(3), limit: 1, expectedLen: 1, expectedWarnings: []string{util.QueryResultsTruncatedWarning}},
		{name: "vector truncated keeps existing warnings", resp: newVectorResponse(3, "existing"), limit: 2, expectedLen: 2, expectedWarnings: []string{"existing", util.QueryResultsTruncatedWarning}},
		{name: "vector truncated does not duplicate warning", resp: newVectorResponse(3, util.QueryResultsTruncatedWarning), limit: 2, expectedLen: 2, expectedWarnings: []string{util.QueryResultsTruncatedWarning}},
		{name: "matrix without limit", resp: newMatrixResponse(2), limit: 0, expectedLen: 2},
		{name: "matrix truncated", resp: newMatrixResponse(2), limit: 1, expectedLen: 1, expectedWarnings: []string{util.QueryResultsTruncatedWarning}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			TruncateResponse(test.resp, test.limit)
			require.Equal(t, test.expectedLen, resultLen(test.resp))
			require.Equal(t, test.expectedWarnings, test.resp.Warnings)
		})
	}

	t.Run("scalar result is not truncated", func(t *testing.T) {
		raw := []byte(`[1,"1"]`)
		resp := &PrometheusResponse{
			Status: StatusSuccess,
			Data:   PrometheusData{ResultType: "scalar", Result: PrometheusQueryResult{Result: &PrometheusQueryResult_RawBytes{RawBytes: raw}}},
		}
		TruncateResponse(resp, 1)
		require.Equal(t, raw, resp.Data.Result.GetRawBytes())
		require.Empty(t, resp.Warnings)
	})

	t.Run("non prometheus response is ignored", func(t *testing.T) {
		require.NotPanics(t, func() { TruncateResponse(&mockResponse{}, 1) })
		require.NotPanics(t, func() { TruncateResponse(nil, 1) })
	})

	t.Run("original result is not mutated", func(t *testing.T) {
		resp := newVectorResponse(3)
		original := resp.Data.Result.GetVector()
		TruncateResponse(resp, 1)
		require.Len(t, original.Samples, 3)
		require.Len(t, resp.Data.Result.GetVector().Samples, 1)
	})
}

func TestGetLimitAndWithoutLimit(t *testing.T) {
	req := &PrometheusRequest{Query: "up", Limit: 5}
	require.Equal(t, 5, GetLimit(req))

	withoutLimit := WithoutLimit(req)
	require.Equal(t, 0, GetLimit(withoutLimit))
	require.Equal(t, "up", withoutLimit.GetQuery())
	// The original request is not modified.
	require.Equal(t, 5, req.Limit)

	noLimit := &PrometheusRequest{Query: "up"}
	require.Same(t, noLimit, WithoutLimit(noLimit))

	require.Equal(t, 0, GetLimit(mockRequest{}))
	require.Equal(t, mockRequest{}, WithoutLimit(mockRequest{}))
}

func TestTruncateResponseSortsMatrixWithLabelsCompare(t *testing.T) {
	ab := SampleStream{Labels: cortexpb.FromLabelsToLabelAdapters(labels.FromStrings("job", "ab", "pod", "x"))}
	a := SampleStream{Labels: cortexpb.FromLabelsToLabelAdapters(labels.FromStrings("job", "a", "pod", "x"))}
	// Merged order, sorted by the labels byte encoding.
	streams := []SampleStream{ab, a}
	resp := &PrometheusResponse{
		Status: StatusSuccess,
		Data:   PrometheusData{ResultType: "matrix", Result: PrometheusQueryResult{Result: &PrometheusQueryResult_Matrix{Matrix: &Matrix{SampleStreams: streams}}}},
	}

	TruncateResponse(resp, 1)

	require.Equal(t, []SampleStream{a}, resp.Data.Result.GetMatrix().SampleStreams)
	require.Equal(t, []string{util.QueryResultsTruncatedWarning}, resp.Warnings)
	// The merged slice is not reordered in place.
	require.Equal(t, []SampleStream{ab, a}, streams)
}

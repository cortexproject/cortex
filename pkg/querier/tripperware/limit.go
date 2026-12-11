package tripperware

import (
	"slices"

	"github.com/cortexproject/cortex/pkg/util"
)

// TruncateResponse truncates the vector or matrix result of a Prometheus response to at most
// limit series, keeping the first ones in the result order, and adds a warning when the result
// is truncated. It matches the behavior of the limit parameter of the Prometheus query APIs.
// It is a no-op when limit is 0, for non Prometheus responses and for other result types.
func TruncateResponse(resp Response, limit int) {
	if limit <= 0 {
		return
	}

	promResp, ok := resp.(*PrometheusResponse)
	if !ok || promResp == nil {
		return
	}

	truncated := false
	switch v := promResp.Data.Result.Result.(type) {
	case *PrometheusQueryResult_Vector:
		if v.Vector != nil && len(v.Vector.Samples) > limit {
			// Replace the result rather than mutating it in place, since it might be shared.
			promResp.Data.Result.Result = &PrometheusQueryResult_Vector{Vector: &Vector{Samples: v.Vector.Samples[:limit]}}
			truncated = true
		}
	case *PrometheusQueryResult_Matrix:
		if v.Matrix != nil && len(v.Matrix.SampleStreams) > limit {
			promResp.Data.Result.Result = &PrometheusQueryResult_Matrix{Matrix: &Matrix{SampleStreams: v.Matrix.SampleStreams[:limit]}}
			truncated = true
		}
	}

	if truncated && !slices.Contains(promResp.Warnings, util.QueryResultsTruncatedWarning) {
		promResp.Warnings = append(slices.Clone(promResp.Warnings), util.QueryResultsTruncatedWarning)
	}
}

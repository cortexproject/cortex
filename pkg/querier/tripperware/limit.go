package tripperware

import (
	"slices"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/util"
)

type limitedRequest interface {
	GetLimit() int
	WithLimit(limit int) Request
}

// GetLimit returns the maximum number of series requested by the limit parameter, or 0 if the
// request has no limit or doesn't support it.
func GetLimit(r Request) int {
	if lr, ok := r.(limitedRequest); ok {
		return lr.GetLimit()
	}
	return 0
}

// WithoutLimit returns a copy of the request without the limit, or the request itself if it has
// no limit or doesn't support it.
func WithoutLimit(r Request) Request {
	if lr, ok := r.(limitedRequest); ok && lr.GetLimit() > 0 {
		return lr.WithLimit(0)
	}
	return r
}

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
			// The merge sorts series by their labels byte encoding, which differs from labels.Compare,
			// the order queriers sort matrices in, for example {job="a",pod="x"} and {job="ab",pod="x"}.
			// Sort with labels.Compare first, so the kept series are the ones Prometheus returns and,
			// when the limit was forwarded to queriers, the ones every split and shard kept.
			streams := slices.Clone(v.Matrix.SampleStreams)
			slices.SortStableFunc(streams, func(a, b SampleStream) int {
				return labels.Compare(cortexpb.FromLabelAdaptersToLabels(a.Labels), cortexpb.FromLabelAdaptersToLabels(b.Labels))
			})
			promResp.Data.Result.Result = &PrometheusQueryResult_Matrix{Matrix: &Matrix{SampleStreams: streams[:limit]}}
			truncated = true
		}
	}

	if truncated && !slices.Contains(promResp.Warnings, util.QueryResultsTruncatedWarning) {
		promResp.Warnings = append(slices.Clone(promResp.Warnings), util.QueryResultsTruncatedWarning)
	}
}

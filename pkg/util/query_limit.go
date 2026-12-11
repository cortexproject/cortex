package util

import (
	"net/http"
	"strconv"

	"github.com/weaveworks/common/httpgrpc"
)

const (
	// QueryLimitParam is the name of the query parameter used to limit the number of series
	// returned by the instant and range query APIs, matching the Prometheus HTTP API.
	QueryLimitParam = "limit"

	// QueryResultsTruncatedWarning is the warning returned when query results were truncated
	// because of the limit parameter. It matches the warning returned by Prometheus.
	QueryResultsTruncatedWarning = "results truncated due to limit"
)

// ParseLimitParam parses the limit query parameter. An empty string means no limit and returns 0.
// It mirrors the behavior of the Prometheus HTTP API. Returned errors are HTTP 400 errors.
func ParseLimitParam(limitStr string) (int, error) {
	if limitStr == "" {
		return 0, nil
	}

	limit, err := strconv.Atoi(limitStr)
	if err != nil {
		return 0, httpgrpc.Errorf(http.StatusBadRequest, "cannot parse %q to a valid limit", limitStr)
	}
	if limit < 0 {
		return 0, httpgrpc.Errorf(http.StatusBadRequest, "limit must be non-negative")
	}

	return limit, nil
}

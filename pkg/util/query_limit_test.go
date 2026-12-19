package util

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/httpgrpc"
)

func TestParseLimitParam(t *testing.T) {
	tests := []struct {
		input         string
		expected      int
		expectedError string
	}{
		{input: "", expected: 0},
		{input: "0", expected: 0},
		{input: "10", expected: 10},
		{input: "-1", expectedError: "limit must be non-negative"},
		{input: "abc", expectedError: `cannot parse "abc" to a valid limit`},
		{input: "1.5", expectedError: `cannot parse "1.5" to a valid limit`},
	}

	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			limit, err := ParseLimitParam(test.input)
			if test.expectedError != "" {
				require.Error(t, err)
				resp, ok := httpgrpc.HTTPResponseFromError(err)
				require.True(t, ok)
				require.Equal(t, int32(http.StatusBadRequest), resp.Code)
				require.Contains(t, string(resp.Body), test.expectedError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, limit)
		})
	}
}

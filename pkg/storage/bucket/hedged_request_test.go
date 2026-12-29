package bucket

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHedgedRequest_Validate(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		cfg      *HedgedRequestConfig
		expected error
	}{
		"should fail if hedged request quantile is less than 0": {
			cfg: &HedgedRequestConfig{
				Quantile: -0.1,
			},
			expected: errInvalidQuantile,
		},
		"should fail if hedged request quantile is more than 1": {
			cfg: &HedgedRequestConfig{
				Quantile: 1.1,
			},
			expected: errInvalidQuantile,
		},
		"should fail if hedged request quantile is NaN": {
			cfg: &HedgedRequestConfig{
				Quantile: math.NaN(),
			},
			expected: errInvalidQuantile,
		},
		"should fail if hedged requests are enabled with no max requests": {
			cfg: &HedgedRequestConfig{
				Enabled:  true,
				Quantile: 0.9,
			},
			expected: errInvalidMaxRequests,
		},
		"should pass with a valid enabled config": {
			cfg: &HedgedRequestConfig{
				Enabled:     true,
				MaxRequests: 3,
				Quantile:    0.9,
			},
			expected: nil,
		},
		"should pass with the disabled zero value": {
			cfg:      &HedgedRequestConfig{},
			expected: nil,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			err := testData.cfg.Validate()
			require.Equal(t, testData.expected, err)
		})
	}

}

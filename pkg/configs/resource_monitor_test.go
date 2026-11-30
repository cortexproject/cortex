package configs

import (
	"flag"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResourceMonitor_HeapLimit(t *testing.T) {
	tests := map[string]struct {
		heapLimit   string
		expectedErr string
	}{
		"default is gomemlimit": {heapLimit: ""},
		"gomemlimit":            {heapLimit: HeapLimitGOMEMLIMIT},
		"container":             {heapLimit: HeapLimitContainer},
		"unsupported":           {heapLimit: "pod", expectedErr: "unsupported resource monitor heap limit"},
	}

	t.Run("unset in a config built without flags", func(t *testing.T) {
		cfg := ResourceMonitor{Interval: time.Second, CPURateInterval: time.Minute}
		require.NoError(t, cfg.Validate())
	})

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := ResourceMonitor{}
			fs := flag.NewFlagSet("", flag.PanicOnError)
			cfg.RegisterFlags(fs)
			require.Equal(t, HeapLimitGOMEMLIMIT, cfg.HeapLimit)
			if tc.heapLimit != "" {
				require.NoError(t, fs.Set("resource-monitor.heap-limit", tc.heapLimit))
			}

			err := cfg.Validate()
			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

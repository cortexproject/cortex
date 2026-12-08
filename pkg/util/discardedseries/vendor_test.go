package discardedseries

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMetricsVendor_Stop(t *testing.T) {
	t.Run("stops the started goroutine", func(t *testing.T) {
		v := newMetricsVendor()
		v.start(func() {})

		// Stop returns only once the goroutine has exited.
		v.Stop()
		require.True(t, isClosed(v.stop))

		// Stopping again is a no-op.
		v.Stop()
	})

	t.Run("can be stopped when never started", func(t *testing.T) {
		v := newMetricsVendor()
		v.Stop()
		require.True(t, isClosed(v.stop))
	})
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

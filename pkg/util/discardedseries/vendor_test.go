package discardedseries

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMetricsVendor_Stop(t *testing.T) {
	t.Run("waits until the goroutine exits", func(t *testing.T) {
		v := newMetricsVendor()
		v.interval = time.Millisecond

		updating := make(chan struct{}, 1)
		release := make(chan struct{})
		v.start(func() {
			select {
			case updating <- struct{}{}:
			default:
			}
			<-release
		})

		// Wait until the goroutine is blocked updating the metrics.
		<-updating

		stopped := make(chan struct{})
		go func() {
			v.Stop()
			close(stopped)
		}()

		select {
		case <-stopped:
			require.FailNow(t, "Stop returned while the goroutine was still updating the metrics")
		case <-time.After(100 * time.Millisecond):
		}

		close(release)
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "Stop did not return after the goroutine exited")
		}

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

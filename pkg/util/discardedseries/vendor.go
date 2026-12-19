package discardedseries

import (
	"sync"
	"time"
)

// metricsVendor periodically updates the metrics of a tracker in a goroutine
// which can be stopped.
type metricsVendor struct {
	interval time.Duration
	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func newMetricsVendor() metricsVendor {
	return metricsVendor{interval: vendMetricsInterval, stop: make(chan struct{})}
}

func (v *metricsVendor) start(updateMetrics func()) {
	v.wg.Go(func() {
		ticker := time.NewTicker(v.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				updateMetrics()
			case <-v.stop:
				return
			}
		}
	})
}

// Stop stops the goroutine updating the metrics and waits until it exits.
// It is safe to call Stop more than once, or when the goroutine was never started.
func (v *metricsVendor) Stop() {
	v.stopOnce.Do(func() {
		close(v.stop)
	})
	v.wg.Wait()
}

package resource

import (
	"runtime/debug"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
)

const (
	heapLimitTypeGOMEMLIMIT = "gomemlimit"
	heapLimitTypeContainer  = "container"
)

// containerMemoryLimit reads the memory limit of the container the process runs in from cgroups.
// It is a variable so tests can replace it.
var containerMemoryLimit = memlimit.FromCgroup

// goMemoryLimit returns the Go soft memory limit (GOMEMLIMIT) without changing it.
// It is a variable so tests can replace it.
var goMemoryLimit = func() int64 { return debug.SetMemoryLimit(-1) }

// HeapLimit returns the bytes that heap usage is divided by to get heap utilization.
//
// By default it is the Go soft memory limit (GOMEMLIMIT). With useContainerLimit it is the
// container memory limit read from cgroups. If that limit cannot be read, for example because
// the container has no memory limit, HeapLimit logs a warning and returns 0. The monitor then
// reports a heap utilization of 0, so heap-based rejection and eviction never trigger, and the
// process still starts.
func HeapLimit(useContainerLimit bool, logger log.Logger) float64 {
	if !useContainerLimit {
		limit := goMemoryLimit()
		logHeapLimit(logger, heapLimitTypeGOMEMLIMIT, uint64(limit))
		return float64(limit)
	}

	limit, err := containerMemoryLimit()
	if err != nil || limit == 0 {
		level.Warn(logger).Log("msg", "resource monitor could not read the container memory limit, heap-based rejection and eviction are disabled", "type", heapLimitTypeContainer, "err", err)
		return 0
	}

	logHeapLimit(logger, heapLimitTypeContainer, limit)
	return float64(limit)
}

func logHeapLimit(logger log.Logger, limitType string, bytes uint64) {
	level.Info(logger).Log("msg", "resource monitor heap limit", "type", limitType, "bytes", bytes)
}

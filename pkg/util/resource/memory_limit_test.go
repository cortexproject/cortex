package resource

import (
	"bytes"
	"errors"
	"testing"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
)

func TestHeapLimit(t *testing.T) {
	const (
		goLimitBytes        = int64(50 << 30)
		containerLimitBytes = uint64(60_000_000_000)
	)

	tests := map[string]struct {
		useContainerLimit bool
		containerLimit    uint64
		containerErr      error
		expected          float64
	}{
		"gomemlimit by default": {
			useContainerLimit: false,
			containerLimit:    containerLimitBytes,
			expected:          float64(goLimitBytes),
		},
		"container limit": {
			useContainerLimit: true,
			containerLimit:    containerLimitBytes,
			expected:          float64(containerLimitBytes),
		},
		"container without a memory limit disables heap utilization": {
			useContainerLimit: true,
			containerErr:      memlimit.ErrNoLimit,
			expected:          0,
		},
		"process not in a cgroup disables heap utilization": {
			useContainerLimit: true,
			containerErr:      memlimit.ErrNoCgroup,
			expected:          0,
		},
		"unreadable cgroup disables heap utilization": {
			useContainerLimit: true,
			containerErr:      errors.New("permission denied"),
			expected:          0,
		},
		"zero container limit disables heap utilization": {
			useContainerLimit: true,
			containerLimit:    0,
			expected:          0,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			origContainer, origGo := containerMemoryLimit, goMemoryLimit
			t.Cleanup(func() { containerMemoryLimit, goMemoryLimit = origContainer, origGo })

			containerMemoryLimit = func() (uint64, error) { return tc.containerLimit, tc.containerErr }
			goMemoryLimit = func() int64 { return goLimitBytes }

			require.Equal(t, tc.expected, HeapLimit(tc.useContainerLimit, log.NewNopLogger()))
		})
	}
}

// A heap limit of 0 is what HeapLimit returns when the container limit is missing. The monitor
// must then report 0 heap utilization, so no heap threshold can trigger.
func TestMonitor_ZeroHeapLimitReportsNoUtilization(t *testing.T) {
	const heapBytes = float64(40 << 30)

	m := &Monitor{containerLimit: map[Type]float64{Heap: 0}, utilization: map[Type]float64{}}
	m.storeHeapUtilization(heapBytes)
	require.Equal(t, float64(0), m.GetHeapUtilization())

	m.containerLimit[Heap] = heapBytes * 2
	m.storeHeapUtilization(heapBytes)
	require.Equal(t, 0.5, m.GetHeapUtilization())
}

func TestHeapLimit_LogsTypeAndBytes(t *testing.T) {
	origContainer, origGo := containerMemoryLimit, goMemoryLimit
	t.Cleanup(func() { containerMemoryLimit, goMemoryLimit = origContainer, origGo })
	goMemoryLimit = func() int64 { return 1000 }
	containerMemoryLimit = func() (uint64, error) { return 2000, nil }

	for useContainerLimit, expected := range map[bool]string{
		false: "type=gomemlimit bytes=1000",
		true:  "type=container bytes=2000",
	} {
		var buf bytes.Buffer
		HeapLimit(useContainerLimit, log.NewLogfmtLogger(&buf))
		require.Contains(t, buf.String(), `msg="resource monitor heap limit" `+expected)
	}
}

// The warning is how an operator learns that heap-based rejection and eviction are off.
func TestHeapLimit_LogsWarningWhenContainerLimitIsUnreadable(t *testing.T) {
	origContainer, origGo := containerMemoryLimit, goMemoryLimit
	t.Cleanup(func() { containerMemoryLimit, goMemoryLimit = origContainer, origGo })
	goMemoryLimit = func() int64 { return 1000 }
	containerMemoryLimit = func() (uint64, error) { return 0, errors.New("permission denied") }

	var buf bytes.Buffer
	require.Equal(t, float64(0), HeapLimit(true, log.NewLogfmtLogger(&buf)))
	require.Contains(t, buf.String(), `level=warn msg="resource monitor could not read the container memory limit, heap-based rejection and eviction are disabled" type=container err="permission denied"`)
}

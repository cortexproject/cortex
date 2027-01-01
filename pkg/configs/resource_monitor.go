package configs

import (
	"flag"
	"fmt"
	"time"

	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/resource"
)

const (
	// HeapLimitGOMEMLIMIT divides heap usage by the Go soft memory limit (GOMEMLIMIT).
	HeapLimitGOMEMLIMIT = "gomemlimit"
	// HeapLimitContainer divides heap usage by the container memory limit read from cgroups.
	HeapLimitContainer = "container"
)

type ResourceMonitor struct {
	Resources       flagext.StringSliceCSV `yaml:"resources"`
	Interval        time.Duration          `yaml:"interval"`
	CPURateInterval time.Duration          `yaml:"cpu_rate_interval"`
	HeapLimit       string                 `yaml:"heap_limit"`
}

func (cfg *ResourceMonitor) RegisterFlags(f *flag.FlagSet) {
	cfg.Resources = []string{}

	f.Var(&cfg.Resources, "resource-monitor.resources", "Comma-separated list of resources to monitor. "+
		"Supported values are cpu and heap, which tracks metrics from github.com/prometheus/procfs and runtime/metrics "+
		"that are close estimates. Empty string to disable.")
	f.DurationVar(&cfg.Interval, "resource-monitor.interval", 100*time.Millisecond, "Update interval of resource monitor. Must be greater than 0.")
	f.DurationVar(&cfg.CPURateInterval, "resource-monitor.cpu-rate-interval", time.Minute, "Interval to calculate average CPU rate. Must be greater than resource monitor interval.")
	f.StringVar(&cfg.HeapLimit, "resource-monitor.heap-limit", HeapLimitGOMEMLIMIT, "The memory limit that heap utilization is divided by. "+
		"Supported values are gomemlimit (the Go soft memory limit, GOMEMLIMIT) and container (the container memory limit read from cgroups). "+
		"With container, heap utilization thresholds are a fraction of the container memory limit, independent of GOMEMLIMIT. If the container memory limit cannot be read, a warning is logged and heap-based rejection and eviction are disabled.")
}

func (cfg *ResourceMonitor) Validate() error {
	for _, r := range cfg.Resources {
		switch resource.Type(r) {
		case resource.CPU, resource.Heap:
		default:
			if len(r) > 0 {
				return fmt.Errorf("unsupported resource type to monitor: %s", r)
			}
		}
	}

	if cfg.Interval <= 0 {
		return fmt.Errorf("resource monitor interval must be greater than zero")
	}

	if cfg.CPURateInterval < cfg.Interval {
		return fmt.Errorf("resource monitor cpu rate interval cannot be smaller than resource monitor interval")
	}

	switch cfg.HeapLimit {
	// An empty value keeps configs built in code without RegisterFlags on the GOMEMLIMIT behaviour.
	case "", HeapLimitGOMEMLIMIT, HeapLimitContainer:
	default:
		return fmt.Errorf("unsupported resource monitor heap limit: %q (supported: %s, %s)", cfg.HeapLimit, HeapLimitGOMEMLIMIT, HeapLimitContainer)
	}

	return nil
}

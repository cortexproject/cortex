package cortex

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"gopkg.in/yaml.v2"

	"github.com/cortexproject/cortex/pkg/ingester"
	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/runtimeconfig"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

var (
	errMultipleDocuments    = errors.New("the provided runtime configuration contains multiple documents")
	tenantLimitCheckTargets = []string{All, Distributor, Querier, Ruler}
)

// avoid circular imports
type RuntimeConfigValues = runtimeconfig.RuntimeConfigValues

// runtimeConfigTenantLimits provides per-tenant limit overrides based on a runtimeconfig.Manager
// that reads limits from a configuration file on disk and periodically reloads them.
type runtimeConfigTenantLimits struct {
	manager *runtimeconfig.Manager
}

// newTenantLimits creates a new validation.TenantLimits that loads per-tenant limit overrides from
// a runtimeconfig.Manager
func newTenantLimits(manager *runtimeconfig.Manager) validation.TenantLimits {
	return &runtimeConfigTenantLimits{
		manager: manager,
	}
}

func (l *runtimeConfigTenantLimits) ByUserID(userID string) *validation.Limits {
	return l.AllByUserID()[userID]
}

func (l *runtimeConfigTenantLimits) AllByUserID() map[string]*validation.Limits {
	cfg, ok := l.manager.GetConfig().(*RuntimeConfigValues)
	if cfg != nil && ok {
		return cfg.TenantLimits
	}

	return nil
}

type runtimeConfigLoader struct {
	cfg Config
}

func (l runtimeConfigLoader) load(r io.Reader) (any, error) {
	var overrides = &RuntimeConfigValues{}

	// The raw bytes are only needed to layer tenant overrides on top of the default tenant.
	var data []byte
	defaultTenantID := l.cfg.RuntimeConfig.DefaultTenantID
	if defaultTenantID != "" {
		var err error
		if data, err = readAllExact(r); err != nil {
			return nil, err
		}
		r = bytes.NewReader(data)
	}

	decoder := yaml.NewDecoder(r)
	decoder.SetStrict(true)

	// Decode the first document. An empty document (EOF) is OK.
	if err := decoder.Decode(&overrides); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}

	// Ensure the provided YAML config is not composed of multiple documents,
	if err := decoder.Decode(&RuntimeConfigValues{}); !errors.Is(err, io.EOF) {
		return nil, errMultipleDocuments
	}

	if err := layerOnDefaultTenant(data, overrides, defaultTenantID); err != nil {
		return nil, err
	}

	targetStr := l.cfg.Target.String()
	for _, target := range tenantLimitCheckTargets {
		if strings.Contains(targetStr, target) {
			// only check if target is `all`, `distributor`, "querier", and "ruler"
			// refer to https://github.com/cortexproject/cortex/issues/6741#issuecomment-3067244929
			if overrides != nil {
				for userID, ul := range overrides.TenantLimits {
					if err := ul.Validate(l.cfg.NameValidationScheme, l.cfg.Distributor.ShardByAllLabels, l.cfg.Ingester.ActiveSeriesMetricsEnabled, l.cfg.Distributor.HATrackerConfig.UpdateTimeout, l.cfg.Distributor.HATrackerConfig.UpdateTimeoutJitterMax); err != nil {
						return nil, err
					}
					if err := ul.ValidateQueryLimits(userID); err != nil {
						return nil, err
					}
				}
			}
		}
	}

	return overrides, nil
}

// readAllExact reads r fully. When r reports its remaining length, as the
// *bytes.Reader passed by the runtime config manager does, it allocates the
// buffer once with the exact size instead of growing it like io.ReadAll.
func readAllExact(r io.Reader) ([]byte, error) {
	lr, ok := r.(interface{ Len() int })
	if !ok {
		return io.ReadAll(r)
	}
	data := make([]byte, lr.Len())
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	return data, nil
}

// layerOnDefaultTenant re-decodes every per-tenant override on top of the
// default tenant's limits, so that a field a tenant does not set falls back to
// the default tenant's value before the CLI flag default. The first decoding
// pass starts every tenant from the CLI flag defaults, which loses which fields
// were set explicitly, so the raw YAML of each tenant is decoded again here.
// It is a no-op when the default tenant ID is empty or has no entry.
func layerOnDefaultTenant(data []byte, overrides *RuntimeConfigValues, defaultTenantID string) error {
	if defaultTenantID == "" || overrides == nil {
		return nil
	}
	defaultLimits := overrides.TenantLimits[defaultTenantID]
	if defaultLimits == nil {
		return nil
	}

	// The document was already decoded strictly, so other top-level fields can be ignored here.
	// Use plain maps rather than yaml.MapSlice: yaml.v2 drops "<<" merge keys when decoding
	// into a MapSlice, which would lose fields shared through YAML anchors.
	var raw struct {
		Overrides map[string]map[string]any `yaml:"overrides"`
	}
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return err
	}

	for userID, tenantYAML := range raw.Overrides {
		if userID == defaultTenantID || overrides.TenantLimits[userID] == nil {
			// A nil entry has no override, so the default tenant already applies to it at lookup time.
			continue
		}
		tenantData, err := yaml.Marshal(tenantYAML)
		if err != nil {
			return err
		}
		layered, err := validation.UnmarshalLimitsYAMLWithBase(tenantData, defaultLimits)
		if err != nil {
			return fmt.Errorf("failed to apply default tenant %q limits to tenant %q: %w", defaultTenantID, userID, err)
		}
		overrides.TenantLimits[userID] = layered
	}
	return nil
}

func multiClientRuntimeConfigChannel(manager *runtimeconfig.Manager) func() <-chan kv.MultiRuntimeConfig {
	if manager == nil {
		return nil
	}
	// returns function that can be used in MultiConfig.ConfigProvider
	return func() <-chan kv.MultiRuntimeConfig {
		outCh := make(chan kv.MultiRuntimeConfig, 1)

		// push initial config to the channel
		val := manager.GetConfig()
		if cfg, ok := val.(*RuntimeConfigValues); ok && cfg != nil {
			outCh <- cfg.Multi
		}

		ch := manager.CreateListenerChannel(1)
		go func() {
			for val := range ch {
				if cfg, ok := val.(*RuntimeConfigValues); ok && cfg != nil {
					outCh <- cfg.Multi
				}
			}
		}()

		return outCh
	}
}

func ingesterInstanceLimits(manager *runtimeconfig.Manager) func() *ingester.InstanceLimits {
	if manager == nil {
		return nil
	}

	return func() *ingester.InstanceLimits {
		val := manager.GetConfig()
		if cfg, ok := val.(*RuntimeConfigValues); ok && cfg != nil {
			return cfg.IngesterLimits
		}
		return nil
	}
}

func runtimeConfigHandler(runtimeCfgManager *runtimeconfig.Manager, defaultLimits validation.Limits) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cfg, ok := runtimeCfgManager.GetConfig().(*RuntimeConfigValues)
		if !ok || cfg == nil {
			util.WriteTextResponse(w, "runtime config file doesn't exist")
			return
		}

		var output any
		switch r.URL.Query().Get("mode") {
		case "diff":
			// Default runtime config is just empty struct, but to make diff work,
			// we set defaultLimits for every tenant that exists in runtime config.
			defaultCfg := RuntimeConfigValues{
				TenantLimits: map[string]*validation.Limits{}}
			for k, v := range cfg.TenantLimits {
				if v != nil {
					defaultCfg.TenantLimits[k] = &defaultLimits
				}
			}

			cfgYaml, err := util.YAMLMarshalUnmarshal(cfg)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			defaultCfgYaml, err := util.YAMLMarshalUnmarshal(defaultCfg)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			output, err = util.DiffConfig(defaultCfgYaml, cfgYaml)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

		default:
			output = cfg
		}
		util.WriteYAMLResponse(w, output)
	}
}

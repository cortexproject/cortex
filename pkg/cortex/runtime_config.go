package cortex

import (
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

	defaultTenantID := l.cfg.RuntimeConfig.DefaultTenantID

	decoder := yaml.NewDecoder(r)
	decoder.SetStrict(true)

	// Decode the first document. An empty document (EOF) is OK.
	var doc any = &overrides
	withDefault := &runtimeConfigWithDefaultTenant{values: overrides, defaultTenantID: defaultTenantID}
	if defaultTenantID != "" {
		doc = withDefault
	}
	if err := decoder.Decode(doc); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if defaultTenantID != "" && !withDefault.decoded {
		// A null or empty document leaves the config unset, as it does without a default tenant.
		overrides = nil
	}

	// Ensure the provided YAML config is not composed of multiple documents,
	if err := decoder.Decode(&RuntimeConfigValues{}); !errors.Is(err, io.EOF) {
		return nil, errMultipleDocuments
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

// runtimeConfigWithDefaultTenant decodes a runtime config document and layers
// every per-tenant override on top of the default tenant, so that a field a
// tenant does not set falls back to the default tenant's value before the CLI
// flag default. Each tenant is decoded a second time from the same parsed YAML
// node, starting from the default tenant's limits, so the text is parsed once
// and every field type keeps the decoding behavior of Limits.UnmarshalYAML.
type runtimeConfigWithDefaultTenant struct {
	values          *RuntimeConfigValues
	defaultTenantID string
	decoded         bool
}

func (c *runtimeConfigWithDefaultTenant) UnmarshalYAML(unmarshal func(any) error) error {
	if err := unmarshal(c.values); err != nil {
		return err
	}
	c.decoded = true

	defaultLimits := c.values.TenantLimits[c.defaultTenantID]
	if defaultLimits == nil {
		return nil
	}

	var nodes struct {
		Overrides map[string]*tenantOverrideNode `yaml:"overrides"`
		// Other top-level fields, kept only so the strict decoder accepts them.
		Others map[string]ignoredNode `yaml:",inline"`
	}
	if err := unmarshal(&nodes); err != nil {
		return err
	}

	for userID, node := range nodes.Overrides {
		if userID == c.defaultTenantID || node == nil || c.values.TenantLimits[userID] == nil {
			// A nil entry has no override, so the default tenant already applies to it at lookup time.
			continue
		}
		layered, err := validation.UnmarshalLimitsWithBase(node.unmarshal, defaultLimits)
		if err != nil {
			return fmt.Errorf("failed to apply default tenant %q limits to tenant %q: %w", c.defaultTenantID, userID, err)
		}
		c.values.TenantLimits[userID] = layered
	}
	return nil
}

// tenantOverrideNode keeps the callback that decodes one tenant's override, so
// it can be decoded again from the same parsed node while the document is decoded.
type tenantOverrideNode struct {
	unmarshal func(any) error
}

func (n *tenantOverrideNode) UnmarshalYAML(unmarshal func(any) error) error {
	n.unmarshal = unmarshal
	return nil
}

// ignoredNode accepts any YAML node without decoding it.
type ignoredNode struct{}

func (ignoredNode) UnmarshalYAML(func(any) error) error { return nil }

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

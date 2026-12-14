package cortex

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/distributor"
	"github.com/cortexproject/cortex/pkg/ingester"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

func TestLoadRuntimeConfig_ShouldNoPanicWhenNull(t *testing.T) {
	yamlFile := strings.NewReader(`
null
`)

	loader := runtimeConfigLoader{cfg: Config{Target: []string{All}}}
	_, err := loader.load(yamlFile)
	require.NoError(t, err)
}

// Given limits are usually loaded via a config file, and that
// a configmap is limited to 1MB, we need to minimise the limits file.
// One way to do it is via YAML anchors.
func TestLoadRuntimeConfig_ShouldLoadAnchoredYAML(t *testing.T) {
	yamlFile := strings.NewReader(`
overrides:
  '1234': &id001
    ingestion_burst_size: 15000
    ingestion_rate: 1500
    max_global_series_per_metric: 7000
    max_global_series_per_user: 15000
    max_series_per_metric: 0
    max_series_per_user: 0
    ruler_max_rule_groups_per_tenant: 20
    ruler_max_rules_per_rule_group: 20
  '1235': *id001
  '1236': *id001
`)
	loader := runtimeConfigLoader{cfg: Config{Distributor: distributor.Config{ShardByAllLabels: true}}}
	runtimeCfg, err := loader.load(yamlFile)
	require.NoError(t, err)

	limits := validation.Limits{
		IngestionRate:               1500,
		IngestionBurstSize:          15000,
		MaxGlobalSeriesPerUser:      15000,
		MaxGlobalSeriesPerMetric:    7000,
		RulerMaxRulesPerRuleGroup:   20,
		RulerMaxRuleGroupsPerTenant: 20,
	}

	loadedLimits := runtimeCfg.(*RuntimeConfigValues).TenantLimits
	require.Equal(t, 3, len(loadedLimits))
	require.Equal(t, limits, *loadedLimits["1234"])
	require.Equal(t, limits, *loadedLimits["1235"])
	require.Equal(t, limits, *loadedLimits["1236"])
}

func TestLoadRuntimeConfig_ShouldLoadEmptyFile(t *testing.T) {
	yamlFile := strings.NewReader(`
# This is an empty YAML.
`)
	actual, err := runtimeConfigLoader{}.load(yamlFile)
	require.NoError(t, err)
	assert.Equal(t, &RuntimeConfigValues{}, actual)
}

func TestLoadRuntimeConfig_MissingPointerFieldsAreNil(t *testing.T) {
	yamlFile := strings.NewReader(`
# This is an empty YAML.
`)
	actual, err := runtimeConfigLoader{}.load(yamlFile)
	require.NoError(t, err)

	actualCfg, ok := actual.(*RuntimeConfigValues)
	require.Truef(t, ok, "expected to be able to cast %+v to RuntimeConfigValues", actual)

	// Ensure that when settings are omitted, the pointers are nil. See #4228
	assert.Nil(t, actualCfg.IngesterLimits)
}

func TestLoadRuntimeConfig_ShouldReturnErrorOnMultipleDocumentsInTheConfig(t *testing.T) {
	cases := []string{
		`
---
---
`, `
---
overrides:
  '1234':
    ingestion_burst_size: 123
---
overrides:
  '1234':
    ingestion_burst_size: 123
`, `
---
# This is an empty YAML.
---
overrides:
  '1234':
    ingestion_burst_size: 123
`, `
---
overrides:
  '1234':
    ingestion_burst_size: 123
---
# This is an empty YAML.
`,
	}

	for _, tc := range cases {
		actual, err := runtimeConfigLoader{}.load(strings.NewReader(tc))
		assert.Equal(t, errMultipleDocuments, err)
		assert.Nil(t, actual)
	}
}

func TestLoad_ShouldNotErrorWithCertainTarget(t *testing.T) {

	tests := []struct {
		desc             string
		target           []string
		shardByAllLabels bool
		isErr            bool
	}{
		{
			desc:             "all",
			target:           []string{All},
			shardByAllLabels: true,
		},
		{
			desc:             "all, shardByAllLabels:false",
			target:           []string{All},
			shardByAllLabels: false,
			isErr:            true,
		},
		{
			desc:             "distributor",
			target:           []string{Distributor},
			shardByAllLabels: true,
		},
		{
			desc:             "distributor, shardByAllLabels:false",
			target:           []string{Distributor},
			shardByAllLabels: false,
			isErr:            true,
		},
		{
			desc:             "querier",
			target:           []string{Querier},
			shardByAllLabels: true,
		},
		{
			desc:             "querier, shardByAllLabels:false",
			target:           []string{Querier},
			shardByAllLabels: false,
			isErr:            true,
		},
		{
			desc:             "ruler",
			target:           []string{Ruler},
			shardByAllLabels: true,
		},
		{
			desc:             "ruler, shardByAllLabels:false",
			target:           []string{Ruler},
			shardByAllLabels: false,
			isErr:            true,
		},
		{
			desc:   "ingester",
			target: []string{Ingester},
		},
		{
			desc:   "query frontend",
			target: []string{QueryFrontend},
		},
		{
			desc:   "alertmanager",
			target: []string{AlertManager},
		},
		{
			desc:   "store gateway",
			target: []string{StoreGateway},
		},
		{
			desc:   "compactor",
			target: []string{Compactor},
		},
		{
			desc:   "overrides exporter",
			target: []string{OverridesExporter},
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			yamlFile := strings.NewReader(`
overrides:
  'user-1':
    max_global_series_per_user: 15000
`)

			loader := runtimeConfigLoader{
				cfg: Config{
					Target:      tc.target,
					Distributor: distributor.Config{ShardByAllLabels: tc.shardByAllLabels},
					Ingester:    ingester.Config{ActiveSeriesMetricsEnabled: true},
				}}

			_, err := loader.load(yamlFile)
			if tc.isErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestLoadRuntimeConfig_DefaultTenantLayering(t *testing.T) {
	const defaultTenantID = "__default__"

	cliDefaults := validation.Limits{}
	flagext.DefaultValues(&cliDefaults)
	cliDefaults.IngestionRate = 10000
	cliDefaults.MaxGlobalSeriesPerUser = 100000
	cliDefaults.MaxLabelNamesPerSeries = 30
	validation.SetDefaultLimitsForYAMLUnmarshalling(cliDefaults)
	t.Cleanup(func() { validation.SetDefaultLimitsForYAMLUnmarshalling(validation.Limits{}) })

	const runtimeConfig = `
overrides:
  __default__:
    max_global_series_per_user: 200000
    ingestion_rate: 25000
    alertmanager_notification_rate_limit_per_integration:
      email: 5
  real_tenant_123:
    max_global_series_per_user: 2000000
  explicit_tenant:
    ingestion_rate: 0
    alertmanager_notification_rate_limit_per_integration:
      slack: 7
  empty_tenant: {}
  null_tenant:
  anchor_base: &anchor_base
    max_global_series_per_user: 7
  anchored_tenant:
    <<: *anchor_base
    ingestion_burst_size: 3
`

	load := func(t *testing.T, tenantID string) *RuntimeConfigValues {
		cfg := Config{Distributor: distributor.Config{ShardByAllLabels: true}}
		cfg.RuntimeConfig.DefaultTenantID = tenantID
		actual, err := runtimeConfigLoader{cfg: cfg}.load(strings.NewReader(runtimeConfig))
		require.NoError(t, err)
		return actual.(*RuntimeConfigValues)
	}

	t.Run("tenant inherits unset fields from the default tenant", func(t *testing.T) {
		limits := load(t, defaultTenantID).TenantLimits

		tenant := limits["real_tenant_123"]
		require.NotNil(t, tenant)
		assert.Equal(t, 2000000, tenant.MaxGlobalSeriesPerUser)
		assert.Equal(t, float64(25000), tenant.IngestionRate)
		assert.Equal(t, 30, tenant.MaxLabelNamesPerSeries)
		assert.Equal(t, validation.NotificationRateLimitMap{"email": 5}, tenant.NotificationRateLimitPerIntegration)
	})

	t.Run("explicitly set fields win over the default tenant, including zero", func(t *testing.T) {
		limits := load(t, defaultTenantID).TenantLimits

		tenant := limits["explicit_tenant"]
		require.NotNil(t, tenant)
		assert.Equal(t, float64(0), tenant.IngestionRate)
		assert.Equal(t, 200000, tenant.MaxGlobalSeriesPerUser)
		// Map entries merge with the default tenant's map, as they already do with the CLI defaults.
		assert.Equal(t, validation.NotificationRateLimitMap{"email": 5, "slack": 7}, tenant.NotificationRateLimitPerIntegration)
		// The tenant's map must not alias the default tenant's map.
		assert.Equal(t, validation.NotificationRateLimitMap{"email": 5}, limits[defaultTenantID].NotificationRateLimitPerIntegration)
	})

	t.Run("empty tenant entry gets all default tenant values", func(t *testing.T) {
		tenant := load(t, defaultTenantID).TenantLimits["empty_tenant"]
		require.NotNil(t, tenant)
		assert.Equal(t, float64(25000), tenant.IngestionRate)
		assert.Equal(t, 200000, tenant.MaxGlobalSeriesPerUser)
	})

	t.Run("fields shared through YAML merge keys are kept", func(t *testing.T) {
		tenant := load(t, defaultTenantID).TenantLimits["anchored_tenant"]
		require.NotNil(t, tenant)
		assert.Equal(t, 7, tenant.MaxGlobalSeriesPerUser)
		assert.Equal(t, 3, tenant.IngestionBurstSize)
		assert.Equal(t, float64(25000), tenant.IngestionRate)
	})

	t.Run("default tenant itself starts from the CLI defaults", func(t *testing.T) {
		tenant := load(t, defaultTenantID).TenantLimits[defaultTenantID]
		require.NotNil(t, tenant)
		assert.Equal(t, float64(25000), tenant.IngestionRate)
		assert.Equal(t, 30, tenant.MaxLabelNamesPerSeries)
	})

	t.Run("overrides resolve every tenant through the default tenant", func(t *testing.T) {
		limits := load(t, defaultTenantID).TenantLimits
		ov := validation.NewOverridesWithDefaultTenantID(cliDefaults, staticTenantLimits(limits), defaultTenantID)

		assert.Equal(t, float64(25000), ov.IngestionRate("real_tenant_123"))
		assert.Equal(t, 2000000, ov.MaxGlobalSeriesPerUser("real_tenant_123"))
		assert.Equal(t, float64(25000), ov.IngestionRate("null_tenant"))
		assert.Equal(t, float64(25000), ov.IngestionRate("tenant_without_entry"))
		assert.Equal(t, 30, ov.MaxLabelNamesPerSeries("tenant_without_entry"))
	})

	t.Run("feature disabled keeps CLI defaults for unset fields", func(t *testing.T) {
		tenant := load(t, "").TenantLimits["real_tenant_123"]
		require.NotNil(t, tenant)
		assert.Equal(t, 2000000, tenant.MaxGlobalSeriesPerUser)
		assert.Equal(t, float64(10000), tenant.IngestionRate)
	})

	t.Run("default tenant without an entry keeps CLI defaults for unset fields", func(t *testing.T) {
		tenant := load(t, "missing_default").TenantLimits["real_tenant_123"]
		require.NotNil(t, tenant)
		assert.Equal(t, float64(10000), tenant.IngestionRate)
	})
}

type staticTenantLimits map[string]*validation.Limits

func (s staticTenantLimits) ByUserID(userID string) *validation.Limits { return s[userID] }

func (s staticTenantLimits) AllByUserID() map[string]*validation.Limits { return s }

func TestReadAllExact(t *testing.T) {
	const content = "overrides:\n  user-1:\n    ingestion_rate: 1\n"

	data, err := readAllExact(bytes.NewReader([]byte(content)))
	require.NoError(t, err)
	assert.Equal(t, content, string(data))
	assert.Equal(t, len(content), cap(data))

	// A reader that does not report its length falls back to io.ReadAll.
	data, err = readAllExact(io.LimitReader(strings.NewReader(content), int64(len(content))))
	require.NoError(t, err)
	assert.Equal(t, content, string(data))
}

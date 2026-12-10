package kv

import (
	"context"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// instanceStore records the reads of one instance.
type instanceStore struct {
	Client
	instanceReads [][2]string
}

func (s *instanceStore) GetInstance(_ context.Context, key, instanceID string) (any, error) {
	s.instanceReads = append(s.instanceReads, [2]string{key, instanceID})
	return "one instance", nil
}

// The layers that NewClient adds around a multi store with a prefix and metrics
// pass the read of one instance on to the store.
func TestGetInstance_Wrappers(t *testing.T) {
	store := &instanceStore{}
	multi := NewMultiClient(MultiConfig{}, []kvclient{{client: store, name: "primary"}}, log.NewNopLogger(), nil)
	client := newMetricsClient("multi", PrefixClient(multi, "ingester/"), prometheus.NewRegistry())

	value, err := client.GetInstance(context.Background(), "ring", "ing-a")

	require.NoError(t, err)
	require.Equal(t, "one instance", value)
	require.Equal(t, [][2]string{{"ingester/ring", "ing-a"}}, store.instanceReads)
}

package kv

import (
	"context"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// wholeValueStore is a Client that can read the whole value only.
type wholeValueStore struct {
	Client
	getKeys []string
}

func (s *wholeValueStore) Get(_ context.Context, key string) (any, error) {
	s.getKeys = append(s.getKeys, key)
	return "whole value", nil
}

func (s *wholeValueStore) LastUpdateTime(string) time.Time { return time.Unix(100, 0) }

// instanceStore can also read one instance of the value.
type instanceStore struct {
	wholeValueStore
	instanceReads [][2]string
}

func (s *instanceStore) GetInstance(_ context.Context, key, instanceID string) (any, time.Time, error) {
	s.instanceReads = append(s.instanceReads, [2]string{key, instanceID})
	return "one instance", time.Unix(200, 0), nil
}

func TestGetInstance(t *testing.T) {
	// The layers that NewClient adds around a multi store with a prefix and metrics.
	wrap := func(store Client) Client {
		multi := NewMultiClient(MultiConfig{}, []kvclient{{client: store, name: "primary"}}, log.NewNopLogger(), nil)
		return newMetricsClient("multi", PrefixClient(multi, "ingester/"), prometheus.NewRegistry())
	}

	t.Run("a store that reads one instance is asked for that instance", func(t *testing.T) {
		store := &instanceStore{}

		value, at, err := GetInstance(context.Background(), wrap(store), "ring", "ing-a")

		require.NoError(t, err)
		require.Equal(t, "one instance", value)
		require.Equal(t, time.Unix(200, 0), at)
		require.Equal(t, [][2]string{{"ingester/ring", "ing-a"}}, store.instanceReads)
		require.Empty(t, store.getKeys)
	})

	t.Run("a store that cannot read one instance reads the whole value", func(t *testing.T) {
		store := &wholeValueStore{}

		value, at, err := GetInstance(context.Background(), wrap(store), "ring", "ing-a")

		require.NoError(t, err)
		require.Equal(t, "whole value", value)
		require.Equal(t, time.Unix(100, 0), at)
		require.Equal(t, []string{"ingester/ring"}, store.getKeys)
	})
}

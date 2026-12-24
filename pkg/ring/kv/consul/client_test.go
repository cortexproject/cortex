package consul

import (
	"context"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	consul "github.com/hashicorp/consul/api"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/integration/ca"
	"github.com/cortexproject/cortex/pkg/ring/kv/codec"
	"github.com/cortexproject/cortex/pkg/util/backoff"
	"github.com/cortexproject/cortex/pkg/util/tls"
)

func writeValuesToKV(t *testing.T, client *Client, key string, start, end int, sleep time.Duration) <-chan struct{} {
	t.Helper()

	ch := make(chan struct{})
	go func() {
		defer close(ch)
		for i := start; i <= end; i++ {
			t.Log("ts", time.Now(), "msg", "writing value", "val", i)
			_, _ = client.kv.Put(&consul.KVPair{Key: key, Value: fmt.Appendf(nil, "%d", i)}, nil)
			time.Sleep(sleep)
		}
	}()
	return ch
}

func TestGetConsulConfig(t *testing.T) {
	testCADir := t.TempDir()

	serverCA := ca.New("Consul Server CA")
	caCertFile := filepath.Join(testCADir, "ca.crt")
	require.NoError(t, serverCA.WriteCACertificate(caCertFile))

	serverCertFile := filepath.Join(testCADir, "server.crt")
	serverKeyFile := filepath.Join(testCADir, "server.key")
	require.NoError(t, serverCA.WriteCertificate(
		&x509.Certificate{
			Subject:     pkix.Name{CommonName: "server"},
			DNSNames:    []string{"localhost"},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		},
		serverCertFile,
		serverKeyFile,
	))

	clientCA := ca.New("Consul Client CA")
	clientCACertFile := filepath.Join(testCADir, "client.crt")
	require.NoError(t, clientCA.WriteCACertificate(clientCACertFile))

	tests := []struct {
		name string
		cfg  Config
	}{
		{
			name: "tls config validation should return no error (skip verify: true)",
			cfg: Config{
				Host:      "localhost:8501",
				EnableTLS: true,
				TLS: tls.ClientConfig{
					CertPath:           serverCertFile,
					KeyPath:            serverKeyFile,
					CAPath:             clientCACertFile,
					ServerName:         "testServer",
					InsecureSkipVerify: true,
				},
			},
		},
		{
			name: "tls config validation should return no error (skip verify: false)",
			cfg: Config{
				Host:      "localhost:8501",
				EnableTLS: true,
				TLS: tls.ClientConfig{
					CertPath:           serverCertFile,
					KeyPath:            serverKeyFile,
					CAPath:             clientCACertFile,
					ServerName:         "testServer",
					InsecureSkipVerify: false,
				},
			},
		},
		{
			name: "no tls config should return no error",
			cfg: Config{
				Host:      "localhost:8500",
				EnableTLS: false,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := getConsulConfig(test.cfg)
			require.NoError(t, err)
		})
	}

}

func TestWatchKeyWithRateLimit(t *testing.T) {
	c, closer := NewInMemoryClientWithConfig(codec.String{}, Config{
		WatchKeyRateLimit: 5.0,
		WatchKeyBurstSize: 1,
	}, testLogger{}, prometheus.NewPedanticRegistry())
	t.Cleanup(func() {
		assert.NoError(t, closer.Close())
	})

	const key = "test"
	const max = 100

	ch := writeValuesToKV(t, c, key, 0, max, 10*time.Millisecond)

	observed := observeValueForSomeTime(t, c, key, 1200*time.Millisecond) // little over 1 second

	// wait until updater finishes
	<-ch

	if testing.Verbose() {
		t.Log(observed)
	}
	// Let's see how many updates we have observed. Given the rate limit and our observing time, it should be 6
	// We should also have seen one of the later values, as we're observing for longer than a second, so rate limit should allow
	// us to see it.
	if len(observed) < 5 || len(observed) > 10 {
		t.Error("Expected ~6 observed values, got", observed)
	}
	last := observed[len(observed)-1]
	n, _ := strconv.Atoi(last)
	if n < max/2 {
		t.Error("Expected to see high last observed value, got", observed)
	}
}

func TestWatchKeyNoRateLimit(t *testing.T) {
	c, closer := NewInMemoryClientWithConfig(codec.String{}, Config{
		WatchKeyRateLimit: 0,
	}, testLogger{}, prometheus.NewPedanticRegistry())
	t.Cleanup(func() {
		assert.NoError(t, closer.Close())
	})

	const key = "test"
	const max = 100

	ch := writeValuesToKV(t, c, key, 0, max, time.Millisecond)
	observed := observeValueForSomeTime(t, c, key, 500*time.Millisecond)

	// wait until updater finishes
	<-ch

	// With no limit, we should see most written values (we can lose some values if watching
	// code is busy while multiple new values are written)
	if len(observed) < 3*max/4 {
		t.Error("Expected at least 3/4 of all values, got", observed)
	}
}

func TestReset(t *testing.T) {
	c, closer := NewInMemoryClient(codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	t.Cleanup(func() {
		assert.NoError(t, closer.Close())
	})

	const key = "test"
	const max = 5

	ch := make(chan struct{})
	go func() {
		defer close(ch)
		for i := 0; i <= max; i++ {
			t.Log("ts", time.Now(), "msg", "writing value", "val", i)
			_, _ = c.kv.Put(&consul.KVPair{Key: key, Value: fmt.Appendf(nil, "%d", i)}, nil)
			if i == 1 {
				c.kv.(*mockKV).ResetIndex()
			}
			if i == 2 {
				c.kv.(*mockKV).ResetIndexForKey(key)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	observed := observeValueForSomeTime(t, c, key, 25*max*time.Millisecond)

	// wait until updater finishes
	<-ch

	// Let's see how many updates we have observed. Given the rate limit and our observing time, we should see all numeric values
	if testing.Verbose() {
		t.Log(observed)
	}
	if len(observed) < max {
		t.Error("Expected all values, got", observed)
	} else if observed[len(observed)-1] != fmt.Sprintf("%d", max) {
		t.Error("Expected to see last written value, got", observed)
	}
}

func observeValueForSomeTime(t *testing.T, client *Client, key string, timeout time.Duration) []string {
	t.Helper()

	observed := []string(nil)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	client.WatchKey(ctx, key, func(i any) bool {
		s, ok := i.(string)
		if !ok {
			return false
		}
		t.Log("ts", time.Now(), "msg", "observed value", "val", s)
		observed = append(observed, s)
		return true
	})
	return observed
}

func TestWatchKeyWithNoStartValue(t *testing.T) {
	c, closer := NewInMemoryClient(codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	t.Cleanup(func() {
		assert.NoError(t, closer.Close())
	})

	const key = "test"

	go func() {
		time.Sleep(100 * time.Millisecond)
		_, err := c.kv.Put(&consul.KVPair{Key: key, Value: []byte("start")}, nil)
		require.NoError(t, err)

		time.Sleep(100 * time.Millisecond)
		_, err = c.kv.Put(&consul.KVPair{Key: key, Value: []byte("end")}, nil)
		require.NoError(t, err)
	}()

	ctx, fn := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer fn()

	reported := 0
	c.WatchKey(ctx, key, func(i any) bool {
		reported++
		return reported != 2
	})

	// we should see both start and end values.
	require.Equal(t, 2, reported)
}

type testLogger struct {
}

func (l testLogger) Log(keyvals ...any) error {
	return nil
}

func TestCASBackoff(t *testing.T) {
	requests := make(chan time.Time, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- time.Now()
		http.Error(w, "unavailable", http.StatusTooManyRequests)
	}))
	defer server.Close()

	c, err := NewClient(Config{Host: server.URL, MaxCasRetries: 2}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = c.CAS(ctx, "test", func(any) (any, bool, error) {
		t.Fatal("callback called after failed read")
		return nil, false, nil
	})
	require.EqualError(t, err, "failed to CAS test")
	require.Len(t, requests, 2)
	first, second := <-requests, <-requests
	require.GreaterOrEqual(t, second.Sub(first), casBackoffConfig.MinBackoff)
}

// setCASBackoff overrides the CAS backoff for the duration of a test.
func setCASBackoff(t *testing.T, cfg backoff.Config) {
	t.Helper()
	orig := casBackoffConfig
	casBackoffConfig = cfg
	t.Cleanup(func() { casBackoffConfig = orig })
}

// casTestServer returns a fake Consul server whose reads always succeed and
// whose writes are answered by onWrite. It records the time of every write.
func casTestServer(t *testing.T, onWrite func(w http.ResponseWriter, n int)) (*httptest.Server, func() []time.Time) {
	t.Helper()
	var (
		mtx    sync.Mutex
		writes []time.Time
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]consul.KVPair{{Key: "test", Value: []byte("value"), ModifyIndex: 1}})
		case http.MethodPut:
			mtx.Lock()
			writes = append(writes, time.Now())
			n := len(writes)
			mtx.Unlock()
			onWrite(w, n)
		default:
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	return server, func() []time.Time {
		mtx.Lock()
		defer mtx.Unlock()
		return append([]time.Time(nil), writes...)
	}
}

func TestCASBackoffAfterFailedWrites(t *testing.T) {
	server, writes := casTestServer(t, func(w http.ResponseWriter, _ int) {
		http.Error(w, "unavailable", http.StatusTooManyRequests)
	})

	c, err := NewClient(Config{Host: server.URL, MaxCasRetries: 4}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	calls := 0
	err = c.CAS(ctx, "test", func(in any) (any, bool, error) {
		calls++
		require.Equal(t, "value", in)
		return "updated", false, nil
	})
	require.EqualError(t, err, "failed to CAS test")
	// Every read succeeds, so every attempt reaches the write.
	require.Equal(t, 4, calls)

	ts := writes()
	require.Len(t, ts, 4)
	// The backoff is not reset by the successful reads in between, so the
	// minimum delay between writes keeps doubling.
	minDelay := casBackoffConfig.MinBackoff
	for i := 1; i < len(ts); i++ {
		require.GreaterOrEqual(t, ts[i].Sub(ts[i-1]), minDelay, "delay before write %d", i+1)
		minDelay *= 2
	}
}

func TestCASBackoffContextCanceledDuringWait(t *testing.T) {
	// Make the wait long enough that returning early can only be explained
	// by the context cancellation.
	setCASBackoff(t, backoff.Config{MinBackoff: time.Minute, MaxBackoff: time.Minute})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unavailable", http.StatusTooManyRequests)
	}))
	defer server.Close()

	c, err := NewClient(Config{Host: server.URL}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)

	// Cancel shortly after the first read has failed, while CAS is waiting.
	go func() {
		for requests.Load() == 0 {
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err = c.CAS(ctx, "test", func(any) (any, bool, error) {
		t.Fatal("callback called after failed read")
		return nil, false, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), 10*time.Second)
	require.Equal(t, int32(1), requests.Load())
}

func TestCASMaxErrorAttempts(t *testing.T) {
	// Any error backoff would make the test exceed its deadline.
	setCASBackoff(t, backoff.Config{MinBackoff: time.Minute, MaxBackoff: time.Minute})

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unavailable", http.StatusTooManyRequests)
	}))
	defer server.Close()

	c, err := NewClient(Config{Host: server.URL, MaxCasRetries: 3}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = c.CAS(WithCASMaxErrorAttempts(ctx, 1), "test", func(any) (any, bool, error) {
		t.Fatal("callback called after failed read")
		return nil, false, nil
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "failed to CAS test:")
	require.Equal(t, int32(1), requests.Load())
}

func TestCASMaxErrorAttemptsAfterFailedWrite(t *testing.T) {
	// Any error backoff would make the test exceed its deadline.
	setCASBackoff(t, backoff.Config{MinBackoff: time.Minute, MaxBackoff: time.Minute})

	server, writes := casTestServer(t, func(w http.ResponseWriter, _ int) {
		http.Error(w, "unavailable", http.StatusTooManyRequests)
	})

	c, err := NewClient(Config{Host: server.URL, MaxCasRetries: 3}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	calls := 0
	err = c.CAS(WithCASMaxErrorAttempts(ctx, 1), "test", func(in any) (any, bool, error) {
		calls++
		require.Equal(t, "value", in)
		return "updated", false, nil
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "failed to CAS test:")
	require.Equal(t, 1, calls)
	require.Len(t, writes(), 1)
}

func TestCASMaxErrorAttemptsRetriesConflicts(t *testing.T) {
	// Any error backoff would make the test exceed its deadline.
	setCASBackoff(t, backoff.Config{MinBackoff: time.Minute, MaxBackoff: time.Minute})

	const conflicts = 3
	server, writes := casTestServer(t, func(w http.ResponseWriter, n int) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(n > conflicts)
	})

	c, err := NewClient(Config{Host: server.URL}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	calls := 0
	err = c.CAS(WithCASMaxErrorAttempts(ctx, 1), "test", func(any) (any, bool, error) {
		calls++
		return "updated", false, nil
	})
	require.NoError(t, err)
	require.Equal(t, conflicts+1, calls)
	require.Len(t, writes(), conflicts+1)
}

func TestCASConflictRetriedWithoutBackoff(t *testing.T) {
	// Any error backoff would make the test exceed its deadline.
	setCASBackoff(t, backoff.Config{MinBackoff: time.Minute, MaxBackoff: time.Minute})

	const conflicts = 3
	server, writes := casTestServer(t, func(w http.ResponseWriter, n int) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(n > conflicts)
	})

	c, err := NewClient(Config{Host: server.URL}, codec.String{}, testLogger{}, prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	calls := 0
	err = c.CAS(ctx, "test", func(any) (any, bool, error) {
		calls++
		return "updated", false, nil
	})
	require.NoError(t, err)
	require.Equal(t, conflicts+1, calls)
	require.Len(t, writes(), conflicts+1)
}

package ingester

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/user"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/ring/kv/consul"
	"github.com/cortexproject/cortex/pkg/util"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

// BenchmarkPushOwnedSeries_Mixed measures Push at a fixed number of concurrent
// pushers, each sending mostly samples for existing series and a few new
// series, which is what an ingester sees outside a scale-up. One op is one
// Push of mixedBenchSeriesPerReq samples.
func BenchmarkPushOwnedSeries_Mixed(b *testing.B) {
	const (
		mixedBenchSeriesPerReq = 100
		mixedBenchExisting     = 2000 // per pusher
		mixedBenchNewEvery     = 100  // one new series per this many samples
	)
	for _, m := range []pushBenchMode{pushBenchModes[0], pushBenchModes[2]} {
		for _, pushers := range []int{8, 16, 32, 48} {
			b.Run(fmt.Sprintf("%s/pushers=%d", m.name, pushers), func(b *testing.B) {
				i := newPushBenchIngester(b, m)
				ctx := user.InjectOrgID(context.Background(), userID)
				primeTenant(b, i, ctx, m)
				start := util.TimeToMillis(time.Now())
				for p := range pushers {
					for k := 0; k < mixedBenchExisting; k += mixedBenchSeriesPerReq {
						_, err := i.Push(ctx, pushBenchRequest(fmt.Sprintf("e%d", p), k, mixedBenchSeriesPerReq, start))
						require.NoError(b, err)
					}
				}

				var ops atomic.Int64
				var wg sync.WaitGroup
				b.ReportAllocs()
				b.ResetTimer()
				for p := range pushers {
					wg.Go(func() {
						prefix, fresh := fmt.Sprintf("e%d", p), fmt.Sprintf("n%d", p)
						newSeries := 0
						for n := 1; ops.Add(1) <= int64(b.N); n++ {
							base := (n * mixedBenchSeriesPerReq) % mixedBenchExisting
							req := pushBenchRequest(prefix, base, mixedBenchSeriesPerReq, start+int64(n))
							// Replace one sample in mixedBenchNewEvery with a new series.
							if n%(mixedBenchNewEvery/mixedBenchSeriesPerReq+1) == 0 {
								extra := pushBenchRequest(fresh, newSeries, 1, start+int64(n))
								req.Timeseries[0] = extra.Timeseries[0]
								newSeries++
							}
							if _, err := i.Push(ctx, req); err != nil {
								b.Error(err)
								return
							}
						}
					})
				}
				wg.Wait()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*mixedBenchSeriesPerReq), "ns/sample")
			})
		}
	}
}

// BenchmarkOwnershipRefresher_ManyShardedTenants measures one refresh after a
// ring change with many shuffle-sharded tenants: every tenant's shard is picked
// again and fingerprinted, and recomputed where it changed. During a rollout
// the ring changes often, so this runs about once per refresh period.
func BenchmarkOwnershipRefresher_ManyShardedTenants(b *testing.B) {
	layout := ownershipTestRingLayout{zones: 3, perZone: 100, tokensPerInstance: 128}
	desc := newOwnershipTestDesc(rand.New(rand.NewSource(ownershipTestSeed)), layout)
	me := ownershipTestInstanceID(0, 0)
	toggled := ownershipTestInstanceID(1, 7)

	for _, tenants := range []int{100, 1000, 5000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			kvClient, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
			b.Cleanup(func() { _ = closer.Close() })
			cfg := ring.Config{HeartbeatTimeout: time.Minute, ReplicationFactor: 3, ZoneAwarenessEnabled: true}
			d := &ringOwnershipDelegate{enabled: true}
			newRing := func() (*ring.Ring, error) { return newOwnershipRing(cfg, kvClient, log.NewNopLogger()) }
			overrides := validation.NewOverrides(validation.Limits{IngestionTenantShardSize: 18}, nil)
			o := newOwnershipRefresher(d.latest, newRing, me, true, overrides, nil)

			ids := make([]string, 0, tenants)
			for n := range tenants {
				ids = append(ids, fmt.Sprintf("tenant-%d", n))
			}
			current := cloneOwnershipTestDesc(desc)
			d.OnRingInstanceHeartbeat(nil, current)
			o.refresh(context.Background(), ids)

			b.ReportAllocs()
			for n := 0; b.Loop(); n++ {
				// One instance switches between ACTIVE and READONLY: a ring change
				// that moves some tenants' shards and leaves the others as they were.
				next := cloneOwnershipTestDesc(current)
				state := ring.READONLY
				if n%2 == 1 {
					state = ring.ACTIVE
				}
				setOwnershipTestState(toggled, state)(next)
				d.OnRingInstanceHeartbeat(nil, next)
				current = next
				o.refresh(context.Background(), ids)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*tenants), "ns/tenant")
		})
	}
}

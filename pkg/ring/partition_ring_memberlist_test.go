package ring

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/ring/kv/codec"
	"github.com/cortexproject/cortex/pkg/ring/kv/memberlist"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
)

// fakeDNSProvider is a no-op DNSProvider: the test joins peers by host:port via JoinMembers.
type fakeDNSProvider struct{}

func (fakeDNSProvider) Resolve(_ context.Context, _ []string, _ bool) error { return nil }
func (fakeDNSProvider) Addresses() []string                                 { return nil }

const partitionGossipKey = "partition-ring"

// startPartitionGossipNode starts one in-process memberlist KV node on 127.0.0.1 with an
// ephemeral port. When joinPort is non-zero the node joins the peer listening on that port.
func startPartitionGossipNode(t *testing.T, name string, joinPort int) (*memberlist.Client, *memberlist.KV) {
	t.Helper()

	codecInst := GetPartitionRingCodec()

	var cfg memberlist.KVConfig
	flagext.DefaultValues(&cfg)
	cfg.NodeName = name
	cfg.RandomizeNodeName = false
	cfg.GossipInterval = 20 * time.Millisecond
	cfg.GossipNodes = 3
	cfg.RetransmitMult = 4
	cfg.PushPullInterval = 1 * time.Second
	// Long enough that no tombstone is reaped, so the no-resurrection assertion tests gossip.
	cfg.LeftIngestersTimeout = 5 * time.Minute
	cfg.TCPTransport = memberlist.TCPTransportConfig{
		BindAddrs: []string{"127.0.0.1"},
		BindPort:  0,
	}
	cfg.Codecs = []codec.Codec{codecInst}
	if joinPort != 0 {
		cfg.JoinMembers = []string{fmt.Sprintf("127.0.0.1:%d", joinPort)}
	}

	mkv := memberlist.NewKV(cfg, log.NewNopLogger(), fakeDNSProvider{}, prometheus.NewPedanticRegistry())
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), mkv))

	client, err := memberlist.NewClient(mkv, codecInst)
	require.NoError(t, err)

	return client, mkv
}

// gossipRing reads the partition ring from a node, returning an empty ring when the key is absent.
func gossipRing(t *testing.T, c *memberlist.Client) *PartitionRingDesc {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	v, err := c.Get(ctx, partitionGossipKey)
	require.NoError(t, err)
	if v == nil {
		return NewPartitionRingDesc()
	}
	return v.(*PartitionRingDesc)
}

// gossipCAS runs a CAS on a node's partition ring, passing the current ring or a new
// empty one to mutate.
func gossipCAS(t *testing.T, c *memberlist.Client, mutate func(r *PartitionRingDesc)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := c.CAS(ctx, partitionGossipKey, func(in any) (any, bool, error) {
		var r *PartitionRingDesc
		if in == nil {
			r = NewPartitionRingDesc()
		} else {
			r = in.(*PartitionRingDesc).Clone().(*PartitionRingDesc)
		}
		mutate(r)
		return r, true, nil
	})
	require.NoError(t, err)
}

func TestPartitionRingMemberlistGossipConvergence(t *testing.T) {
	clients := make([]*memberlist.Client, 3)
	kvs := make([]*memberlist.KV, 3)

	clients[0], kvs[0] = startPartitionGossipNode(t, "node-0", 0)
	joinPort := kvs[0].GetListeningPort()
	clients[1], kvs[1] = startPartitionGossipNode(t, "node-1", joinPort)
	clients[2], kvs[2] = startPartitionGossipNode(t, "node-2", joinPort)

	t.Cleanup(func() {
		for _, kv := range kvs {
			_ = services.StopAndAwaitTerminated(context.Background(), kv)
		}
	})

	const (
		partitionA = "1"
		partitionB = "2"
	)
	zones := []string{"zone-a", "zone-b", "zone-c"}
	instanceID := func(node int) string { return fmt.Sprintf("instance-%d", node) }

	base := time.Now().Add(-time.Hour).Unix()

	// Step 1: node 0 creates two ACTIVE partitions, each with one instance per
	// zone, one owned by each node. Poll until all three nodes observe the ring.
	gossipCAS(t, clients[0], func(r *PartitionRingDesc) {
		for _, pid := range []string{partitionA, partitionB} {
			instances := map[string]InstanceDesc{}
			for node := range 3 {
				instances[instanceID(node)] = InstanceDesc{
					Addr:      fmt.Sprintf("127.0.0.1:%d", 9000+node),
					Timestamp: base,
					State:     ACTIVE,
					Zone:      zones[node],
				}
			}
			tokens := []uint32{100, 200}
			if pid == partitionB {
				tokens = []uint32{300, 400}
			}
			r.Partitions[pid] = PartitionDesc{
				State:          PARTITION_ACTIVE,
				Tokens:         tokens,
				Instances:      instances,
				StateTimestamp: base,
			}
		}
	})

	ringHasBothPartitions := func(c *memberlist.Client) func() any {
		return func() any {
			r := gossipRing(t, c)
			pa, hasA := r.Partitions[partitionA]
			pb, hasB := r.Partitions[partitionB]
			return hasA && hasB && len(pa.Instances) == 3 && len(pb.Instances) == 3
		}
	}
	for _, c := range clients {
		test.Poll(t, 10*time.Second, true, ringHasBothPartitions(c))
	}

	// Step 2: all three nodes concurrently heartbeat their own instance in partition A a few
	// times, advancing its timestamp. No co-member's heartbeat may be lost.
	const heartbeats = 3
	finalHeartbeatTS := make([]int64, 3)
	var wg sync.WaitGroup
	for node := range 3 {
		wg.Go(func() {
			var last int64
			for h := range heartbeats {
				ts := base + int64(10+h)
				last = ts
				gossipCAS(t, clients[node], func(r *PartitionRingDesc) {
					p := r.Partitions[partitionA]
					inst := p.Instances[instanceID(node)]
					inst.Timestamp = ts
					p.Instances[instanceID(node)] = inst
					r.Partitions[partitionA] = p
				})
				time.Sleep(30 * time.Millisecond)
			}
			finalHeartbeatTS[node] = last
		})
	}
	wg.Wait()

	allAgreeOnHeartbeats := func(c *memberlist.Client) func() any {
		return func() any {
			r := gossipRing(t, c)
			p, ok := r.Partitions[partitionA]
			if !ok {
				return false
			}
			for node := range 3 {
				inst, ok := p.Instances[instanceID(node)]
				if !ok || inst.Timestamp != finalHeartbeatTS[node] {
					return false
				}
			}
			return true
		}
	}
	for _, c := range clients {
		test.Poll(t, 10*time.Second, true, allAgreeOnHeartbeats(c))
	}

	// Step 3: node 1 moves partition B to READONLY, advancing its state_timestamp.
	readonlyTS := base + 100
	gossipCAS(t, clients[1], func(r *PartitionRingDesc) {
		p := r.Partitions[partitionB]
		p.State = PARTITION_READONLY
		p.StateTimestamp = readonlyTS
		r.Partitions[partitionB] = p
	})
	allAgreeOnStateB := func(c *memberlist.Client) func() any {
		return func() any {
			r := gossipRing(t, c)
			p, ok := r.Partitions[partitionB]
			return ok && p.State == PARTITION_READONLY && p.StateTimestamp == readonlyTS
		}
	}
	for _, c := range clients {
		test.Poll(t, 10*time.Second, true, allAgreeOnStateB(c))
	}

	// Keep partition A's pre-deletion state as a peer would have broadcast it, to
	// replay after the deletion below.
	stale := NewPartitionRingDesc()
	stale.Partitions[partitionA] = gossipRing(t, clients[0]).Partitions[partitionA]
	staleValue, err := GetPartitionRingCodec().Encode(stale)
	require.NoError(t, err)
	staleMsg, err := (&memberlist.KeyValuePair{
		Key:       partitionGossipKey,
		Value:     staleValue,
		Codec:     GetPartitionRingCodec().CodecID(),
		UpdatedAt: time.Now().Add(-time.Hour).UnixMilli(),
	}).Marshal()
	require.NoError(t, err)

	// Step 4: node 2 removes partition A by returning a ring without it. The localCAS merge
	// turns it into a DELETED tombstone, and get() strips it, so all nodes stop seeing it.
	gossipCAS(t, clients[2], func(r *PartitionRingDesc) {
		delete(r.Partitions, partitionA)
	})
	partitionAAbsent := func(c *memberlist.Client) func() any {
		return func() any {
			_, ok := gossipRing(t, c).Partitions[partitionA]
			return !ok
		}
	}
	for _, c := range clients {
		test.Poll(t, 10*time.Second, true, partitionAAbsent(c))
	}

	// Step 5: a broadcast of partition A's ACTIVE state that was still in flight when A was
	// deleted arrives late, through the same entry point as a gossip packet. The DELETED
	// tombstone has the newer state_timestamp, so it wins and A stays hidden.
	for i, kv := range kvs {
		kv.NotifyMsg(staleMsg)
		_, ok := gossipRing(t, clients[i]).Partitions[partitionA]
		require.Falsef(t, ok, "partition A resurrected on node %d by a stale broadcast", i)
	}

	// Step 6: node 0, whose CAS input no longer contains partition A,
	// heartbeats in partition B. Partition A must stay absent everywhere: a CAS
	// that never saw the tombstone must not recreate it.
	gossipCAS(t, clients[0], func(r *PartitionRingDesc) {
		p := r.Partitions[partitionB]
		inst := p.Instances[instanceID(0)]
		inst.Timestamp = base + 200
		p.Instances[instanceID(0)] = inst
		r.Partitions[partitionB] = p
	})

	// Let a few gossip intervals elapse, then assert no resurrection.
	time.Sleep(500 * time.Millisecond)
	for i, c := range clients {
		_, ok := gossipRing(t, c).Partitions[partitionA]
		require.Falsef(t, ok, "partition A resurrected on node %d", i)
	}
}

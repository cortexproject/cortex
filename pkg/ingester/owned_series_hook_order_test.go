package ingester

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/user"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/ring"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

// pausingLifecycle delegates to the userTSDB but holds the first PostCreation
// of one metric: the creating goroutine descheduled after the head published
// the series (head.go:1780-1792) and before the tracker's add.
type pausingLifecycle struct {
	u       *userTSDB
	name    string
	reached chan struct{}
	release chan struct{}
	armed   atomic.Bool
}

func (p *pausingLifecycle) PreCreation(l labels.Labels) error { return p.u.PreCreation(l) }

func (p *pausingLifecycle) PostCreation(l labels.Labels) {
	if l.Get(labels.MetricName) == p.name && p.armed.CompareAndSwap(true, false) {
		close(p.reached)
		select {
		case <-p.release:
		case <-time.After(30 * time.Second): // never hang the test
		}
	}
	p.u.PostCreation(l)
}

func (p *pausingLifecycle) PostDeletion(m map[chunks.HeadSeriesRef]labels.Labels) {
	p.u.PostDeletion(m)
}

// A push rolling back an appender that found a series still being created
// clears its pendingCommit; head GC then deletes it and its PostDeletion runs
// before the creator's PostCreation. The tracker must not keep the token.
func TestOwnedSeries_DeletionBeforeCreationLeavesNoPhantom(t *testing.T) {
	const (
		tenant     = "tenant"
		limit      = 2
		blockRange = 2 * time.Hour
	)
	cfg := defaultIngesterTestConfig(t)
	cfg.LifecyclerConfig.JoinAfter = 0
	cfg.UseRingOwnershipForLimits = true
	cfg.OwnedSeriesLimitEnabled = true
	cfg.DistributorShardByAllLabels = true
	cfg.BlocksStorageConfig.TSDB.BlockRanges = []time.Duration{blockRange}
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = 30 * time.Minute
	limits := defaultLimitsTestConfig()
	limits.MaxLocalSeriesPerUser = 0
	limits.MaxGlobalSeriesPerUser = 0
	tenantLimits := &staticTenantLimits{limits: map[string]*validation.Limits{tenant: {MaxLocalSeriesPerUser: limit}}}
	i, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, tenantLimits, "", prometheus.NewRegistry())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), i) })
	test.Poll(t, 5*time.Second, ring.ACTIVE, func() any { return i.lifecycler.GetState() })
	require.NotNil(t, i.ownershipRefresher)
	i.ownershipRefresher.setOwnedRanges = nil // ranges stay unknown: every series counts as owned

	db, err := i.getOrCreateTSDB(tenant, true)
	require.NoError(t, err)
	require.NotNil(t, db.ownedSeries)

	// Reopen the empty TSDB with the pausing callback; the hooks, tracker and
	// head are the real ones.
	hook := &pausingLifecycle{u: db, name: "racy", reached: make(chan struct{}), release: make(chan struct{})}
	require.NoError(t, db.db.Close())
	reopened, err := tsdb.Open(i.cfg.BlocksStorageConfig.TSDB.BlocksDir(tenant), nil, nil, &tsdb.Options{
		MinBlockDuration:            blockRange.Milliseconds(),
		MaxBlockDuration:            blockRange.Milliseconds(),
		NoLockfile:                  true,
		StripeSize:                  cfg.BlocksStorageConfig.TSDB.StripeSize,
		SeriesLifecycleCallback:     hook,
		BlocksToDelete:              db.blocksToDelete,
		IsolationDisabled:           true,
		EnableOverlappingCompaction: false,
	}, nil)
	require.NoError(t, err)
	reopened.DisableCompactions()
	db.db = reopened

	ctx := user.InjectOrgID(context.Background(), tenant)
	push := func(name string, ts time.Duration) error {
		req := cortexpb.ToWriteRequest([]labels.Labels{labels.FromStrings(labels.MetricName, name)},
			[]cortexpb.Sample{{TimestampMs: ts.Milliseconds(), Value: 1}}, nil, nil, cortexpb.API)
		_, err := i.Push(ctx, req)
		return err
	}

	// The head spans [0, 3h30m]: regular compaction cuts [0, 2h) and runs GC at 2h.
	for _, ts := range []time.Duration{0, 2 * time.Hour, 3*time.Hour + 30*time.Minute} {
		require.NoError(t, push("live", ts))
	}
	require.Equal(t, uint64(1), db.Head().NumSeries())
	require.Equal(t, int64(1), db.ownedSeries.total())
	hook.armed.Store(true)

	// Push A creates "racy" and is descheduled before its PostCreation.
	at := 3*time.Hour + 30*time.Minute
	aDone := make(chan error, 1)
	go func() { aDone <- push("racy", at) }()
	select {
	case <-hook.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("push A never reached PostCreation")
	}

	// Push B appends to A's series, then hits an out-of-order label set: the
	// deferred Rollback clears the series' pendingCommit (head_append.go:2262-2268).
	reqB := cortexpb.ToWriteRequest(
		[]labels.Labels{labels.FromStrings(labels.MetricName, "racy"), labels.FromStrings(labels.MetricName, "unsorted", "a", "b")},
		[]cortexpb.Sample{{TimestampMs: at.Milliseconds(), Value: 2}, {TimestampMs: at.Milliseconds(), Value: 3}}, nil, nil, cortexpb.API)
	reqB.Timeseries[1].Labels[0], reqB.Timeseries[1].Labels[1] = reqB.Timeseries[1].Labels[1], reqB.Timeseries[1].Labels[0]
	_, err = i.Push(ctx, reqB)
	require.Error(t, err)

	// Regular head compaction (ingester.go:3604): GC deletes "racy" (no chunks,
	// no pendingCommit); its PostDeletion finds the token untracked.
	done := make(chan struct{})
	go func() { i.compactBlocks(context.Background(), false, nil); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		close(hook.release)
		t.Fatal("compaction did not finish while push A was paused")
	}

	close(hook.release)
	select {
	case err := <-aDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("push A did not finish")
	}
	headSeries := db.Head().NumSeries()
	assert.Equal(t, int64(headSeries), db.ownedSeries.total(), "the tracker must hold exactly the series in the head")

	// The head holds one series under a limit of 2, so a new series is admitted.
	assert.NoError(t, push("fresh", at), "a new series under the per-user limit must be admitted")
}

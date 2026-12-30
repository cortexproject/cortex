package compactor

import (
	"context"
	"io"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	prom_testutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/compact"
	"github.com/thanos-io/thanos/pkg/extprom"

	"github.com/cortexproject/cortex/pkg/storage/tsdb/bucketindex"
	"github.com/cortexproject/cortex/pkg/util/services"
	cortex_testutil "github.com/cortexproject/cortex/pkg/util/test"
)

// noCompactMarkCountingBucket counts listings of the global markers location and reads of no-compact marks.
type noCompactMarkCountingBucket struct {
	objstore.Bucket

	mtx          sync.Mutex
	markersIters int
	gets         int
	iterErr      error
}

func (b *noCompactMarkCountingBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	if path.Base(dir) == bucketindex.MarkersPathname {
		b.mtx.Lock()
		b.markersIters++
		b.mtx.Unlock()
	}
	if b.iterErr != nil {
		return b.iterErr
	}
	return b.Bucket.Iter(ctx, dir, f, options...)
}

func (b *noCompactMarkCountingBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if strings.HasSuffix(name, metadata.NoCompactMarkFilename) {
		b.mtx.Lock()
		b.gets++
		b.mtx.Unlock()
	}
	return b.Bucket.Get(ctx, name)
}

func TestGlobalNoCompactMarkFilter(t *testing.T) {
	ctx := context.Background()
	inmem := objstore.NewInMemBucket()
	bkt := &noCompactMarkCountingBucket{Bucket: inmem}
	withGlobalMarkers := bucketindex.BucketWithGlobalMarkers(objstore.WithNoopInstr(inmem))

	metas := map[ulid.ULID]*metadata.Meta{}
	newBlock := func() ulid.ULID {
		id := ulid.MustNew(uint64(len(metas)+1), nil)
		metas[id] = &metadata.Meta{}
		return id
	}
	localPath := func(id ulid.ULID) string { return id.String() + "/" + metadata.NoCompactMarkFilename }
	upload := func(b objstore.Bucket, name string, id ulid.ULID) {
		require.NoError(t, b.Upload(ctx, name, strings.NewReader(mockNoCompactBlockJSON(id.String()))))
	}

	newBlock() // No mark.
	both := newBlock()
	upload(withGlobalMarkers, localPath(both), both)
	onlyLocal := newBlock()
	upload(inmem, localPath(onlyLocal), onlyLocal)
	onlyGlobal := newBlock()
	upload(inmem, bucketindex.NoCompactMarkFilenameMarkFilepath(onlyGlobal), onlyGlobal)
	deleted := newBlock()
	require.NoError(t, withGlobalMarkers.Upload(ctx, deleted.String()+"/"+metadata.DeletionMarkFilename, strings.NewReader("{}")))
	gone := ulid.MustNew(uint64(len(metas)+1), nil)
	upload(withGlobalMarkers, localPath(gone), gone)

	instrBkt := objstore.WithNoopInstr(bkt)
	f := &globalNoCompactMarkFilter{GatherNoCompactionMarkFilter: compact.NewGatherNoCompactionMarkFilter(log.NewNopLogger(), instrBkt, 20), bkt: instrBkt}
	synced := extprom.NewTxGaugeVec(nil, prometheus.GaugeOpts{Name: "synced"}, []string{"state"})
	filter := func() error {
		bkt.markersIters, bkt.gets = 0, 0
		return f.Filter(ctx, metas, synced, nil)
	}
	marked := func() []ulid.ULID {
		ids := []ulid.ULID{}
		for id := range f.NoCompactMarkedBlocks() {
			ids = append(ids, id)
		}
		return ids
	}

	// A mark is read only for the synced blocks that are listed in the global location.
	require.NoError(t, filter())
	assert.Equal(t, 1, bkt.markersIters)
	assert.Equal(t, 2, bkt.gets)
	assert.ElementsMatch(t, []ulid.ULID{both}, marked())
	require.Equal(t, metadata.NoCompactReason("testing"), f.NoCompactMarkedBlocks()[both].Reason)
	require.Len(t, metas, 5)

	// A mark added between two passes is found by the next one.
	upload(withGlobalMarkers, localPath(onlyLocal), onlyLocal)
	require.NoError(t, filter())
	require.ElementsMatch(t, []ulid.ULID{both, onlyLocal}, marked())

	// A failed listing fails the pass and keeps the marks already known.
	bkt.iterErr = errors.New("list failed")
	require.ErrorIs(t, filter(), bkt.iterErr)
	require.ElementsMatch(t, []ulid.ULID{both, onlyLocal}, marked())
	bkt.iterErr = nil

	// A mark deleted between two passes is forgotten by the next one.
	require.NoError(t, withGlobalMarkers.Delete(ctx, localPath(both)))
	require.NoError(t, filter())
	require.ElementsMatch(t, []ulid.ULID{onlyLocal}, marked())
}

func TestCompactor_GlobalNoCompactMarks(t *testing.T) {
	t.Parallel()

	const (
		both      = "01DTVP434PA9VFXSW2JKB3392D"
		onlyLocal = "01DTW0ZCPDDNV4BV83Q2SV4QAZ"
		unmarked  = "01FN3V83ABR9992RF8WRJZ76ZQ"
	)

	for name, tcase := range map[string]struct {
		enabled    bool
		wantIters  int
		wantGets   int
		wantMarked []string
	}{
		"disabled": {enabled: false, wantIters: 0, wantGets: 3, wantMarked: []string{both, onlyLocal}},
		"enabled":  {enabled: true, wantIters: 1, wantGets: 1, wantMarked: []string{both}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			inmem := objstore.NewInMemBucket()
			for _, id := range []string{both, onlyLocal, unmarked} {
				require.NoError(t, inmem.Upload(ctx, path.Join("user-1", id, metadata.MetaFilename), strings.NewReader(mockBlockMetaJSON(id))))
			}
			for name, id := range map[string]string{
				path.Join("user-1", both, metadata.NoCompactMarkFilename):                                both,
				path.Join("user-1", bucketindex.NoCompactMarkFilenameMarkFilepath(ulid.MustParse(both))): both,
				path.Join("user-1", onlyLocal, metadata.NoCompactMarkFilename):                           onlyLocal,
			} {
				require.NoError(t, inmem.Upload(ctx, name, strings.NewReader(mockNoCompactBlockJSON(id))))
			}
			bkt := &noCompactMarkCountingBucket{Bucket: inmem}

			cfg := prepareConfig()
			cfg.GlobalNoCompactMarksEnabled = tcase.enabled
			c, _, tsdbPlanner, _, _ := prepare(t, cfg, objstore.WithNoopInstr(bkt), nil)
			tsdbPlanner.On("Plan", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]*metadata.Meta{}, nil)

			require.NoError(t, services.StartAndAwaitRunning(ctx, c))
			cortex_testutil.Poll(t, 20*time.Second, 1.0, func() any {
				return prom_testutil.ToFloat64(c.CompactionRunsCompleted)
			})
			require.NoError(t, services.StopAndAwaitTerminated(ctx, c))

			// The cleaner lists the markers too, so count one more sync after it has stopped.
			bkt.markersIters, bkt.gets, tsdbPlanner.noCompactMarkFilters = 0, 0, nil
			require.NoError(t, c.compactUser(ctx, ctx, "user-1"))

			assert.Equal(t, tcase.wantIters, bkt.markersIters)
			assert.Equal(t, tcase.wantGets, bkt.gets)
			assert.ElementsMatch(t, tcase.wantMarked, tsdbPlanner.getNoCompactBlocks())
		})
	}
}

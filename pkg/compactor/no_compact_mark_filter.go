package compactor

import (
	"context"
	"path"

	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/compact"

	"github.com/cortexproject/cortex/pkg/storage/tsdb/bucketindex"
)

// globalNoCompactMarkFilter is a compact.GatherNoCompactionMarkFilter that lists the global
// markers location once and reads the no-compact mark only of the blocks listed there,
// instead of looking one up for every block.
type globalNoCompactMarkFilter struct {
	*compact.GatherNoCompactionMarkFilter

	bkt objstore.BucketReader
}

// Filter passes all metas, while gathering no-compact marks.
func (f *globalNoCompactMarkFilter) Filter(ctx context.Context, metas map[ulid.ULID]*metadata.Meta, synced block.GaugeVec, modified block.GaugeVec) error {
	marked := map[ulid.ULID]*metadata.Meta{}
	err := f.bkt.Iter(ctx, bucketindex.MarkersPathname+"/", func(name string) error {
		if id, ok := bucketindex.IsBlockNoCompactMarkFilename(path.Base(name)); ok && metas[id] != nil {
			marked[id] = metas[id]
		}
		return nil
	})
	if err != nil {
		return errors.Wrap(err, "list no-compact marks")
	}

	return f.GatherNoCompactionMarkFilter.Filter(ctx, marked, synced, modified)
}

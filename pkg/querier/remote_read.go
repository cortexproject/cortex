package querier

import (
	"context"
	"net/http"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	storecache "github.com/thanos-io/thanos/pkg/store/cache"

	"github.com/cortexproject/cortex/pkg/ingester/client"
	"github.com/cortexproject/cortex/pkg/util"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
	"github.com/cortexproject/cortex/pkg/util/users"
)

// Queries are a set of matchers with time ranges - should not get into megabytes
const maxRemoteReadQuerySize = 1024 * 1024

// RemoteReadLimits are the per-tenant limits used by the remote read handler.
type RemoteReadLimits interface {
	// AcceptHASamples returns whether HA samples deduplication is enabled for the tenant.
	AcceptHASamples(userID string) bool
	// HAReplicaLabel returns the label identifying a Prometheus HA replica for the tenant.
	HAReplicaLabel(userID string) string
}

// haReplicaLabel returns the HA replica label that can be ignored for the tenants of the request.
// The replica label is removed by the distributor when HA deduplication is enabled, so it is
// never present on the stored series. For a federated request it is only returned when every
// tenant has HA deduplication enabled with the same label, since other tenants store it.
// If resolver is not nil, it is used to resolve the tenants of the request, so a regex org ID
// is expanded to the tenants it matches, as done by the federated queryable.
func haReplicaLabel(ctx context.Context, limits RemoteReadLimits, resolver users.Resolver) string {
	if limits == nil {
		return ""
	}
	tenantIDs, err := users.TenantIDs(users.InjectResolver(ctx, resolver))
	if err != nil {
		return ""
	}
	name := ""
	for i, id := range tenantIDs {
		if !limits.AcceptHASamples(id) {
			return ""
		}
		label := limits.HAReplicaLabel(id)
		if label == "" || (i > 0 && label != name) {
			return ""
		}
		name = label
	}
	return name
}

// removeHAReplicaMatchers drops the equality matchers on the given HA replica label. Prometheus
// adds its external labels, including the replica label, to remote read matchers as equality
// matchers. Since that label is not stored when HA deduplication is enabled, keeping it would
// return no data. Other matcher types are kept as they were sent.
// If dropping them would leave no matcher at all, the original matchers are returned.
func removeHAReplicaMatchers(matchers []*labels.Matcher, name string) []*labels.Matcher {
	if name == "" {
		return matchers
	}
	out := make([]*labels.Matcher, 0, len(matchers))
	for _, m := range matchers {
		if m.Name != name || m.Type != labels.MatchEqual {
			out = append(out, m)
		}
	}
	if len(out) == 0 {
		return matchers
	}
	return out
}

// RemoteReadHandler handles Prometheus remote read requests. If limits is not nil, matchers on
// the HA replica label are ignored for tenants having HA deduplication enabled. The tenants are
// resolved with tenantResolver, or with the default resolver when it is nil.
func RemoteReadHandler(q storage.Queryable, limits RemoteReadLimits, tenantResolver users.Resolver, logger log.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var req client.ReadRequest
		logger := util_log.WithContext(r.Context(), logger)
		if err := util.ParseProtoReader(ctx, r.Body, int(r.ContentLength), maxRemoteReadQuerySize, &req, util.RawSnappy); err != nil {
			level.Error(logger).Log("msg", "failed to parse proto", "err", err.Error())
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		replicaLabel := haReplicaLabel(ctx, limits, tenantResolver)

		// Fetch samples for all queries in parallel.
		resp := client.ReadResponse{
			Results: make([]*client.QueryResponse, len(req.Queries)),
		}
		errors := make(chan error)
		for i, qr := range req.Queries {
			go func(i int, qr *client.QueryRequest) {
				from, to, matchers, err := client.FromQueryRequest(storecache.NoopMatchersCache, qr)
				if err != nil {
					errors <- err
					return
				}

				matchers = removeHAReplicaMatchers(matchers, replicaLabel)

				querier, err := q.Querier(int64(from), int64(to))
				if err != nil {
					errors <- err
					return
				}

				params := &storage.SelectHints{
					Start: int64(from),
					End:   int64(to),
				}
				seriesSet := querier.Select(ctx, false, params, matchers...)
				resp.Results[i], err = client.SeriesSetToQueryResponse(seriesSet)
				errors <- err
			}(i, qr)
		}

		var lastErr error
		for range req.Queries {
			err := <-errors
			if err != nil {
				lastErr = err
			}
		}
		if lastErr != nil {
			http.Error(w, lastErr.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Add("Content-Type", "application/x-protobuf")
		if err := util.SerializeProtoResponse(w, &resp, util.RawSnappy); err != nil {
			level.Error(logger).Log("msg", "error sending remote read response", "err", err)
		}
	})
}

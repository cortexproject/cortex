package ring

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/cortexproject/cortex/pkg/ring/kv"
)

const (
	// forgetParam names the instance a request removes. The instance ring's page
	// spells it the same way.
	forgetParam = "forget"

	// deletePartitionParam names the partition a request deletes.
	deletePartitionParam = "delete_partition"

	// forceParam, set to true, lets a forget stop an ACTIVE partition's writes.
	forceParam = "force"

	// ringPageLocation is where a successful write redirects, the page the write
	// came from. It stays relative so the browser keeps the tokens parameter.
	ringPageLocation = "#"

	// partitionRingAdminKVName sets this handler's KV client apart from the ring's.
	partitionRingAdminKVName = "-partition-ring-admin"
)

// PartitionRingAdmin serves the writes of the partition ring's status page:
// forgetting an instance, and deleting a partition that has no live member. Every
// write goes through the KV store, never a PartitionRing view. The writes are
// unauthenticated, as on the instance ring's page, so each is logged with the
// caller's address.
type PartitionRingAdmin struct {
	store kv.Client
	key   string

	requiredZones int

	logger log.Logger
}

// NewPartitionRingAdmin returns a handler writing the partition ring under key,
// over a KV client of its own built from cfg. The ring reads a member's health
// against the time its own client last read the store, and the DynamoDB client
// advances that on every read and write, so a request served through the ring's
// client would read every member unhealthy until the ring's next sync.
// cfg.ReplicationFactor must be the one the instances' lifecyclers register with.
func NewPartitionRingAdmin(cfg Config, name, key string, logger log.Logger, reg prometheus.Registerer) (*PartitionRingAdmin, error) {
	store, err := kv.NewClient(
		partitionRingKVConfig(cfg.KVStore),
		GetPartitionRingCodec(),
		kv.RegistererWithKVName(reg, name+partitionRingAdminKVName),
		logger,
	)
	if err != nil {
		return nil, err
	}

	return &PartitionRingAdmin{
		store:         store,
		key:           key,
		requiredZones: cfg.ReplicationFactor,
		logger:        logger,
	}, nil
}

// ServeHTTP performs the one write named by the forget or delete_partition
// parameter, taken with FormValue. A successful write redirects to the status
// page, and a failed one answers 400, 404, 409 or 500, never a redirect.
func (a *PartitionRingAdmin) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		// A GET must stay safe to repeat, so it never reaches a write.
		a.fail(w, req, http.StatusMethodNotAllowed, "only POST writes the partition ring")
		return
	}

	instanceID := req.FormValue(forgetParam)
	partitionID := req.FormValue(deletePartitionParam)

	switch {
	case (instanceID == "") == (partitionID == ""):
		a.fail(w, req, http.StatusBadRequest,
			fmt.Sprintf("exactly one of %s and %s must be set to a non-empty value", forgetParam, deletePartitionParam))
	case instanceID != "":
		force := false
		if value := req.FormValue(forceParam); value != "" {
			parsed, err := strconv.ParseBool(value)
			if err != nil {
				a.fail(w, req, http.StatusBadRequest, fmt.Sprintf("%s must be true or false, got %q", forceParam, value))
				return
			}
			force = parsed
		}
		a.forgetInstance(w, req, instanceID, force)
	default:
		a.deletePartition(w, req, partitionID)
	}
}

// errForgetStopsWrites refuses a forget that would take an ACTIVE partition out
// of writes, which removing any member of one does, healthy or not.
var errForgetStopsWrites = errors.New("forgetting this member would stop its partition taking writes")

// partitionRingAdminRefusal marks a swap the handler refused, not a store error.
type partitionRingAdminRefusal struct{ error }

func (r partitionRingAdminRefusal) Unwrap() error { return r.error }

func (partitionRingAdminRefusal) IsOperationAborted() bool { return true }

// forgetInstance removes the instance from every partition listing it as a live
// member, one compare-and-swap per partition, so a retry finishes a request that
// failed part way, and deletes a partition it empties.
// An instance already gone is a success that writes nothing. Without force, a
// removal that would stop an ACTIVE partition's writes is refused with 409.
func (a *PartitionRingAdmin) forgetInstance(w http.ResponseWriter, req *http.Request, instanceID string, force bool) {
	value, err := a.store.Get(req.Context(), a.key)
	if err != nil {
		a.fail(w, req, http.StatusInternalServerError,
			fmt.Sprintf("failed to read the partition ring: %s", err), "instance", instanceID)
		return
	}

	for _, partitionID := range partitionsWithLiveMember(partitionRingDescFrom(value), instanceID) {
		removed, deleted, state, err := a.removeMember(req.Context(), partitionID, instanceID, force)
		if errors.Is(err, errForgetStopsWrites) {
			a.fail(w, req, http.StatusConflict,
				fmt.Sprintf("%s: %s; drain the partition first, or repeat with %s=true to forget it anyway", partitionID, err, forceParam),
				"instance", instanceID, "partition", partitionID)
			return
		}
		if err != nil {
			a.fail(w, req, http.StatusInternalServerError,
				fmt.Sprintf("failed to remove instance %s from partition %s: %s", instanceID, partitionID, err),
				"instance", instanceID, "partition", partitionID)
			return
		}

		if removed {
			level.Info(a.logger).Log("msg", "removed a member from the partition ring",
				"instance", instanceID, "partition", partitionID, "partition_state", state, "force", force, "remote_addr", req.RemoteAddr)
		}
		if deleted {
			level.Info(a.logger).Log("msg", "deleted a partition whose last live member was removed",
				"instance", instanceID, "partition", partitionID, "remote_addr", req.RemoteAddr)
		}
	}

	a.redirect(w)
}

// removeMember tombstones the instance's entry in the partition, and deletes the
// partition in the same swap if that leaves it with no live member. It reports
// what it removed or deleted, and the partition's state after the swap.
func (a *PartitionRingAdmin) removeMember(ctx context.Context, partitionID, instanceID string, force bool) (removed, deleted bool, state PartitionState, err error) {
	err = a.store.CAS(ctx, a.key, func(in any) (any, bool, error) {
		removed, deleted = false, false
		desc := partitionRingDescFrom(in)

		// Something else may have removed it since the ring was read, so write nothing.
		inst, live := partitionLiveMember(desc.Partitions[partitionID], instanceID)
		if !live {
			return nil, false, nil
		}

		wasActive := desc.Partitions[partitionID].State == PARTITION_ACTIVE
		if err := desc.RemoveMember(partitionID, instanceID, a.requiredZones, time.Now()); err != nil {
			return nil, false, err
		}
		if wasActive && desc.Partitions[partitionID].State != PARTITION_ACTIVE && !force {
			return nil, false, partitionRingAdminRefusal{fmt.Errorf("%w until zone %s has a member again", errForgetStopsWrites, inst.Zone)}
		}
		removed = true

		if partitionLiveMembers(desc.Partitions[partitionID]) == 0 {
			if err := desc.DeletePartition(partitionID, time.Now()); err != nil {
				return nil, false, err
			}
			deleted = true
		}
		state = desc.Partitions[partitionID].State
		return desc, true, nil
	})
	if err != nil {
		return false, false, state, err
	}
	return removed, deleted, state, nil
}

// deletePartition tombstones the partition and gives up its tokens. One already
// deleted is a success that writes nothing, one with a live member is refused
// with 409, and one the ring does not hold answers 404.
func (a *PartitionRingAdmin) deletePartition(w http.ResponseWriter, req *http.Request, partitionID string) {
	deleted := false
	err := a.store.CAS(req.Context(), a.key, func(in any) (any, bool, error) {
		deleted = false
		desc := partitionRingDescFrom(in)

		// A partition the ring does not hold reads as the zero value, so it falls
		// through to DeletePartition and its not-found error.
		if desc.Partitions[partitionID].State == PARTITION_DELETED {
			return nil, false, nil
		}
		if err := desc.DeletePartition(partitionID, time.Now()); err != nil {
			if errors.Is(err, ErrPartitionNotFound) || errors.Is(err, ErrPartitionHasMembers) {
				return nil, false, partitionRingAdminRefusal{err}
			}
			return nil, false, err
		}
		deleted = true
		return desc, true, nil
	})

	switch {
	case errors.Is(err, ErrPartitionNotFound):
		a.fail(w, req, http.StatusNotFound, fmt.Sprintf("cannot delete partition %s: %s", partitionID, err), "partition", partitionID)
	case errors.Is(err, ErrPartitionHasMembers):
		a.fail(w, req, http.StatusConflict, fmt.Sprintf("cannot delete partition %s: %s", partitionID, err), "partition", partitionID)
	case err != nil:
		a.fail(w, req, http.StatusInternalServerError, fmt.Sprintf("failed to delete partition %s: %s", partitionID, err), "partition", partitionID)
	default:
		if deleted {
			level.Info(a.logger).Log("msg", "deleted a partition from the partition ring",
				"partition", partitionID, "remote_addr", req.RemoteAddr)
		}
		a.redirect(w)
	}
}

// redirect answers a successful write with a Post/Redirect/Get.
func (a *PartitionRingAdmin) redirect(w http.ResponseWriter) {
	w.Header().Set("Location", ringPageLocation)
	w.WriteHeader(http.StatusFound)
}

// fail answers with the message on one line and logs it with the caller's address.
func (a *PartitionRingAdmin) fail(w http.ResponseWriter, req *http.Request, code int, message string, keyvals ...any) {
	logger := level.Warn(a.logger)
	if code >= http.StatusInternalServerError {
		logger = level.Error(a.logger)
	}
	logger.Log(append([]any{"msg", message, "status", code, "remote_addr", req.RemoteAddr}, keyvals...)...)

	http.Error(w, message, code)
}

// partitionsWithLiveMember returns the partitions that list the instance as a
// live member, lowest partition ID first.
func partitionsWithLiveMember(desc *PartitionRingDesc, instanceID string) []string {
	var ids []string
	for id, p := range desc.Partitions {
		if _, live := partitionLiveMember(p, instanceID); live {
			ids = append(ids, id)
		}
	}

	sortPartitionIDs(ids)
	return ids
}

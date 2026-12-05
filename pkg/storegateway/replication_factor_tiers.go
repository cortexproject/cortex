package storegateway

import (
	"errors"
	"time"
)

var (
	errInvalidRecentReplicationFactorTier = errors.New("invalid store-gateway recent blocks replication factor tier: when recent-max-age is set, recent-replication-factor must be greater than 0")
	errInvalidMidReplicationFactorTier    = errors.New("invalid store-gateway mid blocks replication factor tier: when mid-max-age is set, mid-replication-factor must be greater than 0")
	errInvalidReplicationFactorTiersOrder = errors.New("invalid store-gateway replication factor tiers: recent-max-age must be lower than mid-max-age")
)

// ReplicationFactorTiers gives store-gateway blocks a replication factor based on their age,
// so that recent blocks, which are queried more often, can be owned by more store-gateways
// than older ones.
//
// A block's age is measured from its MaxTime. A block younger than RecentMaxAge uses
// RecentReplicationFactor, a block younger than MidMaxAge uses MidReplicationFactor, and
// any other block uses the ring's configured replication factor. A tier with a zero max age
// is disabled.
//
// The same tiers must be configured on the store-gateway and on the querier, because both
// compute the owners of a block independently and must agree on them.
type ReplicationFactorTiers struct {
	RecentMaxAge            time.Duration
	RecentReplicationFactor int
	MidMaxAge               time.Duration
	MidReplicationFactor    int
}

// Enabled returns whether at least one tier is configured.
func (t ReplicationFactorTiers) Enabled() bool {
	return t.RecentMaxAge > 0 || t.MidMaxAge > 0
}

// ReplicationFactorFor returns the replication factor for a block with the given MaxTime
// (in milliseconds), evaluated at now. It returns 0 when the block falls in no tier, which
// ring.ReadRing.GetWithReplicationFactor interprets as the ring's configured replication factor.
func (t ReplicationFactorTiers) ReplicationFactorFor(blockMaxTime int64, now time.Time) int {
	if !t.Enabled() {
		return 0
	}

	age := now.Sub(time.UnixMilli(blockMaxTime))
	if t.RecentMaxAge > 0 && age < t.RecentMaxAge {
		return t.RecentReplicationFactor
	}
	if t.MidMaxAge > 0 && age < t.MidMaxAge {
		return t.MidReplicationFactor
	}
	return 0
}

// Validate the tiers.
func (t ReplicationFactorTiers) Validate() error {
	if t.RecentMaxAge > 0 && t.RecentReplicationFactor <= 0 {
		return errInvalidRecentReplicationFactorTier
	}
	if t.MidMaxAge > 0 && t.MidReplicationFactor <= 0 {
		return errInvalidMidReplicationFactorTier
	}
	if t.RecentMaxAge > 0 && t.MidMaxAge > 0 && t.RecentMaxAge >= t.MidMaxAge {
		return errInvalidReplicationFactorTiersOrder
	}
	return nil
}

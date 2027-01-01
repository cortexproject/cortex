package storegateway

import (
	"errors"
	"time"
)

var (
	errInvalidRecentReplicationFactorTier = errors.New("invalid store-gateway recent blocks replication factor tier: when recent-max-age is set, recent-replication-factor must be greater than 0")
	errInvalidMidReplicationFactorTier    = errors.New("invalid store-gateway mid blocks replication factor tier: when mid-max-age is set, mid-replication-factor must be greater than 0")
	errInvalidReplicationFactorTiersOrder = errors.New("invalid store-gateway replication factor tiers: recent-max-age must be lower than mid-max-age")
	errIncreasingReplicationFactorTiers   = errors.New("invalid store-gateway replication factor tiers: the replication factor must not increase with block age (recent-replication-factor >= mid-replication-factor >= replication-factor)")
)

// ReplicationFactorTiers sets a block's replication factor from its age (now - MaxTime),
// so recent blocks can be loaded by more store-gateways. Blocks outside every tier use the
// ring's replication factor. The querier and store-gateway must use the same tiers.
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
// (in milliseconds), or 0 if the block is in no tier.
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

// Validate the tiers. The replication factor must not increase with age, because the
// grace period only covers a block moving to a lower replication factor.
func (t ReplicationFactorTiers) Validate(defaultReplicationFactor int) error {
	if t.RecentMaxAge > 0 && t.RecentReplicationFactor <= 0 {
		return errInvalidRecentReplicationFactorTier
	}
	if t.MidMaxAge > 0 && t.MidReplicationFactor <= 0 {
		return errInvalidMidReplicationFactorTier
	}
	if t.RecentMaxAge > 0 && t.MidMaxAge > 0 && t.RecentMaxAge >= t.MidMaxAge {
		return errInvalidReplicationFactorTiersOrder
	}

	// Walk the enabled tiers from oldest to youngest.
	prev := defaultReplicationFactor
	if t.MidMaxAge > 0 {
		if t.MidReplicationFactor < prev {
			return errIncreasingReplicationFactorTiers
		}
		prev = t.MidReplicationFactor
	}
	if t.RecentMaxAge > 0 && t.RecentReplicationFactor < prev {
		return errIncreasingReplicationFactorTiers
	}
	return nil
}

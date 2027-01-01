package storegateway

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReplicationFactorTiers_ReplicationFactorFor(t *testing.T) {
	now := time.Now()
	maxTimeAgo := func(d time.Duration) int64 { return now.Add(-d).UnixMilli() }

	threeTiers := ReplicationFactorTiers{
		RecentMaxAge:            7 * 24 * time.Hour,
		RecentReplicationFactor: 18,
		MidMaxAge:               30 * 24 * time.Hour,
		MidReplicationFactor:    9,
	}

	tests := map[string]struct {
		tiers        ReplicationFactorTiers
		blockMaxTime int64
		expected     int
	}{
		"no tiers configured": {
			tiers:        ReplicationFactorTiers{},
			blockMaxTime: maxTimeAgo(time.Hour),
			expected:     0,
		},
		"block in the recent tier": {
			tiers:        threeTiers,
			blockMaxTime: maxTimeAgo(2 * 24 * time.Hour),
			expected:     18,
		},
		"block exactly at the recent tier boundary moves to the mid tier": {
			tiers:        threeTiers,
			blockMaxTime: maxTimeAgo(7 * 24 * time.Hour),
			expected:     9,
		},
		"block in the mid tier": {
			tiers:        threeTiers,
			blockMaxTime: maxTimeAgo(20 * 24 * time.Hour),
			expected:     9,
		},
		"block older than every tier uses the configured replication factor": {
			tiers:        threeTiers,
			blockMaxTime: maxTimeAgo(60 * 24 * time.Hour),
			expected:     0,
		},
		"only the recent tier configured, old block": {
			tiers:        ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour, RecentReplicationFactor: 18},
			blockMaxTime: maxTimeAgo(20 * 24 * time.Hour),
			expected:     0,
		},
		"only the mid tier configured, recent block": {
			tiers:        ReplicationFactorTiers{MidMaxAge: 30 * 24 * time.Hour, MidReplicationFactor: 9},
			blockMaxTime: maxTimeAgo(2 * 24 * time.Hour),
			expected:     9,
		},
		"block with samples in the future is in the recent tier": {
			tiers:        threeTiers,
			blockMaxTime: now.Add(time.Hour).UnixMilli(),
			expected:     18,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.expected, testData.tiers.ReplicationFactorFor(testData.blockMaxTime, now))
		})
	}
}

func TestReplicationFactorTiers_Validate(t *testing.T) {
	tests := map[string]struct {
		tiers    ReplicationFactorTiers
		expected error
	}{
		"no tiers configured": {
			tiers: ReplicationFactorTiers{},
		},
		"valid tiers": {
			tiers: ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour, RecentReplicationFactor: 18, MidMaxAge: 30 * 24 * time.Hour, MidReplicationFactor: 9},
		},
		"recent tier without a replication factor": {
			tiers:    ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour},
			expected: errInvalidRecentReplicationFactorTier,
		},
		"mid tier without a replication factor": {
			tiers:    ReplicationFactorTiers{MidMaxAge: 30 * 24 * time.Hour},
			expected: errInvalidMidReplicationFactorTier,
		},
		"recent tier not younger than mid tier": {
			tiers:    ReplicationFactorTiers{RecentMaxAge: 30 * 24 * time.Hour, RecentReplicationFactor: 18, MidMaxAge: 30 * 24 * time.Hour, MidReplicationFactor: 9},
			expected: errInvalidReplicationFactorTiersOrder,
		},
		"tiers equal to the default replication factor": {
			tiers: ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour, RecentReplicationFactor: 3, MidMaxAge: 30 * 24 * time.Hour, MidReplicationFactor: 3},
		},
		"recent tier lower than mid tier": {
			tiers:    ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour, RecentReplicationFactor: 6, MidMaxAge: 30 * 24 * time.Hour, MidReplicationFactor: 9},
			expected: errIncreasingReplicationFactorTiers,
		},
		"recent tier lower than the default replication factor": {
			tiers:    ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour, RecentReplicationFactor: 1},
			expected: errIncreasingReplicationFactorTiers,
		},
		"mid tier lower than the default replication factor": {
			tiers:    ReplicationFactorTiers{RecentMaxAge: 7 * 24 * time.Hour, RecentReplicationFactor: 9, MidMaxAge: 30 * 24 * time.Hour, MidReplicationFactor: 2},
			expected: errIncreasingReplicationFactorTiers,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.expected, testData.tiers.Validate(3))
		})
	}
}

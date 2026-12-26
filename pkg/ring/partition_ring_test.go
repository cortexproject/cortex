package ring

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testPartitionID             = "p-0"
	testPartitionIDOther        = "p-1"
	testPartitionInstanceID     = "ingester-az0-0"
	testPartitionInstanceAddr   = "10.0.0.1:9095"
	testPartitionInstanceZone   = "us-west-2a"
	testPartitionRegisteredTime = int64(1760000000)
	testPartitionStateTime      = int64(1760000500)
	testPartitionTokenOne       = uint32(100)
	testPartitionTokenTwo       = uint32(200)
)

// TestPartitionState_ZeroValueIsNotWritable pins the enum ordering. proto3 cannot
// distinguish an unset field from its zero value, so a default-constructed or
// partially deserialized PartitionDesc deserializes with State at whichever value
// holds 0. That value must be a non-writable one, otherwise a truncated or
// never-initialized record presents as a fully writable partition.
//
// This test exists to fail loudly if the enum is ever reordered.
func TestPartitionState_ZeroValueIsNotWritable(t *testing.T) {
	t.Parallel()

	assert.Equal(t, PartitionState(0), PARTITION_NON_READY,
		"the zero value must stay PARTITION_NON_READY; reordering this enum changes the on-disk format")

	var zeroValued PartitionDesc
	assert.Equal(t, PARTITION_NON_READY, zeroValued.GetState(),
		"a default-constructed PartitionDesc must not be writable")
	assert.NotEqual(t, PARTITION_ACTIVE, zeroValued.GetState())
}

// TestPartitionState_Names guards the text representation, which surfaces in the
// ring debug page and in any JSON rendering of the ring.
func TestPartitionState_Names(t *testing.T) {
	t.Parallel()

	for state, expected := range map[PartitionState]string{
		PARTITION_NON_READY: "PARTITION_NON_READY",
		PARTITION_ACTIVE:    "PARTITION_ACTIVE",
		PARTITION_READONLY:  "PARTITION_READONLY",
		PARTITION_DELETED:   "PARTITION_DELETED",
	} {
		assert.Equal(t, expected, state.String())
	}
}

func TestPartitionRingDesc_RoundTrip(t *testing.T) {
	t.Parallel()

	original := PartitionRingDesc{
		Partitions: map[string]PartitionDesc{
			testPartitionID: {
				State:  PARTITION_ACTIVE,
				Tokens: []uint32{testPartitionTokenOne, testPartitionTokenTwo},
				Instances: map[string]InstanceDesc{
					testPartitionInstanceID: {
						Addr:                testPartitionInstanceAddr,
						State:               ACTIVE,
						Zone:                testPartitionInstanceZone,
						RegisteredTimestamp: testPartitionRegisteredTime,
					},
				},
				RegisteredTimestamp: testPartitionRegisteredTime,
				StateTimestamp:      testPartitionStateTime,
			},
			// A tombstone, which must survive a round trip for deletion to
			// propagate rather than be dropped on the floor.
			testPartitionIDOther: {
				State:          PARTITION_DELETED,
				StateTimestamp: testPartitionStateTime,
			},
		},
	}

	encoded, err := original.Marshal()
	require.NoError(t, err)

	var decoded PartitionRingDesc
	require.NoError(t, decoded.Unmarshal(encoded))

	assert.Equal(t, original, decoded)
	assert.True(t, original.Equal(decoded))

	// Spot-check each field individually, so a field-number change fails here
	// rather than silently in production.
	require.Contains(t, decoded.Partitions, testPartitionID)
	active := decoded.Partitions[testPartitionID]
	assert.Equal(t, PARTITION_ACTIVE, active.State)
	assert.Equal(t, testPartitionRegisteredTime, active.RegisteredTimestamp)
	assert.Equal(t, testPartitionStateTime, active.StateTimestamp)
	assert.Equal(t, testPartitionInstanceZone, active.Instances[testPartitionInstanceID].Zone)

	require.Contains(t, decoded.Partitions, testPartitionIDOther)
	assert.Equal(t, PARTITION_DELETED, decoded.Partitions[testPartitionIDOther].State)
}

// TestPartitionDesc_InstancesAreValuesNotPointers documents the consequence of
// nullable=false on both maps: entries are values, so mutating one is a
// read-modify-write rather than a pointer dereference. Callers that change a
// partition have to write the struct back into the map.
func TestPartitionDesc_InstancesAreValuesNotPointers(t *testing.T) {
	t.Parallel()

	desc := PartitionRingDesc{
		Partitions: map[string]PartitionDesc{
			testPartitionID: {State: PARTITION_NON_READY},
		},
	}

	partition := desc.Partitions[testPartitionID]
	partition.State = PARTITION_ACTIVE

	assert.Equal(t, PARTITION_NON_READY, desc.Partitions[testPartitionID].State,
		"mutating the copy must not affect the map; mutations require a write-back")

	desc.Partitions[testPartitionID] = partition
	assert.Equal(t, PARTITION_ACTIVE, desc.Partitions[testPartitionID].State)
}

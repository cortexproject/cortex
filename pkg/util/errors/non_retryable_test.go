package errors

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNonRetryableError(t *testing.T) {
	sentinel := errors.New("sentinel")

	t.Run("nil stays nil", func(t *testing.T) {
		require.NoError(t, NewNonRetryableError(nil))
		require.False(t, IsNonRetryableError(nil))
	})

	t.Run("plain error is retryable", func(t *testing.T) {
		require.False(t, IsNonRetryableError(sentinel))
	})

	t.Run("wrapped error keeps its identity and message", func(t *testing.T) {
		err := NewNonRetryableError(sentinel)
		require.True(t, IsNonRetryableError(err))
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, sentinel.Error(), err.Error())
	})

	t.Run("detected through further wrapping", func(t *testing.T) {
		err := fmt.Errorf("listing: %w", NewNonRetryableError(sentinel))
		require.True(t, IsNonRetryableError(err))
		require.ErrorIs(t, err, sentinel)
	})
}

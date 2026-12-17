package errors

import (
	"errors"
)

// NonRetryableError wraps an error that a retrying caller must return as is,
// without retrying the operation that produced it.
//
// A typical use is the sentinel an objstore Iter callback returns to stop the
// iteration early once it has found what it was looking for. The bucket client
// returns the callback error unchanged, so a retrying bucket wrapper can not tell
// it apart from a transient storage error and would otherwise retry the whole
// listing.
type NonRetryableError struct {
	Err error
}

// NewNonRetryableError wraps err so that retrying callers do not retry it.
// It returns nil if err is nil.
func NewNonRetryableError(err error) error {
	if err == nil {
		return nil
	}
	return &NonRetryableError{Err: err}
}

func (e *NonRetryableError) Error() string {
	return e.Err.Error()
}

// Unwrap To support errors.Is() and errors.As() on the wrapped error.
func (e *NonRetryableError) Unwrap() error {
	return e.Err
}

// IsNonRetryableError returns true if err, or any error it wraps, is a NonRetryableError.
func IsNonRetryableError(err error) bool {
	var e *NonRetryableError
	return errors.As(err, &e)
}

// Package comms holds shared helpers for the email/SMS command lane ported
// from vihi-comms-service (Node). Failure semantics mirror the Node service:
// ANY handler failure (parse, validation, template, transport) is published
// to the DLQ immediately and the message is acked — there is no retry lane.
// PermanentError is kept as a classification marker (validation vs transport)
// for the DLQ `details.errorType` field and for tests.
package comms

import (
	"errors"
	"fmt"
)

// PermanentError wraps a non-retryable failure (validation, unknown template,
// malformed payload). Under Node-parity semantics every failure goes to the
// DLQ regardless, so this only affects classification, not retries.
type PermanentError struct {
	Err error
	// Details carries structured context for the DLQ envelope `details`
	// field (errorType, validation errors, missing template variables, ...).
	Details map[string]any
}

func (e *PermanentError) Error() string { return e.Err.Error() }

func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent builds a non-retryable error.
func Permanent(format string, args ...any) error {
	return &PermanentError{Err: fmt.Errorf(format, args...)}
}

// PermanentDetailed builds a non-retryable error carrying DLQ details.
func PermanentDetailed(details map[string]any, format string, args ...any) error {
	return &PermanentError{Err: fmt.Errorf(format, args...), Details: details}
}

// IsPermanent reports whether err (or anything it wraps) is a PermanentError.
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}

// DetailedError attaches DLQ details to an otherwise retryable-class error
// (e.g. a 2Factor response body snippet on a transport failure).
type DetailedError struct {
	Err     error
	Details map[string]any
}

func (e *DetailedError) Error() string { return e.Err.Error() }

func (e *DetailedError) Unwrap() error { return e.Err }

// WithDetails wraps err with DLQ details. Returns nil when err is nil.
func WithDetails(err error, details map[string]any) error {
	if err == nil {
		return nil
	}
	return &DetailedError{Err: err, Details: details}
}

// ErrorDetails extracts the innermost attached details map from err's chain,
// or nil when none is attached.
func ErrorDetails(err error) map[string]any {
	for err != nil {
		switch e := err.(type) { //nolint:errorlint // walking the chain manually
		case *PermanentError:
			if e.Details != nil {
				return e.Details
			}
		case *DetailedError:
			if e.Details != nil {
				return e.Details
			}
		}
		err = errors.Unwrap(err)
	}
	return nil
}

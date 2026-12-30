// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package exporter

import (
	"errors"
	"time"
)

// PermanentError marks an export error that retrying cannot fix: the backend
// rejected this specific batch (HTTP 400 or 413, gRPC InvalidArgument). The
// consumer drops a batch that fails with a PermanentError instead of
// retrying it forever and blocking the queue behind it.
//
// Errors that affect every batch (authentication, a wrong endpoint, server
// faults) are deliberately not permanent, so a misconfiguration or an outage
// never causes data to be dropped.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }

func (e *PermanentError) Unwrap() error { return e.Err }

// IsPermanent reports whether err, or an error it wraps, is a PermanentError.
func IsPermanent(err error) bool {
	_, ok := errors.AsType[*PermanentError](err)
	return ok
}

// RetryAfterError is a retryable error for which the backend said how long to
// wait before the next attempt (HTTP Retry-After, gRPC RetryInfo).
type RetryAfterError struct {
	Err   error
	Delay time.Duration
}

func (e *RetryAfterError) Error() string { return e.Err.Error() }

func (e *RetryAfterError) Unwrap() error { return e.Err }

// RetryDelay returns the delay that the backend asked for before the next
// attempt, if err carries one.
func RetryDelay(err error) (time.Duration, bool) {
	if t, ok := errors.AsType[*RetryAfterError](err); ok {
		return t.Delay, true
	}
	return 0, false
}

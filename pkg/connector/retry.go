// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"
)

// How long to wait between tries. Variables so tests can make them short.
var (
	backoffBase = time.Second
	backoffMax  = 5 * time.Minute
	// A request is retried in place only while the wait is at most this;
	// a longer wait is the caller's (the feed loop's) to sit out.
	inlineWaitMax = 30 * time.Second
	inlineRetries = 3
	// The longest Retry-After believed; a longer one is waited this long.
	retryAfterMax = 15 * time.Minute
)

// backoff is exponential with jitter, from backoffBase to backoffMax, and
// takes the server's Retry-After over its own guess.
type backoff struct{ n int }

func (b *backoff) next(err error) time.Duration {
	var ae *apiError
	if errors.As(err, &ae) && ae.RetryAfter > 0 {
		b.n++
		return min(ae.RetryAfter, retryAfterMax)
	}
	d := backoffBase << min(b.n, 20)
	if d <= 0 || d > backoffMax {
		d = backoffMax
	}
	b.n++
	return d/2 + rand.N(d/2+1)
}

func (b *backoff) reset() { b.n = 0 }

// transient is a failure worth trying again: a dropped connection, the
// inbox restarting or shedding load. Not a refusal, nor a 410.
func transient(err error) bool {
	var de *decodeError
	if err == nil || errors.Is(err, ErrResync) || errors.Is(err, context.Canceled) ||
		errors.Is(err, errTooLarge) || errors.As(err, &de) {
		return false
	}
	var ae *apiError
	if errors.As(err, &ae) {
		switch ae.Status {
		case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
			http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	return true // the request did not get an answer at all
}

// unauthorized is the session itself being refused: a bad or revoked
// refresh token, a tenant secret the inbox does not take.
func unauthorized(err error) bool {
	var ae *apiError
	if !errors.As(err, &ae) {
		return false
	}
	return ae.Status == http.StatusUnauthorized || ae.Status == http.StatusForbidden ||
		(ae.Status == http.StatusBadRequest && ae.refresh)
}

// permanent is a file that will not come however often it is asked for.
func permanent(err error) bool {
	if errors.Is(err, errTooLarge) {
		return true
	}
	var ae *apiError
	if errors.As(err, &ae) {
		switch ae.Status {
		case http.StatusNotFound, http.StatusGone, http.StatusRequestEntityTooLarge,
			http.StatusUnprocessableEntity, http.StatusRequestedRangeNotSatisfiable:
			return true
		}
	}
	return false
}

// reason is a short label for an error, for metrics.
func reason(err error) string {
	var ae *apiError
	if errors.As(err, &ae) {
		return strconv.Itoa(ae.Status)
	}
	if errors.Is(err, ErrResync) {
		return "410"
	}
	return "network"
}

// retryAfter reads a Retry-After header: seconds, or an HTTP date.
func retryAfter(h http.Header) time.Duration {
	v := h.Get("Retry-After")
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if at, err := http.ParseTime(v); err == nil {
		return max(time.Until(at), 0)
	}
	return 0
}

// sleep waits d, or less if ctx ends; false when it did.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

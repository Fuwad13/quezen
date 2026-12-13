// Package ratelimiter limits requests per client key (usually the client IP).
package ratelimiter

import "time"

type RateLimiter interface {
	// Allow reports whether a request from key may proceed. When it may not,
	// the duration is how long until the client's window resets.
	Allow(key string) (bool, time.Duration)
}

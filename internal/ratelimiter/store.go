package ratelimiter

import (
	"context"
	"time"
)

const KeyPrefix = "{quezen:rl}:"

type Take struct {
	Key     string
	Limit   int
	Window  time.Duration
	Enforce bool
}

type Result struct {
	OK         bool
	Remaining  int
	RetryAfter time.Duration
	Reset      time.Duration
}

type Lease struct {
	Key string
	ID  string
}

type Store interface {
	Take(ctx context.Context, takes []Take) ([]Result, error)
	Hold(ctx context.Context, lease Lease, limit int, enforce bool, ttl time.Duration) (bool, error)
	Renew(ctx context.Context, leases []Lease, ttl time.Duration) error
	Release(ctx context.Context, lease Lease) error
}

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

type Store interface {
	Take(ctx context.Context, takes []Take) ([]Result, error)
}

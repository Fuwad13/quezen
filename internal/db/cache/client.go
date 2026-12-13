// Package cache provides a small key/value cache interface with a Redis
// implementation and a no-op fallback used when Redis is disabled.
package cache

import (
	"context"
	"errors"
	"time"
)

var ErrKeyNotFound = errors.New("key not found")

type CacheClient interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Set(ctx context.Context, key string, value any, expiry time.Duration) error
	Delete(ctx context.Context, key string) error
	Ping(ctx context.Context) error
	Close() error
}

type NoOpCacheClient struct{}

func (nc *NoOpCacheClient) Get(ctx context.Context, key string) ([]byte, error) {
	return nil, ErrKeyNotFound
}

func (nc *NoOpCacheClient) Set(ctx context.Context, key string, value any, expiry time.Duration) error {
	return nil
}

func (nc *NoOpCacheClient) Delete(ctx context.Context, key string) error {
	return nil
}

func (nc *NoOpCacheClient) Ping(ctx context.Context) error {
	return nil
}

func (nc *NoOpCacheClient) Close() error {
	return nil
}

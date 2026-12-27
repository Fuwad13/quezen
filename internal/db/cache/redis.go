package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

var errInvalidDSN = errors.New("invalid redis dsn, want redis:// or rediss://user:password@host:port/database and no unsupported query parameters")

type redisLogger struct {
	logger *zap.SugaredLogger
}

func (l redisLogger) Printf(_ context.Context, format string, v ...any) {
	l.logger.Debugf(format, v...)
}

func SetLogger(logger *zap.SugaredLogger) {
	redis.SetLogger(redisLogger{logger: logger})
}

type RedisClient struct {
	client *redis.Client
}

func NewRedisClient(dsn string) (*RedisClient, error) {
	opts, err := redis.ParseURL(dsn)
	if err != nil {
		return nil, errInvalidDSN
	}
	opts.ContextTimeoutEnabled = true
	opts.MaxRetries = -1
	opts.DialTimeout = time.Second
	opts.DialerRetries = 1
	opts.MinIdleConns = 5

	return &RedisClient{
		client: redis.NewClient(opts),
	}, nil
}

func (rc *RedisClient) Redis() *redis.Client {
	return rc.client
}

func (rc *RedisClient) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := rc.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (rc *RedisClient) Set(ctx context.Context, key string, value any, expiry time.Duration) error {
	return rc.client.Set(ctx, key, value, expiry).Err()
}

func (rc *RedisClient) Delete(ctx context.Context, key string) error {
	return rc.client.Del(ctx, key).Err()
}

func (rc *RedisClient) Ping(ctx context.Context) error {
	return rc.client.Ping(ctx).Err()
}

func (rc *RedisClient) Close() error {
	return rc.client.Close()
}

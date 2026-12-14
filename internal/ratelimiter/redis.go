package ratelimiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const redisKeyPrefix = "ratelimit:"

var fixedWindowScript = redis.NewScript(`
local count = redis.call("INCR", KEYS[1])
local ttl = redis.call("PTTL", KEYS[1])
if ttl < 0 then
	redis.call("PEXPIRE", KEYS[1], ARGV[1])
	ttl = tonumber(ARGV[1])
end
return {count, ttl}
`)

type RedisFixedWindowRateLimiter struct {
	client redis.Scripter
	limit  int
	window time.Duration
}

func NewRedisFixedWindowRateLimiter(client redis.Scripter, limit int, w time.Duration) *RedisFixedWindowRateLimiter {
	return &RedisFixedWindowRateLimiter{client: client, limit: limit, window: w}
}

func (rl *RedisFixedWindowRateLimiter) Allow(ctx context.Context, key string) (bool, time.Duration, error) {
	res, err := fixedWindowScript.Run(ctx, rl.client, []string{redisKeyPrefix + key}, rl.window.Milliseconds()).Int64Slice()
	if err != nil {
		return true, 0, fmt.Errorf("rate limit %s: %w", key, err)
	}
	if len(res) != 2 {
		return true, 0, fmt.Errorf("rate limit %s: unexpected reply %v", key, res)
	}

	if res[0] <= int64(rl.limit) {
		return true, 0, nil
	}
	return false, time.Duration(res[1]) * time.Millisecond, nil
}

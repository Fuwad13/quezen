package ratelimiter

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	//go:embed take.lua
	takeSource string
	//go:embed hold.lua
	holdSource string
	//go:embed renew.lua
	renewSource string

	takeScript  = redis.NewScript(takeSource)
	holdScript  = redis.NewScript(holdSource)
	renewScript = redis.NewScript(renewSource)
)

type RedisStore struct {
	client *redis.Client
	prefix string
}

func NewRedisStore(client *redis.Client, prefix string) *RedisStore {
	client.AddHook(dialErrorHook{})
	return &RedisStore{client: client, prefix: prefix}
}

type dialErrorHook struct{}

func (dialErrorHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := next(ctx, network, addr)
		if err != nil {
			return nil, &net.OpError{Op: "dial", Net: network, Err: err}
		}
		return conn, nil
	}
}

func (dialErrorHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (dialErrorHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (s *RedisStore) Take(ctx context.Context, takes []Take) ([]Result, error) {
	if len(takes) == 0 {
		return []Result{}, nil
	}

	keys := make([]string, 0, len(takes))
	args := make([]any, 0, 3*len(takes))
	for _, t := range takes {
		keys = append(keys, s.prefix+t.Key)
		args = append(args, t.Window.Microseconds(), t.Limit, flag(t.Enforce))
	}

	var reply []any
	err := s.rerunWhenClosed(ctx, func() (err error) {
		reply, err = takeScript.Run(ctx, s.client, keys, args...).Slice()
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("run take script: %w", err)
	}
	return parseReply(reply, takes)
}

func (s *RedisStore) Hold(ctx context.Context, lease Lease, limit int, enforce bool, ttl time.Duration) (bool, error) {
	var room int
	err := s.rerunWhenClosed(ctx, func() (err error) {
		room, err = holdScript.Run(ctx, s.client, []string{s.prefix + lease.Key}, lease.ID, limit, flag(enforce), ttl.Milliseconds()).Int()
		return err
	})
	if err != nil {
		return false, fmt.Errorf("run hold script: %w", err)
	}
	return room == 1, nil
}

func (s *RedisStore) Renew(ctx context.Context, leases []Lease, ttl time.Duration) error {
	keys := make([]string, 0, len(leases))
	args := make([]any, 0, 1+len(leases))
	args = append(args, ttl.Milliseconds())
	for _, lease := range leases {
		keys = append(keys, s.prefix+lease.Key)
		args = append(args, lease.ID)
	}

	err := s.rerunWhenClosed(ctx, func() error {
		return renewScript.Run(ctx, s.client, keys, args...).Err()
	})
	if err != nil {
		return fmt.Errorf("run renew script: %w", err)
	}
	return nil
}

func (s *RedisStore) Release(ctx context.Context, lease Lease) error {
	err := s.rerunWhenClosed(ctx, func() error {
		return s.client.ZRem(ctx, s.prefix+lease.Key, lease.ID).Err()
	})
	if err != nil {
		return fmt.Errorf("remove lease: %w", err)
	}
	return nil
}

func (s *RedisStore) rerunWhenClosed(ctx context.Context, run func() error) error {
	for reruns := s.client.Options().PoolSize; ; reruns-- {
		err := run()
		if err == nil || reruns <= 0 || ctx.Err() != nil || !connectionClosed(err) {
			return err
		}
	}
}

func flag(on bool) int {
	if on {
		return 1
	}
	return 0
}

func connectionClosed(err error) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Op != "dial" && !opErr.Timeout()
	}
	var sysErr *os.SyscallError
	if errors.As(err, &sysErr) {
		return !sysErr.Timeout()
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
}

func parseReply(reply []any, takes []Take) ([]Result, error) {
	if len(reply) != len(takes) {
		return nil, fmt.Errorf("take script returned %d results, want %d", len(reply), len(takes))
	}

	results := make([]Result, len(takes))
	for i, item := range reply {
		row, ok := item.([]any)
		if !ok || len(row) != 4 {
			return nil, fmt.Errorf("take script returned result %v, want 4 values", item)
		}
		var values [4]int64
		for j, v := range row {
			if values[j], ok = v.(int64); !ok {
				return nil, fmt.Errorf("take script returned %T, want an integer", v)
			}
		}
		results[i] = Result{
			OK:         values[0] == 1,
			Remaining:  min(int(values[1]), takes[i].Limit-1),
			RetryAfter: time.Duration(values[2]) * time.Microsecond,
			Reset:      time.Duration(values[3]) * time.Microsecond,
		}
	}
	return results, nil
}

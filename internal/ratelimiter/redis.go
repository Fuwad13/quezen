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

//go:embed take.lua
var takeSource string

var takeScript = redis.NewScript(takeSource)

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
		enforce := 0
		if t.Enforce {
			enforce = 1
		}
		keys = append(keys, s.prefix+t.Key)
		args = append(args, t.Window.Microseconds(), t.Limit, enforce)
	}

	reply, err := s.runTakeScript(ctx, keys, args)
	if err != nil {
		return nil, fmt.Errorf("run take script: %w", err)
	}
	return parseReply(reply, takes)
}

func (s *RedisStore) runTakeScript(ctx context.Context, keys []string, args []any) ([]any, error) {
	for reruns := s.client.Options().PoolSize; ; reruns-- {
		reply, err := takeScript.Run(ctx, s.client, keys, args...).Slice()
		if err == nil || reruns <= 0 || ctx.Err() != nil || !connectionClosed(err) {
			return reply, err
		}
	}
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

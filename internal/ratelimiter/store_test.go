package ratelimiter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const envRedisURL = "TEST_REDIS_URL"

func forEachStore(t *testing.T, test func(t *testing.T, s Store)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		test(t, NewMemoryStore())
	})
	t.Run("redis", func(t *testing.T) {
		t.Parallel()
		test(t, newTestRedisStore(t))
	})
}

func testRedisOptions(t *testing.T) *redis.Options {
	t.Helper()
	url := os.Getenv(envRedisURL)
	if url == "" {
		if os.Getenv("CI") != "" {
			t.Fatal(envRedisURL + " is not set")
		}
		t.Skip(envRedisURL + " is not set")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatalf("parse %s: %v", envRedisURL, err)
	}
	return opts
}

func newTestRedisStore(t *testing.T) *RedisStore {
	t.Helper()
	opts := testRedisOptions(t)
	client := redis.NewClient(opts)
	random := make([]byte, 8)
	rand.Read(random)
	prefix := "{test:" + hex.EncodeToString(random) + "}:"

	t.Cleanup(func() {
		defer client.Close()
		ctx := context.Background()
		keys := client.Scan(ctx, 0, prefix+"*", 100).Iterator()
		for key := range keys.Vals(ctx) {
			if err := client.Del(ctx, key).Err(); err != nil {
				t.Errorf("delete test key: %v", err)
			}
		}
		if err := keys.Err(); err != nil {
			t.Errorf("scan test keys: %v", err)
		}
	})
	return NewRedisStore(client, prefix)
}

func enforced(key string, limit int, window time.Duration) Take {
	return Take{Key: key, Limit: limit, Window: window, Enforce: true}
}

func take(t *testing.T, s Store, takes ...Take) []Result {
	t.Helper()
	results, err := s.Take(t.Context(), takes)
	if err != nil {
		t.Fatalf("Take() error = %v", err)
	}
	if len(results) != len(takes) {
		t.Fatalf("Take() returned %d results, want %d", len(results), len(takes))
	}
	return results
}

func wantAllowed(t *testing.T, got Result, remaining int) {
	t.Helper()
	if !got.OK || got.Remaining != remaining || got.RetryAfter != 0 {
		t.Fatalf("result = %+v, want OK with %d remaining", got, remaining)
	}
}

func wantRefused(t *testing.T, got Result, maxWait time.Duration) {
	t.Helper()
	if got.OK || got.Remaining != 0 || got.RetryAfter <= 0 || got.RetryAfter > maxWait {
		t.Fatalf("result = %+v, want refused with a wait in (0, %v]", got, maxWait)
	}
}

func TestTakeAllowsTheLimitThenRefuses(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		key := enforced("a", 3, 3*time.Second)
		for _, remaining := range []int{2, 1, 0} {
			wantAllowed(t, take(t, s, key)[0], remaining)
		}

		got := take(t, s, key)[0]
		wantRefused(t, got, time.Second)
		if got.Reset <= 2*time.Second || got.Reset > 3*time.Second {
			t.Fatalf("Reset = %v, want in (2s, 3s]", got.Reset)
		}
	})
}

func TestTakeRefillsEvenly(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		key := enforced("a", 3, 3*time.Second)
		for range 3 {
			take(t, s, key)
		}
		refused := take(t, s, key)[0]
		wantRefused(t, refused, time.Second)

		time.Sleep(refused.RetryAfter + 50*time.Millisecond)

		wantAllowed(t, take(t, s, key)[0], 0)
		wantRefused(t, take(t, s, key)[0], time.Second)
	})
}

func TestRefusedTakeUsesNoQuota(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		a := enforced("a", 1, time.Minute)
		b := enforced("b", 5, time.Minute)

		first := take(t, s, a, b)
		wantAllowed(t, first[0], 0)
		wantAllowed(t, first[1], 4)

		second := take(t, s, a, b)
		wantRefused(t, second[0], time.Minute)
		wantAllowed(t, second[1], 3)

		wantAllowed(t, take(t, s, b)[0], 3)
	})
}

func TestReportOnlyTakeNeverBlocksOthers(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		a := enforced("a", 1, time.Minute)
		a.Enforce = false
		b := enforced("b", 5, time.Minute)
		take(t, s, a, b)

		second := take(t, s, a, b)
		wantRefused(t, second[0], time.Minute)
		wantAllowed(t, second[1], 3)

		wantAllowed(t, take(t, s, b)[0], 2)
	})
}

func TestLoweredLimitWaitsAtMostOneWindow(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		for range 10 {
			if got := take(t, s, enforced("a", 10, 2*time.Second))[0]; !got.OK {
				t.Fatalf("result = %+v, want OK", got)
			}
		}

		wantRefused(t, take(t, s, enforced("a", 1, 2*time.Second))[0], 2*time.Second)
	})
}

func TestShortenedWindowWaitsAtMostTheNewWindow(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		take(t, s, enforced("a", 1, 10*time.Second))

		wantRefused(t, take(t, s, enforced("a", 1, 2*time.Second))[0], 2*time.Second)
	})
}

func TestShortenedWindowEndsAfterTheWaitItGave(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		take(t, s, enforced("a", 1, 10*time.Second))
		refused := take(t, s, enforced("a", 1, time.Second))[0]
		wantRefused(t, refused, time.Second)

		time.Sleep(refused.RetryAfter + 50*time.Millisecond)

		wantAllowed(t, take(t, s, enforced("a", 1, time.Second))[0], 0)
	})
}

func TestLimitThatDoesNotDivideTheWindowIsExact(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		key := enforced("a", 7, time.Minute)
		for remaining := 6; remaining >= 0; remaining-- {
			wantAllowed(t, take(t, s, key)[0], remaining)
		}

		wantRefused(t, take(t, s, key)[0], time.Minute)
	})
}

func TestKeysAreIndependent(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		a := enforced("a", 2, time.Minute)
		take(t, s, a)
		take(t, s, a)
		wantRefused(t, take(t, s, a)[0], time.Minute)

		wantAllowed(t, take(t, s, enforced("b", 2, time.Minute))[0], 1)
	})
}

func TestConcurrentTakesNeverExceedTheLimit(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			allowed int
		)
		for range 50 {
			wg.Go(func() {
				results, err := s.Take(t.Context(), []Take{enforced("a", 10, time.Minute)})
				if err != nil {
					t.Errorf("Take() error = %v", err)
					return
				}
				if results[0].OK {
					mu.Lock()
					defer mu.Unlock()
					allowed++
				}
			})
		}
		wg.Wait()

		if allowed != 10 {
			t.Fatalf("allowed %d takes, want 10", allowed)
		}
	})
}

func TestTakeOfNothingReturnsNothing(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		take(t, s)
	})
}

func TestTakeOfNothingDoesNotCallRedis(t *testing.T) {
	t.Parallel()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	client.Close()

	results, err := NewRedisStore(client, KeyPrefix).Take(t.Context(), nil)
	if err != nil || len(results) != 0 {
		t.Fatalf("Take() = %v, %v; want no results and no error", results, err)
	}
}

func TestUnexpectedRedisReplyIsAnError(t *testing.T) {
	t.Parallel()
	row := []any{int64(1), int64(0), int64(0), int64(0)}
	replies := map[string][]any{
		"missing row":    {},
		"extra row":      {row, row},
		"row not a list": {int64(1)},
		"short row":      {[]any{int64(1), int64(0), int64(0)}},
		"not an integer": {[]any{int64(1), "0", int64(0), int64(0)}},
	}

	for name, reply := range replies {
		if results, err := parseReply(reply, []Take{enforced("a", 1, time.Minute)}); err == nil {
			t.Errorf("%s: parseReply() = %v, want an error", name, results)
		}
	}
}

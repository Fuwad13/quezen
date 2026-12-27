package cache

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const testPassword = "s3cretpw"

func TestMalformedDSNErrorHidesThePassword(t *testing.T) {
	for _, dsn := range []string{
		"redis://default:" + testPassword + "@localhost:notaport/0",
		"redis://default:" + testPassword + "/x@localhost:6379/0",
		"redis://default:" + testPassword + "%zz@localhost:6379/0",
		"redis://default:12/" + testPassword + "@localhost:6379",
		"http://default:" + testPassword + "@localhost:6379",
		"rediss://default:" + testPassword + "@localhost:6379/0?" + testPassword + "=1",
	} {
		_, err := NewRedisClient(dsn)
		if err == nil {
			t.Errorf("%s: no error", dsn)
			continue
		}
		if strings.Contains(err.Error(), testPassword) {
			t.Errorf("error holds the password: %v", err)
		}
		for _, cause := range []string{"redis://", "rediss://", "query parameters"} {
			if !strings.Contains(err.Error(), cause) {
				t.Errorf("error %q does not name %s", err, cause)
			}
		}
	}
}

func TestRedisClientDialsOnceAndLogsThroughZap(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	SetLogger(zap.New(core).Sugar())

	rc, err := NewRedisClient("redis://default:" + testPassword + "@127.0.0.1:1/0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rc.Close() })

	opts := rc.Redis().Options()
	if !opts.ContextTimeoutEnabled || opts.MaxRetries != 0 || opts.DialTimeout != time.Second || opts.DialerRetries != 1 {
		t.Errorf("context timeout %v, retries %d, dial timeout %v, dial attempts %d; want true, 0, 1s, 1",
			opts.ContextTimeoutEnabled, opts.MaxRetries, opts.DialTimeout, opts.DialerRetries)
	}

	if err := rc.Ping(t.Context()); err == nil {
		t.Fatal("ping of a closed port succeeded")
	}
	if logs.Len() == 0 {
		t.Fatal("go-redis logged nothing through zap")
	}
	for _, entry := range logs.All() {
		if entry.Level != zap.DebugLevel {
			t.Errorf("logged at %v, want debug: %s", entry.Level, entry.Message)
		}
		if line := entry.Message + fmt.Sprint(entry.ContextMap()); strings.Contains(line, testPassword) {
			t.Errorf("log line holds the password: %s", line)
		}
	}
}

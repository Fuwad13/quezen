package live

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

type published struct{ queueID, version int64 }

type recorder struct {
	mu      sync.Mutex
	pubs    []published
	resyncs int
	changed chan struct{}
}

func newRecorder() *recorder {
	return &recorder{changed: make(chan struct{}, 100)}
}

func (r *recorder) Subscribe(int64) Subscription { return nil }
func (r *recorder) Done() <-chan struct{}        { return nil }

func (r *recorder) Publish(queueID, version int64) {
	r.mu.Lock()
	r.pubs = append(r.pubs, published{queueID, version})
	r.mu.Unlock()
	r.changed <- struct{}{}
}

func (r *recorder) Resync() {
	r.mu.Lock()
	r.resyncs++
	r.mu.Unlock()
	r.changed <- struct{}{}
}

func (r *recorder) waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		r.mu.Lock()
		done := ok()
		r.mu.Unlock()
		if done {
			return
		}
		select {
		case <-r.changed:
		case <-deadline:
			t.Fatal("timed out waiting for the listener")
		}
	}
}

func TestListenerPublishesNotifications(t *testing.T) {
	pool := pgtest.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	rec := newRecorder()
	l := NewListener(pool.Config().ConnConfig, rec, zap.NewNop().Sugar())
	l.minBackoff = 10 * time.Millisecond
	stopped := make(chan struct{})
	go func() { l.Run(ctx); close(stopped) }()
	t.Cleanup(func() { cancel(); <-stopped })

	waitListening(t, pool)
	for _, payload := range []string{"garbage", "7:12"} {
		if _, err := pool.Exec(ctx, "SELECT pg_notify('queue_changed', $1)", payload); err != nil {
			t.Fatal(err)
		}
	}
	rec.waitFor(t, func() bool { return len(rec.pubs) >= 1 })
	if len(rec.pubs) != 1 || rec.pubs[0] != (published{7, 12}) {
		t.Fatalf("published = %v, want only {7 12}", rec.pubs)
	}

	if _, err := pool.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query = 'LISTEN queue_changed'"); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, func() bool { return rec.resyncs == 1 })
	waitListening(t, pool)
	if _, err := pool.Exec(ctx, "SELECT pg_notify('queue_changed', '7:13')"); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, func() bool { return len(rec.pubs) == 2 })
	if rec.pubs[1] != (published{7, 13}) {
		t.Fatalf("published after reconnect = %v, want {7 13}", rec.pubs[1])
	}
}

func waitListening(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query = 'LISTEN queue_changed'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("listener never started listening")
}

package live

import (
	"context"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/jackc/pgx/v5"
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

type listenTracer struct {
	mu        sync.Mutex
	connected []float64
	values    func() map[string]float64
}

func (l *listenTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (l *listenTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.CommandTag.String() != "LISTEN" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.connected = append(l.connected, l.values()["live_listener_connected"])
}

func TestListenerReportsItsConnection(t *testing.T) {
	pool := pgtest.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	tracer := &listenTracer{values: func() map[string]float64 { return metricValues(t) }}
	config := pool.Config().ConnConfig
	config.Tracer = tracer
	l := NewListener(config, newRecorder(), zap.NewNop().Sugar())
	l.minBackoff = 500 * time.Millisecond
	stopped := make(chan struct{})
	waitConnected := func(want float64) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if metricValues(t)["live_listener_connected"] == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("live_listener_connected never became %v", want)
	}

	if v, ok := metricValues(t)["live_listener_connected"]; !ok || v != 0 {
		t.Fatalf("live_listener_connected = %v, %v before the listener runs; want 0", v, ok)
	}
	go func() { l.Run(ctx); close(stopped) }()
	t.Cleanup(func() { cancel(); <-stopped })
	waitConnected(1)

	tag, err := pool.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query = 'LISTEN queue_changed'")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("ended %d connections, %v; want 1", tag.RowsAffected(), err)
	}
	waitConnected(0)
	waitConnected(1)

	cancel()
	<-stopped
	waitConnected(0)
	if !slices.Equal(tracer.connected, []float64{0, 0}) {
		t.Fatalf("live_listener_connected as LISTEN finished = %v, want 0 both times", tracer.connected)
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

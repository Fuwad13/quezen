package ratelimiter

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

var (
	_ Source         = (*LiveSettings)(nil)
	_ SettingsReader = (*repo.Queries)(nil)
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

var errReadFailed = errors.New("read failed")

type fakeReader struct {
	mu          sync.Mutex
	rows        []repo.RateLimit
	err         error
	reads       int
	hasDeadline bool
}

func (r *fakeReader) ListRateLimits(ctx context.Context) ([]repo.RateLimit, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	_, r.hasDeadline = ctx.Deadline()
	return r.rows, r.err
}

func (r *fakeReader) set(rows []repo.RateLimit, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows, r.err = rows, err
}

func (r *fakeReader) state() (reads int, hasDeadline bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads, r.hasDeadline
}

func maxCount(n int32) pgtype.Int4 {
	return pgtype.Int4{Int32: n, Valid: true}
}

func mode(m Mode) pgtype.Text {
	return pgtype.Text{String: string(m), Valid: true}
}

func row(id ID, limit pgtype.Int4, m pgtype.Text) repo.RateLimit {
	return repo.RateLimit{Name: string(id.Name), Scope: string(id.Scope), MaxCount: limit, Mode: m}
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func run(t *testing.T, s *LiveSettings) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after its context was cancelled")
		}
	}
	t.Cleanup(stop)
	return stop
}

func TestMerge(t *testing.T) {
	id := ID{JoinQueue, User}
	def := Defaults()[id]
	for name, tc := range map[string]struct {
		rows []repo.RateLimit
		want Rule
	}{
		"no rows":       {want: def},
		"only a limit":  {rows: []repo.RateLimit{row(id, maxCount(9), pgtype.Text{})}, want: Rule{Limit: 9, Window: def.Window, Mode: def.Mode}},
		"only a mode":   {rows: []repo.RateLimit{row(id, pgtype.Int4{}, mode(Report))}, want: Rule{Limit: def.Limit, Window: def.Window, Mode: Report}},
		"both":          {rows: []repo.RateLimit{row(id, maxCount(1), mode(Off))}, want: Rule{Limit: 1, Window: def.Window, Mode: Off}},
		"limit of zero": {rows: []repo.RateLimit{row(id, maxCount(0), mode(Report))}, want: Rule{Limit: def.Limit, Window: def.Window, Mode: Report}},
		"negative":      {rows: []repo.RateLimit{row(id, maxCount(-3), pgtype.Text{})}, want: def},
	} {
		t.Run(name, func(t *testing.T) {
			want := Defaults()
			want[id] = tc.want
			if got := Merge(tc.rows); !maps.Equal(got, want) {
				t.Fatalf("Merge = %v, want %v", got, want)
			}
		})
	}
}

func TestMergeIgnoresUnknownRows(t *testing.T) {
	known := ID{Requests, IP}
	got := Merge([]repo.RateLimit{
		row(ID{"future_limit", IP}, maxCount(1), mode(Off)),
		row(ID{Requests, "device"}, maxCount(1), mode(Off)),
		row(ID{JoinQueue, IP}, maxCount(1), mode("future_mode")),
		row(known, maxCount(7), pgtype.Text{}),
	})
	want := Defaults()
	want[known] = Rule{Limit: 7, Window: time.Minute, Mode: Enforce}
	if !maps.Equal(got, want) {
		t.Fatalf("Merge = %v, want %v", got, want)
	}
}

func TestLiveSettingsStartWithDefaults(t *testing.T) {
	s := NewLiveSettings(&fakeReader{}, zap.NewNop().Sugar())
	if got := s.Current(); !maps.Equal(got, Defaults()) {
		t.Fatalf("Current = %v", got)
	}
}

func TestLiveSettingsKeepTheLastGoodRead(t *testing.T) {
	ctx := context.Background()
	id := ID{Requests, IP}
	reader := &fakeReader{rows: []repo.RateLimit{row(id, maxCount(7), pgtype.Text{})}}
	s := NewLiveSettings(reader, zap.NewNop().Sugar())
	if err := s.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	reader.set(nil, errReadFailed)
	if err := s.Refresh(ctx); !errors.Is(err, errReadFailed) {
		t.Fatalf("Refresh = %v", err)
	}
	if got := s.Current()[id].Limit; got != 7 {
		t.Fatalf("limit after a failed read = %d, want 7", got)
	}
}

func TestLiveSettingsBoundADirectRead(t *testing.T) {
	reader := &fakeReader{}
	if err := NewLiveSettings(reader, zap.NewNop().Sugar()).Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, hasDeadline := reader.state(); !hasDeadline {
		t.Fatal("a read made by Refresh has no deadline")
	}
}

type heldReader struct {
	calls   atomic.Int32
	reading chan struct{}
	release chan struct{}
	old     []repo.RateLimit
	updated []repo.RateLimit
}

func (r *heldReader) ListRateLimits(context.Context) ([]repo.RateLimit, error) {
	if r.calls.Add(1) > 1 {
		return r.updated, nil
	}
	close(r.reading)
	<-r.release
	return r.old, nil
}

func TestLiveSettingsKeepTheNewestOfOverlappingReads(t *testing.T) {
	id := ID{Requests, IP}
	reader := &heldReader{
		reading: make(chan struct{}),
		release: make(chan struct{}),
		old:     []repo.RateLimit{row(id, maxCount(7), pgtype.Text{})},
		updated: []repo.RateLimit{row(id, maxCount(9), pgtype.Text{})},
	}
	s := NewLiveSettings(reader, zap.NewNop().Sugar())
	refresh := func() <-chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := s.Refresh(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		return done
	}
	first := refresh()
	<-reader.reading
	second := refresh()
	select {
	case <-second:
	case <-time.After(200 * time.Millisecond):
	}
	close(reader.release)
	<-first
	<-second
	if got := s.Current()[id].Limit; got != 9 {
		t.Fatalf("limit = %d, want 9 from the later read", got)
	}
}

func TestLiveSettingsRefreshOnATimer(t *testing.T) {
	id := ID{Requests, IP}
	reader := &fakeReader{}
	s := NewLiveSettings(reader, zap.NewNop().Sugar())
	s.interval = 10 * time.Millisecond
	run(t, s)
	waitFor(t, "the first read", func() bool { reads, _ := reader.state(); return reads > 0 })
	reader.set([]repo.RateLimit{row(id, maxCount(7), pgtype.Text{})}, nil)
	waitFor(t, "the changed limit", func() bool { return s.Current()[id].Limit == 7 })
	if _, hasDeadline := reader.state(); !hasDeadline {
		t.Fatal("a timed read has no deadline")
	}
}

func TestLiveSettingsWarnOnceWhileReadsFail(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	reader := &fakeReader{err: errReadFailed}
	s := NewLiveSettings(reader, zap.New(core).Sugar())
	s.interval = time.Millisecond
	stop := run(t, s)

	readsAfter := func(n int) func() bool {
		start, _ := reader.state()
		return func() bool { reads, _ := reader.state(); return reads >= start+n }
	}
	waitFor(t, "failing reads", readsAfter(5))
	reader.set(nil, nil)
	waitFor(t, "good reads", readsAfter(5))
	reader.set(nil, errReadFailed)
	waitFor(t, "failing reads again", readsAfter(5))
	stop()

	var levels []zapcore.Level
	for _, entry := range logs.All() {
		levels = append(levels, entry.Level)
	}
	want := []zapcore.Level{zapcore.WarnLevel, zapcore.InfoLevel, zapcore.WarnLevel}
	if !slices.Equal(levels, want) {
		t.Fatalf("log levels = %v, want %v", levels, want)
	}
}

func TestRateLimitTableAcceptsEveryDefault(t *testing.T) {
	ctx := context.Background()
	q := repo.New(pgtest.New(t))
	for _, m := range []Mode{Off, Report, Enforce} {
		want := Defaults()
		for id, rule := range want {
			rule.Limit, rule.Mode = rule.Limit+1, m
			want[id] = rule
			if err := q.UpsertRateLimit(ctx, repo.UpsertRateLimitParams{Name: string(id.Name), Scope: string(id.Scope), MaxCount: maxCount(int32(rule.Limit)), Mode: mode(m)}); err != nil {
				t.Fatalf("upsert %v with mode %s: %v", id, m, err)
			}
		}
		rows, err := q.ListRateLimits(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := Merge(rows); !maps.Equal(got, want) {
			t.Fatalf("Merge = %v, want %v", got, want)
		}
	}
}

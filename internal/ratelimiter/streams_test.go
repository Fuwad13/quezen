package ratelimiter

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func tryHold(t *testing.T, s Store, lease Lease, limit int, ttl time.Duration) bool {
	t.Helper()
	room, err := s.Hold(t.Context(), lease, limit, ttl)
	if err != nil {
		t.Fatalf("Hold() error = %v", err)
	}
	return room
}

func hold(t *testing.T, s Store, lease Lease, limit int, ttl time.Duration) {
	t.Helper()
	if !tryHold(t, s, lease, limit, ttl) {
		t.Fatalf("no room for %v with limit %d", lease, limit)
	}
}

func wantNoRoom(t *testing.T, s Store, lease Lease, limit int) {
	t.Helper()
	if tryHold(t, s, lease, limit, time.Minute) {
		t.Fatalf("room for %v with limit %d, want none", lease, limit)
	}
}

func release(t *testing.T, s Store, lease Lease) {
	t.Helper()
	if err := s.Release(t.Context(), lease); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
}

func onKeyA(id string) Lease {
	return Lease{Key: "a", ID: id}
}

func TestHoldStopsAtTheLimit(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		hold(t, s, onKeyA("1"), 2, time.Minute)
		hold(t, s, onKeyA("2"), 2, time.Minute)
		wantNoRoom(t, s, onKeyA("3"), 2)
		hold(t, s, Lease{Key: "b", ID: "1"}, 2, time.Minute)

		release(t, s, onKeyA("1"))

		hold(t, s, onKeyA("4"), 2, time.Minute)
		wantNoRoom(t, s, onKeyA("5"), 2)
	})
}

func TestRepeatedHoldDoesNotCountItself(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		hold(t, s, onKeyA("1"), 2, time.Minute)
		hold(t, s, onKeyA("2"), 2, time.Minute)

		hold(t, s, onKeyA("2"), 2, time.Minute)

		wantNoRoom(t, s, onKeyA("3"), 2)
		release(t, s, onKeyA("2"))
		hold(t, s, onKeyA("3"), 2, time.Minute)
	})
}

func TestLeaseExpires(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		start := time.Now()
		hold(t, s, onKeyA("1"), 1, 200*time.Millisecond)

		for !tryHold(t, s, onKeyA("2"), 1, time.Minute) {
			if time.Since(start) > 10*time.Second {
				t.Fatal("the lease never expired")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if held := time.Since(start); held < 150*time.Millisecond {
			t.Fatalf("the lease lasted %v, want 200ms", held)
		}
	})
}

func TestRenewRestoresAMissingLease(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		hold(t, s, onKeyA("1"), 1, 50*time.Millisecond)
		time.Sleep(100 * time.Millisecond)

		if err := s.Renew(t.Context(), []Lease{{Key: "b", ID: "1"}, onKeyA("1")}, time.Minute); err != nil {
			t.Fatalf("Renew() error = %v", err)
		}

		wantNoRoom(t, s, onKeyA("2"), 1)
		wantNoRoom(t, s, Lease{Key: "b", ID: "2"}, 1)
	})
}

func TestRenewExtendsALease(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		hold(t, s, onKeyA("1"), 1, 200*time.Millisecond)
		if err := s.Renew(t.Context(), []Lease{onKeyA("1")}, time.Minute); err != nil {
			t.Fatalf("Renew() error = %v", err)
		}
		time.Sleep(250 * time.Millisecond)

		wantNoRoom(t, s, onKeyA("2"), 1)
	})
}

func TestConcurrentHoldsNeverExceedTheLimit(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		var (
			wg   sync.WaitGroup
			mu   sync.Mutex
			held int
		)
		for i := range 50 {
			wg.Go(func() {
				room, err := s.Hold(t.Context(), onKeyA(string(rune('A'+i))), 10, time.Minute)
				if err != nil {
					t.Errorf("Hold() error = %v", err)
					return
				}
				if room {
					mu.Lock()
					defer mu.Unlock()
					held++
				}
			})
		}
		wg.Wait()

		if held != 10 {
			t.Fatalf("held %d leases, want 10", held)
		}
	})
}

type fakeLeaseStore struct {
	*MemoryStore
	onHold    func(ctx context.Context) error
	onRenew   func(ctx context.Context) error
	onRelease func(ctx context.Context) error

	mu       sync.Mutex
	held     []Lease
	renewed  [][]Lease
	released []Lease
}

func newFakeLeaseStore() *fakeLeaseStore {
	nothing := func(context.Context) error { return nil }
	return &fakeLeaseStore{MemoryStore: NewMemoryStore(), onHold: nothing, onRenew: nothing, onRelease: nothing}
}

func (s *fakeLeaseStore) Hold(ctx context.Context, lease Lease, limit int, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	s.held = append(s.held, lease)
	s.mu.Unlock()
	if err := s.onHold(ctx); err != nil {
		return false, err
	}
	return s.MemoryStore.Hold(ctx, lease, limit, ttl)
}

func (s *fakeLeaseStore) Renew(ctx context.Context, leases []Lease, ttl time.Duration) error {
	s.mu.Lock()
	s.renewed = append(s.renewed, slices.Clone(leases))
	s.mu.Unlock()
	if err := s.onRenew(ctx); err != nil {
		return err
	}
	return s.MemoryStore.Renew(ctx, leases, ttl)
}

func (s *fakeLeaseStore) renewals() [][]Lease {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.renewed)
}

func (s *fakeLeaseStore) Release(ctx context.Context, lease Lease) error {
	s.mu.Lock()
	s.released = append(s.released, lease)
	s.mu.Unlock()
	if err := s.onRelease(ctx); err != nil {
		return err
	}
	return s.MemoryStore.Release(ctx, lease)
}

func streamsRule(limit int, mode Mode) Settings {
	return Settings{{Streams, IP}: {Limit: limit, Mode: mode}}
}

func openStream(t *testing.T, l *Limiter) (release func()) {
	t.Helper()
	release, d := l.HoldStream(t.Context(), IP, "a")
	wantDecision(t, d, true)
	return release
}

func wantStreamRefused(t *testing.T, l *Limiter) {
	t.Helper()
	release, d := l.HoldStream(t.Context(), IP, "a")
	defer release()
	if d.Allowed || d.RetryAfter != 30*time.Second || d.Policy != nil {
		t.Fatalf("decision = %+v, want refused for 30s without a policy", d)
	}
}

func TestStreamModes(t *testing.T) {
	id := ID{Streams, IP}
	for mode, want := range map[Mode]struct {
		refused             bool
		held, renewed       int
		blocked, wouldBlock float64
	}{
		Enforce: {refused: true, held: 2, renewed: 1, blocked: 1},
		Report:  {held: 2, renewed: 1, wouldBlock: 1},
		Off:     {},
	} {
		t.Run(string(mode), func(t *testing.T) {
			store := newFakeLeaseStore()
			l := newTestLimiter(streamsRule(1, mode), store)
			blocked, wouldBlock := refusals(t, id, "blocked"), refusals(t, id, "would_block")

			openStream(t, l)
			if want.refused {
				wantStreamRefused(t, l)
			} else {
				openStream(t, l)
			}
			l.renewStreams(t.Context())

			if len(store.held) != want.held {
				t.Errorf("store asked to hold %d leases, want %d", len(store.held), want.held)
			}
			if got := len(slices.Concat(store.renewed...)); got != want.renewed {
				t.Errorf("%d leases renewed, want %d", got, want.renewed)
			}
			if got := refusals(t, id, "blocked") - blocked; got != want.blocked {
				t.Errorf("blocked rose by %v, want %v", got, want.blocked)
			}
			if got := refusals(t, id, "would_block") - wouldBlock; got != want.wouldBlock {
				t.Errorf("would_block rose by %v, want %v", got, want.wouldBlock)
			}
		})
	}
}

func TestNilLimiterAllowsStreams(t *testing.T) {
	t.Parallel()
	var l *Limiter
	openStream(t, l)()
	l.Run(t.Context())
}

func TestStreamsAreCountedPerScopeAndKey(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	l := newTestLimiter(Settings{
		{Streams, IP}:   {Limit: 1, Mode: Enforce},
		{Streams, User}: {Limit: 1, Mode: Enforce},
	}, store)

	for _, who := range []struct {
		scope Scope
		key   string
	}{{IP, "a"}, {IP, "b"}, {User, "a"}} {
		_, d := l.HoldStream(t.Context(), who.scope, who.key)
		wantDecision(t, d, true)
	}
	wantStreamRefused(t, l)

	var keys []string
	ids := map[string]bool{}
	for _, lease := range store.held {
		keys = append(keys, lease.Key)
		ids[lease.ID] = true
	}
	if want := []string{"streams:ip:a", "streams:ip:b", "streams:user:a", "streams:ip:a"}; !slices.Equal(keys, want) {
		t.Errorf("lease keys = %q, want %q", keys, want)
	}
	if len(ids) != len(store.held) {
		t.Errorf("%d ids for %d leases", len(ids), len(store.held))
	}
}

func TestOpenStreamsStillCountAfterTheLimitChanges(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		settings := streamsRule(5, Enforce)
		l := newTestLimiter(settings, s)
		l.timeout = 2 * time.Second
		for range 3 {
			openStream(t, l)
		}

		settings[ID{Streams, IP}] = Rule{Limit: 2, Mode: Enforce}
		wantStreamRefused(t, l)

		settings[ID{Streams, IP}] = Rule{Limit: 4, Mode: Enforce}
		openStream(t, l)
		wantStreamRefused(t, l)
		wantStoreName(t, l, "redis")
	})
}

func TestRenewalIsOneCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := newFakeLeaseStore()
		l := newTestLimiter(Defaults(), store)
		go l.Run(t.Context())
		openStream(t, l)
		openStream(t, l)
		_, d := l.HoldStream(t.Context(), User, "u")
		wantDecision(t, d, true)

		time.Sleep(15*time.Second - time.Nanosecond)
		synctest.Wait()
		if got := store.renewals(); len(got) != 0 {
			t.Fatalf("%d renewals before 15 seconds", len(got))
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()

		if got := store.renewals(); len(got) != 1 || len(got[0]) != 3 {
			t.Fatalf("renewed = %v, want one call with 3 leases", got)
		}
	})
}

func TestNothingIsRenewedWithoutStreams(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	l := newTestLimiter(Defaults(), store)
	openStream(t, l)()

	l.renewStreams(t.Context())

	if len(store.renewed) != 0 {
		t.Fatalf("renewed = %v, want no call", store.renewed)
	}
}

func TestOpenStreamsOutliveTheirLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryStore()
		running, crashed := newTestLimiter(streamsRule(1, Enforce), store), newTestLimiter(streamsRule(1, Enforce), store)
		openStream(t, crashed)
		time.Sleep(45*time.Second - time.Microsecond)
		wantStreamRefused(t, running)
		time.Sleep(time.Microsecond)

		go running.Run(t.Context())
		closeStream := openStream(t, running)
		time.Sleep(time.Hour)
		synctest.Wait()
		wantStreamRefused(t, running)

		closeStream()
		openStream(t, running)
	})
}

func TestStreamsAreCountedAfterTheModeIsTurnedOn(t *testing.T) {
	t.Parallel()
	settings := streamsRule(1, Off)
	l := newTestLimiter(settings, newFakeLeaseStore())
	openStream(t, l)

	settings[ID{Streams, IP}] = Rule{Limit: 1, Mode: Enforce}
	l.renewStreams(t.Context())

	wantStreamRefused(t, l)
}

func TestReportCountsTheRefusalsOfEnforce(t *testing.T) {
	const limit, rounds = 20, 5
	id := ID{Streams, IP}
	for name, newStore := range map[string]func(t *testing.T) Store{
		"memory": func(*testing.T) Store { return NewMemoryStore() },
		"redis":  func(t *testing.T) Store { return newTestRedisStore(t) },
	} {
		for mode, outcome := range map[Mode]string{Report: "would_block", Enforce: "blocked"} {
			t.Run(name+" "+string(mode), func(t *testing.T) {
				l := newTestLimiter(streamsRule(limit, mode), newStore(t))
				l.timeout = 2 * time.Second
				before := refusals(t, id, outcome)

				tabs := make([]func(), limit+1)
				for i := range tabs {
					tabs[i], _ = l.HoldStream(t.Context(), IP, "a")
				}
				for range rounds {
					for i := range tabs {
						tabs[i]()
						tabs[i], _ = l.HoldStream(t.Context(), IP, "a")
						l.renewStreams(t.Context())
					}
				}

				if rose := refusals(t, id, outcome) - before; rose != rounds+1 {
					t.Errorf("%s rose by %v, want %d", outcome, rose, rounds+1)
				}
				wantStoreName(t, l, "redis")
			})
		}
	}
}

func TestReportedStreamCountsOnceEnforced(t *testing.T) {
	t.Parallel()
	forEachStore(t, func(t *testing.T, s Store) {
		settings := streamsRule(1, Report)
		l := newTestLimiter(settings, s)
		l.timeout = 2 * time.Second
		closeFirst, closeOver := openStream(t, l), openStream(t, l)

		settings[ID{Streams, IP}] = Rule{Limit: 1, Mode: Enforce}
		l.renewStreams(t.Context())
		closeFirst()
		wantStreamRefused(t, l)

		closeOver()
		openStream(t, l)
		wantStoreName(t, l, "redis")
	})
}

func TestReportedStreamClosedDuringARenewalStaysClosed(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	settings := streamsRule(1, Report)
	l := newTestLimiter(settings, store)
	closeFirst, closeOver := openStream(t, l), openStream(t, l)
	settings[ID{Streams, IP}] = Rule{Limit: 1, Mode: Enforce}
	store.onRenew = func(context.Context) error {
		closeOver()
		return nil
	}

	l.renewStreams(t.Context())
	closeFirst()

	if len(store.renewed[0]) != 2 {
		t.Fatalf("renewed = %v, want both streams", store.renewed[0])
	}
	openStream(t, l)
}

func TestStreamClosedDuringARenewalStaysClosed(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	l := newTestLimiter(streamsRule(2, Enforce), store)
	openStream(t, l)
	closeStream := openStream(t, l)
	closing := store.held[1]
	store.onRenew = func(context.Context) error {
		closeStream()
		return nil
	}

	l.renewStreams(t.Context())

	if !slices.Contains(store.renewed[0], closing) {
		t.Fatalf("renewed = %v, want %v in it", store.renewed[0], closing)
	}
	openStream(t, l)
	wantStreamRefused(t, l)
}

func TestFailedRenewalKeepsTheStream(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := newFakeLeaseStore()
		store.onRenew = func(context.Context) error { return errStoreDown }
		l := newTestLimiter(streamsRule(1, Enforce), store)
		go l.Run(t.Context())
		openStream(t, l)

		time.Sleep(15 * time.Second)
		synctest.Wait()
		wantStoreName(t, l, "memory")
		wantStreamRefused(t, l)
		time.Sleep(15 * time.Second)
		synctest.Wait()

		if got := store.renewals(); len(got) != 2 || !slices.Equal(got[0], got[1]) || len(store.released) != 0 {
			t.Fatalf("renewed = %v and released = %v, want the same lease twice and none", got, store.released)
		}
	})
}

func TestReleaseSurvivesACancelledRequest(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	alive := func(ctx context.Context) error { return ctx.Err() }
	store.onHold, store.onRelease = alive, alive
	l := newTestLimiter(streamsRule(1, Enforce), store)
	ctx, cancel := context.WithCancel(t.Context())
	closeStream, d := l.HoldStream(ctx, IP, "a")
	wantDecision(t, d, true)

	cancel()
	closeStream()

	wantStoreName(t, l, "redis")
	openStream(t, l)
}

func TestStreamIsReleasedOnce(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	l := newTestLimiter(streamsRule(1, Enforce), store)
	closeStream := openStream(t, l)

	closeStream()
	closeStream()

	if len(store.released) != 1 {
		t.Fatalf("released %d times, want once", len(store.released))
	}
}

func TestRenewalDuringARefusedHoldIgnoresIt(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	l := newTestLimiter(streamsRule(1, Enforce), store)
	closeStream := openStream(t, l)
	store.onHold = func(ctx context.Context) error {
		l.renewStreams(ctx)
		return nil
	}
	wantStreamRefused(t, l)
	store.onHold = func(context.Context) error { return nil }

	closeStream()

	openStream(t, l)
}

func TestStreamsFallBackToMemory(t *testing.T) {
	t.Parallel()
	store := newFakeLeaseStore()
	store.onHold = func(context.Context) error { return errStoreDown }
	l := newTestLimiter(streamsRule(1, Enforce), store)

	closeStream := openStream(t, l)
	wantStoreName(t, l, "memory")
	wantStreamRefused(t, l)
	closeStream()
	openStream(t, l)

	if len(store.held) != 1 {
		t.Fatalf("primary asked %d times within 5s of failing, want once", len(store.held))
	}
}

func TestStreamIsAllowedWhenNoStoreWorks(t *testing.T) {
	t.Parallel()
	core, logs := observer.New(zap.DebugLevel)
	broken := newFakeLeaseStore()
	broken.onHold = func(context.Context) error { return errStoreDown }
	l := New(streamsRule(1, Enforce), nil, zap.New(core).Sugar())
	l.memory = broken

	openStream(t, l)

	if logs.Len() != 1 {
		t.Fatalf("%d log entries, want 1", logs.Len())
	}
}

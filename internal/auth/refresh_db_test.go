package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

func newDBTestEnv(t *testing.T) (*testEnv, *pgxpool.Pool) {
	t.Helper()
	pool := pgtest.New(t)
	return newTestEnvWithStore(t, &clock{t: time.Now()}, NewStore(pool)), pool
}

func waitForBlocked(t *testing.T, pool *pgxpool.Pool, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("never saw %d requests waiting for the refresh token", want)
}

func TestConcurrentRefreshesShareOneToken(t *testing.T) {
	e, pool := newDBTestEnv(t)
	s := e.signIn()
	sid := sessionID(t, e.signer, s.access.Value)
	hash, _ := hashRefreshToken(s.refresh.Value)

	hold, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.Background()) }()
	if _, err := hold.Exec(t.Context(), "SELECT id FROM refresh_token WHERE token_hash = $1 FOR UPDATE", hash); err != nil {
		t.Fatal(err)
	}

	const requests = 2
	recs := make([]*httptest.ResponseRecorder, requests)
	var wg sync.WaitGroup
	for i := range recs {
		wg.Go(func() { recs[i] = e.refresh(s.refresh) })
	}
	waitForBlocked(t, pool, requests)
	if err := hold.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	for _, rec := range recs {
		if rec.Code != http.StatusOK {
			t.Fatalf("refresh = %d %s", rec.Code, rec.Body)
		}
		if got, want := cookie(rec, refreshCookie).Value, cookie(recs[0], refreshCookie).Value; got != want {
			t.Fatal("concurrent refreshes returned different refresh tokens")
		}
	}

	var live, total int
	var revoked bool
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FILTER (WHERE rt.used_at IS NULL), count(*), bool_or(s.revoked_at IS NOT NULL) FROM refresh_token rt JOIN auth_session s ON s.id = rt.session_id WHERE s.id = $1", sid).Scan(&live, &total, &revoked); err != nil {
		t.Fatal(err)
	}
	if live != 1 || total != 2 || revoked {
		t.Fatalf("live tokens = %d, all tokens = %d, revoked = %v", live, total, revoked)
	}
}

func TestRepeatedRefreshGraceInDatabase(t *testing.T) {
	tests := []struct {
		name       string
		usedAgo    string
		wantStatus int
		wantReason *string
	}{
		{"within 30 seconds", "20 seconds", http.StatusOK, nil},
		{"after 30 seconds", "31 seconds", http.StatusUnauthorized, new(reasonRefreshReuse)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, pool := newDBTestEnv(t)
			s := e.signIn()
			sid := sessionID(t, e.signer, s.access.Value)
			if rec := e.refresh(s.refresh); rec.Code != http.StatusOK {
				t.Fatalf("refresh = %d %s", rec.Code, rec.Body)
			}
			hash, _ := hashRefreshToken(s.refresh.Value)
			tag, err := pool.Exec(t.Context(), "UPDATE refresh_token SET issued_at = now() - interval '1 hour', used_at = now() - $2::text::interval WHERE token_hash = $1", hash, tt.usedAgo)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("backdate token: %v, %d rows", err, tag.RowsAffected())
			}

			if rec := e.refresh(s.refresh); rec.Code != tt.wantStatus {
				t.Fatalf("repeat = %d %s, want %d", rec.Code, rec.Body, tt.wantStatus)
			}
			var reason *string
			if err := pool.QueryRow(t.Context(), "SELECT revoke_reason FROM auth_session WHERE id = $1", sid).Scan(&reason); err != nil {
				t.Fatal(err)
			}
			if (reason == nil) != (tt.wantReason == nil) || (reason != nil && *reason != *tt.wantReason) {
				t.Fatalf("revoke reason = %v, want %v", reason, tt.wantReason)
			}
		})
	}
}

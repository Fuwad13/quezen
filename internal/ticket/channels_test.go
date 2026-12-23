package ticket

import (
	"context"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

func newChannelEnv(t *testing.T, webPush bool) *env {
	t.Helper()
	pool := pgtest.New(t)
	svc := NewService(postgresql.NewStore(pool), testAppURL+"/", testSecret()).WithWebPush(webPush)
	h := NewHandler(svc, zap.NewNop().Sugar(),
		ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Minute),
		ratelimiter.NewFixedWindowRateLimiter(t.Context(), 10_000, time.Hour))
	r := chi.NewRouter()
	r.Route("/api/v1", h.Routes)
	return &env{t: t, pool: pool, router: r}
}

func (e *env) setWebPush(queueID int64, enabled bool) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), `INSERT INTO channel_setting (queue_id, channel, enabled) VALUES ($1, 'web_push', $2) ON CONFLICT (queue_id, channel) DO UPDATE SET enabled = EXCLUDED.enabled`, queueID, enabled); err != nil {
		e.t.Fatal(err)
	}
}

func TestViewsReportWebPush(t *testing.T) {
	tests := []struct {
		name    string
		webPush bool
		setting *bool
		want    bool
	}{
		{"default with vapid", true, nil, true},
		{"enabled with vapid", true, settingOf(true), true},
		{"disabled with vapid", true, settingOf(false), false},
		{"default without vapid", false, nil, false},
		{"enabled without vapid", false, settingOf(true), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newChannelEnv(t, tt.webPush)
			q := e.queue(0)
			if tt.setting != nil {
				e.setWebPush(q.ID, *tt.setting)
			}
			joined := e.joined(q.Slug, "Rahim")
			want := channels{WebPush: tt.want}
			for name, got := range map[string]channels{
				"join":   joined.Queue.Channels,
				"public": e.public(q.Slug).Channels,
				"ticket": e.view(joined.Token).Queue.Channels,
				"leave":  e.left(joined.Token).Queue.Channels,
			} {
				if got != want {
					t.Errorf("%s channels = %+v, want %+v", name, got, want)
				}
			}
		})
	}
}

func TestViewsFollowSettingChanges(t *testing.T) {
	e := newChannelEnv(t, true)
	q := e.queue(0)
	joined := e.joined(q.Slug, "Rahim")
	e.setWebPush(q.ID, false)
	if got := e.view(joined.Token).Queue.Channels; got.WebPush || got.SMS {
		t.Fatalf("ticket channels = %+v after disabling", got)
	}
	e.setWebPush(q.ID, true)
	if got := e.public(q.Slug).Channels; !got.WebPush || got.SMS {
		t.Fatalf("public channels = %+v after enabling", got)
	}
}

func TestChannelsOf(t *testing.T) {
	for _, tt := range []struct{ available, enabled, want bool }{
		{true, true, true},
		{true, false, false},
		{false, true, false},
		{false, false, false},
	} {
		if got := channelsOf(tt.available, tt.enabled); got.WebPush != tt.want || got.SMS {
			t.Errorf("channelsOf(%v, %v) = %+v", tt.available, tt.enabled, got)
		}
	}
}

func settingOf(enabled bool) *bool { return &enabled }

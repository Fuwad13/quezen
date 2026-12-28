package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/google/uuid"
)

func (e *memberEnv) dashboard(user uuid.UUID) dashboard {
	e.t.Helper()
	res := e.as(user, http.MethodGet, fmt.Sprintf("/queues/%d/dashboard", e.q.ID), "")
	if res.status != http.StatusOK {
		e.t.Fatalf("dashboard status = %d, body %s", res.status, res.body)
	}
	var out dashboard
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func TestDashboard(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(6)
	e.called(e.callNext(e.staff))
	e.called(e.callNext(e.staff))
	if res := e.leave(tokens[5]); res.status != http.StatusOK {
		t.Fatalf("leave status = %d", res.status)
	}
	e.done(e.act(e.staff, actServe, e.ticketID(tokens[1]), nil))
	e.called(e.call(e.staff, e.ticketID(tokens[4])))
	e.done(e.act(e.staff, actSkip, e.ticketID(tokens[4]), nil))

	res := e.as(e.staff, http.MethodGet, fmt.Sprintf("/queues/%d/dashboard", e.q.ID), "")
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var d dashboard
	res.json(t, &d)

	if d.Version != e.queueVersion(e.q.ID) {
		t.Fatalf("version = %d, want %d", d.Version, e.queueVersion(e.q.ID))
	}
	want := dashboardCounts{Waiting: 2, Called: 1, Active: 3, ServedToday: 1}
	if d.Counts != want {
		t.Fatalf("counts = %+v, want %+v", d.Counts, want)
	}
	if len(d.Tickets) != 3 {
		t.Fatalf("tickets = %d, want 3", len(d.Tickets))
	}
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[2]), e.ticketID(tokens[3])}
	for i, tk := range d.Tickets {
		if tk.ID != ids[i] {
			t.Fatalf("ticket %d id = %d, want %d", i, tk.ID, ids[i])
		}
	}
	if d.Tickets[0].State != stateCalled || d.Tickets[0].Position != nil || num(d.Tickets[0].PeopleAhead) != 0 {
		t.Fatalf("called ticket = %+v", d.Tickets[0])
	}
	if num(d.Tickets[1].Position) != 1 || num(d.Tickets[2].Position) != 2 || num(d.Tickets[2].PeopleAhead) != 1 {
		t.Fatalf("waiting positions = %+v, %+v", d.Tickets[1], d.Tickets[2])
	}
	if d.EWT.Status != ewtEstimate || num(d.EWT.Minutes) != 10 {
		t.Fatalf("ewt = %+v, want estimate 10", d.EWT)
	}
	if d.ServiceInterval != (serviceIntervalView{Seconds: 300, Basis: basisDefault}) {
		t.Fatalf("service interval = %+v", d.ServiceInterval)
	}
	if d.Channels != (channels{}) {
		t.Fatalf("channels = %+v", d.Channels)
	}
	if d.ServerTime.Location() != time.UTC || time.Since(d.ServerTime) > time.Minute {
		t.Fatalf("server_time = %v", d.ServerTime)
	}

	var raw struct {
		Queue json.RawMessage `json:"queue"`
	}
	res.json(t, &raw)
	got := e.as(e.staff, http.MethodGet, fmt.Sprintf("/queues/%d", e.q.ID), "")
	if got.status != http.StatusOK {
		t.Fatalf("get queue status = %d", got.status)
	}
	if !sameJSON(t, raw.Queue, got.body) {
		t.Fatalf("queue = %s, want %s", raw.Queue, got.body)
	}
	if d.Queue.MyAccess.Role != access.RoleStaff {
		t.Fatalf("role = %q", d.Queue.MyAccess.Role)
	}
}

func TestDashboardServedToday(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(3)
	served := map[string]string{
		tokens[0]: "2026-03-09T17:00:00Z",
		tokens[1]: "2026-03-10T17:59:00Z",
		tokens[2]: "2026-03-10T18:01:00Z",
	}
	for token, at := range served {
		e.exec(`UPDATE ticket SET state = 'served', called_at = $2, ended_at = $2 WHERE token_hash = $1`, hashToken(token), at)
	}

	cases := []struct {
		zone, now string
		want      int32
	}{
		{"Asia/Dhaka", "2026-03-10T18:30:00Z", 1},
		{"Asia/Dhaka", "2026-03-10T17:59:30Z", 2},
		{"UTC", "2026-03-10T18:30:00Z", 2},
		{"UTC", "2026-03-11T00:30:00Z", 0},
	}
	for _, c := range cases {
		e.exec(`UPDATE queue SET time_zone = $2 WHERE id = $1`, e.q.ID, c.zone)
		now, err := time.Parse(time.RFC3339, c.now)
		if err != nil {
			t.Fatal(err)
		}
		e.svc.now = func() time.Time { return now }
		d := e.dashboard(e.host)
		if d.Counts.ServedToday != c.want {
			t.Fatalf("%s at %s: served_today = %d, want %d", c.zone, c.now, d.Counts.ServedToday, c.want)
		}
		if !d.ServerTime.Equal(now) {
			t.Fatalf("server_time = %v, want %v", d.ServerTime, now)
		}
	}
}

func TestDashboardServiceInterval(t *testing.T) {
	e := newMemberEnv(t)
	e.waiting(5)
	for range 3 {
		e.called(e.callNext(e.staff))
	}
	d := e.dashboard(e.staff)
	if d.ServiceInterval != (serviceIntervalView{Seconds: 300, Basis: basisDefault}) {
		t.Fatalf("with 2 gaps: service interval = %+v", d.ServiceInterval)
	}

	e.called(e.callNext(e.staff))
	now := time.Now().UTC().Truncate(time.Second)
	e.svc.now = func() time.Time { return now }
	e.exec(`
		UPDATE queue_event e SET at = $2::timestamptz - (s.rn * interval '10 minutes')
		FROM (SELECT id, row_number() OVER (ORDER BY version DESC) AS rn FROM queue_event WHERE queue_id = $1 AND type = 'ticket_called') s
		WHERE e.id = s.id`, e.q.ID, now)
	e.exec(`UPDATE ticket SET joined_at = $2::timestamptz - interval '1 day' WHERE queue_id = $1`, e.q.ID, now)
	d = e.dashboard(e.staff)
	if d.ServiceInterval != (serviceIntervalView{Seconds: 600, Basis: basisHistory}) {
		t.Fatalf("with 3 gaps: service interval = %+v", d.ServiceInterval)
	}
	if d.EWT.Status != ewtEstimate || num(d.EWT.Minutes) != 10 {
		t.Fatalf("ewt = %+v, want estimate 10", d.EWT)
	}

	e.setState(e.q.ID, access.QueuePaused)
	if d = e.dashboard(e.staff); d.EWT.Status != ewtPaused {
		t.Fatalf("paused ewt = %+v", d.EWT)
	}
	e.setState(e.q.ID, access.QueueClosed)
	if d = e.dashboard(e.staff); d.EWT.Status != ewtNone {
		t.Fatalf("closed ewt = %+v", d.EWT)
	}
	e.setState(e.q.ID, access.QueueOpen)
	e.called(e.callNext(e.staff))
	if d = e.dashboard(e.staff); d.EWT.Status != ewtNext || d.Counts.Waiting != 0 {
		t.Fatalf("empty ewt = %+v, counts %+v", d.EWT, d.Counts)
	}
}

func TestDashboardPhone(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(1)
	e.exec(`UPDATE ticket SET phone = '+8801712345678', link_token_hash = $2 WHERE token_hash = $1`, hashToken(tokens[0]), hashToken("link"))
	plain := e.ticketID(e.joined(e.q.Slug, "Plain").Token)

	for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
		d := e.dashboard(user)
		phone := d.Tickets[0].Phone
		if phone == nil || phone.Last3 != "678" || phone.Full == nil || *phone.Full != "+8801712345678" {
			t.Fatalf("%s phone = %+v", user, phone)
		}
		if d.Tickets[1].ID != plain || d.Tickets[1].Phone != nil {
			t.Fatalf("ticket without phone = %+v", d.Tickets[1])
		}
	}
	e.exec(`DELETE FROM role_permission WHERE role = 'staff' AND permission = 'ticket.view_phone'`)
	if staff := e.dashboard(e.staff).Tickets[0].Phone; staff == nil || staff.Last3 != "678" || staff.Full != nil {
		t.Fatalf("staff without the permission phone = %+v", staff)
	}
}

func TestDashboardAccess(t *testing.T) {
	e := newMemberEnv(t)
	path := fmt.Sprintf("/queues/%d/dashboard", e.q.ID)
	e.wantProblem(e.as(uuid.Nil, http.MethodGet, path, ""), http.StatusUnauthorized, "unauthenticated")
	e.wantProblem(e.as(e.stranger, http.MethodGet, path, ""), http.StatusNotFound, "not_found")
	e.wantProblem(e.as(e.host, http.MethodGet, "/queues/999999/dashboard", ""), http.StatusNotFound, "not_found")
	e.wantProblem(e.as(e.host, http.MethodGet, "/queues/abc/dashboard", ""), http.StatusNotFound, "not_found")
	for _, user := range []uuid.UUID{e.host, e.manager, e.staff} {
		e.dashboard(user)
	}
	e.exec(`UPDATE queue SET deleted_at = now(), state = 'closed' WHERE id = $1`, e.q.ID)
	e.wantProblem(e.as(e.host, http.MethodGet, path, ""), http.StatusNotFound, "not_found")
}

func TestDashboardChannels(t *testing.T) {
	e := newMemberEnv(t)
	if d := e.dashboard(e.staff); d.Channels.WebPush {
		t.Fatalf("without web push configured: channels = %+v", d.Channels)
	}
	e.svc.WithWebPush(true)
	if d := e.dashboard(e.staff); !d.Channels.WebPush {
		t.Fatalf("web push on by default: channels = %+v", d.Channels)
	}
	e.exec(`INSERT INTO channel_setting (queue_id, channel, enabled) VALUES ($1, 'web_push', false)`, e.q.ID)
	if d := e.dashboard(e.staff); d.Channels.WebPush || d.Channels.SMS {
		t.Fatalf("web push disabled: channels = %+v", d.Channels)
	}
}

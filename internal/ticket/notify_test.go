package ticket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/google/uuid"
)

type jobRow struct {
	ID       int64
	TicketID int64
	EventID  int64
	Trigger  string
	Channel  string
	IdemKey  string
	Status   string
	Params   map[string]any
	Delay    float64
	Finished bool
}

var jobParamKeys = map[string][]string{
	notify.TriggerJoined:      {"people_ahead", "ewt_minutes"},
	notify.TriggerNearFront:   {"people_ahead", "crossing"},
	notify.TriggerCalled:      {"called_at"},
	notify.TriggerQueueStatus: {"queue_state"},
	notify.TriggerEnded:       {"end_state", "queue_deleted"},
}

func (e *memberEnv) subscribe(token string, n int) {
	e.t.Helper()
	res := e.do(http.MethodPost, "/tickets/"+token+"/push-subscriptions", "", pushBody(pushEndpoint(n), byte(n)))
	if res.status != http.StatusCreated && res.status != http.StatusOK {
		e.t.Fatalf("subscribe status = %d, body %s", res.status, res.body)
	}
}

func (e *memberEnv) jobs(trigger string) []jobRow {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT id, ticket_id, event_id, trigger, channel, idem_key, status, params, extract(epoch FROM run_at - created_at)::float8, finished_at IS NOT NULL FROM notification_job WHERE $1 = '' OR trigger = $1 ORDER BY event_id, ticket_id`, trigger)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []jobRow
	for rows.Next() {
		var j jobRow
		var params []byte
		if err := rows.Scan(&j.ID, &j.TicketID, &j.EventID, &j.Trigger, &j.Channel, &j.IdemKey, &j.Status, &params, &j.Delay, &j.Finished); err != nil {
			e.t.Fatal(err)
		}
		if err := json.Unmarshal(params, &j.Params); err != nil {
			e.t.Fatal(err)
		}
		for k := range j.Params {
			if !strings.Contains(strings.Join(jobParamKeys[j.Trigger], ","), k) {
				e.t.Fatalf("job %d (%s) has param %q", j.ID, j.Trigger, k)
			}
		}
		if len(j.Params) != len(jobParamKeys[j.Trigger]) {
			e.t.Fatalf("job %d (%s) params = %v, want keys %v", j.ID, j.Trigger, j.Params, jobParamKeys[j.Trigger])
		}
		if strings.Contains(string(params)+j.IdemKey, "push.example.test") {
			e.t.Fatalf("job %d holds an endpoint", j.ID)
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e *memberEnv) noTokens(tokens ...string) {
	e.t.Helper()
	for _, token := range tokens {
		if n := e.count(`SELECT count(*) FROM notification_job WHERE strpos(params::text || idem_key, $1) > 0`, token); n != 0 {
			e.t.Fatalf("%d jobs hold a ticket token", n)
		}
	}
}

func (e *memberEnv) eventID(version int64) int64 {
	e.t.Helper()
	return int64(e.count(`SELECT id FROM queue_event WHERE queue_id = $1 AND version = $2`, e.q.ID, version))
}

func idem(ticketID int64, trigger string, discriminator any) string {
	return fmt.Sprintf("%d:%s:%v:web_push", ticketID, trigger, discriminator)
}

func (e *memberEnv) queueAction(action string, body any) int64 {
	e.t.Helper()
	res := e.send(e.host, fmt.Sprintf("/queues/%d/%s", e.q.ID, action), uuid.NewString(), body)
	if res.status != http.StatusOK {
		e.t.Fatalf("%s status = %d, body %s", action, res.status, res.body)
	}
	return e.version()
}

func (e *memberEnv) replan(version int64) {
	e.t.Helper()
	ctx := context.Background()
	want := len(e.jobs(""))
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	planner := notify.NewPlanner(true)
	for range 2 {
		if err := planner.Plan(ctx, repo.New(tx), e.q.ID, version); err != nil {
			e.t.Fatal(err)
		}
	}
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM notification_job`).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	if n != want {
		e.t.Fatalf("planning version %d again made %d jobs, want %d", version, n, want)
	}
}

func one(t *testing.T, jobs []jobRow) jobRow {
	t.Helper()
	if len(jobs) != 1 {
		t.Fatalf("jobs = %+v, want one", jobs)
	}
	return jobs[0]
}

func TestNotifyJoinedOnFirstSubscription(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	if jobs := e.jobs(""); len(jobs) != 0 {
		t.Fatalf("jobs after join = %+v, want none", jobs)
	}
	id := e.ticketID(tokens[1])
	e.subscribe(tokens[1], 1)
	e.subscribe(tokens[1], 2)
	e.subscribe(tokens[1], 1)
	j := one(t, e.jobs(""))
	joined := int64(e.count(`SELECT id FROM queue_event WHERE ticket_id = $1 AND type = 'ticket_joined'`, id))
	if j.Trigger != notify.TriggerJoined || j.TicketID != id || j.EventID != joined || j.IdemKey != idem(id, "joined", 0) || j.Status != "pending" || j.Delay != 0 || j.Channel != "web_push" {
		t.Fatalf("job = %+v", j)
	}
	if j.Params["people_ahead"] != float64(1) || j.Params["ewt_minutes"] != float64(5) {
		t.Fatalf("params = %v", j.Params)
	}
	e.called(e.callNext(e.staff))
	e.subscribe(tokens[0], 3)
	if jobs := e.jobs(notify.TriggerJoined); len(jobs) != 1 {
		t.Fatalf("joined jobs = %d, want 1 (no joined job for a called ticket)", len(jobs))
	}
	e.noTokens(tokens...)
}

func TestNotifyCalled(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(1)
	id := e.ticketID(tokens[0])
	e.subscribe(tokens[0], 1)
	key := uuid.NewString()
	path := fmt.Sprintf("/queues/%d/call-next", e.q.ID)
	first := e.called(e.as(e.staff, http.MethodPost, path, key))
	e.called(e.as(e.staff, http.MethodPost, path, key))
	j := one(t, e.jobs(notify.TriggerCalled))
	if j.TicketID != id || j.EventID != e.eventID(first.Version) || j.IdemKey != idem(id, "called", first.Version) || j.Delay != 0 {
		t.Fatalf("job = %+v", j)
	}
	if s, _ := j.Params["called_at"].(string); s == "" {
		t.Fatalf("params = %v", j.Params)
	}
	e.noTokens(tokens...)
}

func TestNotifyEndedAfterUndoWindow(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	ids := []int64{e.ticketID(tokens[0]), e.ticketID(tokens[1])}
	e.subscribe(tokens[0], 1)
	e.subscribe(tokens[1], 2)
	e.called(e.call(e.staff, ids[0]))
	skipped := e.acted(e.staff, actSkip, ids[0], nil)
	j := one(t, e.jobs(notify.TriggerEnded))
	if j.TicketID != ids[0] || j.IdemKey != idem(ids[0], "ended", skipped.Version) || j.Delay != notify.EndedDelay.Seconds() || j.Status != "pending" || j.Params["end_state"] != stateNoShow || j.Params["queue_deleted"] != false {
		t.Fatalf("job = %+v", j)
	}
	if res := e.undo(e.staff, skipped.Version); res.status != http.StatusOK {
		t.Fatalf("undo status = %d, body %s", res.status, res.body)
	}
	if j := one(t, e.jobs(notify.TriggerEnded)); j.Status != "cancelled" || !j.Finished {
		t.Fatalf("job after undo = %+v", j)
	}
	again := e.acted(e.staff, actSkip, ids[0], nil)
	removed := e.acted(e.staff, actRemove, ids[1], nil)
	jobs := e.jobs(notify.TriggerEnded)
	if len(jobs) != 3 {
		t.Fatalf("ended jobs = %+v, want 3", jobs)
	}
	if jobs[1].IdemKey != idem(ids[0], "ended", again.Version) || jobs[1].Status != "pending" {
		t.Fatalf("second skip job = %+v", jobs[1])
	}
	if jobs[2].IdemKey != idem(ids[1], "ended", removed.Version) || jobs[2].Params["end_state"] != stateRemoved || jobs[2].Delay != notify.EndedDelay.Seconds() {
		t.Fatalf("remove job = %+v", jobs[2])
	}
	if res := e.undo(e.staff, removed.Version); res.status != http.StatusOK {
		t.Fatalf("undo status = %d, body %s", res.status, res.body)
	}
	if jobs := e.jobs(notify.TriggerEnded); jobs[1].Status != "pending" || jobs[2].Status != "cancelled" {
		t.Fatalf("undo cancelled the wrong job: %+v", jobs)
	}
}

func TestNotifyNoEndedJobOnServeOrLeave(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	id := e.ticketID(tokens[0])
	e.subscribe(tokens[0], 1)
	e.subscribe(tokens[1], 2)
	e.called(e.call(e.staff, id))
	e.acted(e.staff, actServe, id, nil)
	if res := e.leave(tokens[1]); res.status != http.StatusOK {
		t.Fatalf("leave status = %d", res.status)
	}
	if jobs := e.jobs(notify.TriggerEnded); len(jobs) != 0 {
		t.Fatalf("ended jobs = %+v, want none", jobs)
	}
}

func TestNotifyQueueStatusAndClose(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(4)
	ids := make([]int64, len(tokens))
	for i, token := range tokens {
		ids[i] = e.ticketID(token)
		e.subscribe(token, i+1)
	}
	e.called(e.call(e.staff, ids[0]))
	events := e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, e.q.ID)
	before := e.version()
	paused := e.queueAction("pause", nil)
	if paused != before+1 || e.count(`SELECT count(*) FROM queue_event WHERE queue_id = $1`, e.q.ID) != events+1 {
		t.Fatalf("pause changed version %d -> %d with events %d", before, paused, events)
	}
	e.replan(paused)
	resumed := e.queueAction("resume", nil)
	jobs := e.jobs(notify.TriggerQueueStatus)
	if len(jobs) != 6 {
		t.Fatalf("queue status jobs = %+v, want 6", jobs)
	}
	for i, j := range jobs {
		version, state := paused, "paused"
		if i >= 3 {
			version, state = resumed, "open"
		}
		want := ids[1+i%3]
		if j.TicketID != want || j.IdemKey != idem(want, "queue_status", version) || j.Params["queue_state"] != state || j.EventID != e.eventID(version) {
			t.Fatalf("job %d = %+v", i, j)
		}
	}
	closed := e.queueAction("close", map[string]any{"active_tickets": "cancel_all"})
	jobs = e.jobs(notify.TriggerEnded)
	if len(jobs) != 4 {
		t.Fatalf("ended jobs = %+v, want 4", jobs)
	}
	for i, j := range jobs {
		if j.TicketID != ids[i] || j.IdemKey != idem(ids[i], "ended", closed) || j.Delay != 0 || j.Params["end_state"] != "cancelled" || j.Params["queue_deleted"] != false {
			t.Fatalf("job %d = %+v", i, j)
		}
	}
	total := len(e.jobs(""))
	e.queueAction("reopen", nil)
	if n := len(e.jobs("")); n != total {
		t.Fatalf("reopen added %d jobs", n-total)
	}
	late := e.waiting(1)[0]
	e.subscribe(late, 9)
	again := e.queueAction("close", map[string]any{"active_tickets": "cancel_all"})
	jobs = e.jobs(notify.TriggerEnded)
	if len(jobs) != 5 || jobs[4].IdemKey != idem(e.ticketID(late), "ended", again) {
		t.Fatalf("second close jobs = %+v, want one more for the new ticket", jobs)
	}

}

func TestNotifyQueueDeleted(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(2)
	for i, token := range tokens {
		e.subscribe(token, i+1)
	}
	if res := e.as(e.host, http.MethodDelete, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString()); res.status != http.StatusNoContent {
		t.Fatalf("delete status = %d, body %s", res.status, res.body)
	}
	jobs := e.jobs(notify.TriggerEnded)
	if len(jobs) != 2 {
		t.Fatalf("ended jobs = %+v, want 2", jobs)
	}
	for _, j := range jobs {
		if j.Params["queue_deleted"] != true || j.Params["end_state"] != "cancelled" || j.Delay != 0 {
			t.Fatalf("job = %+v", j)
		}
	}
}

func TestNotifySkipsOffChannels(t *testing.T) {
	tests := []struct {
		name    string
		webPush bool
		setup   func(e *memberEnv, token string)
		want    int
	}{
		{"on", true, func(e *memberEnv, token string) { e.subscribe(token, 1) }, 1},
		{"channel off", true, func(e *memberEnv, token string) {
			e.subscribe(token, 1)
			e.setWebPush(e.q.ID, false)
		}, 0},
		{"vapid off", false, func(e *memberEnv, token string) {
			e.exec(`INSERT INTO push_subscription (ticket_id, endpoint, p256dh, auth) VALUES ($1, 'https://push.example.test/x', $2, $3)`, e.ticketID(token), make([]byte, 65), make([]byte, 16))
		}, 0},
		{"notifications off", true, func(e *memberEnv, token string) {
			e.subscribe(token, 1)
			if res := e.patchToken(token, map[string]any{"notifications_on": false}); res.status != http.StatusOK {
				e.t.Fatalf("patch status = %d", res.status)
			}
		}, 0},
		{"no subscription", true, func(*memberEnv, string) {}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newMemberEnvWith(t, tt.webPush)
			token := e.waiting(1)[0]
			tt.setup(e, token)
			e.called(e.callNext(e.staff))
			if jobs := e.jobs(notify.TriggerCalled); len(jobs) != tt.want {
				t.Fatalf("called jobs = %+v, want %d", jobs, tt.want)
			}
		})
	}
}

type arming struct {
	Armed     bool
	Crossings int
}

func (e *memberEnv) arming(id int64) arming {
	e.t.Helper()
	var a arming
	if err := e.pool.QueryRow(context.Background(), `SELECT near_front_armed, near_front_crossings FROM ticket WHERE id = $1`, id).Scan(&a.Armed, &a.Crossings); err != nil {
		e.t.Fatal(err)
	}
	return a
}

func TestNotifyNearFrontOncePerCrossing(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(8)
	ids := make([]int64, len(tokens))
	for i, token := range tokens {
		ids[i] = e.ticketID(token)
	}
	e.subscribe(tokens[2], 2)
	e.subscribe(tokens[4], 4)
	for i, id := range ids {
		if want := (arming{Armed: i > 3}); e.arming(id) != want {
			t.Fatalf("ticket %d arming = %+v, want %+v", i, e.arming(id), want)
		}
	}
	first := e.called(e.callNext(e.staff))
	j := one(t, e.jobs(notify.TriggerNearFront))
	if j.TicketID != ids[4] || j.IdemKey != idem(ids[4], "near_front", 1) || j.EventID != e.eventID(first.Version) || j.Params["people_ahead"] != float64(3) || j.Params["crossing"] != float64(1) {
		t.Fatalf("job = %+v", j)
	}
	e.called(e.callNext(e.staff))
	if jobs := e.jobs(notify.TriggerNearFront); len(jobs) != 1 {
		t.Fatalf("near front jobs = %+v, want 1", jobs)
	}
	e.done(e.moveBack(ids[4], map[string]any{"mode": "end"}))
	if a := e.arming(ids[4]); !a.Armed || a.Crossings != 1 {
		t.Fatalf("moved back arming = %+v", a)
	}
	if a := e.arming(ids[5]); a.Armed || a.Crossings != 1 {
		t.Fatalf("unsubscribed ticket arming = %+v, want crossed once", a)
	}
	for range 3 {
		e.called(e.callNext(e.staff))
	}
	jobs := e.jobs(notify.TriggerNearFront)
	if len(jobs) != 2 || jobs[1].IdemKey != idem(ids[4], "near_front", 2) || jobs[1].Params["crossing"] != float64(2) {
		t.Fatalf("near front jobs = %+v", jobs)
	}
	e.noTokens(tokens...)
}

func TestNotifyUndoInsideThresholdIsQuiet(t *testing.T) {
	e := newMemberEnvWith(t, true)
	tokens := e.waiting(6)
	id := e.ticketID(tokens[1])
	e.subscribe(tokens[1], 1)
	moved := e.done(e.moveBack(id, map[string]any{"mode": "end"}))
	if a := e.arming(id); !a.Armed {
		t.Fatalf("arming after move back = %+v", a)
	}
	if res := e.undo(e.staff, moved.Version); res.status != http.StatusOK {
		t.Fatalf("undo status = %d, body %s", res.status, res.body)
	}
	if a := e.arming(id); a.Armed || a.Crossings != 0 {
		t.Fatalf("arming after undo = %+v", a)
	}
	if jobs := e.jobs(notify.TriggerNearFront); len(jobs) != 0 {
		t.Fatalf("near front jobs = %+v, want none", jobs)
	}
}

func TestNotifyJoinedOnlyForFirstSubscription(t *testing.T) {
	e := newMemberEnvWith(t, true)
	token := e.waiting(1)[0]
	toggle := func(on bool) {
		if res := e.patchToken(token, map[string]any{"notifications_on": on}); res.status != http.StatusOK {
			t.Fatalf("patch status = %d", res.status)
		}
	}
	toggle(false)
	e.subscribe(token, 1)
	toggle(true)
	e.subscribe(token, 2)
	if jobs := e.jobs(""); len(jobs) != 0 {
		t.Fatalf("jobs = %+v, want none after a second subscription", jobs)
	}
}

package ticket

import (
	"encoding/csv"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/google/uuid"
)

type historyMember struct {
	UserID      uuid.UUID `json:"user_id"`
	DisplayName string    `json:"display_name"`
}

type historyCounter struct {
	ID       int64  `json:"id"`
	Position int32  `json:"position"`
	Name     string `json:"name"`
}

type historyRow struct {
	ID               int64           `json:"id"`
	Number           int32           `json:"number"`
	Label            string          `json:"label"`
	DisplayName      string          `json:"display_name"`
	Phone            *string         `json:"phone"`
	JoinedAt         time.Time       `json:"joined_at"`
	FirstCalledAt    *time.Time      `json:"first_called_at"`
	ServiceStartedAt *time.Time      `json:"service_started_at"`
	EndedAt          *time.Time      `json:"ended_at"`
	Outcome          string          `json:"outcome"`
	WaitSeconds      *int32          `json:"wait_seconds"`
	ServiceSeconds   *int32          `json:"service_seconds"`
	Counter          *historyCounter `json:"counter"`
	EndedBy          *historyMember  `json:"ended_by"`
}

type historyList struct {
	From       string       `json:"from"`
	To         string       `json:"to"`
	TimeZone   string       `json:"time_zone"`
	Items      []historyRow `json:"items"`
	NextCursor *string      `json:"next_cursor"`
}

type historyFigures struct {
	Served            int32  `json:"served"`
	NoShow            int32  `json:"no_show"`
	Left              int32  `json:"left"`
	Removed           int32  `json:"removed"`
	Cancelled         int32  `json:"cancelled"`
	AvgWaitSeconds    *int32 `json:"avg_wait_seconds"`
	MaxWaitSeconds    *int32 `json:"max_wait_seconds"`
	AvgServiceSeconds *int32 `json:"avg_service_seconds"`
}

type historySummary struct {
	Days []struct {
		Date     string         `json:"date"`
		Joined   int32          `json:"joined"`
		Figures  historyFigures `json:"figures"`
		Counters []struct {
			Counter historyCounter `json:"counter"`
			Figures historyFigures `json:"figures"`
		} `json:"counters"`
	} `json:"days"`
}

const historyDay = "2026-12-10"

func at(clock string) time.Time {
	t, err := time.Parse(time.RFC3339, historyDay+"T"+clock+"Z")
	if err != nil {
		panic(err)
	}
	return t
}

func (e *memberEnv) historyGet(user uuid.UUID, path string, query url.Values) result {
	e.t.Helper()
	p := fmt.Sprintf("/queues/%d/history%s", e.q.ID, path)
	if len(query) > 0 {
		p += "?" + query.Encode()
	}
	return e.req(user, http.MethodGet, p, "", nil)
}

func (e *memberEnv) history(query url.Values) historyList {
	e.t.Helper()
	res := e.historyGet(e.host, "", query)
	if res.status != http.StatusOK {
		e.t.Fatalf("history status = %d, body %s", res.status, res.body)
	}
	var out historyList
	res.json(e.t, &out)
	return out
}

func (e *memberEnv) setTimes(id int64, joined time.Time, firstCalled, started, ended *time.Time) {
	e.t.Helper()
	e.exec(`UPDATE ticket SET joined_at = $2, first_called_at = $3, called_at = coalesce($3, called_at), service_started_at = $4, ended_at = $5 WHERE id = $1`, id, joined, firstCalled, started, ended)
}

func ptrTime(t time.Time) *time.Time {
	return &t
}

func day(d string) url.Values {
	return url.Values{"from": {d}}
}

func (e *memberEnv) rowOf(list historyList, id int64) historyRow {
	e.t.Helper()
	for _, r := range list.Items {
		if r.ID == id {
			return r
		}
	}
	e.t.Fatalf("ticket %d not in history %+v", id, list.Items)
	return historyRow{}
}

func TestHistoryRows(t *testing.T) {
	e := newMemberEnv(t)
	tokens := e.waiting(6)
	ids := make([]int64, len(tokens))
	for i, tok := range tokens {
		ids[i] = e.ticketID(tok)
	}
	first := e.counterID(1)

	e.called(e.call(e.host, ids[0]))
	e.done(e.act(e.host, "start-serving", ids[0], nil))
	e.done(e.act(e.host, actServe, ids[0], nil))
	e.setTimes(ids[0], at("09:00:00"), ptrTime(at("09:10:00")), ptrTime(at("09:15:00")), ptrTime(at("09:20:00")))

	e.called(e.call(e.staff, ids[1]))
	e.done(e.act(e.staff, actSkip, ids[1], nil))
	e.setTimes(ids[1], at("09:00:00"), ptrTime(at("09:01:00")), nil, ptrTime(at("09:30:00")))

	if res := e.leave(tokens[2]); res.status != http.StatusOK {
		t.Fatalf("leave status = %d", res.status)
	}
	e.setTimes(ids[2], at("09:00:00"), nil, nil, ptrTime(at("09:40:00")))

	e.done(e.act(e.manager, actRemove, ids[3], nil))
	e.setTimes(ids[3], at("09:00:00"), nil, nil, ptrTime(at("09:50:00")))

	e.called(e.call(e.host, ids[4]))
	e.exec(`UPDATE ticket SET first_called_at = $2, called_at = $2 WHERE id = $1`, ids[4], at("09:05:00"))
	e.done(e.act(e.host, actMoveBack, ids[4], map[string]any{"mode": "end"}))
	e.called(e.call(e.host, ids[4]))
	var kept time.Time
	if err := e.pool.QueryRow(t.Context(), `SELECT first_called_at FROM ticket WHERE id = $1`, ids[4]).Scan(&kept); err != nil || !kept.Equal(at("09:05:00")) {
		t.Fatalf("first_called_at after move back = %v, %v", kept, err)
	}
	e.done(e.act(e.host, actServe, ids[4], nil))
	e.exec(`UPDATE ticket SET joined_at = $2, ended_at = $3 WHERE id = $1`, ids[4], at("09:00:00"), at("10:00:00"))

	e.queueAction("close", map[string]any{"active_tickets": "cancel_all"})
	e.exec(`UPDATE ticket SET ended_at = $2 WHERE id = $1`, ids[5], at("11:00:00"))

	list := e.history(day(historyDay))
	if list.From != historyDay || list.To != historyDay || list.TimeZone != "UTC" || len(list.Items) != 6 {
		t.Fatalf("list = %+v", list)
	}
	if list.Items[0].ID != ids[5] || list.Items[5].ID != ids[0] {
		t.Fatal("history is not newest end first")
	}

	served := e.rowOf(list, ids[0])
	if served.Outcome != "served" || served.Label != "#1" || !ptrIs64(served.WaitSeconds, 600) || !ptrIs64(served.ServiceSeconds, 300) || served.Counter == nil || served.Counter.ID != first || served.Counter.Name != "Counter 1" || served.EndedBy == nil || served.EndedBy.UserID != e.host || served.EndedBy.DisplayName != "Member" {
		t.Fatalf("served row = %+v", served)
	}
	skipped := e.rowOf(list, ids[1])
	if skipped.Outcome != "no_show" || !ptrIs64(skipped.WaitSeconds, 60) || skipped.ServiceSeconds != nil || skipped.EndedBy == nil || skipped.EndedBy.UserID != e.staff {
		t.Fatalf("skipped row = %+v", skipped)
	}
	left := e.rowOf(list, ids[2])
	if left.Outcome != "left" || left.WaitSeconds != nil || left.EndedBy != nil || left.Counter != nil {
		t.Fatalf("left row = %+v", left)
	}
	removed := e.rowOf(list, ids[3])
	if removed.Outcome != "removed" || removed.EndedBy == nil || removed.EndedBy.UserID != e.manager || removed.Counter != nil {
		t.Fatalf("removed row = %+v", removed)
	}
	moved := e.rowOf(list, ids[4])
	if moved.Outcome != "served" || !ptrIs64(moved.WaitSeconds, 300) || moved.FirstCalledAt == nil || !moved.FirstCalledAt.Equal(at("09:05:00")) {
		t.Fatalf("moved row = %+v", moved)
	}
	cancelled := e.rowOf(list, ids[5])
	if cancelled.Outcome != "cancelled" || cancelled.EndedBy != nil {
		t.Fatalf("cancelled row = %+v", cancelled)
	}
}

func ptrIs64(p *int32, want int32) bool {
	return p != nil && *p == want
}

func TestUndoClearsEndedBy(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(1)
	e.called(e.call(e.host, ids[0]))
	served := e.acted(e.host, actServe, ids[0], nil)
	if n := e.count(`SELECT count(*) FROM ticket WHERE id = $1 AND ended_by = $2`, ids[0], e.host); n != 1 {
		t.Fatal("serve did not record ended_by")
	}
	e.done(e.undo(e.host, served.Undo.Version))
	if n := e.count(`SELECT count(*) FROM ticket WHERE id = $1 AND ended_by IS NULL`, ids[0]); n != 1 {
		t.Fatal("undo kept ended_by")
	}
}

func TestHistoryRangeFiltersAndPaging(t *testing.T) {
	e := newMemberEnv(t)
	e.exec(`UPDATE queue SET time_zone = 'Asia/Dhaka' WHERE id = $1`, e.q.ID)
	e.withCounters(2)
	second := e.onCounter(e.manager, 2)
	ids := e.ids(5)
	for i, id := range ids {
		worker := e.host
		if i < 2 {
			worker = e.manager
		}
		e.called(e.callNext(worker))
		e.done(e.act(worker, actServe, id, nil))
		e.setTimes(id, at("08:00:00"), ptrTime(at("08:30:00")), nil, ptrTime(at(fmt.Sprintf("1%d:00:00", i))))
	}
	e.exec(`UPDATE ticket SET ended_at = $2 WHERE id = $1`, ids[4], at("19:00:00"))
	e.exec(`UPDATE ticket SET state = 'no_show' WHERE id = $1`, ids[3])

	if list := e.history(day(historyDay)); len(list.Items) != 4 || list.TimeZone != "Asia/Dhaka" {
		t.Fatalf("Dhaka day = %d items", len(list.Items))
	}
	if list := e.history(day("2026-12-11")); len(list.Items) != 1 || list.Items[0].ID != ids[4] {
		t.Fatalf("next Dhaka day = %+v", list.Items)
	}
	if list := e.history(url.Values{"from": {historyDay}, "to": {"2026-12-11"}}); len(list.Items) != 5 || list.To != "2026-12-11" {
		t.Fatalf("two days = %d", len(list.Items))
	}
	if list := e.history(url.Values{"from": {historyDay}, "outcome": {"no_show"}}); len(list.Items) != 1 || list.Items[0].ID != ids[3] {
		t.Fatalf("outcome filter = %+v", list.Items)
	}
	if list := e.history(url.Values{"from": {historyDay}, "counter_id": {fmt.Sprint(second)}}); len(list.Items) != 2 {
		t.Fatalf("counter filter = %d", len(list.Items))
	}
	if list := e.history(url.Values{"from": {historyDay}, "to": {"2026-12-11"}, "counter_id": {fmt.Sprint(e.counterID(1))}}); len(list.Items) != 3 {
		t.Fatalf("first counter filter = %d", len(list.Items))
	}
	if list := e.history(url.Values{"to": {"2026-12-11"}}); list.From != "2026-12-11" || len(list.Items) != 1 {
		t.Fatalf("to only = %+v", list)
	}
	if list := e.history(nil); list.From != list.To || len(list.Items) != 0 {
		t.Fatalf("today = %+v", list)
	}
	if list := e.history(url.Values{"from": {"2026-12-01"}, "to": {"2026-12-31"}}); len(list.Items) != 5 {
		t.Fatalf("31 days = %d", len(list.Items))
	}

	seen := map[int64]bool{}
	q := url.Values{"from": {historyDay}, "to": {"2026-12-11"}, "limit": {"2"}}
	var sizes []int
	for {
		list := e.history(q)
		sizes = append(sizes, len(list.Items))
		for _, r := range list.Items {
			if seen[r.ID] {
				t.Fatalf("ticket %d on two pages", r.ID)
			}
			seen[r.ID] = true
		}
		if list.NextCursor == nil {
			break
		}
		q.Set("cursor", *list.NextCursor)
	}
	if fmt.Sprint(sizes) != "[2 2 1]" || len(seen) != 5 {
		t.Fatalf("pages = %v", sizes)
	}

	for query, pointer := range map[string]string{
		"from=2026-12-01&to=2027-01-01": "/to",
		"from=2026-12-11&to=2026-12-10": "/to",
		"from=10-12-2026":               "/from",
		"to=tomorrow":                   "/to",
		"from=2026-12-10&outcome=done":  "/outcome",
		"from=2026-12-10&counter_id=x":  "/counter_id",
		"from=2026-12-10&limit=201":     "/limit",
		"from=2026-12-10&cursor=zzz":    "/cursor",
	} {
		values, _ := url.ParseQuery(query)
		p := e.wantProblem(e.historyGet(e.host, "", values), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != pointer {
			t.Errorf("%s: errors %+v, want %s", query, p.Errors, pointer)
		}
	}
}

func TestHistoryTimeline(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(2)
	e.called(e.call(e.host, ids[0]))
	e.done(e.act(e.staff, actMoveBack, ids[0], map[string]any{"mode": "end"}))
	e.called(e.call(e.host, ids[0]))
	e.done(e.act(e.manager, actServe, ids[0], nil))

	res := e.historyGet(e.host, fmt.Sprintf("/%d", ids[0]), nil)
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var out struct {
		Ticket   historyRow `json:"ticket"`
		Timeline []struct {
			Version int64     `json:"version"`
			Type    string    `json:"type"`
			At      time.Time `json:"at"`
			Actor   struct {
				Type        string     `json:"type"`
				UserID      *uuid.UUID `json:"user_id"`
				DisplayName *string    `json:"display_name"`
			} `json:"actor"`
			Counter *historyCounter `json:"counter"`
		} `json:"timeline"`
	}
	res.json(t, &out)
	var types []string
	for i, s := range out.Timeline {
		types = append(types, s.Type)
		if i > 0 && (s.Version <= out.Timeline[i-1].Version || s.At.Before(out.Timeline[i-1].At)) {
			t.Fatal("timeline is not in order")
		}
	}
	if fmt.Sprint(types) != "[ticket_joined ticket_called ticket_moved_back ticket_called ticket_served]" {
		t.Fatalf("types = %v", types)
	}
	tl := out.Timeline
	if tl[0].Actor.Type != "joiner" || tl[0].Actor.UserID != nil {
		t.Fatalf("join actor = %+v", tl[0].Actor)
	}
	if tl[1].Actor.UserID == nil || *tl[1].Actor.UserID != e.host || tl[1].Actor.DisplayName == nil || tl[1].Counter == nil || tl[1].Counter.Name != "Counter 1" {
		t.Fatalf("call step = %+v", tl[1])
	}
	if *tl[2].Actor.UserID != e.staff || tl[2].Counter != nil || *tl[4].Actor.UserID != e.manager {
		t.Fatal("wrong actors")
	}
	if out.Ticket.Outcome != "served" || out.Ticket.EndedBy == nil || out.Ticket.EndedBy.UserID != e.manager {
		t.Fatalf("ticket = %+v", out.Ticket)
	}
	if strings.Contains(string(res.body), "token") || strings.Contains(string(res.body), "ref") || strings.Contains(string(res.body), "before") {
		t.Fatalf("timeline leaks event data: %s", res.body)
	}
	active := e.historyGet(e.host, fmt.Sprintf("/%d", ids[1]), nil)
	if active.status != http.StatusOK || !strings.Contains(string(active.body), `"ended_at":null`) {
		t.Fatalf("active ticket status = %d, body %s", active.status, active.body)
	}

	e.wantProblem(e.historyGet(e.host, "/999999", nil), http.StatusNotFound, "not_found")
	other := e.queue(0)
	e.addTo(other.ID, e.host, access.RoleHost)
	e.wantProblem(e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/history/%d", other.ID, ids[0]), "", nil), http.StatusNotFound, "not_found")
}

func TestHistorySummary(t *testing.T) {
	e := newMemberEnv(t)
	e.withCounters(2)
	first, second := e.counterID(1), e.onCounter(e.manager, 2)
	tokens := e.waiting(6)
	ids := make([]int64, len(tokens))
	for i, tok := range tokens {
		ids[i] = e.ticketID(tok)
	}
	e.called(e.callTo(e.host, first))
	e.done(e.act(e.host, actServe, ids[0], nil))
	e.setTimes(ids[0], at("09:00:00"), ptrTime(at("09:10:00")), nil, ptrTime(at("09:20:00")))
	e.called(e.callTo(e.manager, second))
	e.done(e.act(e.manager, "start-serving", ids[1], nil))
	e.done(e.act(e.manager, actServe, ids[1], nil))
	e.setTimes(ids[1], at("09:00:00"), ptrTime(at("09:05:00")), ptrTime(at("09:10:00")), ptrTime(at("09:12:00")))
	e.called(e.callTo(e.host, first))
	e.done(e.act(e.host, actSkip, ids[2], nil))
	e.setTimes(ids[2], at("09:00:00"), ptrTime(at("09:01:00")), nil, ptrTime(at("09:30:00")))
	e.leave(tokens[3])
	e.setTimes(ids[3], at("09:00:00"), nil, nil, ptrTime(at("09:40:00")))
	e.done(e.act(e.host, actRemove, ids[4], nil))
	e.setTimes(ids[4], at("09:00:00"), nil, nil, ptrTime(at("09:50:00")))
	e.exec(`UPDATE ticket SET joined_at = $2 WHERE id = $1`, ids[5], at("23:00:00"))

	res := e.historyGet(e.host, "/summary", url.Values{"from": {historyDay}, "to": {"2026-12-11"}})
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	var s historySummary
	res.json(t, &s)
	if len(s.Days) != 2 || s.Days[0].Date != historyDay || s.Days[1].Date != "2026-12-11" {
		t.Fatalf("days = %+v", s.Days)
	}
	d := s.Days[0]
	f := d.Figures
	if d.Joined != 6 || f.Served != 2 || f.NoShow != 1 || f.Left != 1 || f.Removed != 1 || f.Cancelled != 0 {
		t.Fatalf("day = %+v", d)
	}
	if !ptrIs64(f.AvgWaitSeconds, 320) || !ptrIs64(f.MaxWaitSeconds, 600) || !ptrIs64(f.AvgServiceSeconds, 120) {
		t.Fatalf("figures = %+v", f)
	}
	if len(d.Counters) != 2 || d.Counters[0].Counter.ID != first || d.Counters[1].Counter.ID != second {
		t.Fatalf("counters = %+v", d.Counters)
	}
	c1, c2 := d.Counters[0].Figures, d.Counters[1].Figures
	if c1.Served != 1 || c1.NoShow != 1 || !ptrIs64(c1.AvgWaitSeconds, 330) || !ptrIs64(c1.MaxWaitSeconds, 600) || c1.AvgServiceSeconds != nil {
		t.Fatalf("counter 1 = %+v", c1)
	}
	if c2.Served != 1 || !ptrIs64(c2.AvgWaitSeconds, 300) || !ptrIs64(c2.AvgServiceSeconds, 120) {
		t.Fatalf("counter 2 = %+v", c2)
	}
	empty := s.Days[1]
	if empty.Joined != 0 || empty.Figures.Served != 0 || empty.Figures.AvgWaitSeconds != nil || len(empty.Counters) != 0 {
		t.Fatalf("empty day = %+v", empty)
	}
	e.exec(`UPDATE queue SET time_zone = 'America/New_York' WHERE id = $1`, e.q.ID)
	e.exec(`UPDATE ticket SET joined_at = $2 WHERE id = $1`, ids[4], at("02:00:00"))
	res = e.historyGet(e.host, "/summary", url.Values{"from": {"2026-12-09"}, "to": {historyDay}})
	var ny historySummary
	res.json(t, &ny)
	if len(ny.Days) != 2 || ny.Days[0].Joined != 1 || ny.Days[1].Joined != 5 || ny.Days[1].Figures.Served != 2 {
		t.Fatalf("New York days = %+v", ny.Days)
	}
	e.exec(`UPDATE ticket SET ended_at = $2 WHERE id = $1`, ids[0], at("03:00:00"))
	res = e.historyGet(e.host, "/summary", url.Values{"from": {"2026-12-09"}, "to": {historyDay}})
	res.json(t, &ny)
	if ny.Days[0].Figures.Served != 1 || ny.Days[1].Figures.Served != 1 || len(ny.Days[0].Counters) != 1 {
		t.Fatalf("New York days after a late serve = %+v", ny.Days)
	}
	p := e.wantProblem(e.historyGet(e.host, "/summary", url.Values{"from": {"2026-11-01"}, "to": {"2026-12-10"}}), http.StatusUnprocessableEntity, "validation_failed")
	if len(p.Errors) != 1 || p.Errors[0].Pointer != "/to" {
		t.Fatalf("errors %+v", p.Errors)
	}
}

func TestHistoryCSV(t *testing.T) {
	e := newMemberEnv(t)
	e.req(e.host, http.MethodPatch, fmt.Sprintf("/queues/%d", e.q.ID), uuid.NewString(), map[string]any{"name": "Morning Clinic!"})
	a := e.joined(e.q.Slug, `Doe, "J"`).Token
	b := e.joined(e.q.Slug, "=SUM(A1)").Token
	ids := []int64{e.ticketID(a), e.ticketID(b)}
	e.exec(`UPDATE ticket SET phone = '+8801712345678', link_token_hash = sha256(id::text::bytea) WHERE id = $1`, ids[0])
	for _, id := range ids {
		e.called(e.call(e.host, id))
		e.done(e.act(e.host, actServe, id, nil))
	}
	e.setTimes(ids[0], at("09:00:00"), ptrTime(at("09:10:00")), nil, ptrTime(at("09:20:00")))
	e.setTimes(ids[1], at("09:00:00"), ptrTime(at("09:10:00")), nil, ptrTime(at("09:30:00")))

	res := e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/history.csv?from=%s", e.q.ID, historyDay), "", nil)
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
	if ct := res.header.Get("Content-Type"); ct != "text/csv; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if cd := res.header.Get("Content-Disposition"); cd != `attachment; filename="morning-clinic-2026-12-10.csv"` {
		t.Fatalf("Content-Disposition = %q", cd)
	}
	if cc := res.header.Get("Cache-Control"); cc != "" && cc != "no-store" {
		t.Fatalf("Cache-Control = %q", cc)
	}
	if !strings.Contains(string(res.body), `"Doe, ""J"""`) {
		t.Fatalf("quotes not escaped: %s", res.body)
	}
	records, err := csv.NewReader(strings.NewReader(string(res.body))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || strings.Join(records[0], ",") != "number,name,phone,joined_at,first_called_at,service_started_at,ended_at,outcome,wait_seconds,service_seconds,counter,ended_by" {
		t.Fatalf("records = %v", records)
	}
	formula, quoted := records[1], records[2]
	if formula[1] != "'=SUM(A1)" || formula[2] != "" || formula[0] != "#2" || formula[8] != "600" || formula[9] != "" || formula[10] != "Counter 1" || formula[11] != "Member" {
		t.Fatalf("formula row = %q", formula)
	}
	if quoted[1] != `Doe, "J"` || quoted[2] != "'+8801712345678" || quoted[3] != "2026-12-10T09:00:00Z" || quoted[7] != "served" {
		t.Fatalf("quoted row = %q", quoted)
	}

	e.exec(`UPDATE queue SET time_zone = 'Asia/Dhaka' WHERE id = $1`, e.q.ID)
	res = e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/history.csv?from=%s&to=2026-12-11&outcome=served", e.q.ID, historyDay), "", nil)
	if cd := res.header.Get("Content-Disposition"); cd != `attachment; filename="morning-clinic-2026-12-10-to-2026-12-11.csv"` {
		t.Fatalf("Content-Disposition = %q", cd)
	}
	records, _ = csv.NewReader(strings.NewReader(string(res.body))).ReadAll()
	if len(records) != 3 || records[2][3] != "2026-12-10T15:00:00+06:00" {
		t.Fatalf("Dhaka records = %v", records)
	}
	e.wantProblem(e.req(e.host, http.MethodGet, fmt.Sprintf("/queues/%d/history.csv?from=bad", e.q.ID), "", nil), http.StatusUnprocessableEntity, "validation_failed")
}

func TestHistoryAccess(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(1)
	paths := []string{"/history", "/history.csv", "/history/summary", "/history/day", fmt.Sprintf("/history/%d", ids[0])}
	for _, p := range paths {
		path := fmt.Sprintf("/queues/%d%s", e.q.ID, p)
		pr := e.wantProblem(e.req(e.staff, http.MethodGet, path, "", nil), http.StatusForbidden, "forbidden")
		if pr.RequiredPermission != access.QueueViewHistory {
			t.Errorf("%s: required = %s", p, pr.RequiredPermission)
		}
		e.wantProblem(e.req(e.stranger, http.MethodGet, path, "", nil), http.StatusNotFound, "not_found")
		e.wantProblem(e.req(uuid.Nil, http.MethodGet, path, "", nil), http.StatusUnauthorized, "unauthenticated")
		if res := e.req(e.manager, http.MethodGet, path, "", nil); res.status != http.StatusOK {
			t.Errorf("%s: manager status = %d", p, res.status)
		}
		e.wantProblem(e.req(e.host, http.MethodGet, "/queues/0"+p, "", nil), http.StatusNotFound, "not_found")
	}
}

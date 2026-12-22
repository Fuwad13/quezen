package ticket

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

type historyDayStep struct {
	Start               time.Time `json:"start"`
	Joined              int32     `json:"joined"`
	Served              int32     `json:"served"`
	LeftUncalled        int32     `json:"left_uncalled"`
	AvgWaitSeconds      *int32    `json:"avg_wait_seconds"`
	UsualAvgWaitSeconds *int32    `json:"usual_avg_wait_seconds"`
}

type historyDayDetail struct {
	Date        string           `json:"date"`
	TimeZone    string           `json:"time_zone"`
	StepMinutes int32            `json:"step_minutes"`
	UsualDays   int32            `json:"usual_days"`
	Steps       []historyDayStep `json:"steps"`
}

type pastTicket struct {
	state, joined, called, started, ended string
}

func (e *memberEnv) past(tickets ...pastTicket) {
	e.t.Helper()
	for _, p := range tickets {
		e.exec(`
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key, joined_at, first_called_at, service_started_at, ended_at)
SELECT $1, 1000, n, 'Past', sha256(('past' || $1::bigint || '-' || n)::bytea), $2, -n, $3::text::timestamptz, nullif($4::text, '')::timestamptz, nullif($5::text, '')::timestamptz, nullif($6::text, '')::timestamptz
FROM (SELECT count(*)::integer + 1 AS n FROM ticket WHERE queue_id = $1 AND number_epoch = 1000)`,
			e.q.ID, p.state, p.joined, p.called, p.started, p.ended)
	}
}

func (e *memberEnv) zone(name string) {
	e.t.Helper()
	e.exec(`UPDATE queue SET time_zone = $2 WHERE id = $1`, e.q.ID, name)
}

func (e *memberEnv) historyDay(date string) historyDayDetail {
	e.t.Helper()
	query := url.Values{}
	if date != "" {
		query.Set("date", date)
	}
	res := e.historyGet(e.host, "/day", query)
	if res.status != http.StatusOK {
		e.t.Fatalf("history day status = %d, body %s", res.status, res.body)
	}
	if cc := res.header.Get("Cache-Control"); cc != "" && cc != "no-store" {
		e.t.Fatalf("Cache-Control = %q", cc)
	}
	var out historyDayDetail
	res.json(e.t, &out)
	return out
}

func (d historyDayDetail) at(t *testing.T, start string) historyDayStep {
	t.Helper()
	want, err := time.Parse(time.RFC3339, start)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range d.Steps {
		if s.Start.Equal(want) {
			return s
		}
	}
	t.Fatalf("no step at %s in %+v", start, d.Steps)
	return historyDayStep{}
}

func (d historyDayDetail) wantSpan(t *testing.T, first, last string, steps int) {
	t.Helper()
	if len(d.Steps) != steps {
		t.Fatalf("%d steps, want %d", len(d.Steps), steps)
	}
	for i := 1; i < len(d.Steps); i++ {
		if d.Steps[i].Start.Sub(d.Steps[i-1].Start) != 15*time.Minute {
			t.Fatalf("steps %v and %v are not 15 minutes apart", d.Steps[i-1].Start, d.Steps[i].Start)
		}
	}
	if got := d.Steps[0].Start.Format(time.RFC3339); got != first {
		t.Fatalf("first step = %s, want %s", got, first)
	}
	if got := d.Steps[steps-1].Start.Format(time.RFC3339); got != last {
		t.Fatalf("last step = %s, want %s", got, last)
	}
}

func TestHistoryDayFigures(t *testing.T) {
	e := newMemberEnv(t)
	e.past(
		pastTicket{"served", "2026-12-09T23:50:00Z", "2026-12-10T00:05:00Z", "", "2026-12-10T00:10:00Z"},
		pastTicket{"served", "2026-12-09T23:55:00Z", "2026-12-10T09:20:00Z", "", "2026-12-10T09:30:00Z"},
		pastTicket{"served", "2026-12-10T09:07:00Z", "2026-12-10T09:17:00Z", "2026-12-10T09:20:00Z", "2026-12-10T09:29:59Z"},
		pastTicket{"no_show", "2026-12-10T09:14:59Z", "2026-12-10T09:19:59Z", "", "2026-12-10T09:31:00Z"},
		pastTicket{"left", "2026-12-10T09:15:00Z", "", "", "2026-12-10T09:33:00Z"},
		pastTicket{"left", "2026-12-10T09:15:00Z", "2026-12-10T09:45:00Z", "", "2026-12-10T09:46:00Z"},
		pastTicket{"cancelled", "2026-12-10T09:16:00Z", "", "", "2026-12-10T09:33:00Z"},
		pastTicket{"removed", "2026-12-10T09:16:00Z", "", "", "2026-12-10T10:20:00Z"},
		pastTicket{"served", "2026-12-11T00:00:00Z", "2026-12-11T00:01:00Z", "", "2026-12-11T00:02:00Z"},
	)
	d := e.historyDay(historyDay)
	if d.Date != historyDay || d.TimeZone != "UTC" || d.StepMinutes != 15 || d.UsualDays != 0 {
		t.Fatalf("day = %+v", d)
	}
	d.wantSpan(t, "2026-12-10T09:00:00Z", "2026-12-10T10:15:00Z", 6)
	for _, w := range []struct {
		start                string
		joined, served, left int32
		wait                 int32
	}{
		{"2026-12-10T09:00:00Z", 2, 0, 0, -1},
		{"2026-12-10T09:15:00Z", 4, 1, 0, (33900 + 600 + 300) / 3},
		{"2026-12-10T09:30:00Z", 0, 1, 1, -1},
		{"2026-12-10T09:45:00Z", 0, 0, 0, 1800},
		{"2026-12-10T10:00:00Z", 0, 0, 0, -1},
		{"2026-12-10T10:15:00Z", 0, 0, 0, -1},
	} {
		s := d.at(t, w.start)
		if s.Joined != w.joined || s.Served != w.served || s.LeftUncalled != w.left {
			t.Errorf("%s = %+v, want %+v", w.start, s, w)
		}
		if w.wait < 0 && s.AvgWaitSeconds != nil || w.wait >= 0 && !ptrIs64(s.AvgWaitSeconds, w.wait) {
			t.Errorf("%s wait = %v, want %d", w.start, s.AvgWaitSeconds, w.wait)
		}
		if s.UsualAvgWaitSeconds != nil {
			t.Errorf("%s usual wait = %d", w.start, *s.UsualAvgWaitSeconds)
		}
	}
}

func TestHistoryDayEndsAtLastEvent(t *testing.T) {
	const joined = "2026-12-10T09:00:00Z"
	const nextDay = "2026-12-11T00:10:00Z"
	for name, p := range map[string]pastTicket{
		"join":   {"left", "2026-12-10T10:00:00Z", "", "", nextDay},
		"call":   {"served", joined, "2026-12-10T10:00:00Z", "", nextDay},
		"start":  {"served", joined, "2026-12-10T09:10:00Z", "2026-12-10T10:00:00Z", nextDay},
		"end":    {"no_show", joined, "2026-12-10T09:10:00Z", "", "2026-12-10T10:00:00Z"},
		"cancel": {"cancelled", joined, "", "", "2026-12-10T10:00:00Z"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newMemberEnv(t)
			e.past(pastTicket{"left", joined, "", "", "2026-12-10T09:01:00Z"}, p)
			e.historyDay(historyDay).wantSpan(t, "2026-12-10T09:00:00Z", "2026-12-10T10:00:00Z", 5)
		})
	}
}

func TestHistoryDayWithoutJoins(t *testing.T) {
	e := newMemberEnv(t)
	e.past(
		pastTicket{"served", "2026-12-09T23:50:00Z", "2026-12-10T09:05:00Z", "", "2026-12-10T09:10:00Z"},
		pastTicket{"served", "2026-12-03T09:00:00Z", "2026-12-03T09:05:00Z", "", "2026-12-03T09:10:00Z"},
	)
	res := e.historyGet(e.host, "/day", url.Values{"date": {historyDay}})
	if res.status != http.StatusOK || !strings.Contains(string(res.body), `"steps":[]`) || !strings.Contains(string(res.body), `"usual_days":1`) {
		t.Fatalf("status = %d, body %s", res.status, res.body)
	}
}

func TestHistoryDayToday(t *testing.T) {
	e := newMemberEnv(t)
	zone := fmt.Sprintf("Etc/GMT%+d", time.Now().UTC().Hour()-12)
	e.zone(zone)
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	if d := e.historyDay(""); len(d.Steps) != 0 || d.Steps == nil {
		t.Fatalf("steps before any join = %+v", d.Steps)
	}
	joined := time.Now().Add(-100 * time.Minute)
	e.past(pastTicket{"left", joined.Format(time.RFC3339Nano), "", "", joined.Add(time.Minute).Format(time.RFC3339Nano)})
	before := time.Now().UTC().Truncate(15 * time.Minute)
	d := e.historyDay("")
	after := time.Now().UTC().Truncate(15 * time.Minute)
	if want := time.Now().In(loc).Format(time.DateOnly); d.Date != want || d.TimeZone != zone {
		t.Fatalf("date = %s in %s, want %s", d.Date, d.TimeZone, want)
	}
	if len(d.Steps) == 0 || !d.Steps[0].Start.Equal(joined.Truncate(15*time.Minute)) {
		t.Fatalf("steps = %+v, want the first at the join %v", d.Steps, joined)
	}
	if last := d.Steps[len(d.Steps)-1].Start; !last.Equal(before) && !last.Equal(after) {
		t.Fatalf("last step = %v, want %v", last, after)
	}

	tomorrow := time.Now().In(loc).AddDate(0, 0, 1).Format(time.DateOnly)
	for date, code := range map[string]string{tomorrow: "out_of_range", "10-12-2026": "invalid_format", "2026-02-30": "invalid_format"} {
		p := e.wantProblem(e.historyGet(e.host, "/day", url.Values{"date": {date}}), http.StatusUnprocessableEntity, "validation_failed")
		if len(p.Errors) != 1 || p.Errors[0].Pointer != "/date" || p.Errors[0].Code != code {
			t.Errorf("%s: errors %+v, want %s", date, p.Errors, code)
		}
	}
}

func TestHistoryDayTodayIsInTheQueueZone(t *testing.T) {
	e := newMemberEnv(t)
	zone := "Etc/GMT+12"
	if time.Now().UTC().Hour() >= 11 {
		zone = "Etc/GMT-14"
	}
	e.zone(zone)
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	today := time.Now().In(loc)
	if d := e.historyDay(""); d.Date != today.Format(time.DateOnly) {
		t.Fatalf("default date = %s, want %s", d.Date, today.Format(time.DateOnly))
	}
	e.historyDay(today.Format(time.DateOnly))
	e.wantProblem(e.historyGet(e.host, "/day", url.Values{"date": {today.AddDate(0, 0, 1).Format(time.DateOnly)}}), http.StatusUnprocessableEntity, "validation_failed")
}

func TestHistoryDayUsual(t *testing.T) {
	e := newMemberEnv(t)
	call := func(joined, called string) pastTicket {
		return pastTicket{"served", joined, called, "", called}
	}
	e.past(
		pastTicket{"left", "2026-12-10T09:00:00Z", "", "", "2026-12-10T09:40:00Z"},
		call("2026-12-03T09:00:00Z", "2026-12-03T09:01:00Z"),
		call("2026-12-03T09:00:00Z", "2026-12-03T09:02:00Z"),
		call("2026-12-03T09:00:00Z", "2026-12-03T09:03:00Z"),
		call("2026-12-03T09:10:00Z", "2026-12-03T09:20:00Z"),
		call("2026-11-25T23:00:00Z", "2026-11-26T09:05:00Z"),
		call("2026-11-19T09:00:00Z", "2026-11-19T09:10:00Z"),
		pastTicket{"left", "2026-11-12T15:00:00Z", "", "", "2026-11-12T15:10:00Z"},
		call("2026-11-05T09:00:00Z", "2026-11-05T09:14:00Z"),
		call("2026-12-09T09:00:00Z", "2026-12-09T09:14:00Z"),
	)
	d := e.historyDay(historyDay)
	if d.UsualDays != 3 {
		t.Fatalf("usual_days = %d, want 3", d.UsualDays)
	}
	d.wantSpan(t, "2026-12-10T09:00:00Z", "2026-12-10T09:30:00Z", 3)
	if s := d.Steps[0]; !ptrIs64(s.UsualAvgWaitSeconds, (60+120+180+600)/4) || s.AvgWaitSeconds != nil {
		t.Errorf("09:00 = %+v", s)
	}
	if s := d.Steps[1]; !ptrIs64(s.UsualAvgWaitSeconds, 600) {
		t.Errorf("09:15 = %+v", s)
	}
	if s := d.Steps[2]; s.UsualAvgWaitSeconds != nil {
		t.Errorf("09:30 = %+v", s)
	}

	e.past(call("2026-11-12T15:00:00Z", "2026-11-12T15:05:00Z"), call("2026-11-26T15:00:00Z", "2026-11-26T15:05:00Z"))
	d = e.historyDay(historyDay)
	if d.UsualDays != 4 || !ptrIs64(d.Steps[0].UsualAvgWaitSeconds, (60+120+180+600+36300)/5) {
		t.Errorf("after a join on every day = %d, %+v", d.UsualDays, d.Steps[0])
	}
}

func TestHistoryDayTimeZone(t *testing.T) {
	e := newMemberEnv(t)
	e.zone("Asia/Kathmandu")
	e.past(
		pastTicket{"left", "2026-12-09T18:14:00Z", "", "", "2026-12-09T18:14:30Z"},
		pastTicket{"left", "2026-12-09T18:15:00Z", "", "", "2026-12-09T18:20:00Z"},
		pastTicket{"left", "2026-12-10T18:14:00Z", "", "", "2026-12-10T18:16:00Z"},
		pastTicket{"served", "2026-12-02T18:20:00Z", "2026-12-02T18:21:00Z", "", "2026-12-02T18:22:00Z"},
	)
	d := e.historyDay(historyDay)
	if d.TimeZone != "Asia/Kathmandu" || d.UsualDays != 1 {
		t.Fatalf("day = %s, usual_days %d", d.TimeZone, d.UsualDays)
	}
	d.wantSpan(t, "2026-12-09T18:15:00Z", "2026-12-10T18:00:00Z", 96)
	if s := d.Steps[0]; s.Joined != 1 || s.LeftUncalled != 1 || !ptrIs64(s.UsualAvgWaitSeconds, 60) {
		t.Errorf("first step = %+v", s)
	}
	if s := d.Steps[95]; s.Joined != 1 || s.LeftUncalled != 0 {
		t.Errorf("last step = %+v", s)
	}
}

func TestHistoryDayDST(t *testing.T) {
	e := newMemberEnv(t)
	e.zone("America/New_York")
	e.past(
		pastTicket{"left", "2026-11-01T04:00:00Z", "", "", "2026-11-01T04:01:00Z"},
		pastTicket{"served", "2026-11-01T05:30:00Z", "2026-11-01T05:31:00Z", "", "2026-11-01T05:32:00Z"},
		pastTicket{"served", "2026-11-01T06:30:00Z", "2026-11-01T06:35:00Z", "", "2026-11-01T06:36:00Z"},
		pastTicket{"left", "2026-11-02T04:59:00Z", "", "", "2026-11-02T05:01:00Z"},
		pastTicket{"served", "2026-10-25T05:30:00Z", "2026-10-25T05:40:00Z", "", "2026-10-25T05:41:00Z"},
		pastTicket{"served", "2026-10-25T14:00:00Z", "2026-10-25T14:02:00Z", "", "2026-10-25T14:03:00Z"},
		pastTicket{"left", "2026-11-08T14:00:00Z", "", "", "2026-11-08T15:01:00Z"},
	)
	d := e.historyDay("2026-11-01")
	d.wantSpan(t, "2026-11-01T04:00:00Z", "2026-11-02T04:45:00Z", 100)
	first, second := d.at(t, "2026-11-01T05:30:00Z"), d.at(t, "2026-11-01T06:30:00Z")
	if first.Joined != 1 || !ptrIs64(first.AvgWaitSeconds, 60) || !ptrIs64(first.UsualAvgWaitSeconds, 600) {
		t.Errorf("first 01:30 = %+v", first)
	}
	if second.Joined != 1 || !ptrIs64(second.AvgWaitSeconds, 300) || !ptrIs64(second.UsualAvgWaitSeconds, 600) {
		t.Errorf("second 01:30 = %+v", second)
	}
	if s := d.at(t, "2026-11-01T15:00:00Z"); !ptrIs64(s.UsualAvgWaitSeconds, 120) {
		t.Errorf("10:00 after the change = %+v", s)
	}

	d = e.historyDay("2026-11-08")
	if d.UsualDays != 2 {
		t.Fatalf("usual_days = %d, want 2", d.UsualDays)
	}
	if s := d.at(t, "2026-11-08T15:00:00Z"); !ptrIs64(s.UsualAvgWaitSeconds, 120) {
		t.Errorf("10:00 a week later = %+v", s)
	}
	if s := d.at(t, "2026-11-08T14:00:00Z"); s.UsualAvgWaitSeconds != nil {
		t.Errorf("09:00 a week later = %+v", s)
	}
}

func TestHistoryDayShortDSTDay(t *testing.T) {
	e := newMemberEnv(t)
	e.zone("America/New_York")
	e.past(
		pastTicket{"left", "2026-03-08T05:00:00Z", "", "", "2026-03-08T05:01:00Z"},
		pastTicket{"left", "2026-03-09T03:59:00Z", "", "", "2026-03-09T04:01:00Z"},
	)
	e.historyDay("2026-03-08").wantSpan(t, "2026-03-08T05:00:00Z", "2026-03-09T03:45:00Z", 92)
}

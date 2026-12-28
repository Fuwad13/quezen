package ticket

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/google/uuid"
)

const (
	basisHistory = "history"
	basisDefault = "default"
)

type dashboardCounts struct {
	Waiting     int32 `json:"waiting" minimum:"0"`
	Called      int32 `json:"called" minimum:"0"`
	Serving     int32 `json:"serving" minimum:"0"`
	Active      int32 `json:"active" minimum:"0"`
	ServedToday int32 `json:"served_today" minimum:"0"`
} //@name DashboardCounts

type serviceIntervalView struct {
	Seconds int32  `json:"seconds" minimum:"0"`
	Basis   string `json:"basis" enums:"history,default"`
} //@name ServiceInterval

type dashboardTicket struct {
	memberTicket
	EWT ewt `json:"ewt"`
} //@name DashboardTicket

type dashboard struct {
	Version         int64               `json:"version" minimum:"1"`
	ServerTime      time.Time           `json:"server_time" format:"date-time"`
	Queue           queue.View          `json:"queue"`
	Counts          dashboardCounts     `json:"counts"`
	EWT             ewt                 `json:"ewt"`
	ServiceInterval serviceIntervalView `json:"service_interval"`
	Tickets         []dashboardTicket   `json:"tickets"`
	Counters        []counter.Counter   `json:"counters"`
	MyCounterID     *int64              `json:"my_counter_id" minimum:"1" extensions:"x-nullable"`
	Channels        channels            `json:"channels"`
	Undo            *undoInfo           `json:"undo" extensions:"x-nullable"`
} //@name Dashboard

// @Summary		Get a queue's dashboard
// @Description	Everything the member dashboard shows, read in one consistent snapshot: the queue (as GET /queues/{queueId} returns it), counts, the estimated wait for someone joining now, the service interval behind the estimate, every active ticket and the queue's channels. Needs `queue.view` (every member), so this route never answers 403. A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`.
// @Description	`version` is the queue version the snapshot was read at. `counts.served_today` counts tickets served since midnight in the queue's `time_zone`. `ewt` follows the public page: `none` when the queue is closed or when people are waiting and no counter is open, `paused` when paused, `next` with nobody waiting, else an estimate: the people waiting x the service interval, plus the time left until the next call is due. When people have waited longer without a call than one person usually takes, that time counts as slower service and the estimate grows, unless there was no call in the last 4 hours. `min_minutes` and `max_minutes` are the range the wait is likely to fall in, about two times in three, wider when recent service times varied more and in longer lines. They are set with `minutes` and null otherwise. The wait moves with time while `version` stays the same, down until the next call is due and up once that call is late, so fetch this route again about every 30 seconds while the page is visible and use the answer even when its `version` is the one already shown.
// @Description	`service_interval.seconds` is the usual time between two calls, and does not grow when a call is late: the time one counter takes per person, divided by the number of open counters with a member on them (at least 1). With `basis` `history`, the time per person is the mean of the last 10 usable gaps between calls at the same counter, however old they are, without paused time. A gap is not usable when the line ran empty or the counter closed during it, or when it is longer than 4 hours. With fewer than 3 usable gaps in the last 100 calls, `basis` is `default` and the time per person is `default_service_min`.
// @Description	`tickets` lists every active ticket: serving first, then called, each oldest call first, then waiting in line order, shaped as in the ticket list, with `phone.full` for every member. Each also has its own `ewt`, the same one the person sees on their ticket page: by place in line while waiting, and `none` once called. The ticket list and the answers to ticket commands leave `ewt` out. Each ticket has the `counter_id` it was called to, null while waiting. `counters` lists the queue's counters as GET /queues/{queueId}/counters does, and `my_counter_id` is the caller's counter, or null when on none. `undo` is the caller's own latest action that can still be undone, or null; another member's actions never appear there. `channels.web_push` is true when Web Push is configured on the server and on for the queue.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	dashboard
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/dashboard [get]
func (h *MemberHandler) dashboard(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	view, err := h.svc.Dashboard(r.Context(), memberID(r), queueID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, view)
}

type dashboardBase struct {
	row     repo.Queue
	deleted bool
	view    dashboard
	masked  []dashboardTicket
	full    []dashboardTicket
	undos   map[uuid.UUID]*undoInfo
}

func (s *Service) Dashboard(ctx context.Context, userID uuid.UUID, queueID int64) (dashboard, error) {
	var view dashboard
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		row, err := viewQueue(ctx, q, queueID, userID)
		if err != nil {
			return err
		}
		role, err := q.GetMemberRole(ctx, repo.GetMemberRoleParams{QueueID: row.ID, UserID: userID})
		if err != nil {
			return fmt.Errorf("get member role: %w", err)
		}
		queueView, err := queue.NewView(ctx, q, s.appURL, row, role)
		if err != nil {
			return err
		}
		fullPhone, err := showFullPhone(ctx, q, row, userID)
		if err != nil {
			return err
		}
		base, err := s.dashboardBase(ctx, q, row)
		if err != nil {
			return err
		}
		view = base.forCaller(queueView, fullPhone, userID)
		return nil
	})
	return view, err
}

func (s *Service) dashboardBase(ctx context.Context, q repo.Querier, row repo.Queue) (dashboardBase, error) {
	now := s.now()
	since, err := startOfDay(now, row.TimeZone)
	if err != nil {
		return dashboardBase{}, err
	}
	counts, err := q.CountDashboardTickets(ctx, repo.CountDashboardTicketsParams{QueueID: row.ID, ServedSince: since})
	if err != nil {
		return dashboardBase{}, fmt.Errorf("count tickets: %w", err)
	}
	p, err := s.pace(ctx, q, row)
	if err != nil {
		return dashboardBase{}, err
	}
	chans, err := s.queueChannels(ctx, q, row)
	if err != nil {
		return dashboardBase{}, err
	}
	rows, err := q.ListActiveTickets(ctx, repo.ListActiveTicketsParams{QueueID: row.ID, RowLimit: counts.Waiting + counts.Called + counts.Serving})
	if err != nil {
		return dashboardBase{}, fmt.Errorf("list tickets: %w", err)
	}
	counters, err := counter.Load(ctx, q, row.ID)
	if err != nil {
		return dashboardBase{}, err
	}
	base := dashboardBase{
		row: row,
		view: dashboard{
			Version:    row.Version,
			ServerTime: now.UTC(),
			Counts: dashboardCounts{
				Waiting:     counts.Waiting,
				Called:      counts.Called,
				Serving:     counts.Serving,
				Active:      counts.Waiting + counts.Called + counts.Serving,
				ServedToday: counts.ServedToday,
			},
			EWT:             ewt{Status: ewtNone},
			ServiceInterval: serviceIntervalView{Seconds: int32(math.Round(p.interval.Seconds())), Basis: basisDefault},
			Counters:        counters,
			Channels:        chans,
		},
		masked: make([]dashboardTicket, 0, len(rows)),
	}
	if base.undos, err = latestUndos(ctx, q, row.ID, now); err != nil {
		return dashboardBase{}, err
	}
	if p.measured {
		base.view.ServiceInterval.Basis = basisHistory
	}
	if row.State != access.QueueClosed {
		base.view.EWT = estimate(row.State == access.QueuePaused, counts.Waiting, counts.Waiting, p)
	}
	base.full = make([]dashboardTicket, 0, len(rows))
	var position int32
	for _, t := range rows {
		var place *int32
		wait := ewt{Status: ewtNone}
		if t.State == stateWaiting {
			wait = ticketWait(row, position, p)
			position++
			n := position
			place = &n
		}
		base.masked = append(base.masked, dashboardTicket{newMemberTicket(t, place, false), wait})
		base.full = append(base.full, dashboardTicket{newMemberTicket(t, place, true), wait})
	}
	return base, nil
}

func (b dashboardBase) forCaller(queueView queue.View, fullPhone bool, userID uuid.UUID) dashboard {
	view := b.view
	view.Queue = queueView
	view.Undo = b.undos[userID]
	for _, c := range view.Counters {
		for _, m := range c.Members {
			if m.UserID == userID {
				id := c.ID
				view.MyCounterID = &id
			}
		}
	}
	view.Tickets = b.masked
	if fullPhone {
		view.Tickets = b.full
	}
	return view
}

func startOfDay(now time.Time, zone string) (time.Time, error) {
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return time.Time{}, fmt.Errorf("load time zone: %w", err)
	}
	local := now.In(loc)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, loc).UTC(), nil
}

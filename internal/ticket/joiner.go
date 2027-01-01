package ticket

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/internal/counter"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
)

const (
	ticketPath = "/api/v1/tickets/"
	stateLeft  = "left"
)

var errTicketNotFound = &queuecmd.Error{Status: http.StatusNotFound, Code: "not_found", Title: "Ticket not found"}

type joinerTicket struct {
	Version    int64            `json:"version" minimum:"1"`
	ServerTime time.Time        `json:"server_time" format:"date-time"`
	Ticket     joinerTicketInfo `json:"ticket"`
	Queue      joinerQueue      `json:"queue"`
} //@name JoinerTicket

type ticketBefore struct {
	State            string     `json:"state"`
	OrderKey         int64      `json:"order_key"`
	CalledAt         *time.Time `json:"called_at"`
	ServiceStartedAt *time.Time `json:"service_started_at"`
	CounterID        *int64     `json:"counter_id"`
}

func beforeOf(t repo.Ticket) ticketBefore {
	b := ticketBefore{State: t.State, OrderKey: t.OrderKey, CalledAt: utc(t.CalledAt), ServiceStartedAt: utc(t.ServiceStartedAt)}
	if t.CounterID.Valid {
		id := t.CounterID.Int64
		b.CounterID = &id
	}
	return b
}

func validToken(token string) bool {
	return isAlphanumeric(token, tokenLen)
}

func validSlug(slug string) bool {
	return isAlphanumeric(slug, slugLen)
}

func isAlphanumeric(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(tokenAlphabet, s[i]) < 0 {
			return false
		}
	}
	return true
}

func (s *Service) Ticket(ctx context.Context, token string) (joinerTicket, error) {
	if !validToken(token) {
		return joinerTicket{}, errTicketNotFound
	}
	var view joinerTicket
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		t, err := q.GetTicketByTokenHash(ctx, hashToken(token))
		if errors.Is(err, pgx.ErrNoRows) {
			return errTicketNotFound
		}
		if err != nil {
			return fmt.Errorf("get ticket: %w", err)
		}
		row, err := q.GetQueue(ctx, t.QueueID)
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		if row.DeletedAt != nil {
			return errQueueDeleted
		}
		view, err = s.joinerView(ctx, q, row, t)
		return err
	})
	return view, err
}

func (s *Service) Leave(ctx context.Context, token string) (queuecmd.Response, error) {
	if !validToken(token) {
		return queuecmd.Response{}, errTicketNotFound
	}
	hash := hashToken(token)
	return queuecmd.RunLocked(ctx, s.store, func(q repo.Querier) (int, any, error) {
		row, err := q.LockQueueByTokenHash(ctx, hash)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock queue: %w", err)
		}
		if row.DeletedAt != nil {
			return 0, nil, errQueueDeleted
		}
		t, err := q.LockTicketByTokenHash(ctx, hash)
		if err != nil {
			return 0, nil, fmt.Errorf("lock ticket: %w", err)
		}
		return s.leaveLocked(ctx, q, row, t)
	})
}

func (s *Service) leaveLocked(ctx context.Context, q repo.Querier, row repo.Queue, t repo.Ticket) (int, any, error) {
	switch t.State {
	case stateLeft:
		view, err := s.joinerView(ctx, q, row, t)
		return http.StatusOK, view, err
	case stateWaiting, stateCalled:
	default:
		return 0, nil, queuecmd.TicketInvalidTransition(t.State)
	}
	ended, err := q.EndTicket(ctx, repo.EndTicketParams{ID: t.ID, State: stateLeft})
	if err != nil {
		return 0, nil, fmt.Errorf("end ticket: %w", err)
	}
	updated, err := q.BumpQueueVersion(ctx, row.ID)
	if err != nil {
		return 0, nil, fmt.Errorf("bump queue version: %w", err)
	}
	if err := queuecmd.InsertEvent(ctx, q, updated.ID, updated.Version, queuecmd.Event{
		Type:     "ticket_left",
		Actor:    queuecmd.JoinerActor(),
		TicketID: &t.ID,
		Payload:  map[string]any{"number": t.Number, "before": beforeOf(t)},
	}); err != nil {
		return 0, nil, err
	}
	if err := s.planner.Plan(ctx, q, updated.ID, updated.Version); err != nil {
		return 0, nil, err
	}
	view, err := s.joinerView(ctx, q, updated, ended)
	return http.StatusOK, view, err
}

func (s *Service) joinerView(ctx context.Context, q repo.Querier, row repo.Queue, t repo.Ticket) (joinerTicket, error) {
	info, err := s.ticketInfo(ctx, q, row, t)
	if err != nil {
		return joinerTicket{}, err
	}
	chans, err := s.queueChannels(ctx, q, row)
	if err != nil {
		return joinerTicket{}, err
	}
	rail, err := s.railNumbers(ctx, q, row)
	if err != nil {
		return joinerTicket{}, err
	}
	return joinerViewOf(row, info, chans, rail, s.now()), nil
}

type railNumbers struct {
	serving   *int32
	inService []int32
	front     []int32
	counters  []counter.PublicCounter
	places    map[int64]counter.Place
}

func (r *railNumbers) addCounters(ctx context.Context, q repo.Querier, row repo.Queue) error {
	var err error
	r.counters, r.places, err = counter.Public(ctx, q, row.ID, row.PublicNames)
	return err
}

func (s *Service) railNumbers(ctx context.Context, q repo.Querier, row repo.Queue) (railNumbers, error) {
	rows, err := q.ListRailNumbers(ctx, repo.ListRailNumbersParams{QueueID: row.ID, FrontLimit: maxFrontNumbers})
	if err != nil {
		return railNumbers{}, fmt.Errorf("list rail numbers: %w", err)
	}
	rail := railNumbers{inService: []int32{}, front: make([]int32, 0, maxFrontNumbers)}
	for _, r := range rows {
		switch r.State {
		case stateCalled:
			rail.serving = &r.Number
		case stateServing:
			rail.inService = append(rail.inService, r.Number)
		default:
			rail.front = append(rail.front, r.Number)
		}
	}
	if err := rail.addCounters(ctx, q, row); err != nil {
		return railNumbers{}, err
	}
	return rail, nil
}

func railNumbersOf(tickets []repo.Ticket) railNumbers {
	rail := railNumbers{inService: []int32{}, front: make([]int32, 0, maxFrontNumbers)}
	var latest *repo.Ticket
	var serving []*repo.Ticket
	for i := range tickets {
		t := &tickets[i]
		switch {
		case t.State == stateServing:
			serving = append(serving, t)
		case t.State == stateCalled:
			if latest == nil || calledAfter(t, latest) {
				latest = t
			}
		case t.State == stateWaiting && len(rail.front) < maxFrontNumbers:
			rail.front = append(rail.front, t.Number)
		}
	}
	if latest != nil {
		number := latest.Number
		rail.serving = &number
	}
	slices.SortFunc(serving, func(a, b *repo.Ticket) int {
		if order := a.ServiceStartedAt.Compare(*b.ServiceStartedAt); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	for _, t := range serving {
		rail.inService = append(rail.inService, t.Number)
	}
	return rail
}

func calledAfter(a, b *repo.Ticket) bool {
	if order := a.CalledAt.Compare(*b.CalledAt); order != 0 {
		return order > 0
	}
	return a.ID > b.ID
}

func joinerViewOf(row repo.Queue, info joinerTicketInfo, chans channels, rail railNumbers, now time.Time) joinerTicket {
	if place, ok := rail.places[info.counterID]; ok {
		info.Counter = &place
	}
	return joinerTicket{
		Version:    row.Version,
		ServerTime: now.UTC(),
		Ticket:     info,
		Queue: joinerQueue{
			Slug:           row.Slug,
			Name:           row.Name,
			State:          row.State,
			ServingNumber:  rail.serving,
			ServingNumbers: rail.inService,
			FrontNumbers:   rail.front,
			Counters:       rail.counters,
			NumberFormat:   ticketfmt.New(row.NumberPrefix, row.NumberDigits),
			WaitDisplay:    row.WaitDisplay,
			JoinAccess:     row.JoinAccess,
			Channels:       chans,
		},
	}
}

// @Summary		Get a ticket
// @Description	The joiner's view of their ticket, opened with the private `token` from the join answer. No sign-in: the token is the credential, so keep it out of anything shared.
// @Description	`position` and `people_ahead` count waiting tickets in front: a waiting ticket at the front is position 1 with 0 ahead. A called or serving ticket has 0 ahead and no position; `state` is `serving` once staff start serving it, and `ewt.status` is then `none`. A finished ticket (served, no_show, left, removed, cancelled) has neither, and stays readable. `ewt.status` is `estimate` with `minutes`, `next` at the front, `paused` while the queue is paused, and `none` for called and finished tickets, and for a waiting ticket, also at the front, while no counter is open. `min_minutes` and `max_minutes` are the range the wait is likely to fall in, about two times in three, wider when recent service times varied more and in longer lines. They are set with `minutes` and null otherwise. The wait moves with time while `version` stays the same, down until the next call is due and up once that call is late, so fetch this route again about every 30 seconds while the page is visible and use the answer even when its `version` is the one already shown.
// @Description	`queue.serving_number` is the number of the most recently called ticket still being called, null when there is none, `queue.serving_numbers` holds the numbers of tickets being served, earliest start first, and `queue.front_numbers` holds the numbers of the first 7 waiting tickets in queue order, empty when nobody waits. Both can include this ticket. These show other tickets as numbers only; `queue.counters` adds the first names of people called or being served when the queue's `public_names` is `first_name`. Another ticket's full name, phone, ref or token is never shown. `ticket.number` and these numbers are integers; show them with `queue.number_format`: `prefix` then the number padded with zeros to `digits`, or `#` and the padded number when `prefix` is empty (`A042`, `#42`).
// @Description	`queue.counters` is as on the public queue page. `ticket.counter` is the `position` and `name` of the counter the ticket was called to, null while waiting, after a move back, or when that counter was removed. With one counter, show it as "the counter". `queue.wait_display` is how the host wants the wait shown: `range` (`min_minutes` to `max_minutes`) or `single` (`minutes`). `ewt` carries all three either way. `queue.join_access` is who can join the queue now, `anyone` or `signed_in`; it never affects a ticket already in line.
// @Description	A token that is not 22 letters and digits, or that is unknown, answers 404 `not_found`. A deleted queue answers 410 `queue_deleted`.
// @Tags			public
// @Produce		json,application/problem+json
// @Param			ticketToken	path		string	true	"The ticket's private token from the join answer"	minLength(22)	maxLength(22)
// @Success		200			{object}	joinerTicket
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		410			{object}	httpx.Problem	"queue_deleted"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"timeout"
// @Router			/tickets/{ticketToken} [get]
func (h *Handler) ticket(w http.ResponseWriter, r *http.Request) {
	view, err := h.svc.Ticket(r.Context(), chi.URLParam(r, "ticketToken"))
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, view)
}

// @Summary		Leave the queue
// @Description	Ends the ticket as `left`. No sign-in: the token is the credential. Send no body and no `Idempotency-Key`: leaving is safe to repeat, and a ticket that has already left answers 200 with the ticket as it is, changing nothing.
// @Description	Works while the queue is open, paused or closed. A waiting or called ticket can leave; a ticket being served (`serving`), or that was served, skipped (`no_show`), removed or cancelled answers 409 `invalid_transition` with `current_state`. A deleted queue answers 410 `queue_deleted`.
// @Tags			public
// @Produce		json,application/problem+json
// @Param			ticketToken	path		string			true	"The ticket's private token from the join answer"	minLength(22)	maxLength(22)
// @Success		200			{object}	joinerTicket	"The ticket after leaving"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		409			{object}	httpx.Problem	"invalid_transition (with current_state)"
// @Failure		410			{object}	httpx.Problem	"queue_deleted"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"queue_busy (retry), timeout"
// @Header			503			{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/tickets/{ticketToken}/leave [post]
func (h *Handler) leave(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.Leave(r.Context(), chi.URLParam(r, "ticketToken"))
	queuecmd.Respond(w, r, h.logger, resp, err)
}

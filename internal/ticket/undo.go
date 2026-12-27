package ticket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/limits"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	undoWindow        = 10 * time.Second
	eventActionUndone = "action_undone"
	eventNumbersReset = "numbering_reset"
	userActiveKey     = "ticket_user_active_key"
)

var undoableEvents = []string{"ticket_serving_started", "ticket_served", "ticket_skipped", "ticket_removed", "ticket_moved_back"}

var errEventNotFound = &queuecmd.Error{Status: http.StatusNotFound, Code: "not_found", Title: "Event not found"}

func undoNotAllowed(detail string) *queuecmd.Error {
	return &queuecmd.Error{Status: http.StatusConflict, Code: "undo_not_allowed", Title: "This action cannot be undone", Detail: detail}
}

var errUndoExpired = &queuecmd.Error{Status: http.StatusConflict, Code: "undo_expired", Title: "The undo window has passed"}

// @Summary		Undo a ticket action
// @Description	Reverses one of the caller's own last ticket actions: `ticket_serving_started`, `ticket_served`, `ticket_skipped`, `ticket_removed` or `ticket_moved_back`, identified by the queue `version` its event produced (the `version` of the action's answer, or `undo.version` from the dashboard). The ticket goes back to the state, line position, call time and `service_started_at` it had before, so undoing a start of service gives `called` and undoing a serve, move-back or removal of a serving ticket gives `serving`; the queue version rises by 1 and one `action_undone` event is written.
// @Description	Allowed within 10 seconds of the action (`undo.expires_at`): later answers 409 `undo_expired`. Answers 409 `undo_not_allowed` when someone else did the action, whatever the caller's role, the event is of another type, the ticket was acted on after it (including an earlier undo of the same event), the queue's ticket numbers were restarted after it, a move-back had to renumber the line, the queue is full, the ticket would go back to `called` or `serving` at a counter that was removed, is closed or has no members on it, it would go back to `serving` while another ticket is being served at its counter, or the ticket's user already holds another active ticket in the queue. If another waiting ticket now holds the old line position, the ticket is placed just ahead of it; when there is no room for that, 409 `undo_not_allowed`. An unknown version answers 404 `not_found`.
// @Description	Needs `ticket.operate` (host, manager or staff), and only the member who did an action may undo it. Works while the queue is open, paused or closed. A ticket going back to `called` or `serving` returns to the counter it was at. Answers the queue's new `version` and the restored ticket. Send no body.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on call-next.
// @Tags			tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			version			path		int		true	"Queue version of the event to undo"		minimum(1)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	ticketCommandResult
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"undo_not_allowed, undo_expired"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/events/{version}/undo [post]
func (h *MemberHandler) undo(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	version, ok := pathID(r, "version")
	if !ok {
		_ = httpx.WriteProblem(w, r, http.StatusBadRequest, "malformed_request", "Invalid version")
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.UndoEvent(r.Context(), memberID(r), idem, queueID, version)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func undoFor(ctx context.Context, q repo.Querier, queueID, version int64, event string, ticketID int64) (*undoInfo, error) {
	if !slices.Contains(undoableEvents, event) {
		return nil, nil
	}
	ev, err := q.GetQueueEvent(ctx, repo.GetQueueEventParams{QueueID: queueID, Version: version})
	if err != nil {
		return nil, fmt.Errorf("get queue event: %w", err)
	}
	return &undoInfo{Version: version, Action: event, TicketID: ticketID, ExpiresAt: ev.At.Add(undoWindow).UTC()}, nil
}

func latestUndos(ctx context.Context, q repo.Querier, queueID int64, now time.Time) (map[uuid.UUID]*undoInfo, error) {
	events, err := q.ListUndoableEvents(ctx, repo.ListUndoableEventsParams{QueueID: queueID, Since: now.Add(-undoWindow)})
	if err != nil {
		return nil, fmt.Errorf("list undoable events: %w", err)
	}
	undos := map[uuid.UUID]*undoInfo{}
	for _, ev := range events {
		if ev.ActorUserID == nil || undos[*ev.ActorUserID] != nil {
			continue
		}
		_, err := undoBlock(ctx, q, ev, now)
		if err == nil {
			undos[*ev.ActorUserID] = &undoInfo{Version: ev.Version, Action: ev.Type, TicketID: ev.TicketID.Int64, ExpiresAt: ev.At.Add(undoWindow).UTC()}
			continue
		}
		var qe *queuecmd.Error
		if !errors.As(err, &qe) {
			return nil, err
		}
	}
	return undos, nil
}

func undoBlock(ctx context.Context, q repo.Querier, ev repo.QueueEvent, now time.Time) (ticketBefore, error) {
	var before ticketBefore
	if !slices.Contains(undoableEvents, ev.Type) || !ev.TicketID.Valid {
		return before, undoNotAllowed("this event cannot be undone")
	}
	if now.After(ev.At.Add(undoWindow)) {
		return before, errUndoExpired
	}
	next, err := q.NextEventBlockingUndo(ctx, repo.NextEventBlockingUndoParams{QueueID: ev.QueueID, TicketID: ev.TicketID, Version: ev.Version})
	if err == nil {
		if next == eventActionUndone {
			return before, undoNotAllowed("already undone")
		}
		if next == eventNumbersReset {
			return before, undoNotAllowed("ticket numbers restarted after this event")
		}
		return before, undoNotAllowed("the ticket changed after this event")
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return before, fmt.Errorf("read later event: %w", err)
	}
	var payload struct {
		Before     ticketBefore `json:"before"`
		Renumbered bool         `json:"renumbered"`
	}
	if err := json.Unmarshal(ev.Payload, &payload); err != nil {
		return before, fmt.Errorf("decode event payload: %w", err)
	}
	if payload.Renumbered {
		return before, undoNotAllowed("the line was renumbered by this move")
	}
	if payload.Before.State != stateCalled && payload.Before.State != stateServing {
		payload.Before.CounterID = nil
		return payload.Before, nil
	}
	if payload.Before.CounterID == nil {
		return before, undoNotAllowed("the ticket's counter is not known")
	}
	at, err := q.GetCounter(ctx, repo.GetCounterParams{ID: *payload.Before.CounterID, QueueID: ev.QueueID})
	if errors.Is(err, pgx.ErrNoRows) {
		return before, undoNotAllowed("the ticket's counter was removed")
	}
	if err != nil {
		return before, fmt.Errorf("get counter: %w", err)
	}
	if at.State == counter.StateClosed {
		return before, undoNotAllowed("the ticket's counter is closed")
	}
	members, err := q.CountCounterMembers(ctx, at.ID)
	if err != nil {
		return before, fmt.Errorf("count counter members: %w", err)
	}
	if members == 0 {
		return before, undoNotAllowed("nobody is at the ticket's counter")
	}
	if payload.Before.State == stateServing {
		busy, err := q.OtherServingAtCounter(ctx, repo.OtherServingAtCounterParams{CounterID: pgtype.Int8{Int64: *payload.Before.CounterID, Valid: true}, ID: ev.TicketID.Int64})
		if err != nil {
			return before, fmt.Errorf("check ticket in service: %w", err)
		}
		if busy {
			return before, undoNotAllowed("another ticket is being served at this counter")
		}
	}
	return payload.Before, nil
}

func (s *Service) UndoEvent(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID, version int64) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.TicketOperate)
		if err != nil {
			return 0, nil, err
		}
		ev, err := q.GetQueueEvent(ctx, repo.GetQueueEventParams{QueueID: row.ID, Version: version})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errEventNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("get queue event: %w", err)
		}
		if ev.ActorUserID == nil || *ev.ActorUserID != userID {
			return 0, nil, undoNotAllowed("someone else did this action")
		}
		before, err := undoBlock(ctx, q, ev, s.now())
		if err != nil {
			return 0, nil, err
		}
		t, err := q.LockTicketInQueue(ctx, repo.LockTicketInQueueParams{ID: ev.TicketID.Int64, QueueID: row.ID})
		if err != nil {
			return 0, nil, fmt.Errorf("lock ticket: %w", err)
		}
		if ticketEnded(t.State) {
			counts, err := q.CountActiveTickets(ctx, row.ID)
			if err != nil {
				return 0, nil, fmt.Errorf("count tickets: %w", err)
			}
			lim, err := limits.ForQueue(ctx, q, row.ID)
			if err != nil {
				return 0, nil, err
			}
			if isFull(row, counts.Active, lim.ActiveTicketsPerQueue) {
				return 0, nil, undoNotAllowed("the queue is full")
			}
		}
		key := before.OrderKey
		if before.State == stateWaiting {
			around, err := q.WaitingKeyAround(ctx, repo.WaitingKeyAroundParams{QueueID: row.ID, ID: t.ID, OrderKey: key})
			if err != nil {
				return 0, nil, fmt.Errorf("read waiting keys: %w", err)
			}
			if around.Taken {
				key = around.Previous + (key-around.Previous)/2
				if key <= around.Previous {
					return 0, nil, undoNotAllowed("the old place in line is taken and there is no room beside it")
				}
			}
		}
		restored, err := q.RestoreTicket(ctx, repo.RestoreTicketParams{ID: t.ID, State: before.State, OrderKey: key, CalledAt: before.CalledAt, ServiceStartedAt: before.ServiceStartedAt, CounterID: counterParam(before.CounterID)})
		if queuecmd.IsUniqueViolation(err, userActiveKey) {
			return 0, nil, undoNotAllowed("this person already holds another active ticket")
		}
		if err != nil {
			return 0, nil, fmt.Errorf("restore ticket: %w", err)
		}
		updated, err := q.BumpQueueVersion(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("bump queue version: %w", err)
		}
		if err := queuecmd.InsertEvent(ctx, q, updated.ID, updated.Version, queuecmd.Event{
			Type:     eventActionUndone,
			Actor:    queuecmd.UserActor(userID),
			TicketID: &t.ID,
			Payload:  map[string]any{"undone_version": version, "number": t.Number, "before": beforeOf(t)},
		}); err != nil {
			return 0, nil, err
		}
		if err := s.planner.Plan(ctx, q, updated.ID, updated.Version); err != nil {
			return 0, nil, err
		}
		view, err := memberView(ctx, q, updated, restored, userID)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, ticketCommandResult{Version: updated.Version, Ticket: view}, nil
	})
}

func counterParam(id *int64) pgtype.Int8 {
	if id == nil {
		return pgtype.Int8{}
	}
	return pgtype.Int8{Int64: *id, Valid: true}
}

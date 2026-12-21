package ticket

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	refLen         = 22
	refBytes       = 16
	accountLimitBy = "user:"
)

type account struct {
	ID          uuid.UUID
	DisplayName string
}

type myTicketList struct {
	Items []joinerTicket `json:"items"`
} //@name MyTicketList

func (h *Handler) WithAuth(optionalUser, requireUser func(http.Handler) http.Handler) *Handler {
	h.optionalUser, h.requireUser = optionalUser, requireUser
	return h
}

func passThrough(next http.Handler) http.Handler { return next }

func middlewareOr(m func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	if m == nil {
		return passThrough
	}
	return m
}

func accountFrom(r *http.Request) *account {
	p, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		return nil
	}
	return &account{ID: p.User.ID, DisplayName: p.User.DisplayName}
}

func (a *account) userID() *uuid.UUID {
	if a == nil {
		return nil
	}
	id := a.ID
	return &id
}

func (a *account) defaultName() string {
	name := []rune(strings.TrimSpace(a.DisplayName))
	if len(name) > maxDisplayName {
		name = name[:maxDisplayName]
	}
	return strings.TrimSpace(string(name))
}

func (a *account) requestHash(hash []byte) []byte {
	sum := sha256.New()
	sum.Write(hash)
	sum.Write(a.ID[:])
	return sum.Sum(nil)
}

func (h *Handler) perAccount(rl ratelimiter.RateLimiter, suffix func(r *http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		limited := httpx.RateLimitBy(rl, h.logger, func(r *http.Request) string {
			return accountLimitBy + accountFrom(r).ID.String() + suffix(r)
		})(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if accountFrom(r) == nil {
				next.ServeHTTP(w, r)
				return
			}
			limited.ServeHTTP(w, r)
		})
	}
}

func checkNoActiveTicket(ctx context.Context, q *repo.Queries, queueID int64, acct *account) error {
	if acct == nil {
		return nil
	}
	hash, err := q.GetUserActiveTicketInQueue(ctx, repo.GetUserActiveTicketInQueueParams{QueueID: queueID, UserID: acct.userID()})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("find active ticket: %w", err)
	}
	return alreadyInQueue(ticketRef(hash))
}

func parseRef(ref string) ([]byte, bool) {
	if len(ref) != refLen {
		return nil, false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(ref)
	if err != nil || len(b) != refBytes {
		return nil, false
	}
	return b, true
}

func (s *Service) MyTickets(ctx context.Context, userID uuid.UUID) (myTicketList, error) {
	list := myTicketList{Items: make([]joinerTicket, 0)}
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		rows, err := q.ListUserActiveTickets(ctx, &userID)
		if err != nil {
			return fmt.Errorf("list tickets: %w", err)
		}
		for _, t := range rows {
			row, err := q.GetQueue(ctx, t.QueueID)
			if err != nil {
				return fmt.Errorf("get queue: %w", err)
			}
			view, err := s.joinerView(ctx, q, row, t)
			if err != nil {
				return err
			}
			list.Items = append(list.Items, view)
		}
		return nil
	})
	return list, err
}

func (s *Service) MyTicket(ctx context.Context, userID uuid.UUID, ref string) (joinerTicket, error) {
	prefix, ok := parseRef(ref)
	if !ok {
		return joinerTicket{}, errTicketNotFound
	}
	var view joinerTicket
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		t, err := q.GetUserTicketByRef(ctx, repo.GetUserTicketByRefParams{UserID: &userID, Ref: prefix})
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

func (s *Service) LeaveMine(ctx context.Context, userID uuid.UUID, ref string) (queuecmd.Response, error) {
	prefix, ok := parseRef(ref)
	if !ok {
		return queuecmd.Response{}, errTicketNotFound
	}
	return queuecmd.RunLocked(ctx, s.pool, func(q *repo.Queries) (int, any, error) {
		row, err := q.LockQueueByUserTicketRef(ctx, repo.LockQueueByUserTicketRefParams{UserID: &userID, Ref: prefix})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock queue: %w", err)
		}
		if row.DeletedAt != nil {
			return 0, nil, errQueueDeleted
		}
		t, err := q.LockUserTicketByRef(ctx, repo.LockUserTicketByRefParams{UserID: &userID, Ref: prefix})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock ticket: %w", err)
		}
		return s.leaveLocked(ctx, q, row, t)
	})
}

func (s *Service) SetMyNotifications(ctx context.Context, userID uuid.UUID, ref string, on bool) (queuecmd.Response, error) {
	prefix, ok := parseRef(ref)
	if !ok {
		return queuecmd.Response{}, errTicketNotFound
	}
	return queuecmd.RunLocked(ctx, s.pool, func(q *repo.Queries) (int, any, error) {
		row, err := q.LockQueueByUserTicketRef(ctx, repo.LockQueueByUserTicketRefParams{UserID: &userID, Ref: prefix})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock queue: %w", err)
		}
		if row.DeletedAt != nil {
			return 0, nil, errQueueDeleted
		}
		t, err := q.LockUserTicketByRef(ctx, repo.LockUserTicketByRefParams{UserID: &userID, Ref: prefix})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock ticket: %w", err)
		}
		return s.setNotificationsLocked(ctx, q, row, t, on)
	})
}

func (h *Handler) meRoutes(r chi.Router) {
	r.Route("/me/tickets", func(r chi.Router) {
		r.Use(middlewareOr(h.requireUser))
		r.Get("/", h.myTickets)
		r.Get("/{ticketRef}", h.myTicket)
		r.Patch("/{ticketRef}", h.setMyNotifications)
		r.Post("/{ticketRef}/leave", h.leaveMine)
		r.Post("/{ticketRef}/push-subscriptions", h.subscribeMyPush)
		r.Delete("/{ticketRef}/push-subscriptions/{subscriptionId}", h.unsubscribeMyPush)
	})
}

func (h *Handler) principal(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	p, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		_ = httpx.WriteProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
		return uuid.UUID{}, false
	}
	return p.User.ID, true
}

// @Summary		List my active tickets
// @Description	The signed-in user's waiting, called and serving tickets in every queue, newest join first, on any device. Needs an access token (Authorization header or `__Host-qa_at` cookie); no queue role is needed. Each item is the same view `GET /tickets/{ticketToken}` gives, with its own queue's `version`. Ended tickets and deleted queues are left out; read an ended ticket with `GET /me/tickets/{ticketRef}`.
// @Description	An account holds at most one active ticket per queue, so the list is short and has no paging; it shows at most 200 tickets. `items` is empty when there are none.
// @Tags			my-tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Success		200	{object}	myTicketList
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/me/tickets [get]
func (h *Handler) myTickets(w http.ResponseWriter, r *http.Request) {
	userID, ok := h.principal(w, r)
	if !ok {
		return
	}
	list, err := h.svc.MyTickets(r.Context(), userID)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, list)
}

// @Summary		Get one of my tickets
// @Description	One of the signed-in user's tickets, active or ended, by its public `ref` (the `ticket.ref` in every ticket view, and the `ticket_ref` of an `already_in_queue` answer). Needs an access token (Authorization header or `__Host-qa_at` cookie). Answers the same view as `GET /tickets/{ticketToken}`.
// @Description	A ref that is malformed, unknown, or belongs to someone else's or a guest's ticket answers 404 `not_found`, so a ref never confirms another person's ticket. A deleted queue answers 410 `queue_deleted`.
// @Tags			my-tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			ticketRef	path		string	true	"The ticket's public ref"	minLength(22)	maxLength(22)
// @Success		200			{object}	joinerTicket
// @Failure		401			{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		410			{object}	httpx.Problem	"queue_deleted"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"timeout"
// @Router			/me/tickets/{ticketRef} [get]
func (h *Handler) myTicket(w http.ResponseWriter, r *http.Request) {
	userID, ok := h.principal(w, r)
	if !ok {
		return
	}
	view, err := h.svc.MyTicket(r.Context(), userID, chi.URLParam(r, "ticketRef"))
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, view)
}

// @Summary		Leave the queue with one of my tickets
// @Description	Ends one of the signed-in user's tickets as `left`, with the same rules as `POST /tickets/{ticketToken}/leave`. Needs an access token (Authorization header or `__Host-qa_at` cookie); cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Description	Send no body and no `Idempotency-Key`: leaving is safe to repeat, and a ticket that has already left answers 200 with the ticket as it is, changing nothing. A waiting or called ticket can leave; a ticket being served (`serving`), or that was served, skipped (`no_show`), removed or cancelled answers 409 `invalid_transition` with `current_state`. A ref that is not one of the caller's tickets answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`.
// @Tags			my-tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			ticketRef	path		string			true	"The ticket's public ref"	minLength(22)	maxLength(22)
// @Success		200			{object}	joinerTicket	"The ticket after leaving"
// @Failure		401			{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		403			{object}	httpx.Problem	"origin_mismatch"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		409			{object}	httpx.Problem	"invalid_transition (with current_state)"
// @Failure		410			{object}	httpx.Problem	"queue_deleted"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"queue_busy (retry), timeout"
// @Header			503			{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me/tickets/{ticketRef}/leave [post]
func (h *Handler) leaveMine(w http.ResponseWriter, r *http.Request) {
	userID, ok := h.principal(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.LeaveMine(r.Context(), userID, chi.URLParam(r, "ticketRef"))
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Turn notifications on or off for one of my tickets
// @Description	Sets whether one of the signed-in user's tickets gets notifications, with the same rules as `PATCH /tickets/{ticketToken}`. Needs an access token (Authorization header or `__Host-qa_at` cookie); cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Description	Send `{"notifications_on": true}` or `false`. It is a merge patch: an empty body answers 422 `validation_failed` with the field error `{"pointer": "", "code": "no_fields"}`, `null` gives `not_allowed` at `/notifications_on`, and a field other than `notifications_on` gives `unknown_field`. Send no `Idempotency-Key`: setting a value twice is safe, and a ticket that already has the value answers 200 with the ticket as it is, changing nothing. A change raises the queue `version` by 1.
// @Description	Only a waiting or called ticket can change: a ticket being served (`serving`), or that was served, skipped (`no_show`), left, removed or cancelled answers 409 `invalid_transition` with `current_state`, even if it already has the value. A ref that is not one of the caller's tickets answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`.
// @Tags			my-tickets
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			ticketRef	path		string						true	"The ticket's public ref"	minLength(22)	maxLength(22)
// @Param			body		body		updateNotificationsRequest	true	"The new setting"
// @Success		200			{object}	joinerTicket				"The ticket with the new setting"
// @Failure		400			{object}	httpx.Problem				"malformed_request"
// @Failure		401			{object}	httpx.Problem				"unauthenticated, token_expired or account_disabled"
// @Failure		403			{object}	httpx.Problem				"origin_mismatch"
// @Failure		404			{object}	httpx.Problem				"not_found"
// @Failure		409			{object}	httpx.Problem				"invalid_transition (with current_state)"
// @Failure		410			{object}	httpx.Problem				"queue_deleted"
// @Failure		422			{object}	httpx.Problem				"validation_failed"
// @Failure		429			{object}	httpx.Problem				"rate_limited"
// @Header			429			{integer}	Retry-After					"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem				"internal_error"
// @Failure		503			{object}	httpx.Problem				"queue_busy (retry), timeout"
// @Header			503			{integer}	Retry-After					"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me/tickets/{ticketRef} [patch]
func (h *Handler) setMyNotifications(w http.ResponseWriter, r *http.Request) {
	userID, ok := h.principal(w, r)
	if !ok {
		return
	}
	var req updateNotificationsRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	on, bad := checkNotifications(req)
	if bad != nil {
		queuecmd.WriteError(w, r, h.logger, bad)
		return
	}
	resp, err := h.svc.SetMyNotifications(r.Context(), userID, chi.URLParam(r, "ticketRef"), on)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

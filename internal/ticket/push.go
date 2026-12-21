package ticket

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	maxEndpointLen   = 2048
	p256dhBytes      = 65
	authBytes        = 16
	maxPushPerTicket = 5
)

type pushKeys struct {
	P256dh string `json:"p256dh" example:"BNcRdreALRFXTkOOUHK1EtK2wtaz5Ry4YfYCA_0QTpQtUbVlUls0VJXg7A8u-Ts1XbjhazAkj7I99e8QcYP7DkM"`
	Auth   string `json:"auth" example:"tBHItJI5svbpez7KI4CCXg"`
} //@name PushSubscriptionKeys

type pushSubscriptionRequest struct {
	Endpoint       string   `json:"endpoint" format:"uri" maxLength:"2048" example:"https://push.example.com/send/abc123"`
	ExpirationTime *float64 `json:"expirationTime,omitempty" extensions:"x-nullable"`
	Keys           pushKeys `json:"keys"`
} //@name PushSubscriptionRequest

type pushSubscriptionID struct {
	ID int64 `json:"id" minimum:"1"`
} //@name PushSubscriptionId

var (
	errChannelDisabled = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "channel_disabled",
		Title:  "This queue does not send push notifications",
	}
	errSubscriptionLimit = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "subscription_limit",
		Title:  "This ticket already has the most push subscriptions",
	}
)

type pushSubscription struct {
	endpoint string
	p256dh   []byte
	auth     []byte
}

func decodeKey(s string, n int) ([]byte, bool) {
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
	if err != nil || len(b) != n {
		return nil, false
	}
	return b, true
}

func checkPushSubscription(req pushSubscriptionRequest) (pushSubscription, error) {
	var fields []httpx.FieldError
	sub := pushSubscription{endpoint: req.Endpoint}
	switch u, err := url.Parse(req.Endpoint); {
	case req.Endpoint == "":
		fields = append(fields, httpx.FieldError{Pointer: "/endpoint", Code: "required", Message: "is required"})
	case utf8.RuneCountInString(req.Endpoint) > maxEndpointLen:
		fields = append(fields, httpx.FieldError{Pointer: "/endpoint", Code: "too_long", Message: "must be at most 2048 characters"})
	case err != nil || u.Scheme != "https" || u.Host == "":
		fields = append(fields, httpx.FieldError{Pointer: "/endpoint", Code: "invalid_format", Message: "must be an https URL"})
	}
	var ok bool
	if req.Keys.P256dh == "" {
		fields = append(fields, httpx.FieldError{Pointer: "/keys/p256dh", Code: "required", Message: "is required"})
	} else if sub.p256dh, ok = decodeKey(req.Keys.P256dh, p256dhBytes); !ok {
		fields = append(fields, httpx.FieldError{Pointer: "/keys/p256dh", Code: "invalid_format", Message: "must be base64url for 65 bytes"})
	}
	if req.Keys.Auth == "" {
		fields = append(fields, httpx.FieldError{Pointer: "/keys/auth", Code: "required", Message: "is required"})
	} else if sub.auth, ok = decodeKey(req.Keys.Auth, authBytes); !ok {
		fields = append(fields, httpx.FieldError{Pointer: "/keys/auth", Code: "invalid_format", Message: "must be base64url for 16 bytes"})
	}
	if len(fields) > 0 {
		return sub, queuecmd.ValidationFailed(fields...)
	}
	return sub, nil
}

type ticketLocker func(ctx context.Context, q *repo.Queries) (repo.Ticket, error)

func (s *Service) withLockedTicket(ctx context.Context, lock ticketLocker, fn func(q *repo.Queries, row repo.Queue, t repo.Ticket) (int, any, error)) (queuecmd.Response, error) {
	return queuecmd.RunLocked(ctx, s.pool, func(q *repo.Queries) (int, any, error) {
		t, err := lock(ctx, q)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, errTicketNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock ticket: %w", err)
		}
		row, err := q.GetQueue(ctx, t.QueueID)
		if err != nil {
			return 0, nil, fmt.Errorf("get queue: %w", err)
		}
		if row.DeletedAt != nil {
			return 0, nil, errQueueDeleted
		}
		return fn(q, row, t)
	})
}

func (s *Service) tokenLocker(token string) (ticketLocker, bool) {
	if !validToken(token) {
		return nil, false
	}
	hash := hashToken(token)
	return func(ctx context.Context, q *repo.Queries) (repo.Ticket, error) {
		return q.LockTicketByTokenHash(ctx, hash)
	}, true
}

func refLocker(userID uuid.UUID, ref string) (ticketLocker, bool) {
	prefix, ok := parseRef(ref)
	if !ok {
		return nil, false
	}
	return func(ctx context.Context, q *repo.Queries) (repo.Ticket, error) {
		return q.LockUserTicketByRef(ctx, repo.LockUserTicketByRefParams{UserID: &userID, Ref: prefix})
	}, true
}

func (s *Service) subscribe(ctx context.Context, lock ticketLocker, sub pushSubscription) (queuecmd.Response, error) {
	return s.withLockedTicket(ctx, lock, func(q *repo.Queries, row repo.Queue, t repo.Ticket) (int, any, error) {
		if t.State != stateWaiting && t.State != stateCalled {
			return 0, nil, queuecmd.TicketInvalidTransition(t.State)
		}
		chans, err := s.queueChannels(ctx, q, row)
		if err != nil {
			return 0, nil, err
		}
		if !chans.WebPush {
			return 0, nil, errChannelDisabled
		}
		exists, err := q.PushSubscriptionExists(ctx, repo.PushSubscriptionExistsParams{TicketID: t.ID, Endpoint: sub.endpoint})
		if err != nil {
			return 0, nil, fmt.Errorf("find push subscription: %w", err)
		}
		first := false
		if !exists {
			n, err := q.CountPushSubscriptions(ctx, t.ID)
			if err != nil {
				return 0, nil, fmt.Errorf("count push subscriptions: %w", err)
			}
			if n >= maxPushPerTicket {
				return 0, nil, errSubscriptionLimit
			}
			first = n == 0
		}
		saved, err := q.UpsertPushSubscription(ctx, repo.UpsertPushSubscriptionParams{
			TicketID: t.ID,
			Endpoint: sub.endpoint,
			P256dh:   sub.p256dh,
			Auth:     sub.auth,
		})
		if err != nil {
			return 0, nil, fmt.Errorf("save push subscription: %w", err)
		}
		if saved.Created && first && t.State == stateWaiting {
			if err := s.planJoined(ctx, q, row, t); err != nil {
				return 0, nil, err
			}
		}
		status := http.StatusOK
		if saved.Created {
			status = http.StatusCreated
		}
		return status, pushSubscriptionID{ID: saved.ID}, nil
	})
}

func (s *Service) unsubscribe(ctx context.Context, lock ticketLocker, id int64) (queuecmd.Response, error) {
	return s.withLockedTicket(ctx, lock, func(q *repo.Queries, _ repo.Queue, t repo.Ticket) (int, any, error) {
		n, err := q.DeletePushSubscription(ctx, repo.DeletePushSubscriptionParams{ID: id, TicketID: t.ID})
		if err != nil {
			return 0, nil, fmt.Errorf("delete push subscription: %w", err)
		}
		if n == 0 {
			return 0, nil, errTicketNotFound
		}
		return http.StatusNoContent, nil, nil
	})
}

func (s *Service) SubscribePush(ctx context.Context, token string, req pushSubscriptionRequest) (queuecmd.Response, error) {
	sub, err := checkPushSubscription(req)
	if err != nil {
		return queuecmd.Response{}, err
	}
	lock, ok := s.tokenLocker(token)
	if !ok {
		return queuecmd.Response{}, errTicketNotFound
	}
	return s.subscribe(ctx, lock, sub)
}

func (s *Service) UnsubscribePush(ctx context.Context, token, id string) (queuecmd.Response, error) {
	lock, ok := s.tokenLocker(token)
	n, idOK := parseSubscriptionID(id)
	if !ok || !idOK {
		return queuecmd.Response{}, errTicketNotFound
	}
	return s.unsubscribe(ctx, lock, n)
}

func (s *Service) SubscribeMyPush(ctx context.Context, userID uuid.UUID, ref string, req pushSubscriptionRequest) (queuecmd.Response, error) {
	sub, err := checkPushSubscription(req)
	if err != nil {
		return queuecmd.Response{}, err
	}
	lock, ok := refLocker(userID, ref)
	if !ok {
		return queuecmd.Response{}, errTicketNotFound
	}
	return s.subscribe(ctx, lock, sub)
}

func (s *Service) UnsubscribeMyPush(ctx context.Context, userID uuid.UUID, ref, id string) (queuecmd.Response, error) {
	lock, ok := refLocker(userID, ref)
	n, idOK := parseSubscriptionID(id)
	if !ok || !idOK {
		return queuecmd.Response{}, errTicketNotFound
	}
	return s.unsubscribe(ctx, lock, n)
}

func parseSubscriptionID(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && n > 0
}

// @Summary		Subscribe a ticket to push notifications
// @Description	Stores the browser's `PushSubscription` (the JSON from `subscription.toJSON()`) for the ticket, so the queue can send it browser notifications. No sign-in: the ticket token is the credential. Send no `Idempotency-Key`: the call is an upsert on the ticket and `endpoint`, so repeating it is safe and changes no queue state.
// @Description	A new endpoint answers 201 with its `id`; an endpoint the ticket already has gets its keys replaced and answers 200 with the same `id`. `expirationTime` is accepted and ignored. A ticket holds at most 5 endpoints; a sixth new one answers 409 `subscription_limit`.
// @Description	`endpoint` must be an https URL of at most 2048 characters. `keys.p256dh` is base64url for 65 bytes and `keys.auth` base64url for 16 bytes, padding optional; a wrong field answers 422 `validation_failed` with its JSON pointer. The queue must have web push on and the server must have it configured, else 409 `channel_disabled` (`channels.web_push` in the ticket view says which). Only waiting and called tickets can subscribe; others, including `serving` tickets, answer 409 `invalid_transition` with `current_state`. A token that is malformed or unknown answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`.
// @Tags			public
// @Accept			json
// @Produce		json,application/problem+json
// @Param			ticketToken	path		string					true	"The ticket's private token from the join answer"	minLength(22)	maxLength(22)
// @Param			body		body		pushSubscriptionRequest	true	"The browser's PushSubscription"
// @Success		200			{object}	pushSubscriptionID		"The endpoint was already stored; its keys are updated"
// @Success		201			{object}	pushSubscriptionID		"The endpoint was added"
// @Failure		400			{object}	httpx.Problem			"malformed_request"
// @Failure		404			{object}	httpx.Problem			"not_found"
// @Failure		409			{object}	httpx.Problem			"invalid_transition (with current_state), channel_disabled, subscription_limit"
// @Failure		410			{object}	httpx.Problem			"queue_deleted"
// @Failure		422			{object}	httpx.Problem			"validation_failed"
// @Failure		429			{object}	httpx.Problem			"rate_limited"
// @Header			429			{integer}	Retry-After				"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem			"internal_error"
// @Failure		503			{object}	httpx.Problem			"queue_busy (retry), timeout"
// @Header			503			{integer}	Retry-After				"Seconds to wait before retrying, sent with queue_busy"
// @Router			/tickets/{ticketToken}/push-subscriptions [post]
func (h *Handler) subscribePush(w http.ResponseWriter, r *http.Request) {
	var req pushSubscriptionRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	resp, err := h.svc.SubscribePush(r.Context(), chi.URLParam(r, "ticketToken"), req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Remove a push subscription from a ticket
// @Description	Deletes one push subscription of the ticket, by the `id` the subscribe call returned. No sign-in: the ticket token is the credential. Send no body and no `Idempotency-Key`. Works on ended tickets and when the queue has web push off, so a client can always clean up.
// @Description	A token that is malformed or unknown, or a subscription that is not this ticket's (or is already gone), answers 404 `not_found`. A deleted queue answers 410 `queue_deleted`.
// @Tags			public
// @Produce		json,application/problem+json
// @Param			ticketToken		path	string	true	"The ticket's private token from the join answer"	minLength(22)	maxLength(22)
// @Param			subscriptionId	path	integer	true	"The subscription id from the subscribe answer"		minimum(1)
// @Success		204				"The subscription was removed"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		410				{object}	httpx.Problem	"queue_deleted"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/tickets/{ticketToken}/push-subscriptions/{subscriptionId} [delete]
func (h *Handler) unsubscribePush(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.UnsubscribePush(r.Context(), chi.URLParam(r, "ticketToken"), chi.URLParam(r, "subscriptionId"))
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Subscribe one of my tickets to push notifications
// @Description	The same as `POST /tickets/{ticketToken}/push-subscriptions`, for one of the signed-in user's tickets by its public `ref`. Needs an access token (Authorization header or `__Host-qa_at` cookie); cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send no `Idempotency-Key`: the call is an upsert and changes no queue state.
// @Description	A new endpoint answers 201 with its `id`, a known endpoint answers 200 and replaces its keys. At most 5 endpoints per ticket (409 `subscription_limit`). A ref that is malformed, unknown, or someone else's or a guest's answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`. The other statuses are those of the token route.
// @Tags			my-tickets
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			ticketRef	path		string					true	"The ticket's public ref"	minLength(22)	maxLength(22)
// @Param			body		body		pushSubscriptionRequest	true	"The browser's PushSubscription"
// @Success		200			{object}	pushSubscriptionID		"The endpoint was already stored; its keys are updated"
// @Success		201			{object}	pushSubscriptionID		"The endpoint was added"
// @Failure		400			{object}	httpx.Problem			"malformed_request"
// @Failure		401			{object}	httpx.Problem			"unauthenticated, token_expired or account_disabled"
// @Failure		403			{object}	httpx.Problem			"origin_mismatch"
// @Failure		404			{object}	httpx.Problem			"not_found"
// @Failure		409			{object}	httpx.Problem			"invalid_transition (with current_state), channel_disabled, subscription_limit"
// @Failure		410			{object}	httpx.Problem			"queue_deleted"
// @Failure		422			{object}	httpx.Problem			"validation_failed"
// @Failure		429			{object}	httpx.Problem			"rate_limited"
// @Header			429			{integer}	Retry-After				"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem			"internal_error"
// @Failure		503			{object}	httpx.Problem			"queue_busy (retry), timeout"
// @Header			503			{integer}	Retry-After				"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me/tickets/{ticketRef}/push-subscriptions [post]
func (h *Handler) subscribeMyPush(w http.ResponseWriter, r *http.Request) {
	userID, ok := h.principal(w, r)
	if !ok {
		return
	}
	var req pushSubscriptionRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	resp, err := h.svc.SubscribeMyPush(r.Context(), userID, chi.URLParam(r, "ticketRef"), req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Remove a push subscription from one of my tickets
// @Description	The same as `DELETE /tickets/{ticketToken}/push-subscriptions/{subscriptionId}`, for one of the signed-in user's tickets by its public `ref`. Needs an access token (Authorization header or `__Host-qa_at` cookie); cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send no body and no `Idempotency-Key`.
// @Description	A ref that is not one of the caller's tickets, or a subscription that is not that ticket's, answers 404 `not_found`; a deleted queue answers 410 `queue_deleted`.
// @Tags			my-tickets
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			ticketRef		path	string	true	"The ticket's public ref"						minLength(22)	maxLength(22)
// @Param			subscriptionId	path	integer	true	"The subscription id from the subscribe answer"	minimum(1)
// @Success		204				"The subscription was removed"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		403				{object}	httpx.Problem	"origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		410				{object}	httpx.Problem	"queue_deleted"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/me/tickets/{ticketRef}/push-subscriptions/{subscriptionId} [delete]
func (h *Handler) unsubscribeMyPush(w http.ResponseWriter, r *http.Request) {
	userID, ok := h.principal(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.UnsubscribeMyPush(r.Context(), userID, chi.URLParam(r, "ticketRef"), chi.URLParam(r, "subscriptionId"))
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func (s *Service) planJoined(ctx context.Context, q *repo.Queries, row repo.Queue, t repo.Ticket) error {
	info, err := s.ticketInfo(ctx, q, row, t)
	if err != nil {
		return err
	}
	return s.planner.PlanJoined(ctx, q, t.ID, *info.PeopleAhead, info.EWT.Minutes)
}

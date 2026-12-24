package channel

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	maxTextTitle = 80
	maxTextBody  = 200
)

var errMessageNotFound = &queuecmd.Error{Status: http.StatusNotFound, Code: "not_found", Title: "Message not found"}

func textOf(spec notify.MessageSpec, custom *notify.Text) notificationText {
	text := spec.Text
	if custom != nil {
		text = *custom
	}
	return notificationText{
		Message:      spec.Message,
		Title:        text.Title,
		Body:         text.Body,
		Customized:   custom != nil,
		DefaultTitle: spec.Title,
		DefaultBody:  spec.Body,
		Placeholders: spec.Placeholders,
	}
}

func (s *Service) ListTexts(ctx context.Context, userID uuid.UUID, queueID int64) (notificationTextList, error) {
	var list notificationTextList
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		_, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{UserID: userID, Permission: access.QueueView, QueueID: queueID})
		if errors.Is(err, pgx.ErrNoRows) {
			return queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		rows, err := q.ListNotificationTexts(ctx, queueID)
		if err != nil {
			return fmt.Errorf("list notification texts: %w", err)
		}
		custom := make(map[string]*notify.Text, len(rows))
		for _, row := range rows {
			custom[row.Message] = &notify.Text{Title: row.Title, Body: row.Body}
		}
		specs := notify.Catalogue()
		list.Texts = make([]notificationText, len(specs))
		for i, spec := range specs {
			list.Texts[i] = textOf(spec, custom[spec.Message])
		}
		return nil
	})
	return list, err
}

func (s *Service) SetText(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, message string, req setTextRequest) (queuecmd.Response, error) {
	spec, ok := notify.FindMessage(message)
	if !ok {
		return queuecmd.Response{}, errMessageNotFound
	}
	text, err := checkText(spec, req)
	if err != nil {
		return queuecmd.Response{}, err
	}
	if text == spec.Text {
		return s.saveText(ctx, userID, idem, queueID, spec, nil)
	}
	return s.saveText(ctx, userID, idem, queueID, spec, &text)
}

func (s *Service) ResetText(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, message string) (queuecmd.Response, error) {
	spec, ok := notify.FindMessage(message)
	if !ok {
		return queuecmd.Response{}, errMessageNotFound
	}
	return s.saveText(ctx, userID, idem, queueID, spec, nil)
}

func (s *Service) saveText(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, spec notify.MessageSpec, custom *notify.Text) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueManageChannels)
		if err != nil {
			return 0, nil, err
		}
		var current *notify.Text
		saved, err := q.GetNotificationText(ctx, repo.GetNotificationTextParams{QueueID: row.ID, Message: spec.Message})
		switch {
		case err == nil:
			current = &notify.Text{Title: saved.Title, Body: saved.Body}
		case !errors.Is(err, pgx.ErrNoRows):
			return 0, nil, fmt.Errorf("get notification text: %w", err)
		}
		if sameText(current, custom) {
			return http.StatusOK, textOf(spec, custom), nil
		}
		if custom == nil {
			err = q.DeleteNotificationText(ctx, repo.DeleteNotificationTextParams{QueueID: row.ID, Message: spec.Message})
		} else {
			err = q.UpsertNotificationText(ctx, repo.UpsertNotificationTextParams{QueueID: row.ID, Message: spec.Message, Title: custom.Title, Body: custom.Body})
		}
		if err != nil {
			return 0, nil, fmt.Errorf("save notification text: %w", err)
		}
		bumped, err := q.BumpQueueVersion(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("bump queue version: %w", err)
		}
		if err := queuecmd.InsertEvent(ctx, q, bumped.ID, bumped.Version, queuecmd.Event{
			Type:    "notification_text_changed",
			Actor:   queuecmd.UserActor(userID),
			Payload: map[string]any{"message": spec.Message, "customized": custom != nil},
		}); err != nil {
			return 0, nil, err
		}
		return http.StatusOK, textOf(spec, custom), nil
	})
}

func sameText(a, b *notify.Text) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func checkText(spec notify.MessageSpec, req setTextRequest) (notify.Text, error) {
	text := notify.Text{Title: strings.TrimSpace(req.Title), Body: strings.TrimSpace(req.Body)}
	var fields []httpx.FieldError
	check := func(pointer, value string, limit int) {
		if code, message := textProblem(value, limit, spec.Placeholders); code != "" {
			fields = append(fields, httpx.FieldError{Pointer: pointer, Code: code, Message: message})
		}
	}
	check("/title", text.Title, maxTextTitle)
	check("/body", text.Body, maxTextBody)
	if len(fields) > 0 {
		return notify.Text{}, queuecmd.ValidationFailed(fields...)
	}
	return text, nil
}

func textProblem(value string, limit int, allowed []string) (code, message string) {
	if value == "" {
		return "required", "is required"
	}
	if utf8.RuneCountInString(value) > limit {
		return "too_long", fmt.Sprintf("must be at most %d characters", limit)
	}
	if strings.ContainsFunc(value, unicode.IsControl) {
		return "invalid_format", "must be one line without control characters"
	}
	rest := value
	for _, name := range allowed {
		placeholder := "{" + name + "}"
		if strings.Count(value, placeholder) > 1 {
			return "invalid_format", "must use " + placeholder + " at most once"
		}
		rest = strings.Replace(rest, placeholder, " ", 1)
	}
	if strings.ContainsAny(rest, "{}") {
		names := slices.Clone(allowed)
		for i, name := range names {
			names[i] = "{" + name + "}"
		}
		return "invalid_format", "can use braces only for " + strings.Join(names, ", ")
	}
	return "", ""
}

// @Summary		List a queue's notification texts
// @Description	Every message the queue can send to people in line, in a fixed order, with the text in use and the default one. `customized` says whether the queue has its own text. Needs `queue.view` (every member).
// @Description	When each message is sent: `joined` once push is on for a new ticket; `near_front` when the ticket gets close to the front; `called` when it is called; `queue_paused` and `queue_resumed` to everyone waiting; `ticket_skipped` and `ticket_removed` when staff skip or remove the ticket; `queue_closed` when closing the queue cancels the ticket; `queue_deleted` when the queue is deleted.
// @Description	Texts hold placeholders in braces, filled in when a message is sent. `placeholders` lists the ones the message allows: `{queue}` is the queue's name; `{ticket}` the ticket number as people see it, such as `#42` or `A042`; `{counter}` the name of the counter to go to, or `the counter` when the queue has only one; `{place}` the place in line, such as `you're next`, `1 person ahead of you` or `3 people ahead of you, about 10 min` (only `joined` adds the time, and only when there is an estimate).
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Every role can view a queue, so this route never answers 403.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			channels
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int	true	"Queue id"	minimum(1)
// @Success		200		{object}	notificationTextList
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/notification-texts [get]
func (h *Handler) listTexts(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	list, err := h.svc.ListTexts(r.Context(), userID(r), queueID)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, list)
}

// @Summary		Set the text of a notification
// @Description	Replaces the title and body of one message for this queue. Send both. Messages not sent yet use the new text, including ones already waiting to go out. A change raises the queue's version by one and writes a `notification_text_changed` event; sending the text in use answers 200 and changes nothing, and sending the default text is the same as resetting. Allowed in every queue state. Needs `queue.manage_channels` (host and manager).
// @Description	`title` is 1 to 80 and `body` 1 to 200 characters after trimming, on one line. Placeholders are written in braces; `GET /queues/{queueId}/notification-texts` lists the ones each message allows and what they become. Each may appear once in the title and once in the body. An unknown placeholder, a repeated one or any other brace answers 422 with the field error code `invalid_format`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Send a new `Idempotency-Key` UUID per user action and reuse it on retries: a retry replays the first answer, and the same key with a different request answers 422 `idempotency_key_reused`.
// @Tags			channels
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int				true	"Queue id"									minimum(1)
// @Param			message			path		string			true	"The message to change"						Enums(joined, near_front, called, queue_paused, queue_resumed, ticket_skipped, ticket_removed, queue_closed, queue_deleted)
// @Param			Idempotency-Key	header		string			true	"UUID made by the client for this action"	format(uuid)
// @Param			body			body		setTextRequest	true	"The new title and body"
// @Success		200				{object}	notificationText
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found (the queue or the message)"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/notification-texts/{message} [put]
func (h *Handler) setText(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req setTextRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	resp, err := h.svc.SetText(r.Context(), userID(r), idem, queueID, chi.URLParam(r, "message"), req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

// @Summary		Reset the text of a notification
// @Description	Goes back to the default title and body of one message, and answers with it. A change raises the queue's version by one and writes a `notification_text_changed` event; resetting a message that already uses the default answers 200 and changes nothing. Allowed in every queue state. Needs `queue.manage_channels` (host and manager).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. Needs an `Idempotency-Key` as on `PUT`.
// @Tags			channels
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int		true	"Queue id"									minimum(1)
// @Param			message			path		string	true	"The message to reset"						Enums(joined, near_front, called, queue_paused, queue_resumed, ticket_skipped, ticket_removed, queue_closed, queue_deleted)
// @Param			Idempotency-Key	header		string	true	"UUID made by the client for this action"	format(uuid)
// @Success		200				{object}	notificationText
// @Failure		400				{object}	httpx.Problem	"malformed_request, idempotency_key_required"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found (the queue or the message)"
// @Failure		422				{object}	httpx.Problem	"idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/notification-texts/{message} [delete]
func (h *Handler) resetText(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	resp, err := h.svc.ResetText(r.Context(), userID(r), idem, queueID, chi.URLParam(r, "message"))
	queuecmd.Respond(w, r, h.logger, resp, err)
}

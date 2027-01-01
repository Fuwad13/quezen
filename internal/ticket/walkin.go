package ticket

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"unicode"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var phonePattern = regexp.MustCompile(`^\+[1-9][0-9]{6,14}$`)

type walkInRequest struct {
	DisplayName string  `json:"display_name" maxLength:"40" example:"Rahim"`
	Phone       *string `json:"phone,omitempty" extensions:"x-nullable" example:"+8801712345678"`
} //@name WalkInRequest

type walkInResponse struct {
	Version   int64        `json:"version" minimum:"1"`
	Ticket    memberTicket `json:"ticket"`
	StatusURL string       `json:"status_url" format:"uri" example:"https://quezen.app/t/3fZq8KkR1mWc9Xo2LbYh7d"`
} //@name WalkInResponse

// @Summary		Add a walk-in to a queue
// @Description	Takes a ticket for someone standing at the counter. Needs a signed-in queue member with the `ticket.operate` permission (Authorization header or `__Host-qa_at` cookie; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`). A caller who is not a member of the queue gets 404 `not_found`, a member without the permission 403 `forbidden` with `required_permission`.
// @Description	Send a new `Idempotency-Key` UUID per walk-in and reuse it on retries: a retry with the same key and body answers 200 with the same ticket as it is now, and the same key with a different body, or from another member, answers 422 `idempotency_key_reused`. A key already used for a join in the same queue also answers 422 `idempotency_key_reused`; send a fresh key.
// @Description	`display_name` is trimmed and must be 1 to 40 characters. `phone` is optional, so staff can phone someone who stepped away: left out, null, empty or only spaces means no phone. Spaces, dashes and brackets in it are dropped, and the rest must be in E.164 form: `+`, the country code, then the number, 7 to 15 digits in all, without a leading 0 after the `+`. Anything else answers 422 `validation_failed` with pointer `/phone` and code `invalid_format`. No text messages are sent to it. The answer's `ticket` is shaped as in the ticket list, with the stored number in `phone.full` for every member; it also shows on the dashboard and in the history, and never to other people in line or on the public queue. The ticket counts against the queue's cap and the instance's active-ticket limit like a join (409 `queue_full`), but paused and closed queues accept walk-ins, and so do queues whose `join_access` is `signed_in`. The ticket is last in line, has no account, and shows `added_by_member` true and `signed_in` false.
// @Description	`status_url` is the walk-in's own ticket page: hand it to them, for example as a QR code. It carries the ticket token, so treat it as a credential. If they lose it, `GET /queues/{queueId}/tickets/{ticketId}/link` answers the same link again; the server does not store the token itself. The ticket's id in `ticket.id` opens it at `GET /queues/{queueId}/tickets/{ticketId}`.
// @Tags			tickets
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId			path		int				true	"Queue id"									minimum(1)
// @Param			Idempotency-Key	header		string			true	"UUID made by the client for this walk-in"	format(uuid)
// @Param			body			body		walkInRequest	true	"Who is being added"
// @Success		200				{object}	walkInResponse	"A retry of an earlier walk-in: the same ticket as it is now"
// @Success		201				{object}	walkInResponse	"Added"
// @Failure		400				{object}	httpx.Problem	"idempotency_key_required, malformed_request"
// @Failure		401				{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403				{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		404				{object}	httpx.Problem	"not_found"
// @Failure		409				{object}	httpx.Problem	"queue_full"
// @Failure		422				{object}	httpx.Problem	"validation_failed, idempotency_key_reused"
// @Failure		429				{object}	httpx.Problem	"rate_limited"
// @Header			429				{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500				{object}	httpx.Problem	"internal_error"
// @Failure		503				{object}	httpx.Problem	"queue_busy (retry with the same Idempotency-Key), timeout"
// @Header			503				{integer}	Retry-After		"Seconds to wait before retrying, sent with queue_busy"
// @Router			/queues/{queueId}/tickets [post]
func (h *MemberHandler) walkIn(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	idem, ok := queuecmd.ReadIdempotency(w, r)
	if !ok {
		return
	}
	var req walkInRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	resp, err := h.svc.WalkIn(r.Context(), memberID(r), idem, queueID, req)
	queuecmd.Respond(w, r, h.logger, resp, err)
}

func (s *Service) WalkIn(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, req walkInRequest) (queuecmd.Response, error) {
	name := strings.TrimSpace(req.DisplayName)
	if err := checkDisplayName(name); err != nil {
		return queuecmd.Response{}, err
	}
	phone, err := normalizePhone(req.Phone)
	if err != nil {
		return queuecmd.Response{}, err
	}
	sum := sha256.New()
	sum.Write(idem.RequestHash)
	sum.Write(userID[:])
	idem.RequestHash = sum.Sum(nil)
	token := deriveToken(s.secret, queueID, idem.Key)
	hash := hashToken(token)
	return queuecmd.RunUnstored(ctx, s.store, fmt.Sprintf("walkin:%d", queueID), idem,
		func(q repo.Querier) (int, any, error) {
			row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.TicketOperate)
			if err != nil {
				return 0, nil, err
			}
			updated, t, err := s.addTicket(ctx, q, row, newTicket{
				Name:    name,
				Phone:   phone,
				Hash:    hash,
				Key:     idem.Key,
				AddedBy: &userID,
				Actor:   queuecmd.UserActor(userID),
				Payload: map[string]any{"added_by_member": true},
			})
			if err != nil {
				return 0, nil, err
			}
			resp, err := s.walkInResponse(ctx, q, updated, t, userID, token)
			if err != nil {
				return 0, nil, err
			}
			return http.StatusCreated, resp, nil
		},
		func(q repo.Querier) (int, any, error) {
			row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
				UserID:     userID,
				Permission: access.TicketOperate,
				QueueID:    queueID,
			})
			if errors.Is(err, pgx.ErrNoRows) {
				return 0, nil, queuecmd.Refusal(ctx, q, queueID, userID, access.TicketOperate)
			}
			if err != nil {
				return 0, nil, fmt.Errorf("get queue: %w", err)
			}
			t, err := q.GetTicketByTokenHash(ctx, hash)
			if err != nil {
				return 0, nil, fmt.Errorf("find walk-in ticket: %w", err)
			}
			resp, err := s.walkInResponse(ctx, q, row, t, userID, token)
			if err != nil {
				return 0, nil, err
			}
			return http.StatusOK, resp, nil
		},
	)
}

func normalizePhone(raw *string) (string, error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return "", nil
	}
	phone := strings.Map(func(r rune) rune {
		if strings.ContainsRune("()[]", r) || unicode.IsSpace(r) || unicode.In(r, unicode.Pd, unicode.Cf) {
			return -1
		}
		return r
	}, *raw)
	if !phonePattern.MatchString(phone) {
		return "", queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/phone", Code: "invalid_format", Message: "must start with + and the country code"})
	}
	return phone, nil
}

func (s *Service) walkInResponse(ctx context.Context, q repo.Querier, row repo.Queue, t repo.Ticket, userID uuid.UUID, token string) (walkInResponse, error) {
	view, err := memberView(ctx, q, row, t, userID)
	if err != nil {
		return walkInResponse{}, err
	}
	return walkInResponse{Version: row.Version, Ticket: view, StatusURL: s.statusURL(token)}, nil
}

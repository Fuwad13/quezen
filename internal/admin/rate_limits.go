package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const maxRateLimit = 1_000_000

var rateLimitModes = []ratelimiter.Mode{ratelimiter.Off, ratelimiter.Report, ratelimiter.Enforce}

var rateLimitOrder = []ratelimiter.ID{
	{Name: ratelimiter.Requests, Scope: ratelimiter.IP},
	{Name: ratelimiter.Requests, Scope: ratelimiter.User},
	{Name: ratelimiter.JoinQueue, Scope: ratelimiter.IP},
	{Name: ratelimiter.JoinQueue, Scope: ratelimiter.User},
	{Name: ratelimiter.JoinTotal, Scope: ratelimiter.IP},
	{Name: ratelimiter.JoinTotal, Scope: ratelimiter.User},
	{Name: ratelimiter.SignUp, Scope: ratelimiter.IP},
	{Name: ratelimiter.Streams, Scope: ratelimiter.IP},
	{Name: ratelimiter.Streams, Scope: ratelimiter.User},
}

type rateLimit struct {
	Name          string     `json:"name" enums:"requests,join_queue,join_total,sign_up,streams" example:"join_queue"`
	Scope         string     `json:"scope" enums:"ip,user" example:"ip"`
	Limit         int        `json:"limit" minimum:"1" maximum:"1000000" example:"20"`
	DefaultLimit  int        `json:"default_limit" minimum:"1" maximum:"1000000" example:"20"`
	WindowSeconds *int       `json:"window_seconds" minimum:"1" extensions:"x-nullable" example:"60"`
	Mode          string     `json:"mode" enums:"off,report,enforce" example:"enforce"`
	DefaultMode   string     `json:"default_mode" enums:"off,report,enforce" example:"enforce"`
	UpdatedAt     *time.Time `json:"updated_at" format:"date-time" extensions:"x-nullable"`
	UpdatedBy     *uuid.UUID `json:"updated_by" format:"uuid" extensions:"x-nullable"`
} //@name AdminRateLimit

type rateLimits struct {
	Enabled bool        `json:"enabled"`
	Store   string      `json:"store" enums:"redis,memory"`
	Items   []rateLimit `json:"items"`
} //@name AdminRateLimits

type rateLimitChange struct {
	Name  string              `json:"name" enums:"requests,join_queue,join_total,sign_up,streams" example:"join_queue"`
	Scope string              `json:"scope" enums:"ip,user" example:"ip"`
	Limit queue.Field[int64]  `json:"limit,omitempty" swaggertype:"integer" minimum:"1" maximum:"1000000" extensions:"x-nullable" example:"20"`
	Mode  queue.Field[string] `json:"mode,omitempty" swaggertype:"string" enums:"off,report,enforce" extensions:"x-nullable" example:"enforce"`
} //@name AdminRateLimitChange

type updateRateLimitsRequest struct {
	Limits []rateLimitChange `json:"limits"`
} //@name AdminRateLimitsUpdate

func (s *Service) WithRateLimits(settings *ratelimiter.LiveSettings, limiter *ratelimiter.Limiter) *Service {
	s.settings, s.limiter = settings, limiter
	return s
}

func (s *Service) RateLimits(ctx context.Context) (rateLimits, error) {
	rows, err := s.store.Queries().ListRateLimits(ctx)
	if err != nil {
		return rateLimits{}, fmt.Errorf("list rate limits: %w", err)
	}
	return s.rateLimitsOf(rows), nil
}

func (s *Service) UpdateRateLimits(ctx context.Context, actor uuid.UUID, req updateRateLimitsRequest) (rateLimits, error) {
	if err := checkRateLimits(req); err != nil {
		return rateLimits{}, err
	}
	var out rateLimits
	err := s.store.InTx(ctx, func(q repo.Querier) error {
		if _, err := q.LockInstanceLimits(ctx); err != nil {
			return fmt.Errorf("lock limits: %w", err)
		}
		rows, err := q.ListRateLimits(ctx)
		if err != nil {
			return fmt.Errorf("list rate limits: %w", err)
		}
		current, defaults := ratelimiter.Merge(rows), ratelimiter.Defaults()
		changes := map[string]map[string]any{}
		for _, c := range req.Limits {
			id := c.id()
			was, def := current[id], defaults[id]
			next := c.apply(was, def)
			if next == was {
				if next == def && storedRateLimit(rows, id) >= 0 {
					if err := saveRateLimit(ctx, q, actor, id, next, def); err != nil {
						return err
					}
				}
				continue
			}
			change := map[string]any{}
			if next.Limit != was.Limit {
				change["limit"] = map[string]int{"from": was.Limit, "to": next.Limit}
			}
			if next.Mode != was.Mode {
				change["mode"] = map[string]ratelimiter.Mode{"from": was.Mode, "to": next.Mode}
			}
			changes[string(id.Name)+":"+string(id.Scope)] = change
			if err := saveRateLimit(ctx, q, actor, id, next, def); err != nil {
				return err
			}
		}
		if len(changes) > 0 {
			details, err := json.Marshal(changes)
			if err != nil {
				return fmt.Errorf("encode rate limit changes: %w", err)
			}
			if err := record(ctx, q, repo.InsertAdminActionParams{Action: actionRateLimitsChanged, ActorUserID: &actor, Details: details}); err != nil {
				return err
			}
			if rows, err = q.ListRateLimits(ctx); err != nil {
				return fmt.Errorf("list rate limits: %w", err)
			}
		}
		out = s.rateLimitsOf(rows)
		return nil
	})
	if err != nil {
		return rateLimits{}, err
	}
	if err := s.settings.Refresh(context.WithoutCancel(ctx)); err != nil {
		s.logger.Warnw("rate limits saved but not read again, the timer will", "error", err)
	}
	return out, nil
}

func (s *Service) ResetRateLimits(ctx context.Context) (bool, error) {
	var changed bool
	err := s.store.InTx(ctx, func(q repo.Querier) error {
		if _, err := q.LockInstanceLimits(ctx); err != nil {
			return fmt.Errorf("lock limits: %w", err)
		}
		n, err := q.DeleteRateLimits(ctx)
		if err != nil {
			return fmt.Errorf("delete rate limits: %w", err)
		}
		if changed = n > 0; !changed {
			return nil
		}
		return record(ctx, q, repo.InsertAdminActionParams{Action: actionRateLimitsChanged, Details: []byte(`{"reset": true}`)})
	})
	return changed, err
}

func (s *Service) rateLimitsOf(rows []repo.RateLimit) rateLimits {
	current, defaults := ratelimiter.Merge(rows), ratelimiter.Defaults()
	out := rateLimits{Enabled: s.limiter != nil, Store: s.limiter.StoreName(), Items: make([]rateLimit, 0, len(rateLimitOrder))}
	for _, id := range rateLimitOrder {
		rule, def := current[id], defaults[id]
		item := rateLimit{
			Name:         string(id.Name),
			Scope:        string(id.Scope),
			Limit:        rule.Limit,
			DefaultLimit: def.Limit,
			Mode:         string(rule.Mode),
			DefaultMode:  string(def.Mode),
		}
		if rule.Window > 0 {
			seconds := int(rule.Window / time.Second)
			item.WindowSeconds = &seconds
		}
		if i := storedRateLimit(rows, id); i >= 0 && rule != def {
			at := rows[i].UpdatedAt.UTC()
			item.UpdatedAt, item.UpdatedBy = &at, rows[i].UpdatedBy
		}
		out.Items = append(out.Items, item)
	}
	return out
}

func storedRateLimit(rows []repo.RateLimit, id ratelimiter.ID) int {
	return slices.IndexFunc(rows, func(row repo.RateLimit) bool {
		return row.Name == string(id.Name) && row.Scope == string(id.Scope)
	})
}

func saveRateLimit(ctx context.Context, q repo.Querier, actor uuid.UUID, id ratelimiter.ID, rule, def ratelimiter.Rule) error {
	name, scope := string(id.Name), string(id.Scope)
	if rule == def {
		if err := q.DeleteRateLimit(ctx, repo.DeleteRateLimitParams{Name: name, Scope: scope}); err != nil {
			return fmt.Errorf("delete rate limit: %w", err)
		}
		return nil
	}
	params := repo.UpsertRateLimitParams{Name: name, Scope: scope, UpdatedBy: &actor}
	if rule.Limit != def.Limit {
		params.MaxCount = pgtype.Int4{Int32: int32(rule.Limit), Valid: true}
	}
	if rule.Mode != def.Mode {
		params.Mode = text(string(rule.Mode))
	}
	if err := q.UpsertRateLimit(ctx, params); err != nil {
		return fmt.Errorf("save rate limit: %w", err)
	}
	return nil
}

func (c rateLimitChange) id() ratelimiter.ID {
	return ratelimiter.ID{Name: ratelimiter.Name(c.Name), Scope: ratelimiter.Scope(c.Scope)}
}

func (c rateLimitChange) apply(rule, def ratelimiter.Rule) ratelimiter.Rule {
	switch {
	case c.Limit.Null:
		rule.Limit = def.Limit
	case c.Limit.Set:
		rule.Limit = int(c.Limit.Value)
	}
	switch {
	case c.Mode.Null:
		rule.Mode = def.Mode
	case c.Mode.Set:
		rule.Mode = ratelimiter.Mode(c.Mode.Value)
	}
	return rule
}

func checkRateLimits(req updateRateLimitsRequest) error {
	if len(req.Limits) == 0 {
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limits", Code: "required", Message: "send at least one limit to change"})
	}
	var fields []httpx.FieldError
	seen := map[ratelimiter.ID]bool{}
	for i, c := range req.Limits {
		at := fmt.Sprintf("/limits/%d", i)
		fail := func(pointer, code, message string) {
			fields = append(fields, httpx.FieldError{Pointer: at + pointer, Code: code, Message: message})
		}
		id := c.id()
		switch {
		case !slices.Contains(rateLimitOrder, id):
			fail("/name", "not_allowed", "name and scope are not a rate limit")
		case seen[id]:
			fail("/name", "not_allowed", "is in the list twice")
		}
		seen[id] = true
		if !c.Limit.Set && !c.Mode.Set {
			fail("", "no_fields", "send limit, mode or both")
		}
		if c.Limit.Set && !c.Limit.Null && (c.Limit.Value < 1 || c.Limit.Value > maxRateLimit) {
			fail("/limit", "out_of_range", fmt.Sprintf("must be between 1 and %d", maxRateLimit))
		}
		if c.Mode.Set && !c.Mode.Null && !slices.Contains(rateLimitModes, ratelimiter.Mode(c.Mode.Value)) {
			fail("/mode", "not_allowed", "must be one of: off, report, enforce")
		}
	}
	if len(fields) > 0 {
		return queuecmd.ValidationFailed(fields...)
	}
	return nil
}

// @Summary		Get the rate limits
// @Description	Every rate limit with its current and default values, always in this order: `requests` (every API request except /health, /ready and the admin, sign-in, token refresh and GET /me routes), `join_queue` (joins to one queue), `join_total` (joins across all queues), `sign_up` (new accounts, scope `ip` only) and `streams` (live streams open at once). Scope `ip` counts per IP address, an IPv6 address by its /64, and scope `user` per account. A request with a valid access token (cookie or Bearer) counts against `requests` scope `user` only, any other against scope `ip` only, and `streams` counts the same way. A join by a signed-in user counts against both the `user` and the `ip` join limits. `sign_up` counts a sign-in only when it is about to create an account, so people who already have one never count. The admin, sign-in, token refresh and GET /me routes have a fixed limit of 300 per minute instead, counted per account or per IP the same way, which is not listed here. /health and /ready are not limited. A limit allows `limit` requests, joins or new accounts per `window_seconds`, except `streams`: it caps how many live streams are open at once, its `window_seconds` is null, and lowering it closes no open stream.
// @Description	`mode` says what happens: `off` does not count, `report` counts and records requests over the limit in the metrics but lets them through, `enforce` refuses them with 429 `rate_limited`, except `sign_up`: it creates no account and redirects the browser to the sign-in page with `error=rate_limited`.
// @Description	`updated_at` and `updated_by` are null while a limit has its default values; `updated_by` is also null when that admin's account is gone. `enabled` is false when rate limiting is turned off for this instance, so no limit is applied. `store` says where this instance counts right now: `redis`, or `memory` when Redis is not configured or is failing.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			admin
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Success		200	{object}	rateLimits
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403	{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/admin/rate-limits [get]
func (h *Handler) getRateLimits(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.RateLimits(r.Context())
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

// @Summary		Change the rate limits
// @Description	Changes the limits listed in `limits`, each named by `name` and `scope`; limits left out stay as they are. Send `limit` (1 to 1000000), `mode` or both: an absent field is unchanged and null returns it to the default. The windows cannot be changed. Changing a limit's number starts its count again for everyone, except for `streams`: streams already open still count, and lowering the limit closes none of them.
// @Description	`mode` says what happens: `off` does not count, `report` counts and records requests over the limit in the metrics but lets them through, `enforce` refuses them with 429 `rate_limited`, except `sign_up`: it creates no account and redirects the browser to the sign-in page with `error=rate_limited`.
// @Description	Nothing is saved when any item is refused with 422 `validation_failed`: `/limits` `required` when the list is empty, missing or null, `/limits/{i}/name` `not_allowed` for a name and scope that are not a limit or are listed twice, `/limits/{i}/limit` `out_of_range`, `/limits/{i}/mode` `not_allowed`, `/limits/{i}` `no_fields` when an item has neither field. An unknown field is also 422 `validation_failed`, with `unknown_field` at `/{field}`. A `limit` that is not a whole number or does not fit in 64 bits is 400 `malformed_request`.
// @Description	Answers with every limit after the change, as GET does. The instance that answers applies it at once, other instances within about 10 seconds. Sending the current values changes nothing, so the request is safe to repeat and needs no `Idempotency-Key`. It works when rate limiting is turned off for this instance.
// @Description	Needs the platform permission `instance.manage` (admin), else 403 `forbidden` with `required_permission`. Authenticates with the `__Host-qa_at` cookie or a Bearer access token; cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`.
// @Tags			admin
// @Accept			json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			body	body		updateRateLimitsRequest	true	"Limits to change"
// @Success		200		{object}	rateLimits
// @Failure		400		{object}	httpx.Problem	"malformed_request"
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission), origin_mismatch"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/admin/rate-limits [patch]
func (h *Handler) updateRateLimits(w http.ResponseWriter, r *http.Request) {
	var req updateRateLimitsRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	out, err := h.svc.UpdateRateLimits(r.Context(), userID(r), req)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

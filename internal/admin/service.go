package admin

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/zap"
)

const (
	roleAdmin      = "admin"
	statusActive   = "active"
	statusDisabled = "disabled"

	actionUserDisabled      = "user_disabled"
	actionUserEnabled       = "user_enabled"
	actionAdminGranted      = "admin_granted"
	actionAdminRevoked      = "admin_revoked"
	actionQueueClosed       = "queue_closed"
	actionLimitsChanged     = "limits_changed"
	actionRateLimitsChanged = "rate_limits_changed"

	reasonAccountDisabled = "account_disabled"

	defaultPageSize = 50
	maxPageSize     = 200
	maxEmailLen     = 320
	maxReasonLen    = 500
)

type Service struct {
	store    postgresql.Store
	planner  queue.Planner
	logger   *zap.SugaredLogger
	settings *ratelimiter.LiveSettings
	limiter  *ratelimiter.Limiter
}

func NewService(store postgresql.Store, planner queue.Planner, logger *zap.SugaredLogger) *Service {
	return &Service{store: store, planner: planner, logger: logger}
}

type userFilter struct {
	limit  int
	cursor string
	email  string
	status string
}

func (s *Service) Allowed(ctx context.Context, userID uuid.UUID) (bool, error) {
	ok, err := s.store.Queries().HasPlatformPermission(ctx, repo.HasPlatformPermissionParams{UserID: userID, Permission: access.InstanceManage})
	if err != nil {
		return false, fmt.Errorf("check platform permission: %w", err)
	}
	return ok, nil
}

func (s *Service) ListUsers(ctx context.Context, f userFilter) (userPage, error) {
	params, err := listParams(f)
	if err != nil {
		return userPage{}, err
	}
	rows, err := s.store.Queries().ListUsersForAdmin(ctx, params)
	if err != nil {
		return userPage{}, fmt.Errorf("list users: %w", err)
	}
	page := userPage{Items: make([]user, 0, len(rows))}
	limit := int(params.RowLimit) - 1
	if len(rows) > limit {
		rows = rows[:limit]
		next := encodeCursor(rows[limit-1].ID)
		page.NextCursor = &next
	}
	for _, row := range rows {
		page.Items = append(page.Items, user{
			ID:            row.ID,
			Email:         row.Email,
			DisplayName:   row.DisplayName,
			AvatarURL:     textPtr(row.AvatarUrl),
			Status:        row.Status,
			PlatformRoles: row.PlatformRoles,
			LastLoginAt:   utc(row.LastLoginAt),
			CreatedAt:     row.CreatedAt.UTC(),
		})
	}
	return page, nil
}

func listParams(f userFilter) (repo.ListUsersForAdminParams, error) {
	var fields []httpx.FieldError
	if f.limit == 0 {
		f.limit = defaultPageSize
	}
	if f.limit < 1 || f.limit > maxPageSize {
		fields = append(fields, httpx.FieldError{Pointer: "/limit", Code: "out_of_range", Message: "must be between 1 and 200"})
	}
	params := repo.ListUsersForAdminParams{RowLimit: int32(f.limit + 1)}
	if f.cursor != "" {
		id, ok := decodeCursor(f.cursor)
		if !ok {
			fields = append(fields, httpx.FieldError{Pointer: "/cursor", Code: "invalid_format", Message: "is not a cursor from this list"})
		}
		params.BeforeID = &id
	}
	if email := strings.TrimSpace(f.email); email != "" {
		switch {
		case !printable(email):
			fields = append(fields, httpx.FieldError{Pointer: "/email", Code: "invalid_format", Message: "must be plain text"})
		case utf8.RuneCountInString(email) > maxEmailLen:
			fields = append(fields, httpx.FieldError{Pointer: "/email", Code: "too_long", Message: "must be at most 320 characters"})
		}
		params.Email = text(email)
	}
	if f.status != "" {
		if f.status != statusActive && f.status != statusDisabled {
			fields = append(fields, httpx.FieldError{Pointer: "/status", Code: "not_allowed", Message: "must be one of: active, disabled"})
		}
		params.Status = text(f.status)
	}
	if len(fields) > 0 {
		return repo.ListUsersForAdminParams{}, queuecmd.ValidationFailed(fields...)
	}
	return params, nil
}

func (s *Service) GetUser(ctx context.Context, id uuid.UUID) (userDetail, error) {
	var out userDetail
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		var err error
		out, err = detail(ctx, q, id)
		return err
	})
	return out, err
}

func (s *Service) DisableUser(ctx context.Context, actor, id uuid.UUID, req disableRequest) (userDetail, error) {
	if actor == id {
		return userDetail{}, errDisableSelf
	}
	reason, err := cleanReason(req.Reason)
	if err != nil {
		return userDetail{}, err
	}
	return s.setStatus(ctx, id, statusDisabled, func(q repo.Querier, changed bool) error {
		if _, err := q.RevokeUserAuthSessions(ctx, repo.RevokeUserAuthSessionsParams{UserID: id, RevokeReason: text(reasonAccountDisabled)}); err != nil {
			return fmt.Errorf("revoke sessions: %w", err)
		}
		if !changed {
			return nil
		}
		return record(ctx, q, repo.InsertAdminActionParams{Action: actionUserDisabled, ActorUserID: &actor, TargetUserID: &id, Reason: reason})
	})
}

func (s *Service) EnableUser(ctx context.Context, actor, id uuid.UUID) (userDetail, error) {
	return s.setStatus(ctx, id, statusActive, func(q repo.Querier, changed bool) error {
		if !changed {
			return nil
		}
		return record(ctx, q, repo.InsertAdminActionParams{Action: actionUserEnabled, ActorUserID: &actor, TargetUserID: &id})
	})
}

func (s *Service) setStatus(ctx context.Context, id uuid.UUID, status string, after func(q repo.Querier, changed bool) error) (userDetail, error) {
	var out userDetail
	err := s.store.InTx(ctx, func(q repo.Querier) error {
		changed, err := q.SetUserStatus(ctx, repo.SetUserStatusParams{ID: id, Status: status})
		if err != nil {
			return fmt.Errorf("set user status: %w", err)
		}
		if err := after(q, changed > 0); err != nil {
			return err
		}
		out, err = detail(ctx, q, id)
		return err
	})
	return out, err
}

func (s *Service) CloseQueue(ctx context.Context, actor uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(actor), idem, func(q repo.Querier) (int, any, error) {
		row, err := q.LockQueueWithPlatformPermission(ctx, repo.LockQueueWithPlatformPermissionParams{
			QueueID:    queueID,
			UserID:     actor,
			Permission: access.InstanceManage,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil, queuecmd.ErrNotFound
		}
		if err != nil {
			return 0, nil, fmt.Errorf("lock queue: %w", err)
		}
		if row.State == access.QueueClosed {
			return 0, nil, queuecmd.InvalidTransition(row.State)
		}
		cancelled, err := q.CancelActiveTickets(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("cancel tickets: %w", err)
		}
		closed, err := q.SetQueueState(ctx, repo.SetQueueStateParams{ID: row.ID, State: access.QueueClosed})
		if err != nil {
			return 0, nil, fmt.Errorf("close queue: %w", err)
		}
		if err := queuecmd.InsertEvent(ctx, q, closed.ID, closed.Version, queuecmd.Event{
			Type:    "queue_closed",
			Actor:   queuecmd.UserActor(actor),
			Payload: map[string]any{"active_tickets": queue.CloseCancelAll, "cancelled": cancelled, "by_admin": true},
		}); err != nil {
			return 0, nil, err
		}
		if err := s.planner.Plan(ctx, q, closed.ID, closed.Version); err != nil {
			return 0, nil, err
		}
		if err := record(ctx, q, repo.InsertAdminActionParams{
			Action:      actionQueueClosed,
			ActorUserID: &actor,
			QueueID:     pgtype.Int8{Int64: closed.ID, Valid: true},
		}); err != nil {
			return 0, nil, err
		}
		return http.StatusOK, queueSummary{ID: closed.ID, Slug: closed.Slug, Name: closed.Name, State: closed.State, Version: closed.Version}, nil
	})
}

func (s *Service) Limits(ctx context.Context) (limits, error) {
	row, err := s.store.Queries().GetInstanceLimits(ctx)
	if err != nil {
		return limits{}, fmt.Errorf("get limits: %w", err)
	}
	return limitsOf(row), nil
}

func (s *Service) UpdateLimits(ctx context.Context, actor uuid.UUID, req updateLimitsRequest) (limits, error) {
	if err := checkLimits(req); err != nil {
		return limits{}, err
	}
	var out limits
	err := s.store.InTx(ctx, func(q repo.Querier) error {
		row, err := q.LockInstanceLimits(ctx)
		if err != nil {
			return fmt.Errorf("lock limits: %w", err)
		}
		out = limitsOf(repo.GetInstanceLimitsRow(row))
		changes := map[string]map[string]int32{}
		apply := func(name string, f queue.Field[int64], current int32) int32 {
			next := int32(f.Value)
			if !f.Set || next == current {
				return current
			}
			changes[name] = map[string]int32{"from": current, "to": next}
			return next
		}
		params := repo.SetInstanceLimitsParams{
			QueuesPerHost:         apply("queues_per_host", req.QueuesPerHost, row.QueuesPerHost),
			ActiveTicketsPerQueue: apply("active_tickets_per_queue", req.ActiveTicketsPerQueue, row.ActiveTicketsPerQueue),
			UpdatedBy:             &actor,
		}
		if len(changes) == 0 {
			return nil
		}
		updated, err := q.SetInstanceLimits(ctx, params)
		if err != nil {
			return fmt.Errorf("set limits: %w", err)
		}
		out = limitsOf(repo.GetInstanceLimitsRow(updated))
		details, err := json.Marshal(changes)
		if err != nil {
			return fmt.Errorf("encode limit changes: %w", err)
		}
		return record(ctx, q, repo.InsertAdminActionParams{Action: actionLimitsChanged, ActorUserID: &actor, Details: details})
	})
	return out, err
}

func limitsOf(row repo.GetInstanceLimitsRow) limits {
	return limits{
		QueuesPerHost:         row.QueuesPerHost,
		ActiveTicketsPerQueue: row.ActiveTicketsPerQueue,
		UpdatedAt:             row.UpdatedAt.UTC(),
		UpdatedBy:             row.UpdatedBy,
	}
}

func checkLimits(req updateLimitsRequest) error {
	if !req.QueuesPerHost.Set && !req.ActiveTicketsPerQueue.Set {
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "", Code: "no_fields", Message: "send at least one field to change"})
	}
	var fields []httpx.FieldError
	check := func(pointer string, f queue.Field[int64]) {
		switch {
		case f.Null:
			fields = append(fields, httpx.FieldError{Pointer: pointer, Code: "not_allowed", Message: "cannot be null"})
		case f.Set && (f.Value < 1 || f.Value > math.MaxInt32):
			fields = append(fields, httpx.FieldError{Pointer: pointer, Code: "out_of_range", Message: fmt.Sprintf("must be between 1 and %d", math.MaxInt32)})
		}
	}
	check("/queues_per_host", req.QueuesPerHost)
	check("/active_tickets_per_queue", req.ActiveTicketsPerQueue)
	if len(fields) > 0 {
		return queuecmd.ValidationFailed(fields...)
	}
	return nil
}

func (s *Service) GrantAdmin(ctx context.Context, email string) (bool, error) {
	return s.changeAdmin(ctx, email, actionAdminGranted, func(q repo.Querier, id uuid.UUID) (int64, error) {
		return q.GrantPlatformRole(ctx, repo.GrantPlatformRoleParams{UserID: id, Role: roleAdmin})
	})
}

func (s *Service) RevokeAdmin(ctx context.Context, email string) (bool, error) {
	return s.changeAdmin(ctx, email, actionAdminRevoked, func(q repo.Querier, id uuid.UUID) (int64, error) {
		return q.RevokePlatformRole(ctx, repo.RevokePlatformRoleParams{UserID: id, Role: roleAdmin})
	})
}

func (s *Service) changeAdmin(ctx context.Context, email, action string, change func(q repo.Querier, id uuid.UUID) (int64, error)) (bool, error) {
	var changed bool
	err := s.store.InTx(ctx, func(q repo.Querier) error {
		u, err := q.GetUserByEmail(ctx, strings.TrimSpace(email))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoSuchUser
		}
		if err != nil {
			return fmt.Errorf("find user: %w", err)
		}
		n, err := change(q, u.ID)
		if err != nil {
			return fmt.Errorf("change admin role: %w", err)
		}
		if changed = n > 0; !changed {
			return nil
		}
		return record(ctx, q, repo.InsertAdminActionParams{Action: action, TargetUserID: &u.ID})
	})
	return changed, err
}

func detail(ctx context.Context, q repo.Querier, id uuid.UUID) (userDetail, error) {
	u, err := q.GetUserByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return userDetail{}, errUserNotFound
	}
	if err != nil {
		return userDetail{}, fmt.Errorf("get user: %w", err)
	}
	roles, err := q.ListUserPlatformRoles(ctx, id)
	if err != nil {
		return userDetail{}, fmt.Errorf("list platform roles: %w", err)
	}
	queues, err := q.ListHostedQueuesForAdmin(ctx, id)
	if err != nil {
		return userDetail{}, fmt.Errorf("list hosted queues: %w", err)
	}
	out := userDetail{
		ID:            u.ID,
		Email:         u.Email,
		DisplayName:   u.DisplayName,
		AvatarURL:     textPtr(u.AvatarUrl),
		Status:        u.Status,
		PlatformRoles: append([]string{}, roles...),
		LastLoginAt:   utc(u.LastLoginAt),
		CreatedAt:     u.CreatedAt.UTC(),
		HostedQueues:  make([]queueSummary, 0, len(queues)),
	}
	for _, row := range queues {
		out.HostedQueues = append(out.HostedQueues, queueSummary{
			ID:          row.ID,
			Slug:        row.Slug,
			Name:        row.Name,
			State:       row.State,
			ActiveCount: row.ActiveCount,
			Version:     row.Version,
		})
	}
	if u.Status != statusDisabled {
		return out, nil
	}
	last, err := q.GetLastUserAdminAction(ctx, repo.GetLastUserAdminActionParams{UserID: &id, Action: actionUserDisabled})
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return userDetail{}, fmt.Errorf("get disable action: %w", err)
	}
	out.Disabled = &disabledInfo{At: last.At.UTC(), By: last.ActorUserID, Reason: textPtr(last.Reason)}
	return out, nil
}

func record(ctx context.Context, q repo.Querier, action repo.InsertAdminActionParams) error {
	if err := q.InsertAdminAction(ctx, action); err != nil {
		return fmt.Errorf("record admin action: %w", err)
	}
	return nil
}

func cleanReason(raw *string) (pgtype.Text, error) {
	if raw == nil {
		return pgtype.Text{}, nil
	}
	reason := strings.TrimSpace(*raw)
	switch {
	case reason == "":
		return pgtype.Text{}, nil
	case strings.ContainsRune(reason, 0):
		return pgtype.Text{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/reason", Code: "invalid_format", Message: "must not contain null characters"})
	case utf8.RuneCountInString(reason) > maxReasonLen:
		return pgtype.Text{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/reason", Code: "too_long", Message: "must be at most 500 characters"})
	}
	return text(reason), nil
}

func printable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

func text(s string) pgtype.Text {
	return pgtype.Text{String: s, Valid: true}
}

func textPtr(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	return &t.String
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func encodeCursor(id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString(append([]byte("u"), id[:]...))
}

func decodeCursor(c string) (uuid.UUID, bool) {
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil || len(b) != 17 || b[0] != 'u' {
		return uuid.Nil, false
	}
	id, err := uuid.FromBytes(b[1:])
	return id, err == nil
}

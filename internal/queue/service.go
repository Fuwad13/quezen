package queue

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/limits"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	defaultNearFront     = 3
	defaultServiceMin    = 5
	defaultTimeZone      = "UTC"
	defaultPageSize      = 50
	maxPageSize          = 200
	slugLength           = 12
	slugAlphabet         = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	slugAttempts         = 3
	slugUniqueConstraint = "queue_slug_key"
	PublicNamesNone      = "none"
	PublicNamesFirst     = "first_name"
	TVViewCounters       = "counters"
	TVViewList           = "list"
	WaitDisplayRange     = "range"
	WaitDisplaySingle    = "single"
	JoinAccessAnyone     = "anyone"
	JoinAccessSignedIn   = "signed_in"
)

type Service struct {
	store   postgresql.Store
	appURL  string
	planner Planner
}

func NewService(store postgresql.Store, appURL string) *Service {
	return &Service{store: store, appURL: strings.TrimRight(appURL, "/"), planner: noPlanner{}}
}

func (s *Service) Create(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, req createQueueRequest) (queuecmd.Response, error) {
	in, err := normalizeCreate(req)
	if err != nil {
		return queuecmd.Response{}, err
	}
	for attempt := 1; ; attempt++ {
		resp, err := queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
			return s.create(ctx, q, userID, in)
		})
		if queuecmd.IsUniqueViolation(err, slugUniqueConstraint) && attempt < slugAttempts {
			continue
		}
		return resp, err
	}
}

func (s *Service) create(ctx context.Context, q repo.Querier, userID uuid.UUID, in createInput) (int, any, error) {
	if _, err := q.LockUserForUpdate(ctx, userID); err != nil {
		return 0, nil, fmt.Errorf("lock user: %w", err)
	}
	lim, err := limits.ForHost(ctx, q, userID)
	if err != nil {
		return 0, nil, err
	}
	if err := checkCounterCount(in.counters, lim.CountersPerQueue); err != nil {
		return 0, nil, err
	}
	if in.params.Cap.Valid && in.params.Cap.Int32 > lim.ActiveTicketsPerQueue {
		return 0, nil, capTooBig(lim.ActiveTicketsPerQueue)
	}
	hosted, err := q.CountHostedQueues(ctx, userID)
	if err != nil {
		return 0, nil, fmt.Errorf("count hosted queues: %w", err)
	}
	if hosted >= int64(lim.QueuesPerHost) {
		return 0, nil, errHostLimit
	}
	slug, err := newSlug()
	if err != nil {
		return 0, nil, err
	}
	in.params.Slug = slug
	in.params.CreatedBy = &userID
	row, err := q.CreateQueue(ctx, in.params)
	if err != nil {
		return 0, nil, fmt.Errorf("create queue: %w", err)
	}
	if err := q.CreateCounters(ctx, repo.CreateCountersParams{QueueID: row.ID, FromPosition: 1, ToPosition: in.counters}); err != nil {
		return 0, nil, fmt.Errorf("create counters: %w", err)
	}
	if err := q.AddQueueMember(ctx, repo.AddQueueMemberParams{
		QueueID: row.ID,
		UserID:  userID,
		Role:    access.RoleHost,
		AddedBy: &userID,
	}); err != nil {
		return 0, nil, fmt.Errorf("add host: %w", err)
	}
	if err := queuecmd.InsertEvent(ctx, q, row.ID, row.Version, queuecmd.Event{Type: "queue_created", Actor: queuecmd.UserActor(userID)}); err != nil {
		return 0, nil, err
	}
	view, err := s.view(ctx, q, row, access.RoleHost)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusCreated, view, nil
}

func (s *Service) Get(ctx context.Context, userID uuid.UUID, queueID int64) (View, error) {
	q := s.store.Queries()
	row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
		UserID:     userID,
		Permission: access.QueueView,
		QueueID:    queueID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return View{}, queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
	}
	if err != nil {
		return View{}, fmt.Errorf("get queue: %w", err)
	}
	role, err := q.GetMemberRole(ctx, repo.GetMemberRoleParams{QueueID: queueID, UserID: userID})
	if err != nil {
		return View{}, fmt.Errorf("get member role: %w", err)
	}
	return s.view(ctx, q, row, role)
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, limit int, cursor string) (queueSummaryPage, error) {
	if limit == 0 {
		limit = defaultPageSize
	}
	if limit < 1 || limit > maxPageSize {
		return queueSummaryPage{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/limit", Code: "out_of_range", Message: "must be between 1 and 200"})
	}
	params := repo.ListMyQueuesParams{UserID: userID, RowLimit: int32(limit + 1)}
	if cursor != "" {
		before, ok := decodeCursor(cursor)
		if !ok {
			return queueSummaryPage{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/cursor", Code: "invalid_format", Message: "is not a cursor from this list"})
		}
		params.BeforeID = pgtype.Int8{Int64: before, Valid: true}
	}
	rows, err := s.store.Queries().ListMyQueues(ctx, params)
	if err != nil {
		return queueSummaryPage{}, fmt.Errorf("list queues: %w", err)
	}
	page := queueSummaryPage{Items: make([]queueSummary, 0, min(len(rows), limit))}
	for i, row := range rows {
		if i == limit {
			next := encodeCursor(rows[i-1].ID)
			page.NextCursor = &next
			break
		}
		page.Items = append(page.Items, queueSummary{
			ID:          row.ID,
			Slug:        row.Slug,
			Name:        row.Name,
			State:       row.State,
			ActiveCount: row.ActiveCount,
			Version:     row.Version,
			MyRole:      row.Role,
		})
	}
	return page, nil
}

func (s *Service) Update(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, req updateQueueRequest) (queuecmd.Response, error) {
	if err := checkPatch(req); err != nil {
		return queuecmd.Response{}, err
	}
	if !changesSettings(req) {
		return s.command(ctx, userID, idem, queueID, access.QueueUpdate, func(_ repo.Querier, row repo.Queue) (repo.Queue, string, any, error) {
			return row, unchanged, nil, nil
		})
	}
	return s.command(ctx, userID, idem, queueID, access.QueueUpdate, func(q repo.Querier, row repo.Queue) (repo.Queue, string, any, error) {
		if req.CounterCount.Set {
			lim, err := limits.ForQueue(ctx, q, row.ID)
			if err != nil {
				return repo.Queue{}, "", nil, err
			}
			if err := checkCounterCount(req.CounterCount.Value, lim.CountersPerQueue); err != nil {
				return repo.Queue{}, "", nil, err
			}
		}
		if err := checkCap(ctx, q, row, req.Cap); err != nil {
			return repo.Queue{}, "", nil, err
		}
		payload := map[string]any{}
		if req.CounterCount.Set {
			from, err := s.setCounterCount(ctx, q, userID, row.ID, req.CounterCount.Value)
			if err != nil {
				return repo.Queue{}, "", nil, err
			}
			payload["counter_count"] = map[string]int32{"from": from, "to": req.CounterCount.Value}
		}
		params, changed := applyPatch(row, req)
		updated, err := q.UpdateQueueSettings(ctx, params)
		if err != nil {
			return repo.Queue{}, "", nil, fmt.Errorf("update queue: %w", err)
		}
		if len(changed) == 1 && req.CounterCount.Set {
			return updated, "counters_changed", payload["counter_count"], nil
		}
		payload["fields"] = changed
		return updated, "queue_updated", payload, nil
	})
}

func (s *Service) setCounterCount(ctx context.Context, q repo.Querier, userID uuid.UUID, queueID int64, to int32) (int32, error) {
	if err := queuecmd.Require(ctx, q, queueID, userID, access.CounterManage); err != nil {
		return 0, err
	}
	counts, err := q.CountCounters(ctx, queueID)
	if err != nil {
		return 0, fmt.Errorf("count counters: %w", err)
	}
	from := counts.Active
	switch {
	case to > from:
		for range to - from {
			if _, err := counter.Add(ctx, q, queueID, ""); err != nil {
				return 0, err
			}
		}
	case to < from:
		busy, err := q.CountBusyCountersFrom(ctx, repo.CountBusyCountersFromParams{QueueID: queueID, Keep: to})
		if err != nil {
			return 0, fmt.Errorf("count busy counters: %w", err)
		}
		if busy > 0 {
			return 0, errCounterBusy
		}
		if err := q.UnassignCountersFrom(ctx, repo.UnassignCountersFromParams{QueueID: queueID, Keep: to}); err != nil {
			return 0, fmt.Errorf("unassign counters: %w", err)
		}
		if err := q.RemoveCountersFrom(ctx, repo.RemoveCountersFromParams{QueueID: queueID, Keep: to}); err != nil {
			return 0, fmt.Errorf("remove counters: %w", err)
		}
	}
	return from, nil
}

func (s *Service) Pause(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return s.transition(ctx, userID, idem, queueID, []access.QueueState{access.QueueOpen}, access.QueuePaused, "queue_paused")
}

func (s *Service) Resume(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return s.transition(ctx, userID, idem, queueID, []access.QueueState{access.QueuePaused}, access.QueueOpen, "queue_resumed")
}

func (s *Service) Reopen(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return s.transition(ctx, userID, idem, queueID, []access.QueueState{access.QueueClosed}, access.QueueOpen, "queue_reopened")
}

func (s *Service) ResetNumbering(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, access.QueueUpdate, func(q repo.Querier, row repo.Queue) (repo.Queue, string, any, error) {
		counts, err := q.CountActiveTickets(ctx, row.ID)
		if err != nil {
			return repo.Queue{}, "", nil, fmt.Errorf("count tickets: %w", err)
		}
		if counts.Active > 0 {
			return repo.Queue{}, "", nil, errNumberingResetBlocked
		}
		if row.NextNumber == 1 {
			return row, unchanged, nil, nil
		}
		updated, err := q.ResetQueueNumbering(ctx, row.ID)
		if err != nil {
			return repo.Queue{}, "", nil, fmt.Errorf("reset numbering: %w", err)
		}
		return updated, "numbering_reset", map[string]any{"numbering_epoch": updated.NumberEpoch, "last_number": row.NextNumber - 1}, nil
	})
}

func (s *Service) Close(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, mode string) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, access.QueueUpdate, func(q repo.Querier, row repo.Queue) (repo.Queue, string, any, error) {
		if row.State != access.QueueOpen && row.State != access.QueuePaused {
			return repo.Queue{}, "", nil, queuecmd.InvalidTransition(row.State)
		}
		var cancelled int64
		if mode == CloseCancelAll {
			n, err := q.CancelActiveTickets(ctx, row.ID)
			if err != nil {
				return repo.Queue{}, "", nil, fmt.Errorf("cancel tickets: %w", err)
			}
			cancelled = n
		}
		updated, err := q.SetQueueState(ctx, repo.SetQueueStateParams{ID: row.ID, State: access.QueueClosed})
		if err != nil {
			return repo.Queue{}, "", nil, fmt.Errorf("close queue: %w", err)
		}
		return updated, "queue_closed", map[string]any{"active_tickets": mode, "cancelled": cancelled}, nil
	})
}

func (s *Service) Delete(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueDelete)
		if err != nil {
			return 0, nil, err
		}
		cancelled, err := q.CancelActiveTickets(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("cancel tickets: %w", err)
		}
		deleted, err := q.SoftDeleteQueue(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("delete queue: %w", err)
		}
		if err := queuecmd.InsertEvent(ctx, q, deleted.ID, deleted.Version, queuecmd.Event{Type: "queue_deleted", Actor: queuecmd.UserActor(userID), Payload: map[string]any{"cancelled": cancelled}}); err != nil {
			return 0, nil, err
		}
		if err := s.planner.Plan(ctx, q, deleted.ID, deleted.Version); err != nil {
			return 0, nil, err
		}
		return http.StatusNoContent, nil, nil
	})
}

func (s *Service) transition(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, from []access.QueueState, to access.QueueState, event string) (queuecmd.Response, error) {
	return s.command(ctx, userID, idem, queueID, access.QueueUpdate, func(q repo.Querier, row repo.Queue) (repo.Queue, string, any, error) {
		allowed := false
		for _, state := range from {
			allowed = allowed || row.State == state
		}
		if !allowed {
			return repo.Queue{}, "", nil, queuecmd.InvalidTransition(row.State)
		}
		updated, err := q.SetQueueState(ctx, repo.SetQueueStateParams{ID: row.ID, State: to})
		if err != nil {
			return repo.Queue{}, "", nil, fmt.Errorf("set queue state: %w", err)
		}
		return updated, event, nil, nil
	})
}

const unchanged = ""

type commandFunc func(q repo.Querier, row repo.Queue) (updated repo.Queue, event string, payload any, err error)

func (s *Service) command(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, permission access.Permission, fn commandFunc) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.store, queuecmd.UserScope(userID), idem, func(q repo.Querier) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, permission)
		if err != nil {
			return 0, nil, err
		}
		updated, event, payload, err := fn(q, row)
		if err != nil {
			return 0, nil, err
		}
		if event != unchanged {
			if err := queuecmd.InsertEvent(ctx, q, updated.ID, updated.Version, queuecmd.Event{Type: event, Actor: queuecmd.UserActor(userID), Payload: payload}); err != nil {
				return 0, nil, err
			}
			if err := s.planner.Plan(ctx, q, updated.ID, updated.Version); err != nil {
				return 0, nil, err
			}
		}
		role, err := q.GetMemberRole(ctx, repo.GetMemberRoleParams{QueueID: updated.ID, UserID: userID})
		if err != nil {
			return 0, nil, fmt.Errorf("get member role: %w", err)
		}
		view, err := s.view(ctx, q, updated, role)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, view, nil
	})
}

func (s *Service) view(ctx context.Context, q repo.Querier, row repo.Queue, role access.QueueRole) (View, error) {
	return NewView(ctx, q, s.appURL, row, role)
}

func NewView(ctx context.Context, q repo.Querier, appURL string, row repo.Queue, role access.QueueRole) (View, error) {
	perms, err := q.ListRolePermissions(ctx, role)
	if err != nil {
		return View{}, fmt.Errorf("list permissions: %w", err)
	}
	counters, err := q.CountCounters(ctx, row.ID)
	if err != nil {
		return View{}, fmt.Errorf("count counters: %w", err)
	}
	v := View{
		ID:                 row.ID,
		Slug:               row.Slug,
		JoinURL:            joinURL(appURL, row.Slug),
		Name:               row.Name,
		State:              row.State,
		NearFrontThreshold: row.NearFrontThreshold,
		DefaultServiceMin:  row.DefaultServiceMin,
		TimeZone:           row.TimeZone,
		ShowFullPhone:      true,
		NumberFormat:       ticketfmt.New(row.NumberPrefix, row.NumberDigits),
		CounterCount:       counters.Active,
		PublicNames:        row.PublicNames,
		TVView:             row.TvView,
		WaitDisplay:        row.WaitDisplay,
		JoinAccess:         row.JoinAccess,
		NumberingEpoch:     row.NumberEpoch,
		NextNumber:         row.NextNumber,
		Version:            row.Version,
		MyAccess:           myAccess{Role: role, Permissions: perms},
		CreatedAt:          row.CreatedAt.UTC(),
	}
	if row.Description.Valid {
		v.Description = &row.Description.String
	}
	if row.Cap.Valid {
		v.Cap = &row.Cap.Int32
	}
	if row.PhoneCountry.Valid {
		v.PhoneCountry = &row.PhoneCountry.String
	}
	return v, nil
}

var countries = validator.New()

type createInput struct {
	params   repo.CreateQueueParams
	counters int32
}

func normalizeCreate(req createQueueRequest) (createInput, error) {
	in := repo.CreateQueueParams{
		NearFrontThreshold: defaultNearFront,
		DefaultServiceMin:  defaultServiceMin,
		TimeZone:           defaultTimeZone,
		NumberDigits:       ticketfmt.MinDigits,
		PublicNames:        PublicNamesNone,
		TvView:             TVViewCounters,
		WaitDisplay:        WaitDisplayRange,
		JoinAccess:         JoinAccessAnyone,
	}
	counters := int32(1)
	if req.CounterCount != nil {
		counters = *req.CounterCount
	}
	if req.PublicNames != nil {
		in.PublicNames = *req.PublicNames
	}
	if req.TVView != nil {
		in.TvView = *req.TVView
	}
	if req.WaitDisplay != nil {
		in.WaitDisplay = *req.WaitDisplay
	}
	if req.JoinAccess != nil {
		in.JoinAccess = *req.JoinAccess
	}
	var fields []httpx.FieldError
	name, ok := cleanName(req.Name)
	if !ok {
		fields = append(fields, httpx.FieldError{Pointer: "/name", Code: "required", Message: "is required"})
	}
	in.Name = name
	if req.Description != nil {
		in.Description = optionalText(*req.Description)
	}
	if req.Cap != nil {
		in.Cap = pgtype.Int4{Int32: *req.Cap, Valid: true}
	}
	if req.NearFrontThreshold != nil {
		in.NearFrontThreshold = *req.NearFrontThreshold
	}
	if req.DefaultServiceMin != nil {
		in.DefaultServiceMin = *req.DefaultServiceMin
	}
	if req.TimeZone != nil {
		if !validTimeZone(*req.TimeZone) {
			fields = append(fields, timeZoneError())
		}
		in.TimeZone = *req.TimeZone
	}
	if req.PhoneCountry != nil {
		country, ok := cleanCountry(*req.PhoneCountry)
		if !ok {
			fields = append(fields, phoneCountryError())
		}
		in.PhoneCountry = pgtype.Text{String: country, Valid: true}
	}
	if req.NumberFormat != nil {
		fields = append(fields, checkNumberFormat(*req.NumberFormat)...)
		in.NumberPrefix, in.NumberDigits = numberFormatValues(*req.NumberFormat)
	}
	if len(fields) > 0 {
		return createInput{}, queuecmd.ValidationFailed(fields...)
	}
	return createInput{params: in, counters: counters}, nil
}

func checkCap(ctx context.Context, q repo.Querier, row repo.Queue, wanted Field[int32]) error {
	if !wanted.Set || wanted.Null || (row.Cap.Valid && row.Cap.Int32 == wanted.Value) {
		return nil
	}
	lim, err := limits.ForQueue(ctx, q, row.ID)
	if err != nil {
		return err
	}
	if wanted.Value > lim.ActiveTicketsPerQueue {
		return capTooBig(lim.ActiveTicketsPerQueue)
	}
	return nil
}

func capTooBig(limit int32) error {
	return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/cap", Code: "out_of_range", Message: fmt.Sprintf("must be between 1 and %d", limit)})
}

func checkCounterCount(n, limit int32) error {
	if n <= limit {
		return nil
	}
	return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/counter_count", Code: "out_of_range", Message: fmt.Sprintf("must be between 1 and %d", limit)})
}

func checkPatch(req updateQueueRequest) error {
	var fields []httpx.FieldError
	set := 0
	notNull := func(pointer string, f bool, null bool) {
		if f {
			set++
		}
		if null {
			fields = append(fields, httpx.FieldError{Pointer: pointer, Code: "not_allowed", Message: "cannot be null"})
		}
	}
	notNull("/name", req.Name.Set, req.Name.Null)
	notNull("/near_front_threshold", req.NearFrontThreshold.Set, req.NearFrontThreshold.Null)
	notNull("/default_service_min", req.DefaultServiceMin.Set, req.DefaultServiceMin.Null)
	notNull("/time_zone", req.TimeZone.Set, req.TimeZone.Null)
	notNull("/show_full_phone", req.ShowFullPhone.Set, req.ShowFullPhone.Null)
	notNull("/number_format", req.NumberFormat.set, req.NumberFormat.null)
	notNull("/counter_count", req.CounterCount.Set, req.CounterCount.Null)
	notNull("/public_names", req.PublicNames.Set, req.PublicNames.Null)
	notNull("/tv_view", req.TVView.Set, req.TVView.Null)
	notNull("/wait_display", req.WaitDisplay.Set, req.WaitDisplay.Null)
	notNull("/join_access", req.JoinAccess.Set, req.JoinAccess.Null)
	if req.Description.Set {
		set++
	}
	if req.Cap.Set {
		set++
	}
	if req.PhoneCountry.Set {
		set++
	}
	if set == 0 {
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "", Code: "no_fields", Message: "send at least one field to change"})
	}
	if req.Name.Set && !req.Name.Null {
		if _, ok := cleanName(req.Name.Value); !ok {
			fields = append(fields, httpx.FieldError{Pointer: "/name", Code: "required", Message: "is required"})
		} else if utf8.RuneCountInString(strings.TrimSpace(req.Name.Value)) > 80 {
			fields = append(fields, httpx.FieldError{Pointer: "/name", Code: "too_long", Message: "must be at most 80 characters"})
		}
	}
	if req.Description.Set && !req.Description.Null && utf8.RuneCountInString(req.Description.Value) > 500 {
		fields = append(fields, httpx.FieldError{Pointer: "/description", Code: "too_long", Message: "must be at most 500 characters"})
	}
	rangeCheck := func(pointer string, f Field[int32], lo, hi int32) {
		if f.Set && !f.Null && (f.Value < lo || f.Value > hi) {
			fields = append(fields, httpx.FieldError{Pointer: pointer, Code: "out_of_range", Message: fmt.Sprintf("must be between %d and %d", lo, hi)})
		}
	}
	if req.Cap.Set && !req.Cap.Null && req.Cap.Value < 1 {
		fields = append(fields, httpx.FieldError{Pointer: "/cap", Code: "out_of_range", Message: "must be at least 1"})
	}
	rangeCheck("/near_front_threshold", req.NearFrontThreshold, 1, 20)
	rangeCheck("/default_service_min", req.DefaultServiceMin, 1, 240)
	if req.CounterCount.Set && !req.CounterCount.Null && req.CounterCount.Value < 1 {
		fields = append(fields, httpx.FieldError{Pointer: "/counter_count", Code: "out_of_range", Message: "must be at least 1"})
	}
	if req.PublicNames.Set && !req.PublicNames.Null && req.PublicNames.Value != PublicNamesNone && req.PublicNames.Value != PublicNamesFirst {
		fields = append(fields, httpx.FieldError{Pointer: "/public_names", Code: "not_allowed", Message: "must be none or first_name"})
	}
	if req.TVView.Set && !req.TVView.Null && req.TVView.Value != TVViewCounters && req.TVView.Value != TVViewList {
		fields = append(fields, httpx.FieldError{Pointer: "/tv_view", Code: "not_allowed", Message: "must be counters or list"})
	}
	if req.WaitDisplay.Set && !req.WaitDisplay.Null && req.WaitDisplay.Value != WaitDisplayRange && req.WaitDisplay.Value != WaitDisplaySingle {
		fields = append(fields, httpx.FieldError{Pointer: "/wait_display", Code: "not_allowed", Message: "must be range or single"})
	}
	if req.JoinAccess.Set && !req.JoinAccess.Null && req.JoinAccess.Value != JoinAccessAnyone && req.JoinAccess.Value != JoinAccessSignedIn {
		fields = append(fields, httpx.FieldError{Pointer: "/join_access", Code: "not_allowed", Message: "must be anyone or signed_in"})
	}
	if req.TimeZone.Set && !req.TimeZone.Null && !validTimeZone(req.TimeZone.Value) {
		fields = append(fields, timeZoneError())
	}
	if req.PhoneCountry.Set && !req.PhoneCountry.Null {
		if _, ok := cleanCountry(req.PhoneCountry.Value); !ok {
			fields = append(fields, phoneCountryError())
		}
	}
	if req.NumberFormat.set && !req.NumberFormat.null {
		fields = append(fields, checkNumberFormat(req.NumberFormat)...)
	}
	if len(fields) > 0 {
		return queuecmd.ValidationFailed(fields...)
	}
	return nil
}

func checkNumberFormat(in numberFormatInput) []httpx.FieldError {
	var fields []httpx.FieldError
	switch {
	case in.Prefix == nil:
		fields = append(fields, httpx.FieldError{Pointer: "/number_format/prefix", Code: "required", Message: "is required"})
	case len(*in.Prefix) > ticketfmt.MaxPrefixLen:
		fields = append(fields, httpx.FieldError{Pointer: "/number_format/prefix", Code: "too_long", Message: fmt.Sprintf("must be at most %d characters", ticketfmt.MaxPrefixLen)})
	case !alphanumeric(*in.Prefix):
		fields = append(fields, httpx.FieldError{Pointer: "/number_format/prefix", Code: "invalid_format", Message: "must contain only letters A to Z and digits"})
	}
	switch {
	case in.Digits == nil:
		fields = append(fields, httpx.FieldError{Pointer: "/number_format/digits", Code: "required", Message: "is required"})
	case *in.Digits < ticketfmt.MinDigits || *in.Digits > ticketfmt.MaxDigits:
		fields = append(fields, httpx.FieldError{Pointer: "/number_format/digits", Code: "out_of_range", Message: fmt.Sprintf("must be between %d and %d", ticketfmt.MinDigits, ticketfmt.MaxDigits)})
	}
	return fields
}

func numberFormatValues(in numberFormatInput) (string, int16) {
	var prefix string
	digits := int16(ticketfmt.MinDigits)
	if in.Prefix != nil {
		prefix = strings.ToUpper(*in.Prefix)
	}
	if in.Digits != nil && *in.Digits >= ticketfmt.MinDigits && *in.Digits <= ticketfmt.MaxDigits {
		digits = int16(*in.Digits)
	}
	return prefix, digits
}

func alphanumeric(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

func changesSettings(req updateQueueRequest) bool {
	return req.Name.Set || req.Description.Set || req.Cap.Set || req.NearFrontThreshold.Set || req.DefaultServiceMin.Set || req.TimeZone.Set || req.NumberFormat.set || req.CounterCount.Set || req.PublicNames.Set || req.TVView.Set || req.WaitDisplay.Set || req.JoinAccess.Set || req.PhoneCountry.Set
}

func applyPatch(row repo.Queue, req updateQueueRequest) (repo.UpdateQueueSettingsParams, []string) {
	p := repo.UpdateQueueSettingsParams{
		ID:                 row.ID,
		Name:               row.Name,
		Description:        row.Description,
		Cap:                row.Cap,
		NearFrontThreshold: row.NearFrontThreshold,
		DefaultServiceMin:  row.DefaultServiceMin,
		TimeZone:           row.TimeZone,
		NumberPrefix:       row.NumberPrefix,
		NumberDigits:       row.NumberDigits,
		PublicNames:        row.PublicNames,
		TvView:             row.TvView,
		WaitDisplay:        row.WaitDisplay,
		JoinAccess:         row.JoinAccess,
		PhoneCountry:       row.PhoneCountry,
	}
	changed := []string{}
	if req.Name.Set {
		p.Name, _ = cleanName(req.Name.Value)
		changed = append(changed, "name")
	}
	if req.Description.Set {
		p.Description = pgtype.Text{}
		if !req.Description.Null {
			p.Description = optionalText(req.Description.Value)
		}
		changed = append(changed, "description")
	}
	if req.Cap.Set {
		p.Cap = pgtype.Int4{Int32: req.Cap.Value, Valid: !req.Cap.Null}
		changed = append(changed, "cap")
	}
	if req.NearFrontThreshold.Set {
		p.NearFrontThreshold = req.NearFrontThreshold.Value
		changed = append(changed, "near_front_threshold")
	}
	if req.DefaultServiceMin.Set {
		p.DefaultServiceMin = req.DefaultServiceMin.Value
		changed = append(changed, "default_service_min")
	}
	if req.TimeZone.Set {
		p.TimeZone = req.TimeZone.Value
		changed = append(changed, "time_zone")
	}
	if req.NumberFormat.set {
		p.NumberPrefix, p.NumberDigits = numberFormatValues(req.NumberFormat)
		changed = append(changed, "number_format")
	}
	if req.CounterCount.Set {
		changed = append(changed, "counter_count")
	}
	if req.PublicNames.Set {
		p.PublicNames = req.PublicNames.Value
		changed = append(changed, "public_names")
	}
	if req.TVView.Set {
		p.TvView = req.TVView.Value
		changed = append(changed, "tv_view")
	}
	if req.WaitDisplay.Set {
		p.WaitDisplay = req.WaitDisplay.Value
		changed = append(changed, "wait_display")
	}
	if req.JoinAccess.Set {
		p.JoinAccess = req.JoinAccess.Value
		changed = append(changed, "join_access")
	}
	if req.PhoneCountry.Set {
		p.PhoneCountry = pgtype.Text{}
		if !req.PhoneCountry.Null {
			country, _ := cleanCountry(req.PhoneCountry.Value)
			p.PhoneCountry = pgtype.Text{String: country, Valid: true}
		}
		changed = append(changed, "phone_country")
	}
	return p, changed
}

func cleanName(name string) (string, bool) {
	name = strings.TrimSpace(name)
	return name, name != ""
}

func optionalText(s string) pgtype.Text {
	s = strings.TrimSpace(s)
	return pgtype.Text{String: s, Valid: s != ""}
}

func validTimeZone(tz string) bool {
	if tz == "" || tz == "Local" || len(tz) > 64 {
		return false
	}
	_, err := time.LoadLocation(tz)
	return err == nil
}

func timeZoneError() httpx.FieldError {
	return httpx.FieldError{Pointer: "/time_zone", Code: "invalid_format", Message: "must be an IANA time zone such as Asia/Dhaka"}
}

func cleanCountry(code string) (string, bool) {
	code = strings.ToUpper(code)
	return code, countries.Var(code, "len=2,iso3166_1_alpha2") == nil
}

func phoneCountryError() httpx.FieldError {
	return httpx.FieldError{Pointer: "/phone_country", Code: "invalid_format", Message: "must be a two-letter country code such as BD"}
}

func newSlug() (string, error) {
	b := make([]byte, slugLength)
	n := big.NewInt(int64(len(slugAlphabet)))
	for i := range b {
		k, err := rand.Int(rand.Reader, n)
		if err != nil {
			return "", fmt.Errorf("generate slug: %w", err)
		}
		b[i] = slugAlphabet[k.Int64()]
	}
	return string(b), nil
}

func encodeCursor(id int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte("q" + strconv.FormatInt(id, 10)))
}

func decodeCursor(c string) (int64, bool) {
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil || len(b) < 2 || b[0] != 'q' {
		return 0, false
	}
	id, err := strconv.ParseInt(string(b[1:]), 10, 64)
	return id, err == nil && id > 0
}

func joinURL(appURL, slug string) string {
	return appURL + "/q/" + slug
}

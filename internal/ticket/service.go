package ticket

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/limits"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	maxDisplayName = 40
	orderKeyStep   = 1024
)

type Service struct {
	store   postgresql.Store
	appURL  string
	secret  []byte
	now     func() time.Time
	webPush bool
	planner Planner
}

func NewService(store postgresql.Store, appURL string, secret []byte) *Service {
	return &Service{store: store, appURL: strings.TrimRight(appURL, "/"), secret: secret, now: time.Now, planner: noPlanner{}}
}

func (s *Service) PublicQueue(ctx context.Context, slug string) (publicQueue, error) {
	var view publicQueue
	err := s.store.InSnapshot(ctx, func(q repo.Querier) error {
		row, err := s.queueBySlug(ctx, q, slug)
		if err != nil {
			return err
		}
		counts, err := q.CountActiveTickets(ctx, row.ID)
		if err != nil {
			return fmt.Errorf("count tickets: %w", err)
		}
		lim, err := limits.ForQueue(ctx, q, row.ID)
		if err != nil {
			return err
		}
		p, err := s.pace(ctx, q, row)
		if err != nil {
			return err
		}
		chans, err := s.queueChannels(ctx, q, row)
		if err != nil {
			return err
		}
		rail, err := s.railNumbers(ctx, q, row)
		if err != nil {
			return err
		}
		view = publicQueue{
			Version:         row.Version,
			Slug:            row.Slug,
			Name:            row.Name,
			State:           row.State,
			WaitingCount:    counts.Waiting,
			ServingNumber:   rail.serving,
			ServingNumbers:  rail.inService,
			FrontNumbers:    rail.front,
			Counters:        rail.counters,
			NextNumber:      row.NextNumber,
			NumberFormat:    ticketfmt.New(row.NumberPrefix, row.NumberDigits),
			Channels:        chans,
			PhoneVisibility: phoneFull,
			TVView:          row.TvView,
			WaitDisplay:     row.WaitDisplay,
			JoinAccess:      row.JoinAccess,
		}
		if row.Description.Valid {
			view.Description = &row.Description.String
		}
		if reason := blockedReason(row, counts.Active, lim.ActiveTicketsPerQueue); reason != "" {
			view.BlockedReason = &reason
		}
		view.AcceptsJoins = view.BlockedReason == nil
		view.EWT = ewt{Status: ewtNone}
		if row.State != access.QueueClosed {
			view.EWT = estimate(row.State == access.QueuePaused, counts.Waiting, counts.Waiting, p)
		}
		return nil
	})
	return view, err
}

func (s *Service) Join(ctx context.Context, slug string, idem queuecmd.Idempotency, name string, acct *account) (queuecmd.Response, string, error) {
	if acct != nil {
		idem.RequestHash = acct.requestHash(idem.RequestHash)
	}
	row, err := s.queueBySlug(ctx, s.store.Queries(), slug)
	if err != nil {
		return queuecmd.Response{}, "", err
	}
	token := deriveToken(s.secret, row.ID, idem.Key)
	hash := hashToken(token)
	scope := fmt.Sprintf("join:%d", row.ID)
	resp, err := queuecmd.RunUnstored(ctx, s.store, scope, idem,
		func(q repo.Querier) (int, any, error) {
			return s.join(ctx, q, row.ID, name, idem.Key, token, hash, acct)
		},
		func(q repo.Querier) (int, any, error) {
			return s.replayJoin(ctx, q, slug, token, hash)
		},
	)
	if err != nil {
		return queuecmd.Response{}, "", err
	}
	return resp, token, nil
}

func (s *Service) join(ctx context.Context, q repo.Querier, queueID int64, name string, key uuid.UUID, token string, hash []byte, acct *account) (int, any, error) {
	row, err := q.LockQueueForJoin(ctx, queueID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, errQueueDeleted
	}
	if err != nil {
		return 0, nil, fmt.Errorf("lock queue: %w", err)
	}
	if row.DeletedAt != nil {
		return 0, nil, errQueueDeleted
	}
	if err := checkNoActiveTicket(ctx, q, row.ID, acct); err != nil {
		return 0, nil, err
	}
	switch row.State {
	case access.QueuePaused:
		return 0, nil, errQueuePaused
	case access.QueueClosed:
		return 0, nil, errQueueClosed
	}
	if acct == nil && row.JoinAccess == queue.JoinAccessSignedIn {
		return 0, nil, errSignInRequired
	}
	updated, t, err := s.addTicket(ctx, q, row, newTicket{
		Name:    name,
		Hash:    hash,
		Key:     key,
		UserID:  acct.userID(),
		Actor:   queuecmd.JoinerActor(),
		Payload: map[string]any{},
	})
	if err != nil {
		return 0, nil, err
	}
	resp, err := s.joinResponse(ctx, q, updated, t, token)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusCreated, resp, nil
}

func (s *Service) replayJoin(ctx context.Context, q repo.Querier, slug, token string, hash []byte) (int, any, error) {
	row, err := s.queueBySlug(ctx, q, slug)
	if err != nil {
		return 0, nil, err
	}
	t, err := q.GetTicketByTokenHash(ctx, hash)
	if err != nil {
		return 0, nil, fmt.Errorf("find joined ticket: %w", err)
	}
	resp, err := s.joinResponse(ctx, q, row, t, token)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, resp, nil
}

func (s *Service) joinResponse(ctx context.Context, q repo.Querier, row repo.Queue, t repo.Ticket, token string) (joinResponse, error) {
	view, err := s.joinerView(ctx, q, row, t)
	if err != nil {
		return joinResponse{}, err
	}
	return joinResponse{
		Token:      token,
		StatusURL:  s.statusURL(token),
		Version:    view.Version,
		ServerTime: view.ServerTime,
		Ticket:     view.Ticket,
		Queue:      view.Queue,
	}, nil
}

func (s *Service) statusURL(token string) string {
	return s.appURL + "/t/" + token
}

type newTicket struct {
	Name    string
	Phone   string
	Hash    []byte
	Key     uuid.UUID
	UserID  *uuid.UUID
	AddedBy *uuid.UUID
	Actor   queuecmd.Actor
	Payload map[string]any
}

func (s *Service) addTicket(ctx context.Context, q repo.Querier, row repo.Queue, in newTicket) (repo.Queue, repo.Ticket, error) {
	counts, err := q.CountActiveTickets(ctx, row.ID)
	if err != nil {
		return repo.Queue{}, repo.Ticket{}, fmt.Errorf("count tickets: %w", err)
	}
	lim, err := limits.ForQueue(ctx, q, row.ID)
	if err != nil {
		return repo.Queue{}, repo.Ticket{}, err
	}
	if isFull(row, counts.Active, lim.ActiveTicketsPerQueue) {
		return repo.Queue{}, repo.Ticket{}, errQueueFull
	}
	updated, err := q.TakeTicketNumber(ctx, row.ID)
	if err != nil {
		return repo.Queue{}, repo.Ticket{}, fmt.Errorf("take ticket number: %w", err)
	}
	last, err := q.MaxWaitingOrderKey(ctx, row.ID)
	if err != nil {
		return repo.Queue{}, repo.Ticket{}, fmt.Errorf("find last order key: %w", err)
	}
	t, err := q.InsertTicket(ctx, repo.InsertTicketParams{
		QueueID:     row.ID,
		NumberEpoch: updated.NumberEpoch,
		Number:      updated.NextNumber - 1,
		DisplayName: in.Name,
		TokenHash:   in.Hash,
		OrderKey:    last + orderKeyStep,
		UserID:      in.UserID,
		AddedBy:     in.AddedBy,
		Phone:       pgtype.Text{String: in.Phone, Valid: in.Phone != ""},
		TokenKey:    &in.Key,
	})
	if queuecmd.IsUniqueViolation(err, "ticket_user_active_key") {
		return repo.Queue{}, repo.Ticket{}, alreadyInQueue("")
	}
	if queuecmd.IsUniqueViolation(err, "ticket_token_hash_key") {
		return repo.Queue{}, repo.Ticket{}, queuecmd.ErrKeyReused
	}
	if err != nil {
		return repo.Queue{}, repo.Ticket{}, fmt.Errorf("insert ticket: %w", err)
	}
	payload := map[string]any{"number": t.Number}
	for k, v := range in.Payload {
		payload[k] = v
	}
	if err := queuecmd.InsertEvent(ctx, q, updated.ID, updated.Version, queuecmd.Event{
		Type:     "ticket_joined",
		Actor:    in.Actor,
		TicketID: &t.ID,
		Payload:  payload,
	}); err != nil {
		return repo.Queue{}, repo.Ticket{}, err
	}
	if err := s.planner.Plan(ctx, q, updated.ID, updated.Version); err != nil {
		return repo.Queue{}, repo.Ticket{}, err
	}
	return updated, t, nil
}

func (s *Service) ticketInfo(ctx context.Context, q repo.Querier, row repo.Queue, t repo.Ticket) (joinerTicketInfo, error) {
	if t.State != stateWaiting {
		return infoOf(row, t, 0, pace{}), nil
	}
	ahead, err := q.CountWaitingAhead(ctx, repo.CountWaitingAheadParams{QueueID: t.QueueID, OrderKey: t.OrderKey})
	if err != nil {
		return joinerTicketInfo{}, fmt.Errorf("count people ahead: %w", err)
	}
	p, err := s.pace(ctx, q, row)
	if err != nil {
		return joinerTicketInfo{}, err
	}
	return infoOf(row, t, ahead, p), nil
}

func infoOf(row repo.Queue, t repo.Ticket, ahead int32, p pace) joinerTicketInfo {
	info := joinerTicketInfo{
		Ref:             ticketRef(t.TokenHash),
		Number:          t.Number,
		State:           t.State,
		EWT:             ewt{Status: ewtNone},
		JoinedAt:        t.JoinedAt.UTC(),
		CalledAt:        utc(t.CalledAt),
		EndedAt:         utc(t.EndedAt),
		NotificationsOn: t.NotificationsOn,
		HasPhone:        t.Phone.Valid,
		counterID:       t.CounterID.Int64,
	}
	switch t.State {
	case stateCalled, stateServing:
		zero := int32(0)
		info.PeopleAhead = &zero
	case stateWaiting:
		position := ahead + 1
		info.PeopleAhead, info.Position = &ahead, &position
		info.EWT = ticketWait(row, ahead, p)
	}
	return info
}

func ticketWait(row repo.Queue, ahead int32, p pace) ewt {
	return estimate(row.State == access.QueuePaused, ahead+1, ahead, p)
}

func (s *Service) pace(ctx context.Context, q repo.Querier, row repo.Queue) (pace, error) {
	rows, err := q.ListEstimatorEvents(ctx, repo.ListEstimatorEventsParams{QueueID: row.ID, Calls: estimatorCalls})
	if err != nil {
		return pace{}, fmt.Errorf("list estimator events: %w", err)
	}
	events := make([]estimatorEvent, len(rows))
	for i, r := range rows {
		events[i] = estimatorEvent{Type: r.Type, At: r.At, Counter: r.CounterID}
		if r.JoinedAt != nil {
			events[i].JoinedAt = *r.JoinedAt
		}
	}
	counts, err := q.CountCounters(ctx, row.ID)
	if err != nil {
		return pace{}, fmt.Errorf("count counters: %w", err)
	}
	waitingSince, err := q.OldestWaitingJoin(ctx, row.ID)
	if err != nil {
		return pace{}, fmt.Errorf("get oldest waiting join: %w", err)
	}
	return paceOf(events, s.now(), row.DefaultServiceMin, counts.Open, counts.Staffed, waitingSince), nil
}

func (s *Service) queueBySlug(ctx context.Context, q repo.Querier, slug string) (repo.Queue, error) {
	row, err := q.GetQueueBySlug(ctx, slug)
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.Queue{}, queuecmd.ErrNotFound
	}
	if err != nil {
		return repo.Queue{}, fmt.Errorf("get queue: %w", err)
	}
	if row.DeletedAt != nil {
		return repo.Queue{}, errQueueDeleted
	}
	return row, nil
}

func checkJoin(req joinRequest, acct *account) (string, error) {
	name := strings.TrimSpace(req.DisplayName)
	if name == "" && acct != nil {
		name = acct.defaultName()
	}
	if err := checkDisplayName(name); err != nil {
		return "", err
	}
	if req.Phone != nil && strings.TrimSpace(*req.Phone) != "" {
		return "", errSMSDisabled
	}
	return name, nil
}

func checkDisplayName(name string) error {
	switch n := utf8.RuneCountInString(name); {
	case n == 0:
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/display_name", Code: "required", Message: "is required"})
	case n > maxDisplayName:
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/display_name", Code: "too_long", Message: "must be at most 40 characters"})
	}
	return nil
}

func blockedReason(row repo.Queue, active, limit int32) string {
	switch {
	case row.State == access.QueuePaused:
		return blockedPaused
	case row.State == access.QueueClosed:
		return blockedClosed
	case isFull(row, active, limit):
		return blockedFull
	}
	return ""
}

func isFull(row repo.Queue, active, limit int32) bool {
	return active >= limit || (row.Cap.Valid && active >= row.Cap.Int32)
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

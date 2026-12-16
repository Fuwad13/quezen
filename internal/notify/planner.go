package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	TriggerJoined      = "joined"
	TriggerNearFront   = "near_front"
	TriggerCalled      = "called"
	TriggerQueueStatus = "queue_status"
	TriggerEnded       = "ended"

	EndedDelay = 11 * time.Second
)

type Planner struct {
	webPush bool
}

func NewPlanner(webPush bool) *Planner {
	return &Planner{webPush: webPush}
}

type job struct {
	eventID       int64
	trigger       string
	discriminator string
	delay         time.Duration
	params        map[string]any
	ticketIDs     []int64
}

func (p *Planner) Plan(ctx context.Context, q *repo.Queries, queueID, version int64) error {
	ev, err := q.GetPlanEvent(ctx, repo.GetPlanEventParams{QueueID: queueID, Version: version})
	if err != nil {
		return fmt.Errorf("get planned event: %w", err)
	}
	if err := p.planEvent(ctx, q, queueID, version, ev); err != nil {
		return err
	}
	return p.armNearFront(ctx, q, queueID, ev.ID)
}

func (p *Planner) PlanJoined(ctx context.Context, q *repo.Queries, ticketID int64, peopleAhead int32, ewtMinutes *int32) error {
	eventID, err := q.GetJoinedEventID(ctx, pgtype.Int8{Int64: ticketID, Valid: true})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get joined event: %w", err)
	}
	return p.insert(ctx, q, job{
		eventID:       eventID,
		trigger:       TriggerJoined,
		discriminator: "0",
		params:        map[string]any{"people_ahead": peopleAhead, "ewt_minutes": ewtMinutes},
		ticketIDs:     []int64{ticketID},
	})
}

func (p *Planner) planEvent(ctx context.Context, q *repo.Queries, queueID, version int64, ev repo.GetPlanEventRow) error {
	at := strconv.FormatInt(version, 10)
	switch ev.Type {
	case "ticket_joined":
		return quiet(ctx, q, ev.TicketID)
	case "action_undone":
		var payload struct {
			UndoneVersion int64 `json:"undone_version"`
		}
		if err := json.Unmarshal(ev.Payload, &payload); err != nil {
			return fmt.Errorf("decode undo payload: %w", err)
		}
		if _, err := q.CancelPendingTicketJobs(ctx, repo.CancelPendingTicketJobsParams{QueueID: queueID, UndoneVersion: payload.UndoneVersion, TicketID: ev.TicketID.Int64}); err != nil {
			return fmt.Errorf("cancel undone jobs: %w", err)
		}
		return quiet(ctx, q, ev.TicketID)
	case "ticket_called":
		t, err := q.GetPlanTicket(ctx, ev.TicketID.Int64)
		if err != nil {
			return fmt.Errorf("get called ticket: %w", err)
		}
		var calledAt *string
		if t.CalledAt != nil {
			s := t.CalledAt.UTC().Format(time.RFC3339)
			calledAt = &s
		}
		return p.insert(ctx, q, job{eventID: ev.ID, trigger: TriggerCalled, discriminator: at, params: map[string]any{"called_at": calledAt}, ticketIDs: []int64{t.ID}})
	case "ticket_skipped", "ticket_removed":
		t, err := q.GetPlanTicket(ctx, ev.TicketID.Int64)
		if err != nil {
			return fmt.Errorf("get ended ticket: %w", err)
		}
		return p.insert(ctx, q, job{eventID: ev.ID, trigger: TriggerEnded, discriminator: at, delay: EndedDelay, params: map[string]any{"end_state": t.State, "queue_deleted": false}, ticketIDs: []int64{t.ID}})
	case "queue_paused", "queue_resumed":
		state := access.QueueOpen
		if ev.Type == "queue_paused" {
			state = access.QueuePaused
		}
		ids, err := q.ListWaitingTicketIDs(ctx, queueID)
		if err != nil {
			return fmt.Errorf("list waiting tickets: %w", err)
		}
		return p.insert(ctx, q, job{eventID: ev.ID, trigger: TriggerQueueStatus, discriminator: at, params: map[string]any{"queue_state": state}, ticketIDs: ids})
	case "queue_closed", "queue_deleted":
		ids, err := q.ListCancelledNowTicketIDs(ctx, queueID)
		if err != nil {
			return fmt.Errorf("list cancelled tickets: %w", err)
		}
		return p.insert(ctx, q, job{eventID: ev.ID, trigger: TriggerEnded, discriminator: at, params: map[string]any{"end_state": "cancelled", "queue_deleted": ev.Type == "queue_deleted"}, ticketIDs: ids})
	}
	return nil
}

func quiet(ctx context.Context, q *repo.Queries, ticketID pgtype.Int8) error {
	if !ticketID.Valid {
		return nil
	}
	if err := q.SetNearFrontQuietly(ctx, ticketID.Int64); err != nil {
		return fmt.Errorf("set near front quietly: %w", err)
	}
	return nil
}

func (p *Planner) armNearFront(ctx context.Context, q *repo.Queries, queueID, eventID int64) error {
	crossed, err := q.ArmNearFront(ctx, queueID)
	if err != nil {
		return fmt.Errorf("arm near front: %w", err)
	}
	for _, c := range crossed {
		if err := p.insert(ctx, q, job{
			eventID:       eventID,
			trigger:       TriggerNearFront,
			discriminator: strconv.Itoa(int(c.NearFrontCrossings)),
			params:        map[string]any{"people_ahead": c.PeopleAhead, "crossing": c.NearFrontCrossings},
			ticketIDs:     []int64{c.ID},
		}); err != nil {
			return err
		}
	}
	return nil
}

func (p *Planner) insert(ctx context.Context, q *repo.Queries, j job) error {
	if !p.webPush || len(j.ticketIDs) == 0 {
		return nil
	}
	params, err := json.Marshal(j.params)
	if err != nil {
		return fmt.Errorf("encode job params: %w", err)
	}
	if _, err := q.InsertNotificationJobs(ctx, repo.InsertNotificationJobsParams{
		EventID:       j.eventID,
		Trigger:       j.trigger,
		Params:        params,
		Discriminator: j.discriminator,
		DelaySeconds:  int32(j.delay / time.Second),
		TicketIds:     j.ticketIDs,
		WebPush:       p.webPush,
	}); err != nil {
		return fmt.Errorf("insert %s jobs: %w", j.trigger, err)
	}
	return nil
}

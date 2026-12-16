package queuecmd

import (
	"context"
	"encoding/json"
	"fmt"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

type Actor struct {
	kind   string
	userID *uuid.UUID
}

func UserActor(userID uuid.UUID) Actor {
	return Actor{kind: "user", userID: &userID}
}

func JoinerActor() Actor {
	return Actor{kind: "joiner"}
}

func SystemActor() Actor {
	return Actor{kind: "system"}
}

type Event struct {
	Type     string
	Actor    Actor
	TicketID *int64
	Payload  any
}

func InsertEvent(ctx context.Context, q *repo.Queries, queueID, version int64, e Event) error {
	if e.Actor.kind == "" {
		return fmt.Errorf("insert queue event %s: no actor", e.Type)
	}
	payload := e.Payload
	if payload == nil {
		payload = map[string]any{}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode event payload: %w", err)
	}
	params := repo.InsertQueueEventParams{
		QueueID:     queueID,
		Version:     version,
		Type:        e.Type,
		ActorType:   e.Actor.kind,
		ActorUserID: e.Actor.userID,
		Payload:     body,
	}
	if e.TicketID != nil {
		params.TicketID = pgtype.Int8{Int64: *e.TicketID, Valid: true}
	}
	if err := q.InsertQueueEvent(ctx, params); err != nil {
		return fmt.Errorf("insert queue event: %w", err)
	}
	if err := q.NotifyQueueChanged(ctx, repo.NotifyQueueChangedParams{QueueID: queueID, Version: version}); err != nil {
		return fmt.Errorf("notify queue changed: %w", err)
	}
	return nil
}

package limits

import (
	"context"
	"fmt"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

const (
	countersPerQueue           = 5
	membersPerQueue            = 20
	pendingInvitationsPerQueue = 20
)

type Limits struct {
	QueuesPerHost              int32
	ActiveTicketsPerQueue      int32
	CountersPerQueue           int32
	MembersPerQueue            int32
	PendingInvitationsPerQueue int32
}

type Reader interface {
	GetInstanceLimits(ctx context.Context) (repo.GetInstanceLimitsRow, error)
}

func Default(ctx context.Context, q Reader) (Limits, error) {
	row, err := q.GetInstanceLimits(ctx)
	if err != nil {
		return Limits{}, fmt.Errorf("get limits: %w", err)
	}
	return Limits{
		QueuesPerHost:              row.QueuesPerHost,
		ActiveTicketsPerQueue:      row.ActiveTicketsPerQueue,
		CountersPerQueue:           countersPerQueue,
		MembersPerQueue:            membersPerQueue,
		PendingInvitationsPerQueue: pendingInvitationsPerQueue,
	}, nil
}

func ForHost(ctx context.Context, q Reader, _ uuid.UUID) (Limits, error) {
	return Default(ctx, q)
}

func ForQueue(ctx context.Context, q Reader, _ int64) (Limits, error) {
	return Default(ctx, q)
}

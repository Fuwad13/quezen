package ticket

import (
	"context"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
)

type Planner interface {
	Plan(ctx context.Context, q repo.Querier, queueID, version int64) error
	PlanJoined(ctx context.Context, q repo.Querier, ticketID int64, peopleAhead int32, ewtMinutes *int32) error
}

type noPlanner struct{}

func (noPlanner) Plan(context.Context, repo.Querier, int64, int64) error { return nil }

func (noPlanner) PlanJoined(context.Context, repo.Querier, int64, int32, *int32) error { return nil }

func (s *Service) WithPlanner(p Planner) *Service {
	s.planner = p
	return s
}

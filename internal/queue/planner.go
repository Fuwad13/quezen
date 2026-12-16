package queue

import (
	"context"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
)

type Planner interface {
	Plan(ctx context.Context, q *repo.Queries, queueID, version int64) error
}

type noPlanner struct{}

func (noPlanner) Plan(context.Context, *repo.Queries, int64, int64) error { return nil }

func (s *Service) WithPlanner(p Planner) *Service {
	s.planner = p
	return s
}

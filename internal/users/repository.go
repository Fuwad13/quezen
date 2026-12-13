package users

import (
	"context"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

type Store interface {
	GetUserByID(ctx context.Context, id uuid.UUID) (repo.GetUserByIDRow, error)
}

type UserRepository struct {
	q repo.Querier
}

func NewUserRepository(q repo.Querier) *UserRepository {
	return &UserRepository{q: q}
}

func (r *UserRepository) GetUserByID(ctx context.Context, id uuid.UUID) (repo.GetUserByIDRow, error) {
	return r.q.GetUserByID(ctx, id)
}

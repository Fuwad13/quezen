package auth

import (
	"context"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

type Store interface {
	GetUserByID(ctx context.Context, id uuid.UUID) (repo.AppUser, error)
}

type AuthRepository struct {
	q repo.Querier
}

func NewAuthRepository(q repo.Querier) *AuthRepository {
	return &AuthRepository{q: q}
}

func (r *AuthRepository) GetUserByID(ctx context.Context, id uuid.UUID) (repo.AppUser, error) {
	return r.q.GetUserByID(ctx, id)
}

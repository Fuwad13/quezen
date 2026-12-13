package users

import (
	"context"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

// Store is the data access UserService needs. UserRepository implements it;
// tests use a fake.
type Store interface {
	GetUserByID(ctx context.Context, id uuid.UUID) (repo.GetUserByIDRow, error)
	ListUsers(ctx context.Context, arg repo.ListUsersParams) ([]repo.ListUsersRow, error)
	CountUsers(ctx context.Context) (int64, error)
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

func (r *UserRepository) ListUsers(ctx context.Context, arg repo.ListUsersParams) ([]repo.ListUsersRow, error) {
	return r.q.ListUsers(ctx, arg)
}

func (r *UserRepository) CountUsers(ctx context.Context) (int64, error) {
	return r.q.CountUsers(ctx)
}

package auth

import (
	"context"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

// Store is the data access AuthService needs. AuthRepository implements it;
// tests use a fake.
type Store interface {
	CreateUser(ctx context.Context, arg repo.CreateUserParams) (repo.CreateUserRow, error)
	GetUserByID(ctx context.Context, id uuid.UUID) (repo.GetUserByIDRow, error)
	GetUserForLoginByEmail(ctx context.Context, email string) (repo.User, error)
}

type AuthRepository struct {
	q repo.Querier
}

func NewAuthRepository(q repo.Querier) *AuthRepository {
	return &AuthRepository{q: q}
}

func (r *AuthRepository) CreateUser(ctx context.Context, arg repo.CreateUserParams) (repo.CreateUserRow, error) {
	return r.q.CreateUser(ctx, arg)
}

func (r *AuthRepository) GetUserByID(ctx context.Context, id uuid.UUID) (repo.GetUserByIDRow, error) {
	return r.q.GetUserByID(ctx, id)
}

func (r *AuthRepository) GetUserForLoginByEmail(ctx context.Context, email string) (repo.User, error) {
	return r.q.GetUserForLoginByEmail(ctx, email)
}

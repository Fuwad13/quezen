package users

import (
	"context"
	"errors"
	"fmt"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type UserService struct {
	store Store
}

func NewUserService(store Store) *UserService {
	return &UserService{store: store}
}

func (s *UserService) GetUser(ctx context.Context, id uuid.UUID) (repo.GetUserByIDRow, error) {
	user, err := s.store.GetUserByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.GetUserByIDRow{}, ErrUserNotFound
	}
	if err != nil {
		return repo.GetUserByIDRow{}, fmt.Errorf("get user %s: %w", id, err)
	}
	return user, nil
}

// ListUsers returns one page of users, newest first, and the total count.
func (s *UserService) ListUsers(ctx context.Context, limit, offset int32) ([]repo.ListUsersRow, int64, error) {
	items, err := s.store.ListUsers(ctx, repo.ListUsersParams{Limit: limit, Offset: offset})
	if err != nil {
		return nil, 0, fmt.Errorf("list users: %w", err)
	}

	total, err := s.store.CountUsers(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("count users: %w", err)
	}

	return items, total, nil
}

package auth

import (
	"context"
	"errors"
	"fmt"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type userGetter interface {
	GetUserByID(ctx context.Context, id uuid.UUID) (repo.AppUser, error)
}

var _ userGetter = (*repo.Queries)(nil)

type AuthService struct {
	users   userGetter
	jwtAuth *JWTAuthenticator
}

func NewAuthService(users userGetter, jwtAuth *JWTAuthenticator) *AuthService {
	return &AuthService{users: users, jwtAuth: jwtAuth}
}

func (s *AuthService) AuthenticateToken(ctx context.Context, token string) (AuthenticatedUser, error) {
	claims, err := s.jwtAuth.ValidateToken(token)
	if err != nil {
		return AuthenticatedUser{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}

	userID, err := uuid.Parse(claims.Subject)
	if err != nil {
		return AuthenticatedUser{}, ErrInvalidTokenUserID
	}

	user, err := s.users.GetUserByID(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return AuthenticatedUser{}, ErrUserNotFound
	}
	if err != nil {
		return AuthenticatedUser{}, fmt.Errorf("load user %s: %w", userID, err)
	}

	return AuthenticatedUser{
		ID:          user.ID,
		Email:       user.Email,
		DisplayName: user.DisplayName,
	}, nil
}

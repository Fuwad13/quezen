package auth

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type AuthService struct {
	store   Store
	jwtAuth *JWTAuthenticator
}

func NewAuthService(store Store, jwtAuth *JWTAuthenticator) *AuthService {
	return &AuthService{store: store, jwtAuth: jwtAuth}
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

	user, err := s.store.GetUserByID(ctx, userID)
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

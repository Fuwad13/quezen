package auth

import (
	"context"
	"errors"
	"fmt"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"golang.org/x/crypto/bcrypt"
)

type AuthService struct {
	store   Store
	jwtAuth *JWTAuthenticator
}

func NewAuthService(store Store, jwtAuth *JWTAuthenticator) *AuthService {
	return &AuthService{store: store, jwtAuth: jwtAuth}
}

func (s *AuthService) SignUpUser(ctx context.Context, req signUpUserPayload) (repo.CreateUserRow, string, error) {
	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if errors.Is(err, bcrypt.ErrPasswordTooLong) {
		return repo.CreateUserRow{}, "", ErrPasswordTooLong
	}
	if err != nil {
		return repo.CreateUserRow{}, "", fmt.Errorf("hash password: %w", err)
	}

	id, err := uuid.NewV7()
	if err != nil {
		return repo.CreateUserRow{}, "", fmt.Errorf("generate user id: %w", err)
	}

	user, err := s.store.CreateUser(ctx, repo.CreateUserParams{
		ID:           id,
		Username:     req.Username,
		Email:        req.Email,
		PasswordHash: pgtype.Text{Valid: true, String: string(hashedPassword)},
	})
	if err != nil {
		if isUniqueViolation(err) {
			return repo.CreateUserRow{}, "", ErrDuplicateUser
		}
		return repo.CreateUserRow{}, "", fmt.Errorf("create user: %w", err)
	}

	token, err := s.jwtAuth.GenerateToken(user.ID)
	if err != nil {
		return repo.CreateUserRow{}, "", fmt.Errorf("generate token: %w", err)
	}

	return user, token, nil
}

func (s *AuthService) SignInUser(ctx context.Context, req signInUserPayload) (repo.User, string, error) {
	user, err := s.store.GetUserForLoginByEmail(ctx, req.Email)
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.User{}, "", ErrInvalidCredentials
	}
	if err != nil {
		return repo.User{}, "", fmt.Errorf("load user for login: %w", err)
	}
	if !user.PasswordHash.Valid {
		return repo.User{}, "", ErrNoPasswordSet
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash.String), []byte(req.Password)); err != nil {
		return repo.User{}, "", ErrInvalidCredentials
	}

	token, err := s.jwtAuth.GenerateToken(user.ID)
	if err != nil {
		return repo.User{}, "", fmt.Errorf("generate token: %w", err)
	}

	return user, token, nil
}

// AuthenticateToken validates a JWT and loads its user. It returns one of
// ErrInvalidToken, ErrInvalidTokenUserID or ErrUserNotFound when the token
// should be rejected, or another error if the user lookup itself failed.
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
		ID:       user.ID,
		Username: user.Username,
		Email:    user.Email,
	}, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

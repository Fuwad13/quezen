package auth

import (
	"github.com/google/uuid"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
)

// AuthenticatedUser is the user resolved from a valid JWT.
type AuthenticatedUser struct {
	ID       uuid.UUID
	Username string
	Email    string
}

type signUpUserPayload struct {
	Username string `json:"username" validate:"required,alphanum,min=3,max=30" example:"jane"`
	Email    string `json:"email" validate:"required,email,max=255" example:"jane@example.com"`
	Password string `json:"password" validate:"required,min=8,max=72" example:"s3cret-pass"`
}

type signInUserPayload struct {
	Email    string `json:"email" validate:"required,email" example:"jane@example.com"`
	Password string `json:"password" validate:"required,max=72" example:"s3cret-pass"`
}

// authResponse is returned by both sign-up and sign-in.
type authResponse struct {
	ID       uuid.UUID `json:"id"`
	Username string    `json:"username"`
	Email    string    `json:"email"`
	Token    string    `json:"token"`
}

func toSignUpResponse(u repo.CreateUserRow, token string) authResponse {
	return authResponse{ID: u.ID, Username: u.Username, Email: u.Email, Token: token}
}

func toSignInResponse(u repo.User, token string) authResponse {
	return authResponse{ID: u.ID, Username: u.Username, Email: u.Email, Token: token}
}

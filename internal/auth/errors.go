package auth

import "errors"

var (
	ErrInvalidToken       = errors.New("invalid token")
	ErrInvalidTokenClaims = errors.New("invalid token claims")
	ErrInvalidTokenUserID = errors.New("invalid user ID")
	ErrUserNotFound       = errors.New("user not found")
)

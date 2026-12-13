package auth

import "errors"

var (
	ErrDuplicateUser      = errors.New("a user with this email or username already exists")
	ErrInvalidCredentials = errors.New("invalid email or password")
	ErrNoPasswordSet      = errors.New("user has no password set, please use a different login method")
	ErrPasswordTooLong    = errors.New("password must not exceed 72 bytes")
	ErrInvalidToken       = errors.New("invalid token")
	ErrInvalidTokenClaims = errors.New("invalid token claims")
	ErrInvalidTokenUserID = errors.New("invalid user ID")
	ErrUserNotFound       = errors.New("user not found")
)

// Package httpx holds HTTP middleware shared by all routes.
package httpx

import (
	"context"

	"github.com/Fuwad13/go-backend-template/internal/auth"
)

type contextKey string

const userContextKey contextKey = "user"

// UserFromContext returns the user set by the JWT middleware.
func UserFromContext(ctx context.Context) (auth.AuthenticatedUser, bool) {
	user, ok := ctx.Value(userContextKey).(auth.AuthenticatedUser)
	return user, ok
}

func withUser(ctx context.Context, user auth.AuthenticatedUser) context.Context {
	return context.WithValue(ctx, userContextKey, user)
}

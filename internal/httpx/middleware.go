package httpx

import (
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/jsonx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

// TokenAuthenticator resolves a bearer token to a user. *auth.AuthService
// implements it.
type TokenAuthenticator interface {
	AuthenticateToken(ctx context.Context, token string) (auth.AuthenticatedUser, error)
}

// JWTAuthMiddleware rejects requests without a valid bearer token and puts the
// authenticated user in the request context.
func JWTAuthMiddleware(authn TokenAuthenticator, logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			if authHeader == "" {
				_ = jsonx.WriteError(w, http.StatusUnauthorized, "Unauthorized: missing Authorization header")
				return
			}

			user, ok := authenticateHeader(w, r, authn, logger, authHeader)
			if !ok {
				return
			}

			next.ServeHTTP(w, r.WithContext(withUser(r.Context(), user)))
		})
	}
}

// OptionalJWTAuthMiddleware authenticates the user if an Authorization header
// is present, and proceeds without a user in context when it is absent. An
// invalid token is still rejected.
func OptionalJWTAuthMiddleware(authn TokenAuthenticator, logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			if authHeader == "" {
				next.ServeHTTP(w, r)
				return
			}

			user, ok := authenticateHeader(w, r, authn, logger, authHeader)
			if !ok {
				return
			}

			next.ServeHTTP(w, r.WithContext(withUser(r.Context(), user)))
		})
	}
}

func authenticateHeader(w http.ResponseWriter, r *http.Request, authn TokenAuthenticator, logger *zap.SugaredLogger, authHeader string) (auth.AuthenticatedUser, bool) {
	scheme, token, found := strings.Cut(authHeader, " ")
	if !found || scheme != "Bearer" || token == "" || strings.Contains(token, " ") {
		_ = jsonx.WriteError(w, http.StatusUnauthorized, "Unauthorized: invalid Authorization header")
		return auth.AuthenticatedUser{}, false
	}

	user, err := authn.AuthenticateToken(r.Context(), token)
	if err != nil {
		writeAuthError(w, r, logger, err)
		return auth.AuthenticatedUser{}, false
	}

	return user, true
}

func writeAuthError(w http.ResponseWriter, r *http.Request, logger *zap.SugaredLogger, err error) {
	switch {
	case errors.Is(err, auth.ErrInvalidToken):
		_ = jsonx.WriteError(w, http.StatusUnauthorized, "Unauthorized: invalid token")
	case errors.Is(err, auth.ErrInvalidTokenClaims):
		_ = jsonx.WriteError(w, http.StatusUnauthorized, "Unauthorized: invalid token claims")
	case errors.Is(err, auth.ErrInvalidTokenUserID):
		_ = jsonx.WriteError(w, http.StatusUnauthorized, "Unauthorized: invalid user ID")
	case errors.Is(err, auth.ErrUserNotFound):
		_ = jsonx.WriteError(w, http.StatusUnauthorized, "Unauthorized: user not found")
	default:
		logger.Errorw("authentication failed",
			"error", err,
			"request_id", middleware.GetReqID(r.Context()),
		)
		_ = jsonx.WriteError(w, http.StatusInternalServerError, "internal server error")
	}
}

// RateLimiterMiddleware limits requests per client IP. A nil limiter allows
// everything.
func RateLimiterMiddleware(rl ratelimiter.RateLimiter, logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if rl == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			allow, retryAfter, err := rl.Allow(r.Context(), clientIP(r))
			if err != nil {
				logger.Warnw("rate limiter failed, allowing request",
					"error", err,
					"request_id", middleware.GetReqID(r.Context()),
				)
			}
			if !allow {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(retryAfter.Seconds()))))
				_ = jsonx.WriteError(w, http.StatusTooManyRequests, "Too many requests")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequestLogger logs one line per request with its method, path, status,
// size, duration, request ID and client IP.
func RequestLogger(logger *zap.SugaredLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			defer func() {
				status := ww.Status()
				if status == 0 {
					status = http.StatusOK
				}
				logger.Infow("request",
					"method", r.Method,
					"path", r.URL.Path,
					"status", status,
					"bytes", ww.BytesWritten(),
					"duration", time.Since(start),
					"request_id", middleware.GetReqID(r.Context()),
					"remote_ip", clientIP(r),
				)
			}()

			next.ServeHTTP(ww, r)
		})
	}
}

func ClientIP(trustedProxies []string) func(http.Handler) http.Handler {
	if len(trustedProxies) == 0 {
		return middleware.ClientIPFromRemoteAddr
	}
	return middleware.ClientIPFromXFF(trustedProxies...)
}

// clientIP prefers the IP set by middleware.ClientIPFromXFF and falls back to
// the host part of the connection's remote address.
func clientIP(r *http.Request) string {
	if ip := middleware.GetClientIP(r.Context()); ip != "" {
		return ip
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

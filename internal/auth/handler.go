package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const (
	accessCookie      = "__Host-qa_at"
	refreshCookie     = "__Secure-qa_rt"
	signInCookie      = "__Secure-qa_signin"
	refreshCookiePath = "/api/v1/auth"
	signInCookiePath  = "/api/v1/auth/google"
)

type Handler struct {
	svc       *Service
	appOrigin string
	logger    *zap.SugaredLogger
}

func NewHandler(svc *Service, appURL string, logger *zap.SugaredLogger) (*Handler, error) {
	u, err := url.Parse(appURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid app URL %q", appURL)
	}
	origin := u.Scheme + "://" + u.Host
	return &Handler{svc: svc, appOrigin: origin, logger: logger}, nil
}

func (h *Handler) Routes(r chi.Router) {
	r.Route("/auth", func(r chi.Router) {
		r.Get("/google/start", h.startGoogle)
		r.Get("/google/callback", h.googleCallback)
		r.Post("/refresh", h.refresh)
		r.Post("/logout", h.logout)
		r.With(h.RequireUser).Post("/logout-all", h.logoutAll)
	})
	r.With(h.RequireUser).Get("/me", h.me)
}

type tokenRefreshResponse struct {
	AccessExpiresAt  time.Time `json:"access_expires_at" format:"date-time"`
	SessionExpiresAt time.Time `json:"session_expires_at" format:"date-time"`
} //@name TokenRefresh

type userResponse struct {
	ID            uuid.UUID `json:"id" format:"uuid"`
	Email         string    `json:"email" format:"email"`
	DisplayName   string    `json:"display_name"`
	AvatarURL     *string   `json:"avatar_url" format:"uri" extensions:"x-nullable"`
	PlatformRoles []string  `json:"platform_roles" enums:"admin"`
	CreatedAt     time.Time `json:"created_at" format:"date-time"`
} //@name User

// @Summary		Start Google sign-in
// @Description	Open as a browser navigation, not with fetch. Sets a short-lived encrypted sign-in cookie holding state, nonce and the PKCE verifier, then redirects to Google. If sign-in cannot start, redirects to `{APP_URL}/sign-in?error=internal_error` instead.
// @Tags			auth
// @Produce		json,application/problem+json
// @Param			return_to	query	string	false	"Same-origin path to land on after sign-in, such as /queues. Missing or unsafe values land on /"
// @Success		302
// @Header			302	{string}	Location		"Google's authorization URL, or the app's sign-in page on error"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Router			/auth/google/start [get]
func (h *Handler) startGoogle(w http.ResponseWriter, r *http.Request) {
	authURL, sealed, err := h.svc.StartGoogle(r.URL.Query().Get("return_to"))
	if err != nil {
		h.logger.Errorw("start google sign-in", "error", err, "request_id", middleware.GetReqID(r.Context()))
		h.redirectSignInError(w, r, errSignInInternal)
		return
	}
	setCookie(w, signInCookie, sealed, signInCookiePath, http.SameSiteLaxMode, int(signInFlowTTL/time.Second))
	w.Header().Set("Cache-Control", "no-store")
	http.Redirect(w, r, authURL, http.StatusFound)
}

// @Summary		Google sign-in callback
// @Description	Google's redirect target, not called by the app. Checks state, exchanges the code with the PKCE verifier and verifies the ID token. On success it sets the `__Host-qa_at` access cookie and the `__Secure-qa_rt` refresh cookie and redirects to `{APP_URL}{return_to}`. On failure it redirects to `{APP_URL}/sign-in?error={code}`, where code is one of `access_denied`, `provider_error`, `invalid_state`, `invalid_request`, `exchange_failed`, `invalid_id_token`, `email_not_verified`, `account_disabled`, `account_conflict` or `internal_error`.
// @Tags			auth
// @Produce		json,application/problem+json
// @Param			code	query	string	false	"Authorization code"
// @Param			state	query	string	false	"State"
// @Param			error	query	string	false	"Error from Google"
// @Success		302
// @Header			302	{string}	Location		"The app page to land on, or its sign-in page with ?error={code}"
// @Header			302	{string}	Set-Cookie		"On success, __Host-qa_at and __Secure-qa_rt"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Router			/auth/google/callback [get]
func (h *Handler) googleCallback(w http.ResponseWriter, r *http.Request) {
	var sealed string
	if c, err := r.Cookie(signInCookie); err == nil {
		sealed = c.Value
	}
	clearCookie(w, signInCookie, signInCookiePath, http.SameSiteLaxMode)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")

	tokens, returnTo, err := h.svc.CompleteGoogle(r.Context(), sealed, r.URL.Query(), r.UserAgent())
	if err != nil {
		code := signInErrorCode(err)
		if code == errSignInInternal {
			h.logger.Errorw("google sign-in failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		} else {
			h.logger.Infow("google sign-in rejected", "code", string(code), "error", err, "request_id", middleware.GetReqID(r.Context()))
		}
		h.redirectSignInError(w, r, code)
		return
	}
	h.setTokenCookies(w, tokens)
	http.Redirect(w, r, h.appOrigin+returnTo, http.StatusFound)
}

// @Summary		Refresh tokens
// @Description	Swaps the `__Secure-qa_rt` refresh cookie for new access and refresh cookies. Send it with credentials from the app's origin: the Origin header must match APP_URL. Each refresh token works once; reusing an old one ends the session.
// @Tags			auth
// @Produce		json,application/problem+json
// @Success		200	{object}	tokenRefreshResponse
// @Header			200	{string}	Set-Cookie		"New __Host-qa_at and __Secure-qa_rt"
// @Failure		401	{object}	httpx.Problem	"refresh_invalid or account_disabled; both cookies are cleared"
// @Failure		403	{object}	httpx.Problem	"origin_mismatch"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/auth/refresh [post]
func (h *Handler) refresh(w http.ResponseWriter, r *http.Request) {
	if !h.sameOrigin(r) {
		writeProblem(w, r, http.StatusForbidden, "origin_mismatch", "Request origin not allowed")
		return
	}
	c, err := r.Cookie(refreshCookie)
	if err != nil {
		h.clearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "refresh_invalid", "Sign in again")
		return
	}

	tokens, err := h.svc.Refresh(r.Context(), c.Value)
	switch {
	case errors.Is(err, ErrRefreshInvalid):
		h.clearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "refresh_invalid", "Sign in again")
		return
	case errors.Is(err, ErrAccountDisabled):
		h.clearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "account_disabled", "Account disabled")
		return
	case err != nil:
		h.internalError(w, r, "refresh tokens", err)
		return
	}

	h.setTokenCookies(w, tokens)
	w.Header().Set("Cache-Control", "no-store")
	_ = httpx.Write(w, http.StatusOK, tokenRefreshResponse{
		AccessExpiresAt:  tokens.AccessExpiresAt.UTC(),
		SessionExpiresAt: tokens.SessionExpiresAt.UTC(),
	})
}

// @Summary		Sign out this device
// @Description	Revokes the session named by the access token (Authorization header or `__Host-qa_at` cookie), or by the `__Secure-qa_rt` cookie when the access cookie has expired, and clears both cookies. Returns 401 `unauthenticated` when neither credential is present or valid; the cookies are cleared then too, so treat it as signed out. Requests that rely on cookies must come from the app's origin.
// @Tags			auth
// @Security		BearerAuth
// @Produce		json,application/problem+json
// @Success		204
// @Header			204	{string}	Set-Cookie		"Clears __Host-qa_at and __Secure-qa_rt"
// @Failure		401	{object}	httpx.Problem	"unauthenticated: no valid access token or refresh cookie"
// @Failure		403	{object}	httpx.Problem	"origin_mismatch"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/auth/logout [post]
func (h *Handler) logout(w http.ResponseWriter, r *http.Request) {
	access, fromCookie, ok := accessTokenFrom(r)
	if !ok && r.Header.Get("Authorization") != "" {
		writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
		return
	}
	if (fromCookie || !ok) && !h.sameOrigin(r) {
		writeProblem(w, r, http.StatusForbidden, "origin_mismatch", "Request origin not allowed")
		return
	}
	var refresh string
	if c, err := r.Cookie(refreshCookie); err == nil {
		refresh = c.Value
	}

	err := h.svc.Logout(r.Context(), access, refresh)
	if errors.Is(err, ErrUnauthenticated) {
		h.clearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
		return
	}
	if err != nil {
		h.internalError(w, r, "sign out", err)
		return
	}
	h.clearTokenCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

// @Summary		Sign out every device
// @Description	Revokes all of the user's sessions and clears this device's cookies. Needs an access token (Authorization header or `__Host-qa_at` cookie); with the cookie, the request must come from the app's origin.
// @Tags			auth
// @Security		BearerAuth
// @Produce		json,application/problem+json
// @Success		204
// @Header			204	{string}	Set-Cookie		"Clears __Host-qa_at and __Secure-qa_rt"
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		403	{object}	httpx.Problem	"origin_mismatch"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/auth/logout-all [post]
func (h *Handler) logoutAll(w http.ResponseWriter, r *http.Request) {
	p, _ := PrincipalFromContext(r.Context())
	if err := h.svc.LogoutAll(r.Context(), p.User.ID); err != nil {
		h.internalError(w, r, "sign out everywhere", err)
		return
	}
	h.clearTokenCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

// @Summary		The signed-in user
// @Description	Needs an access token (Authorization header or `__Host-qa_at` cookie). On 401 `token_expired` or `unauthenticated`, call /auth/refresh once and retry. Browsers usually see `unauthenticated`, because the access cookie expires with the token; `token_expired` comes back when an expired token is sent in the Authorization header.
// @Tags			account
// @Security		BearerAuth
// @Produce		json,application/problem+json
// @Success		200	{object}	userResponse
// @Failure		401	{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Failure		500	{object}	httpx.Problem	"internal_error"
// @Failure		503	{object}	httpx.Problem	"timeout"
// @Router			/me [get]
func (h *Handler) me(w http.ResponseWriter, r *http.Request) {
	p, _ := PrincipalFromContext(r.Context())
	roles, err := h.svc.PlatformRoles(r.Context(), p.User.ID)
	if err != nil {
		h.internalError(w, r, "load user", err)
		return
	}
	var avatar *string
	if p.User.AvatarUrl.Valid {
		avatar = &p.User.AvatarUrl.String
	}
	w.Header().Set("Cache-Control", "no-store")
	_ = httpx.Write(w, http.StatusOK, userResponse{
		ID:            p.User.ID,
		Email:         p.User.Email,
		DisplayName:   p.User.DisplayName,
		AvatarURL:     avatar,
		PlatformRoles: roles,
		CreatedAt:     p.User.CreatedAt.UTC(),
	})
}

type principalKey struct{}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

func (h *Handler) RequireUser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, fromCookie, ok := accessTokenFrom(r)
		if !ok {
			writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
			return
		}
		if fromCookie && !isSafeMethod(r.Method) && !h.sameOrigin(r) {
			writeProblem(w, r, http.StatusForbidden, "origin_mismatch", "Request origin not allowed")
			return
		}

		p, err := h.svc.Authenticate(r.Context(), token)
		switch {
		case errors.Is(err, ErrTokenExpired):
			writeProblem(w, r, http.StatusUnauthorized, "token_expired", "Access token expired")
			return
		case errors.Is(err, ErrAccountDisabled):
			writeProblem(w, r, http.StatusUnauthorized, "account_disabled", "Account disabled")
			return
		case errors.Is(err, ErrUnauthenticated):
			writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
			return
		case err != nil:
			h.internalError(w, r, "authenticate", err)
			return
		}

		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	})
}

func accessTokenFrom(r *http.Request) (token string, fromCookie, ok bool) {
	if header := r.Header.Get("Authorization"); header != "" {
		scheme, token, found := strings.Cut(header, " ")
		if !found || !strings.EqualFold(scheme, "Bearer") || token == "" || strings.Contains(token, " ") {
			return "", false, false
		}
		return token, false, true
	}
	if c, err := r.Cookie(accessCookie); err == nil && c.Value != "" {
		return c.Value, true, true
	}
	return "", false, false
}

func (h *Handler) sameOrigin(r *http.Request) bool {
	if origin := r.Header.Get("Origin"); origin != "" {
		return origin == h.appOrigin
	}
	return r.Header.Get("Sec-Fetch-Site") == "same-origin"
}

func isSafeMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
}

func (h *Handler) setTokenCookies(w http.ResponseWriter, t Tokens) {
	now := h.svc.now()
	setCookie(w, accessCookie, t.Access, "/", http.SameSiteLaxMode, maxAge(t.AccessExpiresAt.Sub(now)))
	setCookie(w, refreshCookie, t.Refresh, refreshCookiePath, http.SameSiteStrictMode, maxAge(t.SessionExpiresAt.Sub(now)))
}

func (h *Handler) clearTokenCookies(w http.ResponseWriter) {
	clearCookie(w, accessCookie, "/", http.SameSiteLaxMode)
	clearCookie(w, refreshCookie, refreshCookiePath, http.SameSiteStrictMode)
}

func (h *Handler) redirectSignInError(w http.ResponseWriter, r *http.Request, code signInError) {
	http.Redirect(w, r, h.appOrigin+"/sign-in?error="+url.QueryEscape(string(code)), http.StatusFound)
}

func (h *Handler) internalError(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.logger.Errorw(op+" failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
	if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		_ = httpx.WriteTimeout(w, r)
		return
	}
	writeProblem(w, r, http.StatusInternalServerError, "internal_error", "Internal server error")
}

func writeProblem(w http.ResponseWriter, r *http.Request, status int, code, title string) {
	_ = httpx.WriteProblem(w, r, status, code, title)
}

func maxAge(d time.Duration) int {
	return max(1, int(d/time.Second))
}

func setCookie(w http.ResponseWriter, name, value, path string, sameSite http.SameSite, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    value,
		Path:     path,
		MaxAge:   maxAge,
		Secure:   true,
		HttpOnly: true,
		SameSite: sameSite,
	})
}

func clearCookie(w http.ResponseWriter, name, path string, sameSite http.SameSite) {
	setCookie(w, name, "", path, sameSite, -1)
}

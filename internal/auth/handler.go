package auth

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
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
	handoffCookie     = "__Secure-qa_handoff"
	handoffPath       = "/api/v1/auth/handoff"
	googleStartPath   = "/api/v1/auth/google/start"
)

type Handler struct {
	svc     *Service
	origins *httpx.Origins
	logger  *zap.SugaredLogger
}

func NewHandler(svc *Service, origins *httpx.Origins, logger *zap.SugaredLogger) *Handler {
	return &Handler{svc: svc, origins: origins, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Route("/auth", func(r chi.Router) {
		r.Get("/google/start", h.startGoogle)
		r.Get("/google/callback", h.googleCallback)
		r.Get("/handoff", h.completeHandoff)
		r.Post("/refresh", h.refresh)
		r.Post("/logout", h.logout)
		r.With(h.RequireUser).Post("/logout-all", h.logoutAll)
	})
	r.With(h.RequireUser).Get("/me", h.me)
	r.With(h.RequireUser).Patch("/me", h.updateMe)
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

type patchString struct {
	Set   bool
	Null  bool
	Value string
}

func (f *patchString) UnmarshalJSON(b []byte) error {
	f.Set = true
	if string(b) == "null" {
		f.Null = true
		return nil
	}
	return json.Unmarshal(b, &f.Value)
}

type updateMeRequest struct {
	DisplayName patchString `json:"display_name,omitempty" swaggertype:"string" minLength:"3" maxLength:"80" example:"Ada Lovelace"`
} //@name UserUpdate

// @Summary		Start Google sign-in
// @Description	Open as a browser navigation, not with fetch. On the main app origin (APP_URL), sets a short-lived encrypted sign-in cookie holding state, nonce and the PKCE verifier, then redirects to Google. On another allowed origin (APP_EXTRA_ORIGINS, such as a preview deployment), sets a `__Secure-qa_handoff` cookie and redirects to this route on APP_URL; after Google, /auth/handoff finishes sign-in back on the original origin. The origin is read from X-Forwarded-Host, else Host. If sign-in cannot start, redirects to `{origin}/sign-in?error={code}` instead, with `&return_to={path}` added when `return_to` is a safe path other than `/`, so the sign-in page can send it again.
// @Tags			auth
// @Produce		json,application/problem+json
// @Param			return_to	query	string	false	"Same-origin path to land on after sign-in, such as /queues. Missing or unsafe values land on /"
// @Param			handoff		query	string	false	"Set by the API when sign-in started on another allowed origin; clients don't send it"
// @Success		302
// @Header			302	{string}	Location		"Google's authorization URL, or the app's sign-in page with ?error={code} and, when known, return_to"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Router			/auth/google/start [get]
func (h *Handler) startGoogle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	origin, home := h.origins.FromHost(requestHost(r))
	if !home {
		binding := rand.Text()
		sealed, err := h.svc.HandoffRequest(origin, binding, q.Get("return_to"))
		if err != nil {
			h.logger.Errorw("start handoff sign-in", "error", err, "request_id", middleware.GetReqID(r.Context()))
			h.redirectSignInError(w, r, origin, errSignInInternal, q.Get("return_to"))
			return
		}
		setCookie(w, handoffCookie, binding, handoffPath, http.SameSiteLaxMode, int(signInFlowTTL/time.Second))
		http.Redirect(w, r, h.origins.Home()+googleStartPath+"?handoff="+url.QueryEscape(sealed), http.StatusFound)
		return
	}

	authURL, sealed, err := h.svc.StartGoogle(q.Get("return_to"), q.Get("handoff"))
	if err != nil {
		code := signInErrorCode(err)
		if code == errSignInInternal {
			h.logger.Errorw("start google sign-in", "error", err, "request_id", middleware.GetReqID(r.Context()))
		}
		h.redirectSignInError(w, r, origin, code, q.Get("return_to"))
		return
	}
	setCookie(w, signInCookie, sealed, signInCookiePath, http.SameSiteLaxMode, int(signInFlowTTL/time.Second))
	http.Redirect(w, r, authURL, http.StatusFound)
}

// @Summary		Google sign-in callback
// @Description	Google's redirect target on APP_URL, not called by the app. Checks state, exchanges the code with the PKCE verifier and verifies the ID token. On success it sets the `__Host-qa_at` access cookie and the `__Secure-qa_rt` refresh cookie and redirects to `{APP_URL}{return_to}`. When sign-in started on another allowed origin, it sets no cookies and instead redirects to `{origin}/api/v1/auth/handoff?code={code}`. New accounts are limited per IP address: a sign-in that would create one over the limit creates nothing and fails with `rate_limited` in the redirect, not with a 429. On failure it redirects to the sign-in page with the path sign-in started with in `return_to`, so the page can send it again; `return_to` is left out when that path is `/` or when the sign-in cookie is missing, invalid or expired. The redirect is `{origin}/sign-in?error={code}&return_to={path}`, where code is one of `access_denied`, `provider_error`, `invalid_state`, `invalid_request`, `exchange_failed`, `invalid_id_token`, `email_not_verified`, `account_disabled`, `account_conflict`, `rate_limited`, `invalid_handoff` or `internal_error`. The sign-in page should handle all of them.
// @Tags			auth
// @Produce		json,application/problem+json
// @Param			code	query	string	false	"Authorization code"
// @Param			state	query	string	false	"State"
// @Param			error	query	string	false	"Error from Google"
// @Success		302
// @Header			302	{string}	Location		"The app page to land on, /auth/handoff on the origin that started sign-in, or the sign-in page with ?error={code} and, when known, return_to"
// @Header			302	{string}	Set-Cookie		"On success on APP_URL, __Host-qa_at and __Secure-qa_rt"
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

	res, err := h.svc.CompleteGoogle(r.Context(), sealed, r.URL.Query(), r.UserAgent(), httpx.ClientKey(r))
	origin := cmp.Or(res.Origin, h.origins.Home())
	if err != nil {
		h.logSignInError("google sign-in", r, err)
		h.redirectSignInError(w, r, origin, signInErrorCode(err), res.ReturnTo)
		return
	}
	if res.HandoffCode != "" {
		http.Redirect(w, r, origin+handoffPath+"?code="+url.QueryEscape(res.HandoffCode), http.StatusFound)
		return
	}
	h.setTokenCookies(w, res.Tokens)
	http.Redirect(w, r, origin+res.ReturnTo, http.StatusFound)
}

// @Summary		Finish sign-in on another origin
// @Description	Reached by redirect from the Google callback when sign-in started on an origin in APP_EXTRA_ORIGINS, not called by the app. Checks the one-minute code against the request's origin and the `__Secure-qa_handoff` cookie set when sign-in started, then sets the `__Host-qa_at` and `__Secure-qa_rt` cookies on this origin and redirects to `{origin}{return_to}`. On failure it redirects to `{origin}/sign-in?error={code}`, with code `invalid_handoff`, `account_disabled` or `internal_error`. It adds `&return_to={path}` with the path sign-in started with, so the sign-in page can send it again; it is left out when the path is `/` or when the code is missing, invalid, expired or does not match this origin and cookie.
// @Tags			auth
// @Produce		json,application/problem+json
// @Param			code	query	string	true	"Handoff code from the Google callback"
// @Success		302
// @Header			302	{string}	Location		"The app page to land on, or the sign-in page with ?error={code} and, when known, return_to"
// @Header			302	{string}	Set-Cookie		"On success, __Host-qa_at and __Secure-qa_rt; always clears __Secure-qa_handoff"
// @Failure		429	{object}	httpx.Problem	"rate_limited"
// @Header			429	{integer}	Retry-After		"Seconds until the rate limit resets"
// @Router			/auth/handoff [get]
func (h *Handler) completeHandoff(w http.ResponseWriter, r *http.Request) {
	var binding string
	if c, err := r.Cookie(handoffCookie); err == nil {
		binding = c.Value
	}
	clearCookie(w, handoffCookie, handoffPath, http.SameSiteLaxMode)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")

	origin, _ := h.origins.FromHost(requestHost(r))
	tokens, returnTo, err := h.svc.CompleteHandoff(r.Context(), r.URL.Query().Get("code"), binding, origin, r.UserAgent())
	if err != nil {
		h.logSignInError("handoff sign-in", r, err)
		h.redirectSignInError(w, r, origin, signInErrorCode(err), returnTo)
		return
	}
	h.setTokenCookies(w, tokens)
	http.Redirect(w, r, origin+returnTo, http.StatusFound)
}

func (h *Handler) logSignInError(op string, r *http.Request, err error) {
	code := signInErrorCode(err)
	if code == errSignInInternal {
		h.logger.Errorw(op+" failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		return
	}
	h.logger.Infow(op+" rejected", "code", string(code), "error", err, "request_id", middleware.GetReqID(r.Context()))
}

func requestHost(r *http.Request) string {
	if fwd := r.Header.Get("X-Forwarded-Host"); fwd != "" {
		first, _, _ := strings.Cut(fwd, ",")
		return strings.TrimSpace(first)
	}
	return r.Host
}

// @Summary		Refresh tokens
// @Description	Swaps the `__Secure-qa_rt` refresh cookie for new access and refresh cookies. Send it with credentials from the app's origin: the Origin header must be APP_URL or match APP_EXTRA_ORIGINS. Each refresh replaces the refresh token. Sending the replaced token again within 30 seconds, for example after a lost response, returns the same new refresh token with a fresh access token, as long as the new one is unused. Any other use of a replaced token ends the session.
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
		h.ClearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "refresh_invalid", "Sign in again")
		return
	}

	tokens, err := h.svc.Refresh(r.Context(), c.Value)
	switch {
	case errors.Is(err, ErrRefreshInvalid):
		h.ClearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "refresh_invalid", "Sign in again")
		return
	case errors.Is(err, ErrAccountDisabled):
		h.ClearTokenCookies(w)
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
		h.ClearTokenCookies(w)
		writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
		return
	}
	if err != nil {
		h.internalError(w, r, "sign out", err)
		return
	}
	h.ClearTokenCookies(w)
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
	h.ClearTokenCookies(w)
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
	h.writeUser(w, p.User, roles)
}

// @Summary		Change the display name
// @Description	JSON merge patch on the signed-in user: send `display_name` to change it. Answers with the updated user, as GET /me does. Tickets the user already holds keep the name they were created with.
// @Description	The name is trimmed and runs of whitespace become one space; it must then be 3 to 80 characters. Field errors in the 422 `validation_failed` answer: an empty body gives `{"pointer": "", "code": "no_fields"}`; `null` gives `not_allowed` (the name cannot be cleared); `too_short`, `too_long`, and `invalid_format` for control characters; a field other than `display_name` gives `unknown_field`.
// @Description	Needs an access token (Authorization header or `__Host-qa_at` cookie); cookie requests must send an `Origin` the API allows, else 403 `origin_mismatch`. No `Idempotency-Key` is needed: sending the same name again gives the same answer.
// @Tags			account
// @Accept			json,application/merge-patch+json
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			body	body		updateMeRequest	true	"Fields to change"
// @Success		200		{object}	userResponse
// @Failure		400		{object}	httpx.Problem	"malformed_request"
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired or account_disabled"
// @Failure		403		{object}	httpx.Problem	"origin_mismatch"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds until the rate limit resets"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/me [patch]
func (h *Handler) updateMe(w http.ResponseWriter, r *http.Request) {
	p, _ := PrincipalFromContext(r.Context())
	var req updateMeRequest
	if !httpx.ReadBody(w, r, &req) {
		return
	}
	name, field := checkUpdateMe(req)
	if field != nil {
		_ = httpx.WriteValidationFailed(w, r, []httpx.FieldError{*field})
		return
	}

	user, err := h.svc.UpdateDisplayName(r.Context(), p.User.ID, name)
	if errors.Is(err, ErrUnauthenticated) {
		writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
		return
	}
	if err != nil {
		h.internalError(w, r, "update display name", err)
		return
	}
	roles, err := h.svc.PlatformRoles(r.Context(), user.ID)
	if err != nil {
		h.internalError(w, r, "load user", err)
		return
	}
	h.writeUser(w, user, roles)
}

func checkUpdateMe(req updateMeRequest) (string, *httpx.FieldError) {
	const pointer = "/display_name"
	switch {
	case !req.DisplayName.Set:
		return "", &httpx.FieldError{Pointer: "", Code: "no_fields", Message: "send at least one field to change"}
	case req.DisplayName.Null:
		return "", &httpx.FieldError{Pointer: pointer, Code: "not_allowed", Message: "cannot be null"}
	}
	name, code := cleanDisplayName(req.DisplayName.Value)
	switch code {
	case "":
		return name, nil
	case "too_short":
		return "", &httpx.FieldError{Pointer: pointer, Code: code, Message: fmt.Sprintf("must be at least %d characters", minDisplayNameLen)}
	case "too_long":
		return "", &httpx.FieldError{Pointer: pointer, Code: code, Message: fmt.Sprintf("must be at most %d characters", maxDisplayNameLen)}
	default:
		return "", &httpx.FieldError{Pointer: pointer, Code: code, Message: "must not contain control characters"}
	}
}

func (h *Handler) writeUser(w http.ResponseWriter, u repo.AppUser, roles []string) {
	var avatar *string
	if u.AvatarUrl.Valid {
		avatar = &u.AvatarUrl.String
	}
	w.Header().Set("Cache-Control", "no-store")
	_ = httpx.Write(w, http.StatusOK, userResponse{
		ID:            u.ID,
		Email:         u.Email,
		DisplayName:   u.DisplayName,
		AvatarURL:     avatar,
		PlatformRoles: roles,
		CreatedAt:     u.CreatedAt.UTC(),
	})
}

type principalKey struct{}

func ContextWithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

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
		if p, ok := h.authenticate(w, r, token, fromCookie); ok {
			next.ServeHTTP(w, r.WithContext(ContextWithPrincipal(r.Context(), p)))
		}
	})
}

func (h *Handler) OptionalUser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, fromCookie, ok := accessTokenFrom(r)
		if !ok {
			if r.Header.Get("Authorization") != "" {
				writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		if p, ok := h.authenticate(w, r, token, fromCookie); ok {
			next.ServeHTTP(w, r.WithContext(ContextWithPrincipal(r.Context(), p)))
		}
	})
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request, token string, fromCookie bool) (Principal, bool) {
	if fromCookie && !isSafeMethod(r.Method) && !h.sameOrigin(r) {
		writeProblem(w, r, http.StatusForbidden, "origin_mismatch", "Request origin not allowed")
		return Principal{}, false
	}
	p, err := h.svc.Authenticate(r.Context(), token)
	switch {
	case errors.Is(err, ErrTokenExpired):
		writeProblem(w, r, http.StatusUnauthorized, "token_expired", "Access token expired")
	case errors.Is(err, ErrAccountDisabled):
		writeProblem(w, r, http.StatusUnauthorized, "account_disabled", "Account disabled")
	case errors.Is(err, ErrUnauthenticated):
		writeProblem(w, r, http.StatusUnauthorized, "unauthenticated", "Sign-in required")
	case err != nil:
		h.internalError(w, r, "authenticate", err)
	default:
		return p, true
	}
	return Principal{}, false
}

func (h *Handler) TokenUser(r *http.Request) (uuid.UUID, bool) {
	raw, _, ok := accessTokenFrom(r)
	if !ok {
		return uuid.Nil, false
	}
	token, err := h.svc.signer.parse(raw, h.svc.now(), false)
	if err != nil {
		return uuid.Nil, false
	}
	return token.UserID, true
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
		return h.origins.Allowed(origin)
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

func (h *Handler) ClearTokenCookies(w http.ResponseWriter) {
	clearCookie(w, accessCookie, "/", http.SameSiteLaxMode)
	clearCookie(w, refreshCookie, refreshCookiePath, http.SameSiteStrictMode)
}

func (h *Handler) redirectSignInError(w http.ResponseWriter, r *http.Request, origin string, code signInError, returnTo string) {
	target := origin + "/sign-in?error=" + url.QueryEscape(string(code))
	if path := safeReturnTo(returnTo); path != defaultReturnTo {
		target += "&return_to=" + url.QueryEscape(path)
	}
	http.Redirect(w, r, target, http.StatusFound)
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

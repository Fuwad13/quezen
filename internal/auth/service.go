package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"golang.org/x/oauth2"
)

const (
	providerGoogle        = "google"
	statusActive          = "active"
	reasonSignOut         = "sign_out"
	reasonSignOutAll      = "sign_out_all"
	reasonRefreshReuse    = "refresh_reuse"
	reasonAccountDisabled = "account_disabled"
	signInFlowTTL         = 10 * time.Minute
	handoffCodeTTL        = time.Minute
	sealHandoffRequest    = "handoff_request"
	sealHandoffCode       = "handoff_code"
	maxHandoffLen         = 4096
	defaultReturnTo       = "/"
	maxReturnToLen        = 512
	maxCodeLen            = 2048
	maxStateLen           = 256
	maxUserAgentLen       = 512
	minDisplayNameLen     = 3
	maxDisplayNameLen     = 80
	maxAvatarURLLen       = 2048
	fallbackDisplayName   = "Quezen user"
)

type Tokens struct {
	Access           string
	AccessExpiresAt  time.Time
	Refresh          string
	SessionExpiresAt time.Time
}

type Principal struct {
	User            repo.AppUser
	SessionID       int64
	AccessExpiresAt time.Time
}

type signInFlow struct {
	State     string   `json:"s"`
	Nonce     string   `json:"n"`
	Verifier  string   `json:"v"`
	ReturnTo  string   `json:"r"`
	ExpiresAt int64    `json:"e"`
	Handoff   *handoff `json:"h,omitempty"`
}

type handoff struct {
	Origin  string `json:"o"`
	Binding []byte `json:"b"`
}

type handoffRequest struct {
	handoff
	ReturnTo  string `json:"r"`
	ExpiresAt int64  `json:"e"`
}

type handoffCode struct {
	handoff
	UserID    uuid.UUID `json:"u"`
	ReturnTo  string    `json:"r"`
	ExpiresAt int64     `json:"e"`
}

type SignInResult struct {
	Tokens      Tokens
	Origin      string
	ReturnTo    string
	HandoffCode string
}

type Service struct {
	store       Store
	google      *GoogleOIDC
	signer      *Signer
	sealer      *sealer
	refreshKey  []byte
	allowSignUp func(ctx context.Context, client string) bool
	now         func() time.Time
}

func NewService(store Store, google *GoogleOIDC, signer *Signer, signInCookieKey []byte) (*Service, error) {
	s, err := newSealer(signInCookieKey)
	if err != nil {
		return nil, err
	}
	refreshKey, err := newRefreshKey(signInCookieKey)
	if err != nil {
		return nil, err
	}
	return &Service{store: store, google: google, signer: signer, sealer: s, refreshKey: refreshKey, now: time.Now}, nil
}

func (s *Service) WithSignUpLimit(allow func(ctx context.Context, client string) bool) *Service {
	s.allowSignUp = allow
	return s
}

func (s *Service) HandoffRequest(origin, binding, returnTo string) (string, error) {
	sealed, err := s.sealer.seal(sealHandoffRequest, handoffRequest{
		handoff:   handoff{Origin: origin, Binding: bindingHash(binding)},
		ReturnTo:  safeReturnTo(returnTo),
		ExpiresAt: s.now().Add(signInFlowTTL).Unix(),
	})
	if err != nil {
		return "", fmt.Errorf("seal handoff request: %w", err)
	}
	return sealed, nil
}

func (s *Service) StartGoogle(returnTo, sealedHandoff string) (authURL, sealedFlow string, err error) {
	flow := signInFlow{
		State:     rand.Text(),
		Nonce:     rand.Text(),
		Verifier:  oauth2.GenerateVerifier(),
		ReturnTo:  safeReturnTo(returnTo),
		ExpiresAt: s.now().Add(signInFlowTTL).Unix(),
	}
	if sealedHandoff != "" {
		var req handoffRequest
		if len(sealedHandoff) > maxHandoffLen || s.sealer.open(sealHandoffRequest, sealedHandoff, &req) != nil || s.now().Unix() > req.ExpiresAt {
			return "", "", errInvalidHandoff
		}
		flow.Handoff = &req.handoff
		flow.ReturnTo = safeReturnTo(req.ReturnTo)
	}
	sealed, err := s.sealer.seal(signInCookie, flow)
	if err != nil {
		return "", "", fmt.Errorf("seal sign-in flow: %w", err)
	}
	return s.google.authCodeURL(flow.State, flow.Nonce, flow.Verifier), sealed, nil
}

func (s *Service) CompleteGoogle(ctx context.Context, sealedFlow string, query url.Values, userAgent, client string) (SignInResult, error) {
	var flow signInFlow
	if sealedFlow == "" || s.sealer.open(signInCookie, sealedFlow, &flow) != nil || s.now().Unix() > flow.ExpiresAt {
		return SignInResult{}, errInvalidState
	}
	res := SignInResult{ReturnTo: safeReturnTo(flow.ReturnTo)}
	if flow.Handoff != nil {
		res.Origin = flow.Handoff.Origin
	}
	if e := query.Get("error"); e != "" {
		if e == "access_denied" {
			return res, errAccessDenied
		}
		return res, errProviderError
	}
	state, code := query.Get("state"), query.Get("code")
	if len(state) > maxStateLen || subtle.ConstantTimeCompare([]byte(state), []byte(flow.State)) != 1 {
		return res, errInvalidState
	}
	if code == "" || len(code) > maxCodeLen {
		return res, errInvalidRequest
	}

	profile, err := s.google.exchange(ctx, code, flow.Verifier, flow.Nonce)
	if err != nil {
		return res, err
	}

	if flow.Handoff == nil {
		res.Tokens, err = s.signIn(ctx, profile, userAgent, client)
		return res, err
	}

	var user repo.AppUser
	err = s.store.InTx(ctx, func(q Queries) error {
		var err error
		user, err = s.findOrCreateUser(ctx, q, profile, client)
		if err != nil {
			return err
		}
		if user.Status != statusActive {
			return errSignInDisabled
		}
		return nil
	})
	if err != nil {
		return res, err
	}
	res.HandoffCode, err = s.sealer.seal(sealHandoffCode, handoffCode{
		handoff:   *flow.Handoff,
		UserID:    user.ID,
		ReturnTo:  res.ReturnTo,
		ExpiresAt: s.now().Add(handoffCodeTTL).Unix(),
	})
	if err != nil {
		return res, fmt.Errorf("seal handoff code: %w", err)
	}
	return res, nil
}

func (s *Service) CompleteHandoff(ctx context.Context, sealedCode, binding, origin, userAgent string) (Tokens, string, error) {
	var code handoffCode
	if sealedCode == "" || len(sealedCode) > maxHandoffLen || s.sealer.open(sealHandoffCode, sealedCode, &code) != nil || s.now().Unix() > code.ExpiresAt {
		return Tokens{}, "", errInvalidHandoff
	}
	if code.Origin != origin || binding == "" || subtle.ConstantTimeCompare(bindingHash(binding), code.Binding) != 1 {
		return Tokens{}, "", errInvalidHandoff
	}

	now := s.now()
	refresh, hash := newRefreshToken()
	var session repo.AuthSession
	err := s.store.InTx(ctx, func(q Queries) error {
		user, err := q.GetUserByID(ctx, code.UserID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errInvalidHandoff
		}
		if err != nil {
			return fmt.Errorf("load user: %w", err)
		}
		if user.Status != statusActive {
			return errSignInDisabled
		}
		session, err = startSession(ctx, q, user.ID, userAgent, hash, now)
		return err
	})
	if err != nil {
		return Tokens{}, safeReturnTo(code.ReturnTo), err
	}
	tokens, err := s.tokens(session.UserID, session.ID, refresh, session.ExpiresAt, now)
	return tokens, safeReturnTo(code.ReturnTo), err
}

func bindingHash(binding string) []byte {
	sum := sha256.Sum256([]byte(binding))
	return sum[:]
}

func (s *Service) signIn(ctx context.Context, p googleProfile, userAgent, client string) (Tokens, error) {
	now := s.now()
	refresh, hash := newRefreshToken()

	var session repo.AuthSession
	err := s.store.InTx(ctx, func(q Queries) error {
		user, err := s.findOrCreateUser(ctx, q, p, client)
		if err != nil {
			return err
		}
		if user.Status != statusActive {
			return errSignInDisabled
		}
		session, err = startSession(ctx, q, user.ID, userAgent, hash, now)
		return err
	})
	if err != nil {
		return Tokens{}, err
	}
	return s.tokens(session.UserID, session.ID, refresh, session.ExpiresAt, now)
}

func startSession(ctx context.Context, q Queries, userID uuid.UUID, userAgent string, refreshHash []byte, now time.Time) (repo.AuthSession, error) {
	if err := q.UpdateUserLastLogin(ctx, userID); err != nil {
		return repo.AuthSession{}, fmt.Errorf("update last login: %w", err)
	}
	session, err := q.CreateAuthSession(ctx, repo.CreateAuthSessionParams{
		UserID:    userID,
		UserAgent: userAgentText(userAgent),
		ExpiresAt: now.Add(SessionTTL),
	})
	if err != nil {
		return repo.AuthSession{}, fmt.Errorf("create session: %w", err)
	}
	if err := q.CreateRefreshToken(ctx, repo.CreateRefreshTokenParams{
		SessionID: session.ID,
		TokenHash: refreshHash,
		ExpiresAt: session.ExpiresAt,
	}); err != nil {
		return repo.AuthSession{}, fmt.Errorf("create refresh token: %w", err)
	}
	return session, nil
}

func (s *Service) findOrCreateUser(ctx context.Context, q Queries, p googleProfile, client string) (repo.AppUser, error) {
	identity, err := q.GetIdentityByProviderSubject(ctx, repo.GetIdentityByProviderSubjectParams{
		Provider:        providerGoogle,
		ProviderSubject: p.Subject,
	})
	if err == nil {
		if err := q.TouchIdentity(ctx, repo.TouchIdentityParams{ID: identity.ID, ProviderEmail: text(p.Email)}); err != nil {
			return repo.AppUser{}, fmt.Errorf("touch identity: %w", err)
		}
		user, err := q.GetUserByID(ctx, identity.UserID)
		if err != nil {
			return repo.AppUser{}, fmt.Errorf("load user: %w", err)
		}
		return user, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return repo.AppUser{}, fmt.Errorf("find identity: %w", err)
	}

	user, err := q.GetUserByEmail(ctx, p.Email)
	if errors.Is(err, pgx.ErrNoRows) {
		if s.allowSignUp != nil && !s.allowSignUp(ctx, client) {
			return repo.AppUser{}, errSignUpLimited
		}
		id, err := uuid.NewV7()
		if err != nil {
			return repo.AppUser{}, fmt.Errorf("new user id: %w", err)
		}
		user, err = q.CreateUser(ctx, repo.CreateUserParams{
			ID:          id,
			Email:       p.Email,
			DisplayName: displayName(p.Name, p.Email),
			AvatarUrl:   avatarURL(p.Picture),
		})
		if isUniqueViolation(err) {
			return repo.AppUser{}, errAccountConflict
		}
		if err != nil {
			return repo.AppUser{}, fmt.Errorf("create user: %w", err)
		}
	} else if err != nil {
		return repo.AppUser{}, fmt.Errorf("find user by email: %w", err)
	}

	_, err = q.CreateIdentity(ctx, repo.CreateIdentityParams{
		UserID:          user.ID,
		Provider:        providerGoogle,
		ProviderSubject: p.Subject,
		ProviderEmail:   text(p.Email),
	})
	if isUniqueViolation(err) {
		return repo.AppUser{}, errAccountConflict
	}
	if err != nil {
		return repo.AppUser{}, fmt.Errorf("create identity: %w", err)
	}
	return user, nil
}

func (s *Service) Refresh(ctx context.Context, raw string) (Tokens, error) {
	hash, ok := hashRefreshToken(raw)
	if !ok {
		return Tokens{}, ErrRefreshInvalid
	}
	now := s.now()
	next, nextHash := nextRefreshToken(s.refreshKey, raw)

	var row repo.GetRefreshTokenByHashRow
	var outcome error
	err := s.store.InTx(ctx, func(q Queries) error {
		var err error
		row, err = q.GetRefreshTokenByHash(ctx, hash)
		if errors.Is(err, pgx.ErrNoRows) {
			outcome = ErrRefreshInvalid
			return nil
		}
		if err != nil {
			return fmt.Errorf("find refresh token: %w", err)
		}
		if row.SessionRevokedAt != nil {
			user, err := q.GetUserByID(ctx, row.UserID)
			if err != nil {
				return fmt.Errorf("load user: %w", err)
			}
			outcome = ErrRefreshInvalid
			if user.Status != statusActive {
				outcome = ErrAccountDisabled
			}
			return nil
		}
		if !now.Before(row.SessionExpiresAt) || !now.Before(row.ExpiresAt) {
			outcome = ErrRefreshInvalid
			return nil
		}
		repeat := row.UsedAt != nil
		if repeat {
			unused, err := nextTokenUnused(ctx, q, row, nextHash)
			if err != nil {
				return err
			}
			if !unused {
				outcome = ErrRefreshInvalid
				return revokeSession(ctx, q, row.SessionID, reasonRefreshReuse)
			}
		} else {
			marked, err := q.MarkRefreshTokenUsed(ctx, row.ID)
			if err != nil {
				return fmt.Errorf("mark refresh token used: %w", err)
			}
			if marked == 0 {
				outcome = ErrRefreshInvalid
				return revokeSession(ctx, q, row.SessionID, reasonRefreshReuse)
			}
		}
		user, err := q.GetUserByID(ctx, row.UserID)
		if err != nil {
			return fmt.Errorf("load user: %w", err)
		}
		if user.Status != statusActive {
			outcome = ErrAccountDisabled
			return revokeSession(ctx, q, row.SessionID, reasonAccountDisabled)
		}
		if repeat {
			return nil
		}
		if err := q.CreateRefreshToken(ctx, repo.CreateRefreshTokenParams{
			SessionID: row.SessionID,
			TokenHash: nextHash,
			ExpiresAt: row.SessionExpiresAt,
		}); err != nil {
			return fmt.Errorf("create refresh token: %w", err)
		}
		if err := q.TouchAuthSession(ctx, row.SessionID); err != nil {
			return fmt.Errorf("touch session: %w", err)
		}
		return nil
	})
	if err != nil {
		return Tokens{}, err
	}
	if outcome != nil {
		return Tokens{}, outcome
	}
	return s.tokens(row.UserID, row.SessionID, next, row.SessionExpiresAt, now)
}

func nextTokenUnused(ctx context.Context, q Queries, row repo.GetRefreshTokenByHashRow, nextHash []byte) (bool, error) {
	if !row.UsedRecently {
		return false, nil
	}
	next, err := q.GetRefreshTokenByHash(ctx, nextHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("find next refresh token: %w", err)
	}
	return next.UsedAt == nil && next.SessionRevokedAt == nil, nil
}

func (s *Service) Authenticate(ctx context.Context, raw string) (Principal, error) {
	token, err := s.signer.parse(raw, s.now(), false)
	if err != nil {
		return Principal{}, err
	}
	user, err := s.store.Queries().GetUserByID(ctx, token.UserID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Principal{}, ErrUnauthenticated
	}
	if err != nil {
		return Principal{}, fmt.Errorf("load user: %w", err)
	}
	if user.Status != statusActive {
		return Principal{}, ErrAccountDisabled
	}
	return Principal{User: user, SessionID: token.SessionID, AccessExpiresAt: token.ExpiresAt}, nil
}

func (s *Service) Logout(ctx context.Context, rawAccess, rawRefresh string) error {
	if rawAccess != "" {
		if token, err := s.signer.parse(rawAccess, s.now(), true); err == nil {
			return s.store.InTx(ctx, func(q Queries) error {
				session, err := q.GetAuthSession(ctx, token.SessionID)
				if errors.Is(err, pgx.ErrNoRows) {
					return nil
				}
				if err != nil {
					return fmt.Errorf("load session: %w", err)
				}
				if session.UserID != token.UserID {
					return ErrUnauthenticated
				}
				return revokeSession(ctx, q, session.ID, reasonSignOut)
			})
		}
	}
	if hash, ok := hashRefreshToken(rawRefresh); ok {
		return s.store.InTx(ctx, func(q Queries) error {
			row, err := q.GetRefreshTokenByHash(ctx, hash)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrUnauthenticated
			}
			if err != nil {
				return fmt.Errorf("find refresh token: %w", err)
			}
			return revokeSession(ctx, q, row.SessionID, reasonSignOut)
		})
	}
	return ErrUnauthenticated
}

func (s *Service) LogoutAll(ctx context.Context, userID uuid.UUID) error {
	_, err := s.store.Queries().RevokeUserAuthSessions(ctx, repo.RevokeUserAuthSessionsParams{
		UserID:       userID,
		RevokeReason: text(reasonSignOutAll),
	})
	if err != nil {
		return fmt.Errorf("revoke sessions: %w", err)
	}
	return nil
}

func (s *Service) PlatformRoles(ctx context.Context, userID uuid.UUID) ([]string, error) {
	roles, err := s.store.Queries().ListUserPlatformRoles(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("list platform roles: %w", err)
	}
	if roles == nil {
		roles = []string{}
	}
	return roles, nil
}

func (s *Service) UpdateDisplayName(ctx context.Context, userID uuid.UUID, name string) (repo.AppUser, error) {
	user, err := s.store.Queries().UpdateUserDisplayName(ctx, repo.UpdateUserDisplayNameParams{ID: userID, DisplayName: name})
	if errors.Is(err, pgx.ErrNoRows) {
		return repo.AppUser{}, ErrUnauthenticated
	}
	if err != nil {
		return repo.AppUser{}, fmt.Errorf("update display name: %w", err)
	}
	return user, nil
}

func cleanDisplayName(raw string) (string, string) {
	name := strings.Join(strings.Fields(raw), " ")
	if strings.ContainsFunc(name, unicode.IsControl) {
		return "", "invalid_format"
	}
	switch n := utf8.RuneCountInString(name); {
	case n < minDisplayNameLen:
		return "", "too_short"
	case n > maxDisplayNameLen:
		return "", "too_long"
	}
	return name, ""
}

func (s *Service) tokens(userID uuid.UUID, sessionID int64, refresh string, sessionExpiresAt, now time.Time) (Tokens, error) {
	access, accessExpiresAt, err := s.signer.issue(userID, sessionID, now)
	if err != nil {
		return Tokens{}, err
	}
	return Tokens{
		Access:           access,
		AccessExpiresAt:  accessExpiresAt,
		Refresh:          refresh,
		SessionExpiresAt: sessionExpiresAt,
	}, nil
}

func revokeSession(ctx context.Context, q Queries, sessionID int64, reason string) error {
	if _, err := q.RevokeAuthSession(ctx, repo.RevokeAuthSessionParams{ID: sessionID, RevokeReason: text(reason)}); err != nil {
		return fmt.Errorf("revoke session: %w", err)
	}
	return nil
}

func safeReturnTo(s string) string {
	if len(s) < 2 || len(s) > maxReturnToLen || s[0] != '/' || s[1] == '/' || s[1] == '\\' {
		return defaultReturnTo
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == '\\' {
			return defaultReturnTo
		}
	}
	u, err := url.Parse(s)
	if err != nil || u.Scheme != "" || u.Host != "" || u.User != nil {
		return defaultReturnTo
	}
	return s
}

func displayName(name, email string) string {
	local, _, _ := strings.Cut(email, "@")
	for _, candidate := range []string{name, local} {
		c := strings.Join(strings.Fields(candidate), " ")
		if r := []rune(c); len(r) > maxDisplayNameLen {
			c = strings.TrimSpace(string(r[:maxDisplayNameLen]))
		}
		if utf8.RuneCountInString(c) >= minDisplayNameLen {
			return c
		}
	}
	return fallbackDisplayName
}

func avatarURL(picture string) pgtype.Text {
	if !strings.HasPrefix(picture, "https://") || len(picture) > maxAvatarURLLen {
		return pgtype.Text{}
	}
	return text(picture)
}

func userAgentText(ua string) pgtype.Text {
	ua = strings.ToValidUTF8(strings.ReplaceAll(ua, "\x00", ""), "")
	if r := []rune(ua); len(r) > maxUserAgentLen {
		ua = string(r[:maxUserAgentLen])
	}
	if ua == "" {
		return pgtype.Text{}
	}
	return text(ua)
}

func text(s string) pgtype.Text {
	return pgtype.Text{String: s, Valid: true}
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeRefreshToken struct {
	ID        int64
	SessionID int64
	Hash      []byte
	ExpiresAt time.Time
	UsedAt    *time.Time
}

type fakeState struct {
	users      map[uuid.UUID]repo.AppUser
	identities map[int64]repo.UserIdentity
	sessions   map[int64]repo.AuthSession
	refresh    map[int64]fakeRefreshToken
	roles      map[uuid.UUID][]string
	nextID     int64
}

func (s fakeState) clone() fakeState {
	return fakeState{
		users:      maps.Clone(s.users),
		identities: maps.Clone(s.identities),
		sessions:   maps.Clone(s.sessions),
		refresh:    maps.Clone(s.refresh),
		roles:      maps.Clone(s.roles),
		nextID:     s.nextID,
	}
}

type fakeStore struct {
	txMu sync.Mutex
	mu   sync.Mutex
	fakeState
	now       func() time.Time
	updateErr error
	userReads int
}

func newFakeStore(now func() time.Time) *fakeStore {
	return &fakeStore{
		now: now,
		fakeState: fakeState{
			users:      map[uuid.UUID]repo.AppUser{},
			identities: map[int64]repo.UserIdentity{},
			sessions:   map[int64]repo.AuthSession{},
			refresh:    map[int64]fakeRefreshToken{},
			roles:      map[uuid.UUID][]string{},
		},
	}
}

func (f *fakeStore) Queries() Queries { return f }

func (f *fakeStore) InTx(_ context.Context, fn func(q Queries) error) error {
	f.txMu.Lock()
	defer f.txMu.Unlock()
	f.mu.Lock()
	snapshot := f.fakeState.clone()
	f.mu.Unlock()
	if err := fn(f); err != nil {
		f.mu.Lock()
		f.fakeState = snapshot
		f.mu.Unlock()
		return err
	}
	return nil
}

func uniqueViolation() error { return &pgconn.PgError{Code: "23505"} }

func (f *fakeStore) id() int64 {
	f.nextID++
	return f.nextID
}

func (f *fakeStore) GetIdentityByProviderSubject(_ context.Context, arg repo.GetIdentityByProviderSubjectParams) (repo.UserIdentity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, i := range f.identities {
		if i.Provider == arg.Provider && i.ProviderSubject == arg.ProviderSubject {
			return i, nil
		}
	}
	return repo.UserIdentity{}, pgx.ErrNoRows
}

func (f *fakeStore) CreateIdentity(_ context.Context, arg repo.CreateIdentityParams) (repo.UserIdentity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, i := range f.identities {
		if (i.Provider == arg.Provider && i.ProviderSubject == arg.ProviderSubject) || (i.UserID == arg.UserID && i.Provider == arg.Provider) {
			return repo.UserIdentity{}, uniqueViolation()
		}
	}
	i := repo.UserIdentity{ID: f.id(), UserID: arg.UserID, Provider: arg.Provider, ProviderSubject: arg.ProviderSubject, ProviderEmail: arg.ProviderEmail, CreatedAt: f.now(), LastUsedAt: f.now()}
	f.identities[i.ID] = i
	return i, nil
}

func (f *fakeStore) TouchIdentity(_ context.Context, arg repo.TouchIdentityParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := f.identities[arg.ID]
	i.LastUsedAt, i.ProviderEmail = f.now(), arg.ProviderEmail
	f.identities[arg.ID] = i
	return nil
}

func (f *fakeStore) GetUserByID(_ context.Context, id uuid.UUID) (repo.AppUser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.userReads++
	u, ok := f.users[id]
	if !ok {
		return repo.AppUser{}, pgx.ErrNoRows
	}
	return u, nil
}

func (f *fakeStore) GetUserByEmail(_ context.Context, email string) (repo.AppUser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range f.users {
		if strings.EqualFold(u.Email, email) {
			return u, nil
		}
	}
	return repo.AppUser{}, pgx.ErrNoRows
}

func (f *fakeStore) CreateUser(_ context.Context, arg repo.CreateUserParams) (repo.AppUser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range f.users {
		if strings.EqualFold(u.Email, arg.Email) || u.ID == arg.ID {
			return repo.AppUser{}, uniqueViolation()
		}
	}
	n := len([]rune(arg.DisplayName))
	if n < 3 || n > 80 {
		return repo.AppUser{}, &pgconn.PgError{Code: "23514"}
	}
	u := repo.AppUser{ID: arg.ID, Email: arg.Email, DisplayName: arg.DisplayName, AvatarUrl: arg.AvatarUrl, Status: statusActive, CreatedAt: f.now(), UpdatedAt: f.now()}
	f.users[u.ID] = u
	return u, nil
}

func (f *fakeStore) UpdateUserLastLogin(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	u := f.users[id]
	now := f.now()
	u.LastLoginAt = &now
	f.users[id] = u
	return nil
}

func (f *fakeStore) UpdateUserDisplayName(_ context.Context, arg repo.UpdateUserDisplayNameParams) (repo.AppUser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateErr != nil {
		return repo.AppUser{}, f.updateErr
	}
	u, ok := f.users[arg.ID]
	if !ok {
		return repo.AppUser{}, pgx.ErrNoRows
	}
	u.DisplayName = arg.DisplayName
	f.users[arg.ID] = u
	return u, nil
}

func (f *fakeStore) ListUserPlatformRoles(_ context.Context, userID uuid.UUID) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.roles[userID]), nil
}

func (f *fakeStore) CreateAuthSession(_ context.Context, arg repo.CreateAuthSessionParams) (repo.AuthSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if arg.UserAgent.Valid && len([]rune(arg.UserAgent.String)) > 512 {
		return repo.AuthSession{}, &pgconn.PgError{Code: "23514"}
	}
	s := repo.AuthSession{ID: f.id(), UserID: arg.UserID, UserAgent: arg.UserAgent, CreatedAt: f.now(), LastUsedAt: f.now(), ExpiresAt: arg.ExpiresAt}
	f.sessions[s.ID] = s
	return s, nil
}

func (f *fakeStore) GetAuthSession(_ context.Context, id int64) (repo.AuthSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return repo.AuthSession{}, pgx.ErrNoRows
	}
	return s, nil
}

func (f *fakeStore) TouchAuthSession(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[id]
	s.LastUsedAt = f.now()
	f.sessions[id] = s
	return nil
}

func (f *fakeStore) revoke(s repo.AuthSession, reason string) repo.AuthSession {
	now := f.now()
	s.RevokedAt = &now
	s.RevokeReason = text(reason)
	return s
}

func (f *fakeStore) RevokeAuthSession(_ context.Context, arg repo.RevokeAuthSessionParams) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[arg.ID]
	if !ok || s.RevokedAt != nil {
		return 0, nil
	}
	f.sessions[arg.ID] = f.revoke(s, arg.RevokeReason.String)
	return 1, nil
}

func (f *fakeStore) RevokeUserAuthSessions(_ context.Context, arg repo.RevokeUserAuthSessionsParams) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var n int64
	for id, s := range f.sessions {
		if s.UserID == arg.UserID && s.RevokedAt == nil {
			f.sessions[id] = f.revoke(s, arg.RevokeReason.String)
			n++
		}
	}
	return n, nil
}

func (f *fakeStore) CreateRefreshToken(_ context.Context, arg repo.CreateRefreshTokenParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(arg.TokenHash) != 32 {
		return &pgconn.PgError{Code: "23514"}
	}
	for _, t := range f.refresh {
		if bytes.Equal(t.Hash, arg.TokenHash) || (t.SessionID == arg.SessionID && t.UsedAt == nil) {
			return uniqueViolation()
		}
	}
	t := fakeRefreshToken{ID: f.id(), SessionID: arg.SessionID, Hash: arg.TokenHash, ExpiresAt: arg.ExpiresAt}
	f.refresh[t.ID] = t
	return nil
}

func (f *fakeStore) GetRefreshTokenByHash(_ context.Context, hash []byte) (repo.GetRefreshTokenByHashRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range f.refresh {
		if bytes.Equal(t.Hash, hash) {
			s := f.sessions[t.SessionID]
			return repo.GetRefreshTokenByHashRow{ID: t.ID, SessionID: t.SessionID, ExpiresAt: t.ExpiresAt, UsedAt: t.UsedAt, UsedRecently: t.UsedAt != nil && f.now().Sub(*t.UsedAt) < 30*time.Second, UserID: s.UserID, SessionExpiresAt: s.ExpiresAt, SessionRevokedAt: s.RevokedAt}, nil
		}
	}
	return repo.GetRefreshTokenByHashRow{}, pgx.ErrNoRows
}

func (f *fakeStore) MarkRefreshTokenUsed(_ context.Context, id int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.refresh[id]
	if !ok || t.UsedAt != nil {
		return 0, nil
	}
	now := f.now()
	t.UsedAt = &now
	f.refresh[id] = t
	return 1, nil
}

func (f *fakeStore) session(t *testing.T, id int64) repo.AuthSession {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		t.Fatalf("session %d not found", id)
	}
	return s
}

func (f *fakeStore) setStatus(id uuid.UUID, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u := f.users[id]
	u.Status = status
	f.users[id] = u
}

func (f *fakeStore) counts() (users, identities, sessions int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.users), len(f.identities), len(f.sessions)
}

type idpGrant struct {
	challenge   string
	nonce       string
	redirectURI string
}

type fakeIDP struct {
	t        *testing.T
	srv      *httptest.Server
	key      *rsa.PrivateKey
	clientID string
	secret   string

	mu      sync.Mutex
	grants  map[string]idpGrant
	subject string
	email   string
	name    string
	picture string
	edit    func(jwt.MapClaims)
}

func newFakeIDP(t *testing.T) *fakeIDP {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	idp := &fakeIDP{
		t:        t,
		key:      key,
		clientID: "test-client",
		secret:   "test-secret",
		grants:   map[string]idpGrant{},
		subject:  "google-sub-1",
		email:    "jane@example.com",
		name:     "Jane Doe",
		picture:  "https://example.com/jane.png",
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", idp.discovery)
	mux.HandleFunc("GET /jwks", idp.jwks)
	mux.HandleFunc("POST /token", idp.token)
	idp.srv = httptest.NewServer(mux)
	t.Cleanup(idp.srv.Close)
	return idp
}

func (idp *fakeIDP) discovery(w http.ResponseWriter, _ *http.Request) {
	_ = json.NewEncoder(w).Encode(map[string]any{
		"issuer":                                idp.srv.URL,
		"authorization_endpoint":                idp.srv.URL + "/authorize",
		"token_endpoint":                        idp.srv.URL + "/token",
		"jwks_uri":                              idp.srv.URL + "/jwks",
		"id_token_signing_alg_values_supported": []string{"RS256"},
	})
}

func (idp *fakeIDP) jwks(w http.ResponseWriter, _ *http.Request) {
	b64 := base64.RawURLEncoding.EncodeToString
	_ = json.NewEncoder(w).Encode(map[string]any{
		"keys": []map[string]string{{
			"kty": "RSA",
			"kid": "idp-key",
			"alg": "RS256",
			"use": "sig",
			"n":   b64(idp.key.N.Bytes()),
			"e":   b64(big.NewInt(int64(idp.key.E)).Bytes()),
		}},
	})
}

func (idp *fakeIDP) authorize(authURL string) string {
	idp.t.Helper()
	u, err := url.Parse(authURL)
	if err != nil {
		idp.t.Fatal(err)
	}
	q := u.Query()
	if q.Get("client_id") != idp.clientID || q.Get("response_type") != "code" || q.Get("code_challenge_method") != "S256" || q.Get("redirect_uri") == "" {
		idp.t.Fatalf("unexpected authorize request %s", authURL)
	}
	code := rand.Text()
	idp.mu.Lock()
	idp.grants[code] = idpGrant{challenge: q.Get("code_challenge"), nonce: q.Get("nonce"), redirectURI: q.Get("redirect_uri")}
	idp.mu.Unlock()
	return code
}

func (idp *fakeIDP) token(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	id, secret, ok := r.BasicAuth()
	if !ok {
		id, secret = r.PostForm.Get("client_id"), r.PostForm.Get("client_secret")
	}
	if id != idp.clientID || secret != idp.secret {
		writeOAuthError(w, "invalid_client")
		return
	}
	idp.mu.Lock()
	grant, ok := idp.grants[r.PostForm.Get("code")]
	delete(idp.grants, r.PostForm.Get("code"))
	idp.mu.Unlock()
	if !ok || r.PostForm.Get("grant_type") != "authorization_code" || r.PostForm.Get("redirect_uri") != grant.redirectURI {
		writeOAuthError(w, "invalid_grant")
		return
	}
	sum := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
	if base64.RawURLEncoding.EncodeToString(sum[:]) != grant.challenge {
		writeOAuthError(w, "invalid_grant")
		return
	}

	now := time.Now()
	idp.mu.Lock()
	claims := jwt.MapClaims{
		"iss":            idp.srv.URL,
		"aud":            idp.clientID,
		"sub":            idp.subject,
		"iat":            now.Unix(),
		"exp":            now.Add(time.Hour).Unix(),
		"nonce":          grant.nonce,
		"email":          idp.email,
		"email_verified": true,
		"name":           idp.name,
		"picture":        idp.picture,
	}
	if idp.edit != nil {
		idp.edit(claims)
	}
	idp.mu.Unlock()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = "idp-key"
	signed, err := token.SignedString(idp.key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token": "google-access-token",
		"token_type":   "Bearer",
		"expires_in":   3600,
		"id_token":     signed,
	})
}

func writeOAuthError(w http.ResponseWriter, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
}

func userParams(email string) repo.CreateUserParams {
	return repo.CreateUserParams{ID: uuid.Must(uuid.NewV7()), Email: email, DisplayName: "Existing User"}
}

func identityParams(userID uuid.UUID, subject string) repo.CreateIdentityParams {
	return repo.CreateIdentityParams{UserID: userID, Provider: providerGoogle, ProviderSubject: subject}
}

func revokeParams(id int64) repo.RevokeAuthSessionParams {
	return repo.RevokeAuthSessionParams{ID: id, RevokeReason: text("admin")}
}

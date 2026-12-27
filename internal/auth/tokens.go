package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const (
	AccessTokenTTL     = 15 * time.Minute
	SessionTTL         = 30 * 24 * time.Hour
	refreshTokenBytes  = 32
	refreshTokenLength = 43
	refreshKeyInfo     = "quezen refresh token"
	maxAccessTokenLen  = 4096
)

type accessClaims struct {
	jwt.RegisteredClaims
	SessionID string `json:"sid"`
}

type accessToken struct {
	UserID    uuid.UUID
	SessionID int64
	ExpiresAt time.Time
}

type Signer struct {
	key      ed25519.PrivateKey
	pub      ed25519.PublicKey
	keyID    string
	issuer   string
	audience string
}

func NewSigner(key ed25519.PrivateKey, keyID, issuer, audience string) *Signer {
	return &Signer{
		key:      key,
		pub:      key.Public().(ed25519.PublicKey),
		keyID:    keyID,
		issuer:   issuer,
		audience: audience,
	}
}

func (s *Signer) issue(userID uuid.UUID, sessionID int64, now time.Time) (string, time.Time, error) {
	exp := now.Add(AccessTokenTTL)
	claims := accessClaims{
		Issuer:    s.issuer,
		Audience:  jwt.ClaimStrings{s.audience},
		Subject:   userID.String(),
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(exp),
		ID:        uuid.NewString(),
		SessionID: strconv.FormatInt(sessionID, 10),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = s.keyID
	signed, err := token.SignedString(s.key)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign access token: %w", err)
	}
	return signed, exp, nil
}

func (s *Signer) parse(raw string, now time.Time, allowExpired bool) (accessToken, error) {
	if len(raw) > maxAccessTokenLen {
		return accessToken{}, ErrUnauthenticated
	}
	opts := []jwt.ParserOption{
		jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}),
		jwt.WithIssuer(s.issuer),
		jwt.WithAudience(s.audience),
		jwt.WithExpirationRequired(),
	}
	if allowExpired {
		opts = append(opts, jwt.WithTimeFunc(func() time.Time { return now.Add(-SessionTTL) }))
	} else {
		opts = append(opts, jwt.WithIssuedAt(), jwt.WithTimeFunc(func() time.Time { return now }))
	}

	var claims accessClaims
	if _, err := jwt.ParseWithClaims(raw, &claims, s.keyFunc, opts...); err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return accessToken{}, ErrTokenExpired
		}
		return accessToken{}, ErrUnauthenticated
	}

	userID, err := uuid.Parse(claims.Subject)
	if err != nil {
		return accessToken{}, ErrUnauthenticated
	}
	sessionID, err := strconv.ParseInt(claims.SessionID, 10, 64)
	if err != nil || sessionID < 1 {
		return accessToken{}, ErrUnauthenticated
	}
	if claims.ID == "" {
		return accessToken{}, ErrUnauthenticated
	}
	return accessToken{UserID: userID, SessionID: sessionID, ExpiresAt: claims.ExpiresAt.Time}, nil
}

func (s *Signer) keyFunc(t *jwt.Token) (any, error) {
	if kid, _ := t.Header["kid"].(string); kid != s.keyID {
		return nil, errors.New("unknown key id")
	}
	return s.pub, nil
}

func newRefreshToken() (string, []byte) {
	b := make([]byte, refreshTokenBytes)
	_, _ = rand.Read(b)
	raw := base64.RawURLEncoding.EncodeToString(b)
	hash := sha256.Sum256([]byte(raw))
	return raw, hash[:]
}

func newRefreshKey(secret []byte) ([]byte, error) {
	key, err := hkdf.Key(sha256.New, secret, nil, refreshKeyInfo, sha256.Size)
	if err != nil {
		return nil, fmt.Errorf("derive refresh token key: %w", err)
	}
	return key, nil
}

func nextRefreshToken(key []byte, raw string) (string, []byte) {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(raw))
	next := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	hash := sha256.Sum256([]byte(next))
	return next, hash[:]
}

func hashRefreshToken(raw string) ([]byte, bool) {
	if len(raw) != refreshTokenLength {
		return nil, false
	}
	if _, err := base64.RawURLEncoding.DecodeString(raw); err != nil {
		return nil, false
	}
	hash := sha256.Sum256([]byte(raw))
	return hash[:], true
}

type sealer struct {
	aead cipher.AEAD
}

func newSealer(key []byte) (*sealer, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("sign-in cookie key: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("sign-in cookie key: %w", err)
	}
	return &sealer{aead: aead}, nil
}

func (s *sealer) seal(name string, v any) (string, error) {
	plain, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, s.aead.NonceSize())
	_, _ = rand.Read(nonce)
	return base64.RawURLEncoding.EncodeToString(s.aead.Seal(nonce, nonce, plain, []byte(name))), nil
}

func (s *sealer) open(name, sealed string, v any) error {
	b, err := base64.RawURLEncoding.DecodeString(sealed)
	if err != nil {
		return err
	}
	if len(b) < s.aead.NonceSize() {
		return errors.New("sealed value too short")
	}
	n := s.aead.NonceSize()
	plain, err := s.aead.Open(nil, b[:n], b[n:], []byte(name))
	if err != nil {
		return err
	}
	return json.Unmarshal(plain, v)
}

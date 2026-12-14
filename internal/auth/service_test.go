package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	testSecret   = "test-secret-that-is-at-least-32-bytes-long"
	testAudience = "test-aud"
	testIssuer   = "test-iss"
)

type fakeUsers struct {
	getUserByID func(uuid.UUID) (repo.AppUser, error)
}

func (f *fakeUsers) GetUserByID(_ context.Context, id uuid.UUID) (repo.AppUser, error) {
	return f.getUserByID(id)
}

func newTestService(users userGetter) *AuthService {
	return NewAuthService(users, NewJWTAuthenticator(testSecret, testAudience, testIssuer, time.Hour))
}

func signToken(t *testing.T, method jwt.SigningMethod, claims jwt.RegisteredClaims) string {
	t.Helper()
	token, err := jwt.NewWithClaims(method, claims).SignedString([]byte(testSecret))
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestAuthenticateToken(t *testing.T) {
	userID := uuid.Must(uuid.NewV7())
	svc := newTestService(&fakeUsers{
		getUserByID: func(id uuid.UUID) (repo.AppUser, error) {
			if id != userID {
				return repo.AppUser{}, pgx.ErrNoRows
			}
			return repo.AppUser{ID: id, Email: "jane@example.com", DisplayName: "Jane"}, nil
		},
	})

	now := time.Now()
	valid := jwt.RegisteredClaims{
		Subject:   userID.String(),
		Audience:  jwt.ClaimStrings{testAudience},
		Issuer:    testIssuer,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour)),
	}
	with := func(edit func(*jwt.RegisteredClaims)) jwt.RegisteredClaims {
		c := valid
		edit(&c)
		return c
	}

	tests := []struct {
		name    string
		token   string
		wantErr error
	}{
		{"valid", signToken(t, jwt.SigningMethodHS256, valid), nil},
		{"expired", signToken(t, jwt.SigningMethodHS256, with(func(c *jwt.RegisteredClaims) {
			c.ExpiresAt = jwt.NewNumericDate(now.Add(-time.Minute))
		})), ErrInvalidToken},
		{"no expiry", signToken(t, jwt.SigningMethodHS256, with(func(c *jwt.RegisteredClaims) {
			c.ExpiresAt = nil
		})), ErrInvalidToken},
		{"wrong audience", signToken(t, jwt.SigningMethodHS256, with(func(c *jwt.RegisteredClaims) {
			c.Audience = jwt.ClaimStrings{"other"}
		})), ErrInvalidToken},
		{"wrong issuer", signToken(t, jwt.SigningMethodHS256, with(func(c *jwt.RegisteredClaims) {
			c.Issuer = "other"
		})), ErrInvalidToken},
		{"wrong algorithm", signToken(t, jwt.SigningMethodHS512, valid), ErrInvalidToken},
		{"wrong secret", func() string {
			s, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, valid).SignedString([]byte("another-secret-that-is-32-bytes-long!"))
			return s
		}(), ErrInvalidToken},
		{"malformed", "not-a-jwt", ErrInvalidToken},
		{"non-uuid subject", signToken(t, jwt.SigningMethodHS256, with(func(c *jwt.RegisteredClaims) {
			c.Subject = "not-a-uuid"
		})), ErrInvalidTokenUserID},
		{"unknown user", signToken(t, jwt.SigningMethodHS256, with(func(c *jwt.RegisteredClaims) {
			c.Subject = uuid.Must(uuid.NewV7()).String()
		})), ErrUserNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user, err := svc.AuthenticateToken(context.Background(), tt.token)
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("error = %v", err)
				}
				if user.ID != userID || user.DisplayName != "Jane" || user.Email != "jane@example.com" {
					t.Fatalf("user = %+v", user)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestAuthenticateTokenNoneAlgorithm(t *testing.T) {
	svc := newTestService(&fakeUsers{})
	token, err := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
		Subject:   uuid.Must(uuid.NewV7()).String(),
		Audience:  jwt.ClaimStrings{testAudience},
		Issuer:    testIssuer,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := svc.AuthenticateToken(context.Background(), token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("error = %v, want ErrInvalidToken", err)
	}
}

func TestGeneratedTokenRoundTrip(t *testing.T) {
	ja := NewJWTAuthenticator(testSecret, testAudience, testIssuer, time.Hour)
	id := uuid.Must(uuid.NewV7())

	token, err := ja.GenerateToken(id)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := ja.ValidateToken(token)
	if err != nil {
		t.Fatalf("ValidateToken() error = %v", err)
	}
	if claims.Subject != id.String() || claims.Issuer != testIssuer || claims.IssuedAt == nil {
		t.Fatalf("claims = %+v", claims)
	}
}

package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"golang.org/x/crypto/bcrypt"
)

const (
	testSecret   = "test-secret-that-is-at-least-32-bytes-long"
	testAudience = "test-aud"
	testIssuer   = "test-iss"
)

type fakeStore struct {
	createUser     func(repo.CreateUserParams) (repo.CreateUserRow, error)
	getUserByID    func(uuid.UUID) (repo.GetUserByIDRow, error)
	getUserByEmail func(string) (repo.User, error)
}

func (f *fakeStore) CreateUser(_ context.Context, arg repo.CreateUserParams) (repo.CreateUserRow, error) {
	return f.createUser(arg)
}

func (f *fakeStore) GetUserByID(_ context.Context, id uuid.UUID) (repo.GetUserByIDRow, error) {
	return f.getUserByID(id)
}

func (f *fakeStore) GetUserForLoginByEmail(_ context.Context, email string) (repo.User, error) {
	return f.getUserByEmail(email)
}

func newTestService(store Store) *AuthService {
	return NewAuthService(store, NewJWTAuthenticator(testSecret, testAudience, testIssuer, time.Hour))
}

func TestSignUpHashesPassword(t *testing.T) {
	var stored repo.CreateUserParams
	svc := newTestService(&fakeStore{
		createUser: func(arg repo.CreateUserParams) (repo.CreateUserRow, error) {
			stored = arg
			return repo.CreateUserRow{ID: arg.ID, Username: arg.Username, Email: arg.Email}, nil
		},
	})

	req := signUpUserPayload{Username: "jane", Email: "jane@example.com", Password: "s3cret-pass"}
	user, token, err := svc.SignUpUser(context.Background(), req)
	if err != nil {
		t.Fatalf("SignUpUser() error = %v", err)
	}

	if !stored.PasswordHash.Valid || stored.PasswordHash.String == req.Password {
		t.Fatal("password stored in plaintext or not at all")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(stored.PasswordHash.String), []byte(req.Password)); err != nil {
		t.Fatalf("stored hash does not match password: %v", err)
	}
	if stored.ID.Version() != 7 {
		t.Fatalf("user id version = %d, want 7", stored.ID.Version())
	}
	if token == "" || user.ID != stored.ID {
		t.Fatalf("got user %+v token %q", user, token)
	}
}

func TestSignUpDuplicateUser(t *testing.T) {
	svc := newTestService(&fakeStore{
		createUser: func(repo.CreateUserParams) (repo.CreateUserRow, error) {
			return repo.CreateUserRow{}, &pgconn.PgError{Code: "23505"}
		},
	})

	_, _, err := svc.SignUpUser(context.Background(), signUpUserPayload{Username: "jane", Email: "jane@example.com", Password: "s3cret-pass"})
	if !errors.Is(err, ErrDuplicateUser) {
		t.Fatalf("error = %v, want ErrDuplicateUser", err)
	}
}

func TestSignUpOtherDatabaseError(t *testing.T) {
	dbErr := &pgconn.PgError{Code: "23503"}
	svc := newTestService(&fakeStore{
		createUser: func(repo.CreateUserParams) (repo.CreateUserRow, error) {
			return repo.CreateUserRow{}, dbErr
		},
	})

	_, _, err := svc.SignUpUser(context.Background(), signUpUserPayload{Username: "jane", Email: "jane@example.com", Password: "s3cret-pass"})
	if errors.Is(err, ErrDuplicateUser) || !errors.Is(err, dbErr) {
		t.Fatalf("error = %v, want wrapped database error", err)
	}
}

func TestSignIn(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("s3cret-pass"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	user := repo.User{
		ID:           uuid.Must(uuid.NewV7()),
		Email:        "jane@example.com",
		PasswordHash: pgtype.Text{String: string(hash), Valid: true},
	}
	dbErr := errors.New("connection refused")

	tests := []struct {
		name     string
		email    string
		password string
		wantErr  error
	}{
		{"valid credentials", "jane@example.com", "s3cret-pass", nil},
		{"unknown email", "nobody@example.com", "s3cret-pass", ErrInvalidCredentials},
		{"wrong password", "jane@example.com", "wrong-pass", ErrInvalidCredentials},
		{"database error", "broken@example.com", "s3cret-pass", dbErr},
		{"no password set", "oauth@example.com", "s3cret-pass", ErrNoPasswordSet},
	}

	svc := newTestService(&fakeStore{
		getUserByEmail: func(email string) (repo.User, error) {
			switch email {
			case user.Email:
				return user, nil
			case "broken@example.com":
				return repo.User{}, dbErr
			case "oauth@example.com":
				return repo.User{ID: uuid.Must(uuid.NewV7()), Email: email}, nil
			default:
				return repo.User{}, pgx.ErrNoRows
			}
		},
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, token, err := svc.SignInUser(context.Background(), signInUserPayload{Email: tt.email, Password: tt.password})
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("error = %v", err)
				}
				if got.ID != user.ID || token == "" {
					t.Fatalf("got user %v token %q", got.ID, token)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == dbErr && errors.Is(err, ErrInvalidCredentials) {
				t.Fatal("database error hidden as invalid credentials")
			}
		})
	}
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
	svc := newTestService(&fakeStore{
		getUserByID: func(id uuid.UUID) (repo.GetUserByIDRow, error) {
			if id != userID {
				return repo.GetUserByIDRow{}, pgx.ErrNoRows
			}
			return repo.GetUserByIDRow{ID: id, Username: "jane", Email: "jane@example.com"}, nil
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
				if user.ID != userID || user.Username != "jane" {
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
	svc := newTestService(&fakeStore{})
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

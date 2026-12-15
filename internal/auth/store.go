package auth

import (
	"context"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Queries interface {
	GetIdentityByProviderSubject(ctx context.Context, arg repo.GetIdentityByProviderSubjectParams) (repo.UserIdentity, error)
	CreateIdentity(ctx context.Context, arg repo.CreateIdentityParams) (repo.UserIdentity, error)
	TouchIdentity(ctx context.Context, arg repo.TouchIdentityParams) error
	GetUserByID(ctx context.Context, id uuid.UUID) (repo.AppUser, error)
	GetUserByEmail(ctx context.Context, email string) (repo.AppUser, error)
	CreateUser(ctx context.Context, arg repo.CreateUserParams) (repo.AppUser, error)
	UpdateUserLastLogin(ctx context.Context, id uuid.UUID) error
	UpdateUserDisplayName(ctx context.Context, arg repo.UpdateUserDisplayNameParams) (repo.AppUser, error)
	ListUserPlatformRoles(ctx context.Context, userID uuid.UUID) ([]string, error)
	CreateAuthSession(ctx context.Context, arg repo.CreateAuthSessionParams) (repo.AuthSession, error)
	GetAuthSession(ctx context.Context, id int64) (repo.AuthSession, error)
	TouchAuthSession(ctx context.Context, id int64) error
	RevokeAuthSession(ctx context.Context, arg repo.RevokeAuthSessionParams) (int64, error)
	RevokeUserAuthSessions(ctx context.Context, arg repo.RevokeUserAuthSessionsParams) (int64, error)
	CreateRefreshToken(ctx context.Context, arg repo.CreateRefreshTokenParams) error
	GetRefreshTokenByHash(ctx context.Context, tokenHash []byte) (repo.GetRefreshTokenByHashRow, error)
	MarkRefreshTokenUsed(ctx context.Context, id int64) (int64, error)
}

var _ Queries = (*repo.Queries)(nil)

type Store interface {
	Queries() Queries
	InTx(ctx context.Context, fn func(q Queries) error) error
}

type pgStore struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) Store {
	return pgStore{pool: pool}
}

func (s pgStore) Queries() Queries {
	return repo.New(s.pool)
}

func (s pgStore) InTx(ctx context.Context, fn func(q Queries) error) error {
	return postgresql.WithTx(ctx, s.pool, func(q *repo.Queries) error { return fn(q) })
}

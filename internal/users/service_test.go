package users

import (
	"context"
	"errors"
	"testing"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type fakeStore struct {
	user    repo.GetUserByIDRow
	userErr error
}

func (f *fakeStore) GetUserByID(_ context.Context, _ uuid.UUID) (repo.GetUserByIDRow, error) {
	return f.user, f.userErr
}

func TestGetUser(t *testing.T) {
	id := uuid.Must(uuid.NewV7())
	svc := NewUserService(&fakeStore{user: repo.GetUserByIDRow{ID: id}})
	got, err := svc.GetUser(context.Background(), id)
	if err != nil || got.ID != id {
		t.Fatalf("GetUser() = %v, %v", got.ID, err)
	}
}

func TestGetUserNotFound(t *testing.T) {
	svc := NewUserService(&fakeStore{userErr: pgx.ErrNoRows})
	if _, err := svc.GetUser(context.Background(), uuid.New()); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("error = %v, want ErrUserNotFound", err)
	}
}

func TestGetUserDatabaseError(t *testing.T) {
	dbErr := errors.New("connection refused")
	svc := NewUserService(&fakeStore{userErr: dbErr})
	_, err := svc.GetUser(context.Background(), uuid.New())
	if errors.Is(err, ErrUserNotFound) || !errors.Is(err, dbErr) {
		t.Fatalf("error = %v, want wrapped database error", err)
	}
}

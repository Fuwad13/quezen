package users

import (
	"context"
	"errors"
	"testing"

	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type fakeStore struct {
	user     repo.GetUserByIDRow
	userErr  error
	list     []repo.ListUsersRow
	listArg  repo.ListUsersParams
	listErr  error
	total    int64
	countErr error
}

func (f *fakeStore) GetUserByID(_ context.Context, _ uuid.UUID) (repo.GetUserByIDRow, error) {
	return f.user, f.userErr
}

func (f *fakeStore) ListUsers(_ context.Context, arg repo.ListUsersParams) ([]repo.ListUsersRow, error) {
	f.listArg = arg
	return f.list, f.listErr
}

func (f *fakeStore) CountUsers(_ context.Context) (int64, error) {
	return f.total, f.countErr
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

func TestListUsers(t *testing.T) {
	store := &fakeStore{list: make([]repo.ListUsersRow, 2), total: 7}
	svc := NewUserService(store)

	items, total, err := svc.ListUsers(context.Background(), 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || total != 7 {
		t.Fatalf("got %d items, total %d", len(items), total)
	}
	if store.listArg.Limit != 2 || store.listArg.Offset != 4 {
		t.Fatalf("list args = %+v", store.listArg)
	}
}

func TestListUsersCountError(t *testing.T) {
	svc := NewUserService(&fakeStore{countErr: errors.New("boom")})
	if _, _, err := svc.ListUsers(context.Background(), 20, 0); err == nil {
		t.Fatal("expected error")
	}
}

package postgresql

import (
	"context"
	"errors"
	"testing"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/jackc/pgx/v5"
)

type fakeTx struct {
	pgx.Tx
	commitErr  error
	committed  bool
	rolledBack bool
}

func (f *fakeTx) Commit(context.Context) error {
	if f.commitErr != nil {
		return f.commitErr
	}
	f.committed = true
	return nil
}

func (f *fakeTx) Rollback(context.Context) error {
	if f.committed || f.rolledBack {
		return pgx.ErrTxClosed
	}
	f.rolledBack = true
	return nil
}

type fakeDB struct {
	tx       *fakeTx
	beginErr error
	opts     pgx.TxOptions
}

func (f *fakeDB) Begin(context.Context) (pgx.Tx, error) {
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	return f.tx, nil
}

func TestWithTxCommitsOnSuccess(t *testing.T) {
	db := &fakeDB{tx: &fakeTx{}}
	var got *repo.Queries

	err := WithTx(context.Background(), db, func(q *repo.Queries) error {
		got = q
		return nil
	})

	if err != nil {
		t.Fatalf("WithTx() error = %v", err)
	}
	if got == nil {
		t.Fatal("fn was not called with queries")
	}
	if !db.tx.committed || db.tx.rolledBack {
		t.Fatalf("committed = %v, rolledBack = %v; want commit only", db.tx.committed, db.tx.rolledBack)
	}
}

func TestWithTxRollsBackOnError(t *testing.T) {
	db := &fakeDB{tx: &fakeTx{}}
	fnErr := errors.New("boom")

	err := WithTx(context.Background(), db, func(*repo.Queries) error { return fnErr })

	if !errors.Is(err, fnErr) {
		t.Fatalf("WithTx() error = %v, want %v", err, fnErr)
	}
	if db.tx.committed || !db.tx.rolledBack {
		t.Fatalf("committed = %v, rolledBack = %v; want rollback only", db.tx.committed, db.tx.rolledBack)
	}
}

func TestWithTxRollsBackOnCommitError(t *testing.T) {
	commitErr := errors.New("serialization failure")
	db := &fakeDB{tx: &fakeTx{commitErr: commitErr}}

	err := WithTx(context.Background(), db, func(*repo.Queries) error { return nil })

	if !errors.Is(err, commitErr) {
		t.Fatalf("WithTx() error = %v, want %v", err, commitErr)
	}
	if !db.tx.rolledBack {
		t.Fatal("transaction was not rolled back")
	}
}

func TestWithTxBeginError(t *testing.T) {
	beginErr := errors.New("pool closed")
	called := false

	err := WithTx(context.Background(), &fakeDB{beginErr: beginErr}, func(*repo.Queries) error {
		called = true
		return nil
	})

	if !errors.Is(err, beginErr) || called {
		t.Fatalf("WithTx() error = %v, fn called = %v", err, called)
	}
}

func TestWithTxRollsBackOnPanic(t *testing.T) {
	db := &fakeDB{tx: &fakeTx{}}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic was not propagated")
			}
		}()
		_ = WithTx(context.Background(), db, func(*repo.Queries) error { panic("boom") })
	}()

	if db.tx.committed || !db.tx.rolledBack {
		t.Fatalf("committed = %v, rolledBack = %v; want rollback only", db.tx.committed, db.tx.rolledBack)
	}
}

func (f *fakeDB) BeginTx(_ context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	f.opts = opts
	return f.Begin(context.Background())
}

func TestWithSnapshotReadsOneSnapshot(t *testing.T) {
	db := &fakeDB{tx: &fakeTx{}}

	if err := WithSnapshot(context.Background(), db, func(*repo.Queries) error { return nil }); err != nil {
		t.Fatalf("WithSnapshot() error = %v", err)
	}
	if db.opts.IsoLevel != pgx.RepeatableRead || db.opts.AccessMode != pgx.ReadOnly {
		t.Fatalf("options = %+v, want repeatable read, read only", db.opts)
	}
	if !db.tx.committed {
		t.Fatal("snapshot was not committed")
	}
}

func TestWithSnapshotRollsBackOnError(t *testing.T) {
	db := &fakeDB{tx: &fakeTx{}}
	fnErr := errors.New("boom")

	if err := WithSnapshot(context.Background(), db, func(*repo.Queries) error { return fnErr }); !errors.Is(err, fnErr) {
		t.Fatalf("WithSnapshot() error = %v, want %v", err, fnErr)
	}
	if db.tx.committed || !db.tx.rolledBack {
		t.Fatalf("committed = %v, rolledBack = %v; want rollback only", db.tx.committed, db.tx.rolledBack)
	}
}

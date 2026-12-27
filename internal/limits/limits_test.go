package limits

import (
	"context"
	"errors"
	"testing"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

type fakeReader struct{ err error }

func (f fakeReader) GetInstanceLimits(context.Context) (repo.GetInstanceLimitsRow, error) {
	return repo.GetInstanceLimitsRow{QueuesPerHost: 7, ActiveTicketsPerQueue: 70}, f.err
}

func lookups(q Reader) map[string]func() (Limits, error) {
	ctx := context.Background()
	return map[string]func() (Limits, error){
		"Default":  func() (Limits, error) { return Default(ctx, q) },
		"ForHost":  func() (Limits, error) { return ForHost(ctx, q, uuid.Nil) },
		"ForQueue": func() (Limits, error) { return ForQueue(ctx, q, 1) },
	}
}

func TestEveryLookupReturnsTheInstanceLimits(t *testing.T) {
	want := Limits{QueuesPerHost: 7, ActiveTicketsPerQueue: 70, CountersPerQueue: 5, MembersPerQueue: 20, PendingInvitationsPerQueue: 20}
	for name, lookup := range lookups(fakeReader{}) {
		got, err := lookup()
		if err != nil || got != want {
			t.Errorf("%s = %+v, %v, want %+v", name, got, err, want)
		}
	}
}

func TestLookupWrapsTheReadError(t *testing.T) {
	readErr := errors.New("down")
	for name, lookup := range lookups(fakeReader{err: readErr}) {
		if _, err := lookup(); !errors.Is(err, readErr) {
			t.Errorf("%s error = %v, want it to wrap %v", name, err, readErr)
		}
	}
}

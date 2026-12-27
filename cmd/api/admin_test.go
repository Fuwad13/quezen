package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/admin"
)

type fakeRoles struct {
	changed bool
	err     error
	calls   []string
}

func (f *fakeRoles) GrantAdmin(_ context.Context, email string) (bool, error) {
	f.calls = append(f.calls, "grant "+email)
	return f.changed, f.err
}

func (f *fakeRoles) RevokeAdmin(_ context.Context, email string) (bool, error) {
	f.calls = append(f.calls, "revoke "+email)
	return f.changed, f.err
}

func (f *fakeRoles) ResetRateLimits(context.Context) (bool, error) {
	f.calls = append(f.calls, "reset-rate-limits")
	return f.changed, f.err
}

func TestRunAdmin(t *testing.T) {
	tests := []struct {
		args    string
		changed bool
		want    string
	}{
		{"grant a@b.test", true, "a@b.test is now an admin"},
		{"grant a@b.test", false, "a@b.test is already an admin"},
		{"revoke a@b.test", true, "a@b.test is no longer an admin"},
		{"revoke a@b.test", false, "a@b.test is not an admin"},
		{"reset-rate-limits", true, "rate limits are back to their defaults"},
		{"reset-rate-limits", false, "rate limits already have their defaults"},
	}
	for _, tt := range tests {
		f := &fakeRoles{changed: tt.changed}
		got, err := runAdmin(t.Context(), f, strings.Fields(tt.args))
		if err != nil || got != tt.want || len(f.calls) != 1 || f.calls[0] != tt.args {
			t.Errorf("%s = %q, %v, calls %v", tt.args, got, err, f.calls)
		}
	}
	for _, args := range []string{"", "grant", "promote a@b.test", "grant a b", "reset-rate-limits now"} {
		f := &fakeRoles{}
		if _, err := runAdmin(t.Context(), f, strings.Fields(args)); !errors.Is(err, errAdminUsage) || len(f.calls) != 0 {
			t.Errorf("%q = %v, calls %v", args, err, f.calls)
		}
	}
	if _, err := runAdmin(t.Context(), &fakeRoles{err: admin.ErrNoSuchUser}, []string{"grant", "x@y.test"}); !errors.Is(err, admin.ErrNoSuchUser) {
		t.Errorf("unknown email = %v", err)
	}
	failed := errors.New("write failed")
	if _, err := runAdmin(t.Context(), &fakeRoles{err: failed}, []string{"reset-rate-limits"}); !errors.Is(err, failed) {
		t.Errorf("failed reset = %v", err)
	}
}

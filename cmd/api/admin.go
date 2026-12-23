package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/Fuwad13/quezen/internal/admin"
)

var errAdminUsage = errors.New("usage: api admin grant|revoke <email>")

type adminRoles interface {
	GrantAdmin(ctx context.Context, email string) (bool, error)
	RevokeAdmin(ctx context.Context, email string) (bool, error)
}

var _ adminRoles = (*admin.Service)(nil)

func runAdmin(ctx context.Context, svc adminRoles, args []string) (string, error) {
	if len(args) != 2 {
		return "", errAdminUsage
	}
	email := args[1]
	switch args[0] {
	case "grant":
		changed, err := svc.GrantAdmin(ctx, email)
		if err != nil {
			return "", fmt.Errorf("grant admin to %s: %w", email, err)
		}
		if !changed {
			return email + " is already an admin", nil
		}
		return email + " is now an admin", nil
	case "revoke":
		changed, err := svc.RevokeAdmin(ctx, email)
		if err != nil {
			return "", fmt.Errorf("revoke admin from %s: %w", email, err)
		}
		if !changed {
			return email + " is not an admin", nil
		}
		return email + " is no longer an admin", nil
	}
	return "", errAdminUsage
}

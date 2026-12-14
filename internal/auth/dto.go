package auth

import (
	"github.com/google/uuid"
)

type AuthenticatedUser struct {
	ID          uuid.UUID
	Email       string
	DisplayName string
}

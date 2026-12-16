package queuecmd

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/jackc/pgx/v5/pgconn"
)

type Error struct {
	Status             int
	Code               string
	Title              string
	Detail             string
	RequiredPermission access.Permission
	CurrentState       string
	TicketRef          string
	Fields             []httpx.FieldError
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Title)
}

var (
	ErrNotFound  = &Error{Status: http.StatusNotFound, Code: "not_found", Title: "Queue not found"}
	ErrKeyReused = &Error{
		Status: http.StatusUnprocessableEntity,
		Code:   "idempotency_key_reused",
		Title:  "Idempotency key already used for a different request",
	}
	ErrQueueBusy = &Error{
		Status: http.StatusServiceUnavailable,
		Code:   "queue_busy",
		Title:  "Queue is busy, try again",
	}
)

func Forbidden(permission access.Permission) *Error {
	return &Error{
		Status:             http.StatusForbidden,
		Code:               "forbidden",
		Title:              "Your role does not allow this",
		RequiredPermission: permission,
	}
}

func InvalidTransition(state access.QueueState) *Error {
	return &Error{
		Status:       http.StatusConflict,
		Code:         "invalid_transition",
		Title:        "Not allowed in the queue's current state",
		CurrentState: string(state),
	}
}

func TicketInvalidTransition(state string) *Error {
	return &Error{
		Status:       http.StatusConflict,
		Code:         "invalid_transition",
		Title:        "Not allowed in the ticket's current state",
		CurrentState: state,
	}
}

func ValidationFailed(fields ...httpx.FieldError) *Error {
	return &Error{
		Status: http.StatusUnprocessableEntity,
		Code:   "validation_failed",
		Title:  "Validation failed",
		Fields: fields,
	}
}

func IsLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

func IsUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == constraint
}

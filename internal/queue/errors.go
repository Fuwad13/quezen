package queue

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
	CurrentState       access.QueueState
	Fields             []httpx.FieldError
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Title)
}

var (
	errNotFound  = &Error{Status: http.StatusNotFound, Code: "not_found", Title: "Queue not found"}
	errKeyReused = &Error{
		Status: http.StatusUnprocessableEntity,
		Code:   "idempotency_key_reused",
		Title:  "Idempotency key already used for a different request",
	}
	errHostLimit = &Error{
		Status: http.StatusConflict,
		Code:   "host_queue_limit",
		Title:  "You host the maximum number of queues",
	}
	errQueueBusy = &Error{
		Status: http.StatusServiceUnavailable,
		Code:   "queue_busy",
		Title:  "Queue is busy, try again",
	}
)

func forbidden(permission access.Permission) *Error {
	return &Error{
		Status:             http.StatusForbidden,
		Code:               "forbidden",
		Title:              "Your role does not allow this",
		RequiredPermission: permission,
	}
}

func invalidTransition(state access.QueueState) *Error {
	return &Error{
		Status:       http.StatusConflict,
		Code:         "invalid_transition",
		Title:        "Not allowed in the queue's current state",
		CurrentState: state,
	}
}

func validationFailed(fields ...httpx.FieldError) *Error {
	return &Error{
		Status: http.StatusUnprocessableEntity,
		Code:   "validation_failed",
		Title:  "Validation failed",
		Fields: fields,
	}
}

func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == constraint
}

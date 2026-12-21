package counter

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var (
	ErrClosed = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "counter_closed",
		Title:  "This counter is closed",
		Detail: "Open the counter or call to another one.",
	}
	errNotFound = &queuecmd.Error{Status: http.StatusNotFound, Code: "not_found", Title: "Counter not found"}
)

func errUnknownCounter() error {
	return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/counter_id", Code: "not_allowed", Message: "is not a counter of this queue"})
}

func errChooseCounter() error {
	return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/counter_id", Code: "required", Message: "choose the counter to call to"})
}

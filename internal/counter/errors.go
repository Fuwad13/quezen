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
	errNotAtCounter = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "not_at_counter",
		Title:  "You are not at this counter",
		Detail: "Join the counter to call people to it and serve them there.",
	}
	errLastAtCounter = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "counter_busy",
		Title:  "People are still at this counter",
		Detail: "The last member can leave once the people called to it or being served there are served, skipped or moved back.",
	}
	errCloseBusy = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "counter_busy",
		Title:  "People are still at this counter",
		Detail: "Serve, skip or move back the people called to it or being served there before closing it.",
	}
	errNotFound = &queuecmd.Error{Status: http.StatusNotFound, Code: "not_found", Title: "Counter not found"}
)

func errUnknownCounter() error {
	return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/counter_id", Code: "not_allowed", Message: "is not a counter of this queue"})
}

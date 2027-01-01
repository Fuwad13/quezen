package ticket

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var (
	errQueueDeleted    = &queuecmd.Error{Status: http.StatusGone, Code: "queue_deleted", Title: "Queue was deleted"}
	errQueuePaused     = &queuecmd.Error{Status: http.StatusConflict, Code: "queue_paused", Title: "Queue is paused and not taking joins"}
	errQueueClosed     = &queuecmd.Error{Status: http.StatusConflict, Code: "queue_closed", Title: "Queue is closed"}
	errQueueFull       = &queuecmd.Error{Status: http.StatusConflict, Code: "queue_full", Title: "Queue is full"}
	errSignInRequired  = &queuecmd.Error{Status: http.StatusForbidden, Code: "sign_in_required", Title: "Sign in to join this queue"}
	errLinkUnavailable = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "link_unavailable",
		Title:  "This ticket's link cannot be shown again",
	}
	errSMSDisabled = &queuecmd.Error{
		Status: http.StatusUnprocessableEntity,
		Code:   "sms_not_enabled",
		Title:  "This queue does not send text messages",
		Detail: "join without a phone number",
	}
)

func alreadyInQueue(ref string) *queuecmd.Error {
	return &queuecmd.Error{
		Status:    http.StatusConflict,
		Code:      "already_in_queue",
		Title:     "You already have a ticket in this queue",
		TicketRef: ref,
	}
}

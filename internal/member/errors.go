package member

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var (
	errHostLocked = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "host_role_locked",
		Title:  "The host cannot be changed or removed",
	}
	errMemberNotFound = &queuecmd.Error{
		Status: http.StatusNotFound,
		Code:   "not_found",
		Title:  "Member not found",
	}
)

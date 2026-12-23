package admin

import (
	"errors"
	"net/http"

	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var (
	ErrNoSuchUser = errors.New("no account with this email; the person must sign in once first")

	errUserNotFound = &queuecmd.Error{
		Status: http.StatusNotFound,
		Code:   "not_found",
		Title:  "User not found",
	}
	errDisableSelf = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "cannot_disable_self",
		Title:  "You cannot disable your own account",
	}
)

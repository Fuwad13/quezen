package account

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var (
	errSignedOut = &queuecmd.Error{Status: http.StatusUnauthorized, Code: "unauthenticated", Title: "Sign-in required"}
	errDisabled  = &queuecmd.Error{Status: http.StatusUnauthorized, Code: "account_disabled", Title: "Account disabled"}
)

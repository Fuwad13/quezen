package invitation

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var (
	errNotFound = &queuecmd.Error{
		Status: http.StatusNotFound,
		Code:   "not_found",
		Title:  "Invitation not found",
	}
	errAlreadyMember = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "already_member",
		Title:  "This email already belongs to a member of the queue",
	}
	errAlreadyJoined = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "already_member",
		Title:  "You are already a member of this queue",
	}
	errInvitationPending = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "invitation_pending",
		Title:  "This email already has a pending invitation to the queue",
	}
	errNotPending = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "invitation_not_pending",
		Title:  "The invitation is no longer pending",
	}
	errMemberLimit = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "member_limit",
		Title:  "The queue has the maximum number of members",
	}
	errInvitationLimit = &queuecmd.Error{
		Status: http.StatusConflict,
		Code:   "invitation_limit",
		Title:  "The queue has the maximum number of pending invitations",
	}
)

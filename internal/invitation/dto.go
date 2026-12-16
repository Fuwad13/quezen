package invitation

import (
	"time"
)

type createInvitationRequest struct {
	Email string `json:"email" validate:"required,max=320,email" format:"email" minLength:"3" maxLength:"320" example:"helper@example.com"`
	Role  string `json:"role" validate:"required,oneof=manager staff" enums:"manager,staff"`
} //@name InvitationCreate

type invitationResponse struct {
	ID        int64     `json:"id" minimum:"1" example:"7"`
	Email     string    `json:"email" format:"email"`
	Role      string    `json:"role" enums:"manager,staff"`
	Status    string    `json:"status" enums:"pending,expired"`
	CreatedAt time.Time `json:"created_at" format:"date-time"`
	ExpiresAt time.Time `json:"expires_at" format:"date-time"`
} //@name Invitation

type invitationList struct {
	Invitations []invitationResponse `json:"invitations"`
} //@name InvitationList

type myInvitation struct {
	ID            int64     `json:"id" minimum:"1" example:"7"`
	QueueName     string    `json:"queue_name"`
	Role          string    `json:"role" enums:"manager,staff"`
	InvitedByName *string   `json:"invited_by_name" extensions:"x-nullable"`
	CreatedAt     time.Time `json:"created_at" format:"date-time"`
	ExpiresAt     time.Time `json:"expires_at" format:"date-time"`
} //@name MyInvitation

type myInvitationList struct {
	Invitations []myInvitation `json:"invitations"`
} //@name MyInvitationList

type acceptedInvitation struct {
	QueueID   int64  `json:"queue_id" minimum:"1" example:"42"`
	QueueName string `json:"queue_name"`
	Role      string `json:"role" enums:"manager,staff"`
	Version   int64  `json:"version" minimum:"1"`
} //@name AcceptedInvitation

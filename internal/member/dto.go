package member

import (
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

type changeRoleRequest struct {
	Role string `json:"role" validate:"required,oneof=manager staff" enums:"manager,staff" example:"staff"`
} //@name MemberUpdate

type memberResponse struct {
	UserID      uuid.UUID        `json:"user_id" format:"uuid"`
	DisplayName string           `json:"display_name" example:"Rahim Uddin"`
	Email       string           `json:"email" format:"email" example:"rahim@example.com"`
	AvatarURL   *string          `json:"avatar_url" format:"uri" extensions:"x-nullable"`
	Role        access.QueueRole `json:"role"`
	AddedAt     time.Time        `json:"added_at" format:"date-time"`
	IsMe        bool             `json:"is_me"`
} //@name Member

type memberList struct {
	Members []memberResponse `json:"members"`
} //@name MemberList

func toMember(row repo.GetQueueMemberRow, caller uuid.UUID) memberResponse {
	m := memberResponse{
		UserID:      row.UserID,
		DisplayName: row.DisplayName,
		Email:       row.Email,
		Role:        row.Role,
		AddedAt:     row.CreatedAt.UTC(),
		IsMe:        row.UserID == caller,
	}
	if row.AvatarUrl.Valid {
		m.AvatarURL = &row.AvatarUrl.String
	}
	return m
}

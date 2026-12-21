package member

import (
	"encoding/json"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
)

type nullableID struct {
	Set   bool
	Null  bool
	Value int64
}

func (f *nullableID) UnmarshalJSON(b []byte) error {
	f.Set = true
	if string(b) == "null" {
		f.Null = true
		return nil
	}
	return json.Unmarshal(b, &f.Value)
}

type nullableRole struct {
	Set   bool
	Null  bool
	Value string
}

func (f *nullableRole) UnmarshalJSON(b []byte) error {
	f.Set = true
	if string(b) == "null" {
		f.Null = true
		return nil
	}
	return json.Unmarshal(b, &f.Value)
}

type updateMemberRequest struct {
	Role      nullableRole `json:"role,omitempty" swaggertype:"string" enums:"manager,staff" example:"staff"`
	CounterID nullableID   `json:"counter_id,omitempty" swaggertype:"integer" minimum:"1" extensions:"x-nullable" example:"3"`
} //@name MemberUpdate

type memberResponse struct {
	UserID      uuid.UUID        `json:"user_id" format:"uuid"`
	DisplayName string           `json:"display_name" example:"Rahim Uddin"`
	Email       string           `json:"email" format:"email" example:"rahim@example.com"`
	AvatarURL   *string          `json:"avatar_url" format:"uri" extensions:"x-nullable"`
	Role        access.QueueRole `json:"role"`
	CounterID   *int64           `json:"counter_id" minimum:"1" extensions:"x-nullable"`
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
	if row.CounterID.Valid {
		m.CounterID = &row.CounterID.Int64
	}
	return m
}

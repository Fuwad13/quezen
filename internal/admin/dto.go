package admin

import (
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/google/uuid"
)

type user struct {
	ID            uuid.UUID  `json:"id" format:"uuid"`
	Email         string     `json:"email" format:"email"`
	DisplayName   string     `json:"display_name"`
	AvatarURL     *string    `json:"avatar_url" format:"uri" extensions:"x-nullable"`
	Status        string     `json:"status" enums:"active,disabled"`
	PlatformRoles []string   `json:"platform_roles" enums:"admin"`
	LastLoginAt   *time.Time `json:"last_login_at" format:"date-time" extensions:"x-nullable"`
	CreatedAt     time.Time  `json:"created_at" format:"date-time"`
} //@name AdminUser

type userPage struct {
	Items      []user  `json:"items"`
	NextCursor *string `json:"next_cursor" extensions:"x-nullable"`
} //@name AdminUserPage

type disabledInfo struct {
	At     time.Time  `json:"at" format:"date-time"`
	By     *uuid.UUID `json:"by" format:"uuid" extensions:"x-nullable"`
	Reason *string    `json:"reason" extensions:"x-nullable"`
} //@name AdminUserDisabled

type userDetail struct {
	ID            uuid.UUID      `json:"id" format:"uuid"`
	Email         string         `json:"email" format:"email"`
	DisplayName   string         `json:"display_name"`
	AvatarURL     *string        `json:"avatar_url" format:"uri" extensions:"x-nullable"`
	Status        string         `json:"status" enums:"active,disabled"`
	PlatformRoles []string       `json:"platform_roles" enums:"admin"`
	LastLoginAt   *time.Time     `json:"last_login_at" format:"date-time" extensions:"x-nullable"`
	CreatedAt     time.Time      `json:"created_at" format:"date-time"`
	Disabled      *disabledInfo  `json:"disabled,omitempty"`
	HostedQueues  []queueSummary `json:"hosted_queues"`
} //@name AdminUserDetail

type queueSummary struct {
	ID          int64             `json:"id" minimum:"1" example:"42"`
	Slug        string            `json:"slug" example:"a1B2c3D4e5F6"`
	Name        string            `json:"name"`
	State       access.QueueState `json:"state"`
	ActiveCount int32             `json:"active_count" minimum:"0"`
	Version     int64             `json:"version" minimum:"1"`
} //@name AdminQueue

type disableRequest struct {
	Reason *string `json:"reason,omitempty" maxLength:"500" example:"Spam queues" extensions:"x-nullable"`
} //@name AdminUserDisable

type limits struct {
	QueuesPerHost         int32      `json:"queues_per_host" minimum:"1" example:"10"`
	ActiveTicketsPerQueue int32      `json:"active_tickets_per_queue" minimum:"1" example:"500"`
	UpdatedAt             time.Time  `json:"updated_at" format:"date-time"`
	UpdatedBy             *uuid.UUID `json:"updated_by" format:"uuid" extensions:"x-nullable"`
} //@name AdminLimits

type updateLimitsRequest struct {
	QueuesPerHost         queue.Field[int64] `json:"queues_per_host,omitempty" swaggertype:"integer" minimum:"1" maximum:"2147483647" example:"10"`
	ActiveTicketsPerQueue queue.Field[int64] `json:"active_tickets_per_queue,omitempty" swaggertype:"integer" minimum:"1" maximum:"2147483647" example:"500"`
} //@name AdminLimitsUpdate

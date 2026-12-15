package queue

import (
	"encoding/json"
	"time"
)

const (
	StateOpen   = "open"
	StatePaused = "paused"
	StateClosed = "closed"

	RoleHost = "host"

	PermView   = "queue.view"
	PermUpdate = "queue.update"
	PermDelete = "queue.delete"

	CloseKeepServing = "keep_serving"
	CloseCancelAll   = "cancel_all"
)

type Field[T any] struct {
	Set   bool
	Null  bool
	Value T
}

func (f *Field[T]) UnmarshalJSON(b []byte) error {
	f.Set = true
	if string(b) == "null" {
		f.Null = true
		return nil
	}
	return json.Unmarshal(b, &f.Value)
}

type createQueueRequest struct {
	Name               string  `json:"name" validate:"required,max=80" minLength:"1" maxLength:"80" example:"Main counter"`
	Description        *string `json:"description,omitempty" validate:"omitempty,max=500" maxLength:"500"`
	Cap                *int32  `json:"cap,omitempty" validate:"omitempty,min=1,max=500" minimum:"1" maximum:"500"`
	NearFrontThreshold *int32  `json:"near_front_threshold,omitempty" validate:"omitempty,min=1,max=20" minimum:"1" maximum:"20" default:"3"`
	DefaultServiceMin  *int32  `json:"default_service_min,omitempty" validate:"omitempty,min=1,max=240" minimum:"1" maximum:"240" default:"5"`
	TimeZone           *string `json:"time_zone,omitempty" validate:"omitempty,max=64" maxLength:"64" example:"Asia/Dhaka"`
	ShowFullPhone      *bool   `json:"show_full_phone,omitempty" default:"false"`
} //@name QueueCreate

type updateQueueRequest struct {
	Name               Field[string] `json:"name,omitempty" swaggertype:"string" minLength:"1" maxLength:"80"`
	Description        Field[string] `json:"description,omitempty" swaggertype:"string" maxLength:"500" extensions:"x-nullable"`
	Cap                Field[int32]  `json:"cap,omitempty" swaggertype:"integer" minimum:"1" maximum:"500" extensions:"x-nullable"`
	NearFrontThreshold Field[int32]  `json:"near_front_threshold,omitempty" swaggertype:"integer" minimum:"1" maximum:"20"`
	DefaultServiceMin  Field[int32]  `json:"default_service_min,omitempty" swaggertype:"integer" minimum:"1" maximum:"240"`
	TimeZone           Field[string] `json:"time_zone,omitempty" swaggertype:"string" maxLength:"64" example:"Asia/Dhaka"`
	ShowFullPhone      Field[bool]   `json:"show_full_phone,omitempty" swaggertype:"boolean"`
} //@name QueueUpdate

type closeQueueRequest struct {
	ActiveTickets string `json:"active_tickets" validate:"required,oneof=keep_serving cancel_all" enums:"keep_serving,cancel_all"`
} //@name QueueClose

type myAccess struct {
	Role        string   `json:"role" enums:"host,manager,staff"`
	Permissions []string `json:"permissions" enums:"queue.view,queue.update,queue.delete,queue.manage_members,queue.manage_channels,ticket.operate,ticket.view_phone"`
} //@name MyAccess

type queueResponse struct {
	ID                 int64     `json:"id" minimum:"1" example:"42"`
	Slug               string    `json:"slug" example:"a1B2c3D4e5F6"`
	JoinURL            string    `json:"join_url" format:"uri" example:"https://quezen.app/q/a1B2c3D4e5F6"`
	Name               string    `json:"name"`
	Description        *string   `json:"description" extensions:"x-nullable"`
	State              string    `json:"state" enums:"open,paused,closed"`
	Cap                *int32    `json:"cap" extensions:"x-nullable"`
	NearFrontThreshold int32     `json:"near_front_threshold"`
	DefaultServiceMin  int32     `json:"default_service_min"`
	TimeZone           string    `json:"time_zone" example:"Asia/Dhaka"`
	ShowFullPhone      bool      `json:"show_full_phone"`
	NumberingEpoch     int32     `json:"numbering_epoch" minimum:"1"`
	NextNumber         int32     `json:"next_number" minimum:"1"`
	Version            int64     `json:"version" minimum:"1"`
	MyAccess           myAccess  `json:"my_access"`
	CreatedAt          time.Time `json:"created_at" format:"date-time"`
} //@name Queue

type commandResult struct {
	Version int64         `json:"version" minimum:"1"`
	Queue   queueResponse `json:"queue"`
} //@name QueueCommandResult

type queueSummary struct {
	ID          int64  `json:"id" minimum:"1" example:"42"`
	Slug        string `json:"slug" example:"a1B2c3D4e5F6"`
	Name        string `json:"name"`
	State       string `json:"state" enums:"open,paused,closed"`
	ActiveCount int32  `json:"active_count" minimum:"0"`
	Version     int64  `json:"version" minimum:"1"`
	MyRole      string `json:"my_role" enums:"host,manager,staff"`
} //@name QueueSummary

type queueSummaryPage struct {
	Items      []queueSummary `json:"items"`
	NextCursor *string        `json:"next_cursor" extensions:"x-nullable"`
} //@name QueueSummaryPage

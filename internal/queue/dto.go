package queue

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
)

const (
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

type numberFormatInput struct {
	Prefix *string `json:"prefix" maxLength:"3" example:"A"`
	Digits *int    `json:"digits" minimum:"1" maximum:"5" example:"3"`
	set    bool
	null   bool
} //@name NumberFormatInput

func (n *numberFormatInput) UnmarshalJSON(b []byte) error {
	n.set = true
	if string(b) == "null" {
		n.null = true
		return nil
	}
	var fields struct {
		Prefix *string `json:"prefix"`
		Digits *int    `json:"digits"`
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&fields); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("number_format must be a single JSON object")
	}
	n.Prefix, n.Digits = fields.Prefix, fields.Digits
	return nil
}

type createQueueRequest struct {
	Name               string             `json:"name" validate:"required,max=80" minLength:"1" maxLength:"80" example:"Main counter"`
	Description        *string            `json:"description,omitempty" validate:"omitempty,max=500" maxLength:"500"`
	Cap                *int32             `json:"cap,omitempty" validate:"omitempty,min=1" minimum:"1"`
	NearFrontThreshold *int32             `json:"near_front_threshold,omitempty" validate:"omitempty,min=1,max=20" minimum:"1" maximum:"20" default:"3"`
	DefaultServiceMin  *int32             `json:"default_service_min,omitempty" validate:"omitempty,min=1,max=240" minimum:"1" maximum:"240" default:"5"`
	TimeZone           *string            `json:"time_zone,omitempty" validate:"omitempty,max=64" maxLength:"64" example:"Asia/Dhaka"`
	ShowFullPhone      *bool              `json:"show_full_phone,omitempty" extensions:"x-deprecated=true"`
	NumberFormat       *numberFormatInput `json:"number_format,omitempty"`
	CounterCount       *int32             `json:"counter_count,omitempty" validate:"omitempty,min=1" minimum:"1" maximum:"5" default:"1"`
	PublicNames        *string            `json:"public_names,omitempty" validate:"omitempty,oneof=none first_name" enums:"none,first_name" default:"none"`
	TVView             *string            `json:"tv_view,omitempty" validate:"omitempty,oneof=counters list" enums:"counters,list" default:"counters"`
	WaitDisplay        *string            `json:"wait_display,omitempty" validate:"omitempty,oneof=range single" enums:"range,single" default:"range"`
	JoinAccess         *string            `json:"join_access,omitempty" validate:"omitempty,oneof=anyone signed_in" enums:"anyone,signed_in" default:"anyone"`
	PhoneCountry       *string            `json:"phone_country,omitempty" minLength:"2" maxLength:"2" extensions:"x-nullable" example:"BD"`
} //@name QueueCreate

type updateQueueRequest struct {
	Name               Field[string]     `json:"name,omitempty" swaggertype:"string" minLength:"1" maxLength:"80"`
	Description        Field[string]     `json:"description,omitempty" swaggertype:"string" maxLength:"500" extensions:"x-nullable"`
	Cap                Field[int32]      `json:"cap,omitempty" swaggertype:"integer" minimum:"1" extensions:"x-nullable"`
	NearFrontThreshold Field[int32]      `json:"near_front_threshold,omitempty" swaggertype:"integer" minimum:"1" maximum:"20"`
	DefaultServiceMin  Field[int32]      `json:"default_service_min,omitempty" swaggertype:"integer" minimum:"1" maximum:"240"`
	TimeZone           Field[string]     `json:"time_zone,omitempty" swaggertype:"string" maxLength:"64" example:"Asia/Dhaka"`
	ShowFullPhone      Field[bool]       `json:"show_full_phone,omitempty" swaggertype:"boolean" extensions:"x-deprecated=true"`
	NumberFormat       numberFormatInput `json:"number_format,omitempty"`
	CounterCount       Field[int32]      `json:"counter_count,omitempty" swaggertype:"integer" minimum:"1" maximum:"5"`
	PublicNames        Field[string]     `json:"public_names,omitempty" swaggertype:"string" enums:"none,first_name"`
	TVView             Field[string]     `json:"tv_view,omitempty" swaggertype:"string" enums:"counters,list"`
	WaitDisplay        Field[string]     `json:"wait_display,omitempty" swaggertype:"string" enums:"range,single"`
	JoinAccess         Field[string]     `json:"join_access,omitempty" swaggertype:"string" enums:"anyone,signed_in"`
	PhoneCountry       Field[string]     `json:"phone_country,omitempty" swaggertype:"string" minLength:"2" maxLength:"2" extensions:"x-nullable" example:"BD"`
} //@name QueueUpdate

type closeQueueRequest struct {
	ActiveTickets string `json:"active_tickets" validate:"required,oneof=keep_serving cancel_all" enums:"keep_serving,cancel_all"`
} //@name QueueClose

type myAccess struct {
	Role        access.QueueRole    `json:"role"`
	Permissions []access.Permission `json:"permissions"`
} //@name MyAccess

type View struct {
	ID                 int64             `json:"id" minimum:"1" example:"42"`
	Slug               string            `json:"slug" example:"a1B2c3D4e5F6"`
	JoinURL            string            `json:"join_url" format:"uri" example:"https://quezen.app/q/a1B2c3D4e5F6"`
	Name               string            `json:"name"`
	Description        *string           `json:"description" extensions:"x-nullable"`
	State              access.QueueState `json:"state"`
	Cap                *int32            `json:"cap" extensions:"x-nullable"`
	NearFrontThreshold int32             `json:"near_front_threshold"`
	DefaultServiceMin  int32             `json:"default_service_min"`
	TimeZone           string            `json:"time_zone" example:"Asia/Dhaka"`
	ShowFullPhone      bool              `json:"show_full_phone" extensions:"x-deprecated=true" example:"true"`
	NumberFormat       ticketfmt.Format  `json:"number_format"`
	CounterCount       int32             `json:"counter_count" minimum:"1" maximum:"5"`
	PublicNames        string            `json:"public_names" enums:"none,first_name"`
	TVView             string            `json:"tv_view" enums:"counters,list"`
	WaitDisplay        string            `json:"wait_display" enums:"range,single"`
	JoinAccess         string            `json:"join_access" enums:"anyone,signed_in"`
	PhoneCountry       *string           `json:"phone_country" minLength:"2" maxLength:"2" extensions:"x-nullable" example:"BD"`
	NumberingEpoch     int32             `json:"numbering_epoch" minimum:"1"`
	NextNumber         int32             `json:"next_number" minimum:"1"`
	Version            int64             `json:"version" minimum:"1"`
	MyAccess           myAccess          `json:"my_access"`
	CreatedAt          time.Time         `json:"created_at" format:"date-time"`
} //@name Queue

type queueSummary struct {
	ID          int64             `json:"id" minimum:"1" example:"42"`
	Slug        string            `json:"slug" example:"a1B2c3D4e5F6"`
	Name        string            `json:"name"`
	State       access.QueueState `json:"state"`
	ActiveCount int32             `json:"active_count" minimum:"0"`
	Version     int64             `json:"version" minimum:"1"`
	MyRole      access.QueueRole  `json:"my_role"`
} //@name QueueSummary

type queueSummaryPage struct {
	Items      []queueSummary `json:"items"`
	NextCursor *string        `json:"next_cursor" extensions:"x-nullable"`
} //@name QueueSummaryPage

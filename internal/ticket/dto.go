package ticket

import (
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
)

const (
	stateWaiting = "waiting"
	stateCalled  = "called"
	stateServing = "serving"

	blockedPaused = "paused"
	blockedClosed = "closed"
	blockedFull   = "full"

	phoneFull = "full"

	maxFrontNumbers = 7
)

type joinRequest struct {
	DisplayName string  `json:"display_name,omitempty" maxLength:"40" example:"Rahim"`
	Phone       *string `json:"phone,omitempty" extensions:"x-nullable" example:"+8801712345678"`
} //@name JoinRequest

type ewt struct {
	Status     string `json:"status" enums:"estimate,next,paused,none"`
	Minutes    *int32 `json:"minutes" minimum:"1" extensions:"x-nullable"`
	MinMinutes *int32 `json:"min_minutes" minimum:"1" extensions:"x-nullable"`
	MaxMinutes *int32 `json:"max_minutes" minimum:"1" extensions:"x-nullable"`
} //@name Ewt

type channels struct {
	WebPush bool `json:"web_push"`
	SMS     bool `json:"sms"`
} //@name Channels

type publicQueue struct {
	Version         int64                   `json:"version" minimum:"1"`
	Slug            string                  `json:"slug" example:"a1B2c3D4e5F6"`
	Name            string                  `json:"name"`
	Description     *string                 `json:"description" extensions:"x-nullable"`
	State           access.QueueState       `json:"state"`
	AcceptsJoins    bool                    `json:"accepts_joins"`
	BlockedReason   *string                 `json:"blocked_reason" enums:"paused,closed,full" extensions:"x-nullable"`
	WaitingCount    int32                   `json:"waiting_count" minimum:"0"`
	ServingNumber   *int32                  `json:"serving_number" minimum:"1" extensions:"x-nullable"`
	ServingNumbers  []int32                 `json:"serving_numbers"`
	FrontNumbers    []int32                 `json:"front_numbers"`
	Counters        []counter.PublicCounter `json:"counters"`
	NextNumber      int32                   `json:"next_number" minimum:"1"`
	NumberFormat    ticketfmt.Format        `json:"number_format"`
	EWT             ewt                     `json:"ewt"`
	Channels        channels                `json:"channels"`
	PhoneVisibility string                  `json:"phone_visibility" enums:"masked,full"`
	TVView          string                  `json:"tv_view" enums:"counters,list"`
	WaitDisplay     string                  `json:"wait_display" enums:"range,single"`
	JoinAccess      string                  `json:"join_access" enums:"anyone,signed_in"`
} //@name PublicQueue

type joinerTicketInfo struct {
	Ref             string         `json:"ref" example:"q7Zt0Jx3m1Wc8V2bN5rS4A"`
	Number          int32          `json:"number" minimum:"1"`
	State           string         `json:"state" enums:"waiting,called,serving,served,no_show,left,removed,cancelled"`
	Position        *int32         `json:"position" minimum:"1" extensions:"x-nullable"`
	PeopleAhead     *int32         `json:"people_ahead" minimum:"0" extensions:"x-nullable"`
	EWT             ewt            `json:"ewt"`
	JoinedAt        time.Time      `json:"joined_at" format:"date-time"`
	CalledAt        *time.Time     `json:"called_at" format:"date-time" extensions:"x-nullable"`
	EndedAt         *time.Time     `json:"ended_at" format:"date-time" extensions:"x-nullable"`
	NotificationsOn bool           `json:"notifications_on"`
	HasPhone        bool           `json:"has_phone"`
	Counter         *counter.Place `json:"counter" extensions:"x-nullable"`
	counterID       int64
} //@name JoinerTicketInfo

type joinerQueue struct {
	Slug           string                  `json:"slug" example:"a1B2c3D4e5F6"`
	Name           string                  `json:"name"`
	State          access.QueueState       `json:"state"`
	ServingNumber  *int32                  `json:"serving_number" minimum:"1" extensions:"x-nullable"`
	ServingNumbers []int32                 `json:"serving_numbers"`
	FrontNumbers   []int32                 `json:"front_numbers"`
	Counters       []counter.PublicCounter `json:"counters"`
	NumberFormat   ticketfmt.Format        `json:"number_format"`
	WaitDisplay    string                  `json:"wait_display" enums:"range,single"`
	JoinAccess     string                  `json:"join_access" enums:"anyone,signed_in"`
	Channels       channels                `json:"channels"`
} //@name JoinerQueue

type joinResponse struct {
	Token      string           `json:"token" minLength:"22" maxLength:"22" example:"3kTq9ZbX0aLmP4rV7sWcYd"`
	StatusURL  string           `json:"status_url" format:"uri" example:"https://quezen.app/t/3kTq9ZbX0aLmP4rV7sWcYd"`
	Version    int64            `json:"version" minimum:"1"`
	ServerTime time.Time        `json:"server_time" format:"date-time"`
	Ticket     joinerTicketInfo `json:"ticket"`
	Queue      joinerQueue      `json:"queue"`
} //@name JoinResponse

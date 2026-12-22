package history

import (
	"time"

	"github.com/google/uuid"
)

type Counter struct {
	ID       int64  `json:"id" minimum:"1"`
	Position int32  `json:"position" minimum:"1" maximum:"5"`
	Name     string `json:"name" example:"Counter 2"`
} //@name HistoryCounter

type Member struct {
	UserID      uuid.UUID `json:"user_id" format:"uuid"`
	DisplayName string    `json:"display_name" example:"Rahim Uddin"`
} //@name HistoryMember

type ticketRow struct {
	ID               int64      `json:"id" minimum:"1"`
	Number           int32      `json:"number" minimum:"1"`
	Label            string     `json:"label" example:"A042"`
	DisplayName      string     `json:"display_name" example:"Rahim"`
	Phone            *string    `json:"phone" example:"+8801712345678" extensions:"x-nullable"`
	JoinedAt         time.Time  `json:"joined_at" format:"date-time"`
	FirstCalledAt    *time.Time `json:"first_called_at" format:"date-time" extensions:"x-nullable"`
	ServiceStartedAt *time.Time `json:"service_started_at" format:"date-time" extensions:"x-nullable"`
	EndedAt          *time.Time `json:"ended_at" format:"date-time" extensions:"x-nullable"`
	Outcome          string     `json:"outcome" enums:"served,no_show,left,removed,cancelled,waiting,called,serving"`
	WaitSeconds      *int32     `json:"wait_seconds" minimum:"0" extensions:"x-nullable"`
	ServiceSeconds   *int32     `json:"service_seconds" minimum:"0" extensions:"x-nullable"`
	Counter          *Counter   `json:"counter" extensions:"x-nullable"`
	EndedBy          *Member    `json:"ended_by" extensions:"x-nullable"`
} //@name HistoryTicket

type historyPage struct {
	From       string      `json:"from" format:"date" example:"2026-12-21"`
	To         string      `json:"to" format:"date" example:"2026-12-21"`
	TimeZone   string      `json:"time_zone" example:"Asia/Dhaka"`
	Items      []ticketRow `json:"items"`
	NextCursor *string     `json:"next_cursor" extensions:"x-nullable"`
} //@name HistoryPage

type actor struct {
	Type        string     `json:"type" enums:"user,joiner,system"`
	UserID      *uuid.UUID `json:"user_id" format:"uuid" extensions:"x-nullable"`
	DisplayName *string    `json:"display_name" extensions:"x-nullable"`
} //@name HistoryActor

type step struct {
	Version int64     `json:"version" minimum:"1"`
	Type    string    `json:"type" example:"ticket_called"`
	At      time.Time `json:"at" format:"date-time"`
	Actor   actor     `json:"actor"`
	Counter *Counter  `json:"counter" extensions:"x-nullable"`
} //@name HistoryStep

type ticketDetail struct {
	Ticket   ticketRow `json:"ticket"`
	Timeline []step    `json:"timeline"`
} //@name HistoryTicketDetail

type figures struct {
	Served            int32  `json:"served" minimum:"0"`
	NoShow            int32  `json:"no_show" minimum:"0"`
	Left              int32  `json:"left" minimum:"0"`
	Removed           int32  `json:"removed" minimum:"0"`
	Cancelled         int32  `json:"cancelled" minimum:"0"`
	AvgWaitSeconds    *int32 `json:"avg_wait_seconds" minimum:"0" extensions:"x-nullable"`
	MaxWaitSeconds    *int32 `json:"max_wait_seconds" minimum:"0" extensions:"x-nullable"`
	AvgServiceSeconds *int32 `json:"avg_service_seconds" minimum:"0" extensions:"x-nullable"`
} //@name HistoryFigures

type counterDay struct {
	Counter Counter `json:"counter"`
	Figures figures `json:"figures"`
} //@name HistoryCounterDay

type summaryDay struct {
	Date     string       `json:"date" format:"date" example:"2026-12-21"`
	Joined   int32        `json:"joined" minimum:"0"`
	Figures  figures      `json:"figures"`
	Counters []counterDay `json:"counters"`
} //@name HistoryDay

type summary struct {
	From     string       `json:"from" format:"date" example:"2026-12-21"`
	To       string       `json:"to" format:"date" example:"2026-12-21"`
	TimeZone string       `json:"time_zone" example:"Asia/Dhaka"`
	Days     []summaryDay `json:"days"`
} //@name HistorySummary

type dayStep struct {
	Start               time.Time `json:"start" format:"date-time"`
	Joined              int32     `json:"joined" minimum:"0"`
	Served              int32     `json:"served" minimum:"0"`
	LeftUncalled        int32     `json:"left_uncalled" minimum:"0"`
	AvgWaitSeconds      *int32    `json:"avg_wait_seconds" minimum:"0" extensions:"x-nullable"`
	UsualAvgWaitSeconds *int32    `json:"usual_avg_wait_seconds" minimum:"0" extensions:"x-nullable"`
} //@name HistoryDayStep

type dayDetail struct {
	Date        string    `json:"date" format:"date" example:"2026-12-21"`
	TimeZone    string    `json:"time_zone" example:"Asia/Dhaka"`
	StepMinutes int32     `json:"step_minutes" example:"15"`
	UsualDays   int32     `json:"usual_days" minimum:"0" maximum:"4"`
	Steps       []dayStep `json:"steps"`
} //@name HistoryDayDetail

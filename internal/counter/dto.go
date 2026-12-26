package counter

import (
	"github.com/google/uuid"
)

const (
	StateOpen   = "open"
	StateClosed = "closed"

	MaxCounters = 5
	maxNameLen  = 24
)

type renameRequest struct {
	Name string `json:"name" minLength:"1" maxLength:"24" example:"Window 2"`
} //@name CounterUpdate

type addRequest struct {
	Name *string `json:"name,omitempty" minLength:"1" maxLength:"24" example:"Pharmacy"`
} //@name CounterCreate

type Member struct {
	UserID      uuid.UUID `json:"user_id" format:"uuid"`
	DisplayName string    `json:"display_name" example:"Rahim Uddin"`
} //@name CounterMember

type Ticket struct {
	ID     int64 `json:"id" minimum:"1"`
	Number int32 `json:"number" minimum:"1"`
} //@name CounterTicket

type Counter struct {
	ID       int64    `json:"id" minimum:"1"`
	Position int32    `json:"position" minimum:"1" maximum:"5"`
	Name     string   `json:"name" example:"Counter 1"`
	State    string   `json:"state" enums:"open,closed"`
	Members  []Member `json:"members"`
	Called   []Ticket `json:"called"`
	Serving  *Ticket  `json:"serving" extensions:"x-nullable"`
} //@name Counter

type list struct {
	Version  int64     `json:"version" minimum:"1"`
	Counters []Counter `json:"counters"`
} //@name CounterList

type PublicServing struct {
	Number int32   `json:"number" minimum:"1"`
	Name   *string `json:"name,omitempty" example:"Rahim"`
} //@name PublicCounterServing

type PublicCalled struct {
	Number int32   `json:"number" minimum:"1" example:"45"`
	Name   *string `json:"name,omitempty" example:"Nusrat"`
} //@name PublicCounterCalled

type PublicCounter struct {
	Position      int32           `json:"position" minimum:"1" maximum:"5"`
	Name          string          `json:"name" example:"Counter 1"`
	State         string          `json:"state" enums:"open,closed"`
	Serving       []PublicServing `json:"serving"`
	Called        []int32         `json:"called"`
	CalledTickets []PublicCalled  `json:"called_tickets"`
} //@name PublicCounter

type Place struct {
	Position int32  `json:"position" minimum:"1" maximum:"5"`
	Name     string `json:"name" example:"Counter 2"`
} //@name TicketCounter

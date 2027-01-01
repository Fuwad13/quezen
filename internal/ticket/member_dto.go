package ticket

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
)

const (
	statusActive = "active"
	statusEnded  = "ended"

	defaultPageSize = 50
	maxPageSize     = 200

	stateServed  = "served"
	stateNoShow  = "no_show"
	stateRemoved = "removed"

	moveBackPlaces    = "places"
	moveBackEnd       = "end"
	maxMoveBackPlaces = 500
)

var (
	errNobodyWaiting = &queuecmd.Error{Status: http.StatusConflict, Code: "nobody_waiting", Title: "Nobody is waiting"}
	errAlreadyLast   = &queuecmd.Error{Status: http.StatusConflict, Code: "already_last", Title: "Ticket is already last in line"}
	errCounterBusy   = &queuecmd.Error{Status: http.StatusConflict, Code: "counter_busy", Title: "Another ticket is already being served at this counter", Detail: "serve or move back the ticket in service first"}
)

type callRequest struct {
	CounterID *int64 `json:"counter_id,omitempty" minimum:"1" example:"3"`
} //@name CallRequest

func (r callRequest) validate() error {
	if r.CounterID != nil && *r.CounterID < 1 {
		return queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/counter_id", Code: "not_allowed", Message: "is not a counter of this queue"})
	}
	return nil
}

type moveBackRequest struct {
	Mode   string `json:"mode" enums:"places,end" example:"places"`
	Places *int   `json:"places,omitempty" minimum:"1" maximum:"500" example:"3"`
} //@name MoveBackRequest

func (r moveBackRequest) validate() []httpx.FieldError {
	switch r.Mode {
	case "":
		return []httpx.FieldError{{Pointer: "/mode", Code: "required", Message: "is required"}}
	case moveBackPlaces:
		if r.Places == nil {
			return []httpx.FieldError{{Pointer: "/places", Code: "required", Message: "is required when mode is places"}}
		}
		if *r.Places < 1 || *r.Places > maxMoveBackPlaces {
			return []httpx.FieldError{{Pointer: "/places", Code: "out_of_range", Message: "must be between 1 and 500"}}
		}
	case moveBackEnd:
		if r.Places != nil {
			return []httpx.FieldError{{Pointer: "/places", Code: "not_allowed", Message: "is only allowed when mode is places"}}
		}
	default:
		return []httpx.FieldError{{Pointer: "/mode", Code: "invalid_format", Message: "must be places or end"}}
	}
	return nil
}

type phoneView struct {
	Last3 string  `json:"last3" minLength:"3" maxLength:"3" example:"678"`
	Full  *string `json:"full,omitempty" example:"+8801712345678"`
} //@name PhoneView

type memberTicket struct {
	ID               int64      `json:"id" minimum:"1"`
	Number           int32      `json:"number" minimum:"1"`
	DisplayName      string     `json:"display_name" example:"Rahim"`
	Phone            *phoneView `json:"phone,omitempty"`
	State            string     `json:"state" enums:"waiting,called,serving,served,no_show,left,removed,cancelled"`
	Position         *int32     `json:"position" minimum:"1" extensions:"x-nullable"`
	PeopleAhead      *int32     `json:"people_ahead" minimum:"0" extensions:"x-nullable"`
	JoinedAt         time.Time  `json:"joined_at" format:"date-time"`
	CalledAt         *time.Time `json:"called_at" format:"date-time" extensions:"x-nullable"`
	ServiceStartedAt *time.Time `json:"service_started_at" format:"date-time" extensions:"x-nullable"`
	EndedAt          *time.Time `json:"ended_at" format:"date-time" extensions:"x-nullable"`
	CounterID        *int64     `json:"counter_id" minimum:"1" extensions:"x-nullable"`
	NotificationsOn  bool       `json:"notifications_on"`
	AddedByMember    bool       `json:"added_by_member"`
	SignedIn         bool       `json:"signed_in"`

	LastDeliveryStatus *string    `json:"last_delivery_status" enums:"sent,failed" extensions:"x-nullable"`
	LastDeliveryAt     *time.Time `json:"last_delivery_at" format:"date-time" extensions:"x-nullable"`
} //@name MemberTicket

type memberTicketPage struct {
	Items      []memberTicket `json:"items"`
	NextCursor *string        `json:"next_cursor" extensions:"x-nullable"`
	Version    int64          `json:"version" minimum:"1"`
} //@name MemberTicketPage

type ticketCommandResult struct {
	Version int64        `json:"version" minimum:"1"`
	Ticket  memberTicket `json:"ticket"`
	Undo    *undoInfo    `json:"undo,omitempty"`
} //@name TicketCommandResult

type undoInfo struct {
	Version   int64     `json:"version" minimum:"1"`
	Action    string    `json:"action" enums:"ticket_serving_started,ticket_served,ticket_skipped,ticket_removed,ticket_moved_back"`
	TicketID  int64     `json:"ticket_id" minimum:"1"`
	ExpiresAt time.Time `json:"expires_at" format:"date-time"`
} //@name UndoInfo

func newMemberTicket(t repo.Ticket, position *int32, fullPhone bool) memberTicket {
	m := memberTicket{
		ID:               t.ID,
		Number:           t.Number,
		DisplayName:      t.DisplayName,
		State:            t.State,
		JoinedAt:         t.JoinedAt.UTC(),
		CalledAt:         utc(t.CalledAt),
		ServiceStartedAt: utc(t.ServiceStartedAt),
		EndedAt:          utc(t.EndedAt),
		NotificationsOn:  t.NotificationsOn,
		AddedByMember:    t.AddedBy != nil,
		SignedIn:         t.UserID != nil,
		LastDeliveryAt:   utc(t.LastDeliveryAt),
	}
	if t.CounterID.Valid {
		id := t.CounterID.Int64
		m.CounterID = &id
	}
	if t.LastDeliveryStatus.Valid {
		status := t.LastDeliveryStatus.String
		m.LastDeliveryStatus = &status
	}
	switch t.State {
	case stateWaiting:
		if position != nil {
			p, ahead := *position, *position-1
			m.Position, m.PeopleAhead = &p, &ahead
		}
	case stateCalled, stateServing:
		zero := int32(0)
		m.PeopleAhead = &zero
	}
	if t.Phone.Valid && len(t.Phone.String) >= 3 {
		m.Phone = &phoneView{Last3: t.Phone.String[len(t.Phone.String)-3:]}
		if fullPhone {
			full := t.Phone.String
			m.Phone.Full = &full
		}
	}
	return m
}

type activeCursor struct {
	group    int32
	calledAt time.Time
	orderKey int64
	id       int64
}

type endedCursor struct {
	endedAt time.Time
	id      int64
}

func activeCursorOf(t repo.Ticket) activeCursor {
	c := activeCursor{calledAt: time.Unix(0, 0), id: t.ID}
	switch t.State {
	case stateWaiting:
		c.group, c.orderKey = 1, t.OrderKey
	case stateServing:
		c.group = -1
	}
	if t.CalledAt != nil {
		c.calledAt = *t.CalledAt
	}
	return c
}

func (c activeCursor) encode() string {
	return encodeCursor(fmt.Sprintf("a:%d:%d:%d:%d", c.group, c.calledAt.UnixMicro(), c.orderKey, c.id))
}

func endedCursorOf(t repo.Ticket) endedCursor {
	c := endedCursor{id: t.ID}
	if t.EndedAt != nil {
		c.endedAt = *t.EndedAt
	}
	return c
}

func (c endedCursor) encode() string {
	return encodeCursor(fmt.Sprintf("e:%d:%d", c.endedAt.UnixMicro(), c.id))
}

func encodeCursor(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func cursorParts(cursor, prefix string, n int) ([]int64, bool) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, false
	}
	parts := strings.Split(string(b), ":")
	if len(parts) != n+1 || parts[0] != prefix {
		return nil, false
	}
	out := make([]int64, n)
	for i, p := range parts[1:] {
		v, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			return nil, false
		}
		out[i] = v
	}
	return out, true
}

func decodeActiveCursor(cursor string) (activeCursor, bool) {
	p, ok := cursorParts(cursor, "a", 4)
	if !ok || p[0] < -1 || p[0] > 1 || p[3] < 1 {
		return activeCursor{}, false
	}
	return activeCursor{group: int32(p[0]), calledAt: time.UnixMicro(p[1]), orderKey: p[2], id: p[3]}, true
}

func decodeEndedCursor(cursor string) (endedCursor, bool) {
	p, ok := cursorParts(cursor, "e", 2)
	if !ok || p[1] < 1 {
		return endedCursor{}, false
	}
	return endedCursor{endedAt: time.UnixMicro(p[0]), id: p[1]}, true
}

package notify

import (
	"context"
	"errors"
)

const (
	ChannelWebPush = "web_push"

	OutcomeDelivered           = "delivered"
	OutcomeTransient           = "transient"
	OutcomePermanent           = "permanent"
	OutcomeCredentialsRejected = "credentials_rejected"
)

var ErrNoTarget = errors.New("no delivery target")

type Message struct {
	Title              string
	Body               string
	RequireInteraction bool
}

type Delivery struct {
	TicketID  int64
	TicketRef string
	Trigger   string
	Message   Message
}

type Result struct {
	Outcome        string
	ErrorCode      string
	ProviderStatus int
}

type Channel interface {
	Name() string
	Send(ctx context.Context, d Delivery) (Result, error)
}

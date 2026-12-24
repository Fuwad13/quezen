package notify

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
)

const (
	messageJoined        = "joined"
	messageNearFront     = "near_front"
	messageCalled        = "called"
	messageQueuePaused   = "queue_paused"
	messageQueueResumed  = "queue_resumed"
	messageTicketSkipped = "ticket_skipped"
	messageTicketRemoved = "ticket_removed"
	messageQueueClosed   = "queue_closed"
	messageQueueDeleted  = "queue_deleted"
)

//go:embed messages.en.json
var catalogueJSON []byte

type Text struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type MessageSpec struct {
	Message      string   `json:"message"`
	Placeholders []string `json:"placeholders"`
	Text
}

type messageData struct {
	queue   string
	ticket  string
	counter string
	place   string
}

var catalogue = mustCatalogue(catalogueJSON)

func mustCatalogue(raw []byte) []MessageSpec {
	var specs []MessageSpec
	if err := json.Unmarshal(raw, &specs); err != nil {
		panic(fmt.Errorf("decode message catalogue: %w", err))
	}
	return specs
}

func Catalogue() []MessageSpec {
	return slices.Clone(catalogue)
}

func FindMessage(message string) (MessageSpec, bool) {
	for _, spec := range catalogue {
		if spec.Message == message {
			return spec, true
		}
	}
	return MessageSpec{}, false
}

func messageOf(trigger string, p jobParams) string {
	switch trigger {
	case TriggerJoined:
		return messageJoined
	case TriggerNearFront:
		return messageNearFront
	case TriggerCalled:
		return messageCalled
	case TriggerQueueStatus:
		switch access.QueueState(p.QueueState) {
		case access.QueuePaused:
			return messageQueuePaused
		case access.QueueOpen:
			return messageQueueResumed
		}
	case TriggerEnded:
		if p.QueueDeleted {
			return messageQueueDeleted
		}
		switch p.EndState {
		case "no_show":
			return messageTicketSkipped
		case "removed":
			return messageTicketRemoved
		case "cancelled":
			return messageQueueClosed
		}
	}
	return ""
}

func placeOf(p jobParams) string {
	if p.PeopleAhead == 0 {
		return "you're next"
	}
	place := "1 person ahead of you"
	if p.PeopleAhead > 1 {
		place = fmt.Sprintf("%d people ahead of you", p.PeopleAhead)
	}
	if p.EWTMinutes != nil && *p.EWTMinutes > 0 {
		place += fmt.Sprintf(", about %d min", *p.EWTMinutes)
	}
	return place
}

func dataOf(p jobParams, queueName string, number int32, format ticketfmt.Format, counter string) messageData {
	if counter == "" {
		counter = "the counter"
	}
	return messageData{queue: queueName, ticket: format.Label(number), counter: counter, place: placeOf(p)}
}

func render(message string, custom *Text, data messageData) (Message, error) {
	spec, ok := FindMessage(message)
	if !ok {
		return Message{}, fmt.Errorf("no message %q in the catalogue", message)
	}
	text := spec.Text
	if custom != nil {
		text = *custom
	}
	fill := strings.NewReplacer("{queue}", data.queue, "{ticket}", data.ticket, "{counter}", data.counter, "{place}", data.place)
	return Message{Title: fill.Replace(text.Title), Body: fill.Replace(text.Body), RequireInteraction: message == messageCalled}, nil
}

package notify

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"text/template"

	"github.com/Fuwad13/quezen/internal/ticketfmt"
)

//go:embed messages.en.json
var catalogueJSON []byte

type messageTemplate struct {
	title *template.Template
	body  *template.Template
}

type messageData struct {
	Queue       string
	Number      int32
	Label       string
	Counter     string
	PeopleAhead int32
	Minutes     int32
}

var catalogue = mustCatalogue(catalogueJSON)

func mustCatalogue(raw []byte) map[string]messageTemplate {
	var texts map[string]struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	}
	if err := json.Unmarshal(raw, &texts); err != nil {
		panic(fmt.Errorf("decode message catalogue: %w", err))
	}
	out := make(map[string]messageTemplate, len(texts))
	for key, t := range texts {
		out[key] = messageTemplate{
			title: template.Must(template.New(key + ".title").Option("missingkey=error").Parse(t.Title)),
			body:  template.Must(template.New(key + ".body").Option("missingkey=error").Parse(t.Body)),
		}
	}
	return out
}

func messageKey(trigger string, p jobParams) string {
	count := func() string {
		switch p.PeopleAhead {
		case 0:
			return ".next"
		case 1:
			return ".one"
		}
		return ".other"
	}
	switch trigger {
	case TriggerJoined, TriggerNearFront:
		return trigger + count()
	case TriggerQueueStatus:
		return trigger + "." + p.QueueState
	case TriggerEnded:
		if p.QueueDeleted {
			return trigger + ".queue_deleted"
		}
		return trigger + "." + p.EndState
	}
	return trigger
}

func render(trigger string, p jobParams, queueName string, number int32, format ticketfmt.Format, counter string) (Message, error) {
	key := messageKey(trigger, p)
	t, ok := catalogue[key]
	if !ok {
		return Message{}, fmt.Errorf("no message %q in the catalogue", key)
	}
	if counter == "" {
		counter = "the counter"
	}
	data := messageData{Queue: queueName, Number: number, Label: format.Label(number), Counter: counter, PeopleAhead: p.PeopleAhead}
	if p.EWTMinutes != nil {
		data.Minutes = *p.EWTMinutes
	}
	var title, body bytes.Buffer
	if err := t.title.Execute(&title, data); err != nil {
		return Message{}, fmt.Errorf("render %s title: %w", key, err)
	}
	if err := t.body.Execute(&body, data); err != nil {
		return Message{}, fmt.Errorf("render %s body: %w", key, err)
	}
	return Message{Title: title.String(), Body: body.String(), RequireInteraction: trigger == TriggerCalled}, nil
}

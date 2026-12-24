package channel

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/google/uuid"
)

func (e *env) texts(user uuid.UUID, queueID int64) map[string]notificationText {
	e.t.Helper()
	res := e.do(http.MethodGet, fmt.Sprintf("/queues/%d/notification-texts", queueID), user, "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("status %d body %s", res.status, res.body)
	}
	var list notificationTextList
	res.json(e.t, &list)
	out := make(map[string]notificationText, len(list.Texts))
	for _, text := range list.Texts {
		out[text.Message] = text
	}
	return out
}

func textPath(queueID int64, message string) string {
	return fmt.Sprintf("/queues/%d/notification-texts/%s", queueID, message)
}

func (e *env) setText(user uuid.UUID, queueID int64, message, idemKey string, body any) result {
	return e.do(http.MethodPut, textPath(queueID, message), user, idemKey, body)
}

func (e *env) resetText(user uuid.UUID, queueID int64, message, idemKey string) result {
	return e.do(http.MethodDelete, textPath(queueID, message), user, idemKey, nil)
}

func words(title, body string) map[string]any {
	return map[string]any{"title": title, "body": body}
}

func expectText(t *testing.T, res result, title, body string, customized bool) {
	t.Helper()
	if res.status != http.StatusOK {
		t.Fatalf("status %d body %s", res.status, res.body)
	}
	var got notificationText
	res.json(t, &got)
	if got.Title != title || got.Body != body || got.Customized != customized {
		t.Fatalf("text = %+v, want %q / %q, customized %v", got, title, body, customized)
	}
}

const (
	calledTitle = "It's your turn at {queue}"
	calledBody  = "Ticket {ticket}, please come to {counter}."
)

func TestListTextsDefaults(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	want := []string{"joined", "near_front", "called", "queue_paused", "queue_resumed", "ticket_skipped", "ticket_removed", "queue_closed", "queue_deleted"}
	for _, user := range []uuid.UUID{tm.host, tm.manager, tm.staff} {
		res := e.do(http.MethodGet, fmt.Sprintf("/queues/%d/notification-texts", tm.queueID), user, "", nil)
		if res.status != http.StatusOK {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		var list notificationTextList
		res.json(t, &list)
		var got []string
		for _, text := range list.Texts {
			got = append(got, text.Message)
			if text.Customized || text.Title != text.DefaultTitle || text.Body != text.DefaultBody || text.Title == "" || text.Body == "" {
				t.Errorf("default text = %+v", text)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("messages = %v, want %v", got, want)
		}
	}
	called := e.texts(tm.host, tm.queueID)["called"]
	if called.Title != calledTitle || called.Body != calledBody || !slices.Equal(called.Placeholders, []string{"queue", "ticket", "counter"}) {
		t.Fatalf("called = %+v", called)
	}
}

func TestDefaultTextsAreValid(t *testing.T) {
	for _, spec := range notify.Catalogue() {
		got, err := checkText(spec, setTextRequest{Title: spec.Title, Body: spec.Body})
		if err != nil || got != spec.Text {
			t.Errorf("%s: text = %+v, err %v", spec.Message, got, err)
		}
	}
}

func TestSetAndResetText(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	otherHost := e.user("Other")
	other := e.createQueue(otherHost)
	v0 := e.version(tm.queueID)

	expectText(t, e.setText(tm.host, tm.queueID, "called", key(), words("  Table ready  ", " {ticket}, come to {counter} at {queue} ")), "Table ready", "{ticket}, come to {counter} at {queue}", true)
	got := e.texts(tm.staff, tm.queueID)["called"]
	if !got.Customized || got.Title != "Table ready" || got.DefaultTitle != calledTitle || got.DefaultBody != calledBody {
		t.Fatalf("called = %+v", got)
	}
	expectText(t, e.setText(tm.manager, tm.queueID, "called", key(), words("Your table", "Come in")), "Your table", "Come in", true)
	expectText(t, e.resetText(tm.manager, tm.queueID, "called", key()), calledTitle, calledBody, false)
	if got := e.texts(tm.host, tm.queueID); !reflect.DeepEqual(got, e.texts(otherHost, other)) {
		t.Fatalf("texts after reset = %+v", got)
	}

	evs := e.events(tm.queueID)
	evs = evs[len(evs)-3:]
	for i, want := range []struct {
		actor      uuid.UUID
		customized bool
	}{{tm.host, true}, {tm.manager, true}, {tm.manager, false}} {
		ev := evs[i]
		if ev.kind != "notification_text_changed" || ev.version != v0+int64(i)+1 || ev.actor == nil || *ev.actor != want.actor ||
			ev.payload["message"] != "called" || ev.payload["customized"] != want.customized || len(ev.payload) != 2 {
			t.Errorf("event %d = %+v", i, ev)
		}
	}
	if v := e.version(tm.queueID); v != v0+3 {
		t.Fatalf("version = %d, want %d", v, v0+3)
	}
	if v := len(e.events(other)); v != 1 {
		t.Fatalf("the other queue has %d events", v)
	}
}

func TestEveryMessageCanBeSet(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	for _, spec := range notify.Catalogue() {
		body := "x"
		for _, name := range spec.Placeholders {
			body += " {" + name + "}"
		}
		expectText(t, e.setText(tm.host, tm.queueID, spec.Message, key(), words("T", body)), "T", body, true)
	}
	for message, text := range e.texts(tm.host, tm.queueID) {
		if !text.Customized || text.Title != "T" {
			t.Errorf("%s = %+v", message, text)
		}
	}
}

func TestUnchangedTextWritesNothing(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	v0, n0 := e.version(tm.queueID), len(e.events(tm.queueID))
	expectText(t, e.resetText(tm.host, tm.queueID, "called", key()), calledTitle, calledBody, false)
	expectText(t, e.setText(tm.host, tm.queueID, "called", key(), words(calledTitle, calledBody)), calledTitle, calledBody, false)
	if e.version(tm.queueID) != v0 || len(e.events(tm.queueID)) != n0 {
		t.Fatal("saving the default wrote something")
	}
	for range 2 {
		expectText(t, e.setText(tm.host, tm.queueID, "called", key(), words("A", "B")), "A", "B", true)
	}
	if e.version(tm.queueID) != v0+1 || len(e.events(tm.queueID)) != n0+1 {
		t.Fatal("saving the same text again wrote something")
	}
	expectText(t, e.setText(tm.host, tm.queueID, "called", key(), words(calledTitle, calledBody)), calledTitle, calledBody, false)
	if e.version(tm.queueID) != v0+2 || e.texts(tm.host, tm.queueID)["called"].Customized {
		t.Fatal("saving the default text did not reset it")
	}
}

func TestTextValidation(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	v0 := e.version(tm.queueID)
	long := func(n int) string { return strings.Repeat("é", n) }
	tests := []struct {
		name, message string
		body          any
		want          map[string]string
	}{
		{"empty", "called", map[string]any{}, map[string]string{"/title": "required", "/body": "required"}},
		{"null", "called", `{"title":null,"body":"x"}`, map[string]string{"/title": "required"}},
		{"blank", "called", words("x", " \t "), map[string]string{"/body": "required"}},
		{"too long", "called", words(long(81), long(201)), map[string]string{"/title": "too_long", "/body": "too_long"}},
		{"new line", "called", words("a\nb", "x"), map[string]string{"/title": "invalid_format"}},
		{"null byte", "called", words("x", "a\x00b"), map[string]string{"/body": "invalid_format"}},
		{"unknown placeholder", "called", words("{name}", "x"), map[string]string{"/title": "invalid_format"}},
		{"placeholder of another message", "called", words("x", "{place}"), map[string]string{"/body": "invalid_format"}},
		{"counter when joining", "joined", words("x", "{counter}"), map[string]string{"/body": "invalid_format"}},
		{"repeated", "called", words("{queue} {queue}", "x"), map[string]string{"/title": "invalid_format"}},
		{"open brace", "called", words("x", "{ticket"), map[string]string{"/body": "invalid_format"}},
		{"close brace", "called", words("x", "ticket}"), map[string]string{"/body": "invalid_format"}},
		{"nested", "called", words("x", "{que{queue}ue}"), map[string]string{"/body": "invalid_format"}},
		{"go template", "called", words("x", "{{.Queue}}"), map[string]string{"/body": "invalid_format"}},
		{"unknown field", "called", `{"title":"x","body":"y","sms":"z"}`, map[string]string{"/sms": "unknown_field"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := expectProblem(t, e.setText(tm.host, tm.queueID, tt.message, key(), tt.body), http.StatusUnprocessableEntity, "validation_failed")
			got := map[string]string{}
			for _, f := range p.Errors {
				got[f.Pointer] = f.Code
				if f.Message == "" {
					t.Errorf("%s has no message", f.Pointer)
				}
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("errors = %v, want %v", got, tt.want)
			}
		})
	}
	if e.version(tm.queueID) != v0 {
		t.Fatal("a refused text wrote something")
	}
	expectText(t, e.setText(tm.host, tm.queueID, "called", key(), words(long(80), long(200))), long(80), long(200), true)
}

func TestTextProblemsSayWhatToFix(t *testing.T) {
	allowed := []string{"queue", "ticket"}
	for value, want := range map[string]string{
		"{queue} {queue}": "must use {queue} at most once",
		"{name}":          "can use braces only for {queue}, {ticket}",
	} {
		if _, got := textProblem(value, maxTextTitle, allowed); got != want {
			t.Errorf("%s: message = %q, want %q", value, got, want)
		}
	}
}

func TestTextRefusals(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	stranger := e.user("Stranger")
	v0 := e.version(tm.queueID)
	list := func(user uuid.UUID, queueID int64) result {
		return e.do(http.MethodGet, fmt.Sprintf("/queues/%d/notification-texts", queueID), user, "", nil)
	}
	expectProblem(t, list(uuid.Nil, tm.queueID), http.StatusUnauthorized, "unauthenticated")
	expectProblem(t, list(stranger, tm.queueID), http.StatusNotFound, "not_found")
	expectProblem(t, list(tm.host, tm.queueID+1000), http.StatusNotFound, "not_found")

	for name, send := range map[string]func(user uuid.UUID, queueID int64, message, idemKey string) result{
		"put": func(user uuid.UUID, queueID int64, message, idemKey string) result {
			return e.setText(user, queueID, message, idemKey, words("A", "B"))
		},
		"delete": e.resetText,
	} {
		t.Run(name, func(t *testing.T) {
			p := expectProblem(t, send(tm.staff, tm.queueID, "called", key()), http.StatusForbidden, "forbidden")
			if p.RequiredPermission != access.QueueManageChannels {
				t.Fatalf("required_permission = %q", p.RequiredPermission)
			}
			expectProblem(t, send(uuid.Nil, tm.queueID, "called", key()), http.StatusUnauthorized, "unauthenticated")
			expectProblem(t, send(stranger, tm.queueID, "called", key()), http.StatusNotFound, "not_found")
			expectProblem(t, send(tm.host, tm.queueID+1000, "called", key()), http.StatusNotFound, "not_found")
			expectProblem(t, send(tm.host, tm.queueID, "queue_status", key()), http.StatusNotFound, "not_found")
			expectProblem(t, send(tm.host, tm.queueID, "called", ""), http.StatusBadRequest, "idempotency_key_required")
		})
	}
	expectProblem(t, e.setText(tm.host, tm.queueID, "called", key(), `{"title":`), http.StatusBadRequest, "malformed_request")
	expectProblem(t, e.setText(tm.host, tm.queueID, "called", key(), `{"title":1,"body":"x"}`), http.StatusBadRequest, "malformed_request")
	if e.version(tm.queueID) != v0 {
		t.Fatal("a refused request wrote something")
	}
}

func TestTextIdempotency(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	set, reset := key(), key()
	expectText(t, e.setText(tm.host, tm.queueID, "called", set, words("A", "B")), "A", "B", true)
	expectText(t, e.resetText(tm.host, tm.queueID, "called", reset), calledTitle, calledBody, false)
	v := e.version(tm.queueID)
	expectText(t, e.setText(tm.host, tm.queueID, "called", set, words("A", "B")), "A", "B", true)
	expectText(t, e.resetText(tm.host, tm.queueID, "called", reset), calledTitle, calledBody, false)
	if e.version(tm.queueID) != v || e.texts(tm.host, tm.queueID)["called"].Customized {
		t.Fatal("a replay changed the text")
	}
	expectProblem(t, e.setText(tm.host, tm.queueID, "called", set, words("A", "C")), http.StatusUnprocessableEntity, "idempotency_key_reused")
	expectProblem(t, e.setText(tm.host, tm.queueID, "joined", set, words("A", "B")), http.StatusUnprocessableEntity, "idempotency_key_reused")
}

func TestTextFields(t *testing.T) {
	e := newEnv(t, true)
	tm := e.team()
	var raw map[string][]map[string]json.RawMessage
	e.do(http.MethodGet, fmt.Sprintf("/queues/%d/notification-texts", tm.queueID), tm.host, "", nil).json(t, &raw)
	for _, field := range []string{"message", "title", "body", "customized", "default_title", "default_body", "placeholders"} {
		if _, ok := raw["texts"][0][field]; !ok || len(raw["texts"][0]) != 7 {
			t.Fatalf("fields = %v, want %s among 7", raw["texts"][0], field)
		}
	}
}

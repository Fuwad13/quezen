package jsonx

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type payload struct {
	Name  string `json:"name" validate:"required,min=3"`
	Email string `json:"email" validate:"required,email"`
}

func newRequest(body string) *http.Request {
	return httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
}

func TestRead(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"valid", `{"name":"jane","email":"jane@example.com"}`, false},
		{"unknown field", `{"name":"jane","extra":1}`, true},
		{"trailing object", `{"name":"jane"}{"name":"john"}`, true},
		{"empty body", ``, true},
		{"oversized body", `{"name":"` + strings.Repeat("a", maxBodyBytes) + `"}`, true},
		{"malformed", `{"name":`, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var dst payload
			err := Read(httptest.NewRecorder(), newRequest(tt.body), &dst)
			if (err != nil) != tt.wantErr {
				t.Fatalf("Read() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestReadAndValidateDecodeErrors(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantMsg string
	}{
		{"unknown field", `{"name":"jane","extra":1}`, `unknown field "extra"`},
		{"trailing object", `{"name":"jane"}{}`, "body must contain only a single JSON object"},
		{"empty body", ``, "request body must not be empty"},
		{"oversized body", `{"name":"` + strings.Repeat("a", maxBodyBytes) + `"}`, "request body must not exceed 1MB"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			var dst payload
			if ReadAndValidate(rec, newRequest(tt.body), NewValidator(), &dst) {
				t.Fatal("ReadAndValidate() = true, want false")
			}
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
			var resp ErrorResponse
			if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.Error != tt.wantMsg {
				t.Fatalf("error = %q, want %q", resp.Error, tt.wantMsg)
			}
		})
	}
}

func TestReadAndValidateFields(t *testing.T) {
	rec := httptest.NewRecorder()
	var dst payload
	if ReadAndValidate(rec, newRequest(`{"name":"jo","email":"not-an-email"}`), NewValidator(), &dst) {
		t.Fatal("ReadAndValidate() = true, want false")
	}
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnprocessableEntity)
	}

	var resp ValidationErrorResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	want := map[string]string{
		"name":  "must be at least 3 characters",
		"email": "must be a valid email address",
	}
	if len(resp.Fields) != len(want) {
		t.Fatalf("fields = %v, want %v", resp.Fields, want)
	}
	for k, v := range want {
		if resp.Fields[k] != v {
			t.Errorf("fields[%q] = %q, want %q", k, resp.Fields[k], v)
		}
	}
}

func TestReadAndValidateSuccess(t *testing.T) {
	var dst payload
	if !ReadAndValidate(httptest.NewRecorder(), newRequest(`{"name":"jane","email":"jane@example.com"}`), NewValidator(), &dst) {
		t.Fatal("ReadAndValidate() = false, want true")
	}
	if dst.Name != "jane" || dst.Email != "jane@example.com" {
		t.Fatalf("decoded %+v", dst)
	}
}

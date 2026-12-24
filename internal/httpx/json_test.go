package httpx

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5/middleware"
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

func decodeProblem(t *testing.T, rec *httptest.ResponseRecorder) Problem {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content type = %q, want application/problem+json", ct)
	}
	var p Problem
	if err := json.NewDecoder(rec.Body).Decode(&p); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return p
}

func TestReadAndValidateMalformed(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantDetail string
	}{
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
			p := decodeProblem(t, rec)
			if p.Code != "malformed_request" || p.Detail != tt.wantDetail {
				t.Fatalf("code = %q, detail = %q, want malformed_request, %q", p.Code, p.Detail, tt.wantDetail)
			}
		})
	}
}

func TestReadAndValidateUnknownField(t *testing.T) {
	rec := httptest.NewRecorder()
	var dst payload
	if ReadAndValidate(rec, newRequest(`{"name":"jane","extra":1}`), NewValidator(), &dst) {
		t.Fatal("ReadAndValidate() = true, want false")
	}
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnprocessableEntity)
	}
	p := decodeProblem(t, rec)
	want := []FieldError{{Pointer: "/extra", Code: "unknown_field", Message: "is not allowed"}}
	if p.Code != "validation_failed" || !reflect.DeepEqual(p.Errors, want) {
		t.Fatalf("code = %q, errors = %+v, want validation_failed, %+v", p.Code, p.Errors, want)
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

	p := decodeProblem(t, rec)
	want := []FieldError{
		{Pointer: "/name", Code: "too_short", Message: "must be at least 3 characters"},
		{Pointer: "/email", Code: "invalid_format", Message: "must be a valid email address"},
	}
	if p.Code != "validation_failed" || !reflect.DeepEqual(p.Errors, want) {
		t.Fatalf("code = %q, errors = %+v, want validation_failed, %+v", p.Code, p.Errors, want)
	}
}

func TestFieldPointer(t *testing.T) {
	tests := map[string]string{
		"payload.name":           "/name",
		"payload.items[0].name":  "/items/0/name",
		"payload.address.street": "/address/street",
	}
	for in, want := range tests {
		if got := fieldPointer(in); got != want {
			t.Errorf("fieldPointer(%q) = %q, want %q", in, got, want)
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

func TestWriteProblem(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(context.WithValue(req.Context(), middleware.RequestIDKey, "req-1"))

	if err := WriteProblem(rec, req, http.StatusUnauthorized, "token_expired", "Access token expired"); err != nil {
		t.Fatal(err)
	}

	if rec.Code != http.StatusUnauthorized || rec.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("status = %d, content type = %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	var p Problem
	if err := json.NewDecoder(rec.Body).Decode(&p); err != nil {
		t.Fatal(err)
	}
	want := Problem{Type: "about:blank", Title: "Access token expired", Status: 401, Code: "token_expired", RequestID: "req-1"}
	if !reflect.DeepEqual(p, want) {
		t.Fatalf("problem = %+v, want %+v", p, want)
	}
}

func TestReadOptionalBody(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	for name, c := range map[string]struct {
		body, want, detail string
	}{
		"no body":        {"", "", ""},
		"blank body":     {" \n", "", ""},
		"object":         {`{"name":"A"}`, "A", ""},
		"oversized body": {`{"name":"` + strings.Repeat("a", maxBodyBytes) + `"}`, "", "request body must not exceed 1MB"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			var dst payload
			ok := ReadOptionalBody(rec, newRequest(c.body), &dst)
			if ok != (c.detail == "") || dst.Name != c.want {
				t.Fatalf("ok = %t, name = %q", ok, dst.Name)
			}
			if c.detail != "" {
				if p := decodeProblem(t, rec); rec.Code != http.StatusBadRequest || p.Code != "malformed_request" || p.Detail != c.detail {
					t.Fatalf("status %d, problem %+v", rec.Code, p)
				}
			}
		})
	}
}

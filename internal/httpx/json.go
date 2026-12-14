package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-playground/validator/v10"
)

const maxBodyBytes = 1_048_576 // 1MB (1024 * 1024)

func NewValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(fld reflect.StructField) string {
		name := strings.SplitN(fld.Tag.Get("json"), ",", 2)[0]
		if name == "-" {
			return ""
		}
		return name
	})
	return v
}

func Write(w http.ResponseWriter, status int, data any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(data)
}

func JSONResponse(w http.ResponseWriter, status int, data any) error {
	type envelope struct {
		Data any `json:"data"`
	}

	return Write(w, status, &envelope{Data: data})
}

type ErrorResponse struct {
	Error string `json:"error"`
}

type ValidationErrorResponse struct {
	Error  string            `json:"error"`
	Fields map[string]string `json:"fields"`
}

func WriteError(w http.ResponseWriter, status int, message string) error {
	return Write(w, status, &ErrorResponse{Error: message})
}

type Problem struct {
	Type      string `json:"type"`
	Title     string `json:"title"`
	Status    int    `json:"status"`
	Code      string `json:"code"`
	RequestID string `json:"request_id,omitempty"`
}

func WriteProblem(w http.ResponseWriter, r *http.Request, status int, code, title string) error {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(&Problem{
		Type:      "about:blank",
		Title:     title,
		Status:    status,
		Code:      code,
		RequestID: middleware.GetReqID(r.Context()),
	})
}

func WriteValidationErrors(w http.ResponseWriter, err error) error {
	var valErrs validator.ValidationErrors
	if !errors.As(err, &valErrs) {
		return WriteError(w, http.StatusBadRequest, "invalid request payload")
	}

	fieldErrors := make(map[string]string, len(valErrs))
	for _, e := range valErrs {
		fieldErrors[e.Field()] = formatValidationError(e)
	}

	return Write(w, http.StatusUnprocessableEntity, &ValidationErrorResponse{
		Error:  "validation failed",
		Fields: fieldErrors,
	})
}

// Read decodes a single JSON object from the request body with a 1MB limit.
func Read(w http.ResponseWriter, r *http.Request, data any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(data); err != nil {
		return err
	}

	// Ensure there isn't a second JSON object trailing in the body
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("body must contain only a single JSON object")
	}

	return nil
}

// ReadAndValidate decodes and validates the request body, automatically writing
// a 400 or 422 JSON error response if decoding or validation fails.
func ReadAndValidate[T any](w http.ResponseWriter, r *http.Request, v *validator.Validate, dst *T) bool {
	if err := Read(w, r, dst); err != nil {
		_ = WriteError(w, http.StatusBadRequest, decodeErrorMessage(err))
		return false
	}

	if err := v.Struct(dst); err != nil {
		_ = WriteValidationErrors(w, err)
		return false
	}

	return true
}

func formatValidationError(e validator.FieldError) string {
	switch e.Tag() {
	case "required":
		return "is required"
	case "email":
		return "must be a valid email address"
	case "uuid":
		return "must be a valid UUID"
	case "url":
		return "must be a valid URL"
	case "min":
		if e.Kind() == reflect.String {
			return fmt.Sprintf("must be at least %s characters", e.Param())
		}
		return fmt.Sprintf("must be at least %s", e.Param())
	case "max":
		if e.Kind() == reflect.String {
			return fmt.Sprintf("must be at most %s characters", e.Param())
		}
		return fmt.Sprintf("must be at most %s", e.Param())
	case "gte":
		return fmt.Sprintf("must be greater than or equal to %s", e.Param())
	case "lte":
		return fmt.Sprintf("must be less than or equal to %s", e.Param())
	case "oneof":
		return fmt.Sprintf("must be one of: %s", strings.ReplaceAll(e.Param(), " ", ", "))
	default:
		return fmt.Sprintf("failed validation rule: %s", e.Tag())
	}
}

func decodeErrorMessage(err error) string {
	var syntaxErr *json.SyntaxError
	var unmarshalTypeErr *json.UnmarshalTypeError
	var maxBytesErr *http.MaxBytesError

	switch {
	case errors.As(err, &syntaxErr):
		return fmt.Sprintf("malformed JSON at position %d", syntaxErr.Offset)
	case errors.As(err, &unmarshalTypeErr):
		return fmt.Sprintf("invalid type for field %q (expected %s)", unmarshalTypeErr.Field, unmarshalTypeErr.Type)
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		field := strings.TrimPrefix(err.Error(), "json: unknown field ")
		return fmt.Sprintf("unknown field %s", field)
	case errors.Is(err, io.EOF):
		return "request body must not be empty"
	case errors.As(err, &maxBytesErr):
		return "request body must not exceed 1MB"
	case err.Error() == "body must contain only a single JSON object":
		return err.Error()
	default:
		return "invalid JSON payload"
	}
}

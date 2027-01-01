package httpx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-playground/validator/v10"
)

const maxBodyBytes = 1 << 20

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

type Problem struct {
	Type               string            `json:"type" example:"about:blank"`
	Title              string            `json:"title"`
	Status             int               `json:"status"`
	Detail             string            `json:"detail,omitempty"`
	Code               string            `json:"code" enums:"malformed_request,validation_failed,idempotency_key_required,idempotency_key_reused,unauthenticated,token_expired,refresh_invalid,account_disabled,origin_mismatch,forbidden,not_found,invalid_transition,host_queue_limit,already_member,invitation_pending,invitation_not_pending,member_limit,invitation_limit,host_role_locked,cannot_disable_self,queue_paused,queue_closed,queue_full,queue_deleted,sms_not_enabled,sign_in_required,already_in_queue,rate_limited,queue_busy,channel_disabled,subscription_limit,nobody_waiting,already_last,counter_busy,counter_limit,last_counter,counter_closed,not_at_counter,undo_not_allowed,undo_expired,numbering_reset_blocked,link_unavailable,timeout,internal_error"`
	RequestID          string            `json:"request_id"`
	Errors             []FieldError      `json:"errors,omitempty"`
	RequiredPermission access.Permission `json:"required_permission,omitempty"`
	CurrentState       string            `json:"current_state,omitempty" enums:"open,paused,closed,waiting,called,serving,served,no_show,left,removed,cancelled"`
	TicketRef          string            `json:"ticket_ref,omitempty" minLength:"22" maxLength:"22" example:"q7Zt0Jx3m1Wc8V2bN5rS4A"`
} //@name Problem

type FieldError struct {
	Pointer string `json:"pointer" example:"/name"`
	Code    string `json:"code" enums:"required,too_short,too_long,out_of_range,invalid_format,unknown_field,not_allowed,no_fields"`
	Message string `json:"message,omitempty"`
} //@name FieldError

func WriteProblem(w http.ResponseWriter, r *http.Request, status int, code, title string) error {
	return writeProblem(w, r, Problem{Status: status, Code: code, Title: title})
}

func WriteProblemDetails(w http.ResponseWriter, r *http.Request, p Problem) error {
	return writeProblem(w, r, p)
}

func WriteValidationFailed(w http.ResponseWriter, r *http.Request, errs []FieldError) error {
	return writeValidationFailed(w, r, errs)
}

func writeProblem(w http.ResponseWriter, r *http.Request, p Problem) error {
	p.Type = "about:blank"
	p.RequestID = middleware.GetReqID(r.Context())
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	return json.NewEncoder(w).Encode(&p)
}

func writeMalformed(w http.ResponseWriter, r *http.Request, detail string) error {
	return writeProblem(w, r, Problem{
		Status: http.StatusBadRequest,
		Code:   "malformed_request",
		Title:  "Malformed request body",
		Detail: detail,
	})
}

func writeValidationFailed(w http.ResponseWriter, r *http.Request, errs []FieldError) error {
	return writeProblem(w, r, Problem{
		Status: http.StatusUnprocessableEntity,
		Code:   "validation_failed",
		Title:  "Validation failed",
		Errors: errs,
	})
}

func writeValidationErrors(w http.ResponseWriter, r *http.Request, err error) error {
	var valErrs validator.ValidationErrors
	if !errors.As(err, &valErrs) {
		return writeMalformed(w, r, "invalid request payload")
	}

	fieldErrors := make([]FieldError, 0, len(valErrs))
	for _, e := range valErrs {
		fieldErrors = append(fieldErrors, FieldError{
			Pointer: fieldPointer(e.Namespace()),
			Code:    fieldErrorCode(e),
			Message: formatValidationError(e),
		})
	}
	return writeValidationFailed(w, r, fieldErrors)
}

func fieldPointer(namespace string) string {
	_, path, found := strings.Cut(namespace, ".")
	if !found {
		path = namespace
	}
	path = strings.NewReplacer("[", ".", "]", "").Replace(path)
	return "/" + strings.ReplaceAll(path, ".", "/")
}

func fieldErrorCode(e validator.FieldError) string {
	switch e.Tag() {
	case "required":
		return "required"
	case "oneof":
		return "not_allowed"
	case "min", "max", "gte", "lte", "gt", "lt", "len":
		switch e.Kind() {
		case reflect.String, reflect.Slice, reflect.Map, reflect.Array:
			if e.Tag() == "max" || e.Tag() == "lte" || e.Tag() == "lt" {
				return "too_long"
			}
			return "too_short"
		default:
			return "out_of_range"
		}
	default:
		return "invalid_format"
	}
}

func Read(w http.ResponseWriter, r *http.Request, data any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(data); err != nil {
		return err
	}

	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("body must contain only a single JSON object")
	}

	return nil
}

func ReadAndValidate[T any](w http.ResponseWriter, r *http.Request, v *validator.Validate, dst *T) bool {
	if !ReadBody(w, r, dst) {
		return false
	}

	if err := v.Struct(dst); err != nil {
		_ = writeValidationErrors(w, r, err)
		return false
	}

	return true
}

func ReadBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := Read(w, r, dst); err != nil {
		if field, ok := unknownField(err); ok {
			_ = writeValidationFailed(w, r, []FieldError{{
				Pointer: "/" + field,
				Code:    "unknown_field",
				Message: "is not allowed",
			}})
			return false
		}
		_ = writeMalformed(w, r, decodeErrorMessage(err))
		return false
	}
	return true
}

func ReadOptionalBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		detail := "the body could not be read"
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			detail = "request body must not exceed 1MB"
		}
		_ = writeMalformed(w, r, detail)
		return false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return ReadBody(w, r, dst)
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

func unknownField(err error) (string, bool) {
	field, ok := strings.CutPrefix(err.Error(), "json: unknown field ")
	if !ok {
		return "", false
	}
	return strings.Trim(field, `"`), true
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

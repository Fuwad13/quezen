package auth

import (
	"errors"
	"net/http"

	"github.com/Fuwad13/go-backend-template/internal/jsonx"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-playground/validator/v10"
	"go.uber.org/zap"
)

type AuthHandler struct {
	svc      *AuthService
	validate *validator.Validate
	logger   *zap.SugaredLogger
}

func NewAuthHandler(svc *AuthService, v *validator.Validate, logger *zap.SugaredLogger) *AuthHandler {
	return &AuthHandler{
		svc:      svc,
		validate: v,
		logger:   logger,
	}
}

// SignUpUser godoc
//
//	@Summary		Register a new user
//	@Description	Create a new user account and return a JWT token
//	@Tags			auth
//	@Accept			json
//	@Produce		json
//	@Param			payload	body		signUpUserPayload	true	"User registration payload"
//	@Success		201		{object}	authResponse
//	@Failure		400		{object}	jsonx.ErrorResponse
//	@Failure		409		{object}	jsonx.ErrorResponse
//	@Failure		422		{object}	jsonx.ValidationErrorResponse
//	@Failure		429		{object}	jsonx.ErrorResponse
//	@Failure		500		{object}	jsonx.ErrorResponse
//	@Router			/sign-up [post]
func (h *AuthHandler) SignUpUser(w http.ResponseWriter, r *http.Request) {
	var req signUpUserPayload
	if !jsonx.ReadAndValidate(w, r, h.validate, &req) {
		return
	}

	user, token, err := h.svc.SignUpUser(r.Context(), req)
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	if err := jsonx.Write(w, http.StatusCreated, toSignUpResponse(user, token)); err != nil {
		h.logger.Errorw("failed to write sign-up response", "error", err, "request_id", middleware.GetReqID(r.Context()))
	}
}

// SignInUser godoc
//
//	@Summary		Sign in a user
//	@Description	Authenticate a user with email and password and return a JWT token
//	@Tags			auth
//	@Accept			json
//	@Produce		json
//	@Param			payload	body		signInUserPayload	true	"User sign-in payload"
//	@Success		200		{object}	authResponse
//	@Failure		400		{object}	jsonx.ErrorResponse
//	@Failure		401		{object}	jsonx.ErrorResponse
//	@Failure		422		{object}	jsonx.ValidationErrorResponse
//	@Failure		429		{object}	jsonx.ErrorResponse
//	@Failure		500		{object}	jsonx.ErrorResponse
//	@Router			/sign-in [post]
func (h *AuthHandler) SignInUser(w http.ResponseWriter, r *http.Request) {
	var req signInUserPayload
	if !jsonx.ReadAndValidate(w, r, h.validate, &req) {
		return
	}

	user, token, err := h.svc.SignInUser(r.Context(), req)
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	if err := jsonx.Write(w, http.StatusOK, toSignInResponse(user, token)); err != nil {
		h.logger.Errorw("failed to write sign-in response", "error", err, "request_id", middleware.GetReqID(r.Context()))
	}
}

func (h *AuthHandler) handleError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrDuplicateUser):
		_ = jsonx.WriteError(w, http.StatusConflict, err.Error())

	case errors.Is(err, ErrInvalidCredentials), errors.Is(err, ErrNoPasswordSet):
		_ = jsonx.WriteError(w, http.StatusUnauthorized, err.Error())

	case errors.Is(err, ErrPasswordTooLong):
		_ = jsonx.WriteError(w, http.StatusBadRequest, err.Error())

	default:
		h.logger.Errorw("unhandled error in auth handler",
			"error", err,
			"method", r.Method,
			"path", r.URL.Path,
			"request_id", middleware.GetReqID(r.Context()),
		)
		_ = jsonx.WriteError(w, http.StatusInternalServerError, "internal server error")
	}
}

package users

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/Fuwad13/go-backend-template/internal/httpx"
	"github.com/Fuwad13/go-backend-template/internal/jsonx"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

type UserHandler struct {
	service *UserService
	logger  *zap.SugaredLogger
}

func NewUserHandler(service *UserService, logger *zap.SugaredLogger) *UserHandler {
	return &UserHandler{
		service: service,
		logger:  logger,
	}
}

const (
	defaultUsersLimit  int32 = 20
	maxUsersLimit      int32 = 100
	defaultUsersOffset int32 = 0
)

// GetMe godoc
//
//	@Summary		Get the current user
//	@Description	Get the user that owns the bearer token
//	@Tags			users
//	@Produce		json
//	@Security		BearerAuth
//	@Success		200	{object}	UserResponse
//	@Failure		401	{object}	jsonx.ErrorResponse
//	@Failure		404	{object}	jsonx.ErrorResponse
//	@Failure		429	{object}	jsonx.ErrorResponse
//	@Failure		500	{object}	jsonx.ErrorResponse
//	@Router			/users/me [get]
func (h *UserHandler) GetMe(w http.ResponseWriter, r *http.Request) {
	authUser, ok := httpx.UserFromContext(r.Context())
	if !ok {
		_ = jsonx.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	user, err := h.service.GetUser(r.Context(), authUser.ID)
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	if err := jsonx.Write(w, http.StatusOK, toUserResponse(user)); err != nil {
		h.logger.Errorw("failed to write user response", "error", err, "request_id", middleware.GetReqID(r.Context()))
	}
}

// ListUsers godoc
//
//	@Summary		List users
//	@Description	Get a paginated list of users, newest first
//	@Tags			users
//	@Produce		json
//	@Param			limit	query	int	false	"Maximum number of users to return (default 20, max 100)"
//	@Param			offset	query	int	false	"Number of users to skip (default 0)"
//	@Security		BearerAuth
//	@Success		200	{object}	PaginatedUsersResponse
//	@Failure		400	{object}	jsonx.ErrorResponse
//	@Failure		401	{object}	jsonx.ErrorResponse
//	@Failure		429	{object}	jsonx.ErrorResponse
//	@Failure		500	{object}	jsonx.ErrorResponse
//	@Router			/users [get]
func (h *UserHandler) ListUsers(w http.ResponseWriter, r *http.Request) {
	limit := defaultUsersLimit
	if v := r.URL.Query().Get("limit"); v != "" {
		parsed, err := strconv.ParseInt(v, 10, 32)
		if err != nil || parsed <= 0 {
			_ = jsonx.WriteError(w, http.StatusBadRequest, "invalid limit query parameter")
			return
		}
		limit = min(int32(parsed), maxUsersLimit)
	}

	offset := defaultUsersOffset
	if v := r.URL.Query().Get("offset"); v != "" {
		parsed, err := strconv.ParseInt(v, 10, 32)
		if err != nil || parsed < 0 {
			_ = jsonx.WriteError(w, http.StatusBadRequest, "invalid offset query parameter")
			return
		}
		offset = int32(parsed)
	}

	items, total, err := h.service.ListUsers(r.Context(), limit, offset)
	if err != nil {
		h.handleError(w, r, err)
		return
	}

	resp := PaginatedUsersResponse{
		Items:  toUserResponses(items),
		Total:  total,
		Limit:  limit,
		Offset: offset,
	}
	if err := jsonx.Write(w, http.StatusOK, resp); err != nil {
		h.logger.Errorw("failed to write users response", "error", err, "request_id", middleware.GetReqID(r.Context()))
	}
}

func (h *UserHandler) handleError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrUserNotFound):
		_ = jsonx.WriteError(w, http.StatusNotFound, "user not found")

	default:
		h.logger.Errorw("unhandled error in users handler",
			"error", err,
			"method", r.Method,
			"path", r.URL.Path,
			"request_id", middleware.GetReqID(r.Context()),
		)
		_ = jsonx.WriteError(w, http.StatusInternalServerError, "internal server error")
	}
}

package health

import (
	"context"
	"net/http"
	"time"

	"github.com/Fuwad13/quezen/internal/jsonx"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

const readyTimeout = 2 * time.Second

type Pinger interface {
	Ping(ctx context.Context) error
}

type Handler struct {
	postgres Pinger
	redis    Pinger
	logger   *zap.SugaredLogger
}

func NewHandler(postgres, redis Pinger, logger *zap.SugaredLogger) *Handler {
	return &Handler{postgres: postgres, redis: redis, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Get("/health", h.health)
	r.Get("/ready", h.ready)
}

type healthResponse struct {
	Status string `json:"status" example:"ok"`
}

type readyResponse struct {
	Status string            `json:"status" example:"ok"`
	Checks map[string]string `json:"checks"`
}

// @Summary		Liveness check
// @Description	Reports that the process is up. Does not check dependencies.
// @Tags			health
// @Produce		json
// @Success		200	{object}	healthResponse
// @Router			/health [get]
func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	_ = jsonx.Write(w, http.StatusOK, healthResponse{Status: "ok"})
}

// @Summary		Readiness check
// @Description	Pings PostgreSQL, and Redis when enabled. Returns 503 naming the failing dependency.
// @Tags			health
// @Produce		json
// @Success		200	{object}	readyResponse
// @Failure		503	{object}	readyResponse
// @Router			/ready [get]
func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()

	resp := readyResponse{Status: "ok", Checks: map[string]string{}}
	status := http.StatusOK

	check := func(name string, p Pinger) {
		if err := p.Ping(ctx); err != nil {
			h.logger.Warnw("readiness check failed", "dependency", name, "error", err)
			resp.Checks[name] = "unavailable"
			status = http.StatusServiceUnavailable
			return
		}
		resp.Checks[name] = "ok"
	}

	check("postgres", h.postgres)
	if h.redis != nil {
		check("redis", h.redis)
	}

	if status != http.StatusOK {
		resp.Status = "unavailable"
	}
	_ = jsonx.Write(w, status, resp)
}

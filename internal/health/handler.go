package health

import (
	"context"
	"net/http"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

const (
	postgresTimeout = 2 * time.Second
	redisTimeout    = 500 * time.Millisecond
)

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
	Status string `json:"status" enums:"ok"`
} //@name Health

type readyResponse struct {
	Status string            `json:"status" enums:"ok,unavailable"`
	Checks map[string]string `json:"checks" example:"postgres:ok,redis:ok"`
} //@name Ready

// @Summary		Liveness check
// @Description	Reports that the process is up. Does not check dependencies.
// @Tags			health
// @Produce		json
// @Success		200	{object}	healthResponse
// @Router			/health [get]
func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	_ = httpx.Write(w, http.StatusOK, healthResponse{Status: "ok"})
}

// @Summary		Readiness check
// @Description	Pings PostgreSQL, and Redis when enabled. The `postgres` check is `ok` or `unavailable`; `unavailable` makes the status `unavailable` with a 503. The `redis` check is `ok` or `degraded`; `degraded` leaves the status alone, as the API keeps serving without Redis.
// @Tags			health
// @Produce		json
// @Success		200	{object}	readyResponse
// @Failure		503	{object}	readyResponse
// @Router			/ready [get]
func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	resp := readyResponse{Status: "ok", Checks: map[string]string{}}
	status := http.StatusOK

	check := func(name string, p Pinger, timeout time.Duration, failed string) bool {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if err := p.Ping(ctx); err != nil {
			h.logger.Warnw("readiness check failed", "dependency", name, "error", err)
			resp.Checks[name] = failed
			return false
		}
		resp.Checks[name] = "ok"
		return true
	}

	if !check("postgres", h.postgres, postgresTimeout, "unavailable") {
		resp.Status = "unavailable"
		status = http.StatusServiceUnavailable
	}
	if h.redis != nil {
		check("redis", h.redis, redisTimeout, "degraded")
	}

	_ = httpx.Write(w, status, resp)
}

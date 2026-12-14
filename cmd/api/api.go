package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/Fuwad13/quezen/docs"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/jsonx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/go-playground/validator/v10"
	"github.com/jackc/pgx/v5/pgxpool"
	httpSwagger "github.com/swaggo/http-swagger/v2"
	"go.uber.org/zap"
)

const (
	readyTimeout      = 2 * time.Second
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 30 * time.Second
	idleTimeout       = time.Minute
	requestTimeout    = 25 * time.Second
)

type application struct {
	cfg         *config.Config
	mux         http.Handler
	logger      *zap.SugaredLogger
	db          *pgxpool.Pool
	cache       cache.CacheClient
	validate    *validator.Validate
	jwtAuth     *auth.JWTAuthenticator
	rateLimiter ratelimiter.RateLimiter
}

func newApplication(
	cfg *config.Config,
	logger *zap.SugaredLogger,
	db *pgxpool.Pool,
	cacheClient cache.CacheClient,
	validate *validator.Validate,
	jwtAuth *auth.JWTAuthenticator,
	rateLimiter ratelimiter.RateLimiter,
) *application {
	return &application{
		cfg:         cfg,
		logger:      logger,
		db:          db,
		cache:       cacheClient,
		validate:    validate,
		jwtAuth:     jwtAuth,
		rateLimiter: rateLimiter,
	}
}

func (app *application) mount() {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(httpx.ClientIP(app.cfg.App.TrustedProxies))
	r.Use(httpx.RequestLogger(app.logger))
	r.Use(middleware.Recoverer)
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   app.cfg.App.CORSAllowedOrigins,
		AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: false,
		MaxAge:           300,
	}))
	r.Use(httpx.RateLimiterMiddleware(app.rateLimiter))

	r.Route("/v1", func(r chi.Router) {
		r.Get("/health", app.healthHandler)
		r.Get("/ready", app.readyHandler)
		r.Get("/swagger/*", httpSwagger.Handler(httpSwagger.URL("doc.json")))

		r.Group(func(r chi.Router) {
			r.Use(middleware.Timeout(requestTimeout))
		})
	})

	app.mux = r
}

func (app *application) run(ctx context.Context) error {
	ln, err := net.Listen("tcp", app.cfg.App.Addr)
	if err != nil {
		return err
	}
	return app.serve(ctx, ln)
}

func (app *application) serve(ctx context.Context, ln net.Listener) error {
	cfg := app.cfg.App

	docs.SwaggerInfo.Version = cfg.APIVersion
	docs.SwaggerInfo.Host = cfg.ExternalURL
	docs.SwaggerInfo.BasePath = "/v1"

	srv := &http.Server{
		Handler:           app.mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	app.logger.Infow("server is listening", "addr", ln.Addr().String(), "env", cfg.Env)

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	app.logger.Infow("shutting down", "timeout", cfg.ShutdownTimeout)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	app.logger.Infow("server has stopped")
	return nil
}

type healthResponse struct {
	Status string `json:"status" example:"ok"`
}

type readyResponse struct {
	Status string            `json:"status" example:"ok"`
	Checks map[string]string `json:"checks"`
}

// healthHandler godoc
//
//	@Summary		Liveness check
//	@Description	Reports that the process is up. Does not check dependencies.
//	@Tags			health
//	@Produce		json
//	@Success		200	{object}	healthResponse
//	@Router			/health [get]
func (app *application) healthHandler(w http.ResponseWriter, r *http.Request) {
	_ = jsonx.Write(w, http.StatusOK, healthResponse{Status: "ok"})
}

// readyHandler godoc
//
//	@Summary		Readiness check
//	@Description	Pings PostgreSQL, and Redis when enabled. Returns 503 naming the failing dependency.
//	@Tags			health
//	@Produce		json
//	@Success		200	{object}	readyResponse
//	@Failure		503	{object}	readyResponse
//	@Router			/ready [get]
func (app *application) readyHandler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()

	resp := readyResponse{Status: "ok", Checks: map[string]string{}}
	status := http.StatusOK

	if err := app.db.Ping(ctx); err != nil {
		app.logger.Warnw("readiness: postgres ping failed", "error", err)
		resp.Checks["postgres"] = "unavailable"
		status = http.StatusServiceUnavailable
	} else {
		resp.Checks["postgres"] = "ok"
	}

	if app.cfg.Redis.Enabled {
		if err := app.cache.Ping(ctx); err != nil {
			app.logger.Warnw("readiness: redis ping failed", "error", err)
			resp.Checks["redis"] = "unavailable"
			status = http.StatusServiceUnavailable
		} else {
			resp.Checks["redis"] = "ok"
		}
	}

	if status != http.StatusOK {
		resp.Status = "unavailable"
	}
	_ = jsonx.Write(w, status, resp)
}

package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Fuwad13/go-backend-template/docs"
	"github.com/Fuwad13/go-backend-template/internal/auth"
	"github.com/Fuwad13/go-backend-template/internal/config"
	"github.com/Fuwad13/go-backend-template/internal/db/cache"
	repo "github.com/Fuwad13/go-backend-template/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/go-backend-template/internal/httpx"
	"github.com/Fuwad13/go-backend-template/internal/jsonx"
	"github.com/Fuwad13/go-backend-template/internal/ratelimiter"
	"github.com/Fuwad13/go-backend-template/internal/users"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/go-playground/validator/v10"
	"github.com/jackc/pgx/v5/pgxpool"
	httpSwagger "github.com/swaggo/http-swagger/v2"
	"go.uber.org/zap"
)

const (
	readyTimeout    = 2 * time.Second
	shutdownTimeout = 5 * time.Second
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
	r.Use(middleware.ClientIPFromXFF("127.0.0.1/32", "::1/128"))
	r.Use(httpx.RequestLogger(app.logger))
	r.Use(middleware.Recoverer)
	r.Use(httpx.RateLimiterMiddleware(app.rateLimiter))
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   app.cfg.App.CORSAllowedOrigins,
		AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: false,
		MaxAge:           300,
	}))
	r.Use(middleware.Timeout(60 * time.Second))

	queries := repo.New(app.db)

	authService := auth.NewAuthService(auth.NewAuthRepository(queries), app.jwtAuth)
	authHandler := auth.NewAuthHandler(authService, app.validate, app.logger)

	userService := users.NewUserService(users.NewUserRepository(queries))
	userHandler := users.NewUserHandler(userService, app.logger)

	requireAuth := httpx.JWTAuthMiddleware(authService, app.logger)

	r.Route("/v1", func(r chi.Router) {
		r.Get("/health", app.healthHandler)
		r.Get("/ready", app.readyHandler)
		r.Get("/swagger/*", httpSwagger.Handler(httpSwagger.URL("doc.json")))

		r.Post("/sign-up", authHandler.SignUpUser)
		r.Post("/sign-in", authHandler.SignInUser)

		r.Route("/users", func(r chi.Router) {
			r.Use(requireAuth)
			r.Get("/", userHandler.ListUsers)
			r.Get("/me", userHandler.GetMe)
		})
	})

	app.mux = r
}

func (app *application) run() error {
	cfg := app.cfg.App

	docs.SwaggerInfo.Version = cfg.APIVersion
	docs.SwaggerInfo.Host = cfg.ExternalURL
	docs.SwaggerInfo.BasePath = "/v1"

	srv := &http.Server{
		Addr:         cfg.Addr,
		Handler:      app.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  time.Minute,
	}

	shutdown := make(chan error, 1)

	go func() {
		quit := make(chan os.Signal, 1)
		signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
		s := <-quit

		app.logger.Infow("signal caught, shutting down", "signal", s.String())

		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		shutdown <- srv.Shutdown(ctx)
	}()

	app.logger.Infow("server is listening", "addr", cfg.Addr, "env", cfg.Env)

	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	if err := <-shutdown; err != nil {
		return err
	}

	app.logger.Infow("server has stopped", "addr", cfg.Addr)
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
		if _, connected := app.cache.(*cache.RedisClient); !connected {
			// Startup fell back to the no-op cache; the API still works.
			resp.Checks["redis"] = "not connected, running without cache"
		} else if err := app.cache.Ping(ctx); err != nil {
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

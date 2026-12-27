package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/docs"
	"github.com/Fuwad13/quezen/internal/account"
	"github.com/Fuwad13/quezen/internal/admin"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/channel"
	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/health"
	"github.com/Fuwad13/quezen/internal/history"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/invitation"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/meta"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/Fuwad13/quezen/internal/ticket"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/go-playground/validator/v10"
	"github.com/jackc/pgx/v5/pgxpool"
	httpSwagger "github.com/swaggo/http-swagger/v2"
	"go.uber.org/zap"
)

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 30 * time.Second
	idleTimeout       = time.Minute
	requestTimeout    = 25 * time.Second
	apiBasePath       = "/api/v1"
)

type router interface {
	Routes(r chi.Router)
}

type application struct {
	cfg           *config.Config
	mux           http.Handler
	logger        *zap.SugaredLogger
	db            *pgxpool.Pool
	cache         cache.CacheClient
	validate      *validator.Validate
	auth          *auth.Handler
	queues        *queue.Handler
	tickets       *ticket.Handler
	meta          *meta.Handler
	members       *member.Handler
	invitations   *invitation.Handler
	memberTickets *ticket.MemberHandler
	channels      *channel.Handler
	counters      *counter.Handler
	history       *history.Handler
	admin         *admin.Handler
	account       *account.Handler
	streams       router
	limiter       *ratelimiter.Limiter
}

func newApplication(
	cfg *config.Config,
	logger *zap.SugaredLogger,
	db *pgxpool.Pool,
	cacheClient cache.CacheClient,
	validate *validator.Validate,
	authHandler *auth.Handler,
	queueHandler *queue.Handler,
	ticketHandler *ticket.Handler,
	metaHandler *meta.Handler,
	memberHandler *member.Handler,
	invitationHandler *invitation.Handler,
	memberTicketHandler *ticket.MemberHandler,
	channelHandler *channel.Handler,
	streams router,
	limiter *ratelimiter.Limiter,
) *application {
	return &application{
		cfg:           cfg,
		logger:        logger,
		db:            db,
		cache:         cacheClient,
		validate:      validate,
		auth:          authHandler,
		queues:        queueHandler,
		tickets:       ticketHandler,
		meta:          metaHandler,
		members:       memberHandler,
		invitations:   invitationHandler,
		memberTickets: memberTicketHandler,
		channels:      channelHandler,
		streams:       streams,
		limiter:       limiter,
	}
}

func (app *application) mount() {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(httpx.NoStore)
	r.Use(httpx.ClientIP(app.cfg.App.TrustedProxies, app.cfg.App.ProxySecrets))
	r.Use(httpx.RequestLogger(app.logger, apiBasePath+"/tickets/"))
	r.Use(metrics.HTTP)
	r.Use(httpx.Recoverer(app.logger))
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   app.cfg.App.CORSAllowedOrigins,
		AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "Idempotency-Key", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link", "Location", "RateLimit", "RateLimit-Policy", "Retry-After"},
		AllowCredentials: false,
		MaxAge:           300,
	}))

	var redis health.Pinger
	if app.cfg.Redis.Enabled {
		redis = app.cache
	}
	healthHandler := health.NewHandler(app.db, redis, app.logger)

	r.Route(apiBasePath, func(r chi.Router) {
		healthHandler.Routes(r)

		r.Group(func(r chi.Router) {
			var user httpx.UserFunc
			if app.auth != nil {
				user = app.auth.TokenUser
			}
			r.Use(httpx.RateLimit(app.limiter, user, protectedRoute))
			r.Get("/docs", http.RedirectHandler(apiBasePath+"/docs/index.html", http.StatusMovedPermanently).ServeHTTP)
			r.Get("/docs/*", httpSwagger.Handler(httpSwagger.URL("doc.json")))

			r.Group(func(r chi.Router) {
				r.Use(httpx.Timeout(requestTimeout))
				if app.auth != nil {
					app.auth.Routes(r)
				}
				if app.queues != nil {
					app.queues.Routes(r)
				}
				if app.counters != nil {
					app.counters.Routes(r)
				}
				if app.history != nil {
					app.history.Routes(r)
				}
				if app.admin != nil {
					app.admin.Routes(r)
				}
				if app.account != nil {
					app.account.Routes(r)
				}
				if app.tickets != nil {
					app.tickets.Routes(r)
				}
				if app.meta != nil {
					app.meta.Routes(r)
				}
				if app.members != nil {
					app.members.Routes(r)
				}
				if app.invitations != nil {
					app.invitations.Routes(r)
				}
				if app.memberTickets != nil {
					app.memberTickets.Routes(r)
				}
				if app.channels != nil {
					app.channels.Routes(r)
				}
			})

			if app.streams != nil {
				app.streams.Routes(r.With(httpx.LimitStreams(app.limiter, user)))
			}
		})
	})

	app.mux = r
}

func protectedRoute(r *http.Request) bool {
	switch r.URL.Path {
	case apiBasePath + "/me",
		apiBasePath + "/auth/google/start",
		apiBasePath + "/auth/google/callback",
		apiBasePath + "/auth/handoff":
		return r.Method == http.MethodGet
	case apiBasePath + "/auth/refresh":
		return r.Method == http.MethodPost
	}
	return strings.HasPrefix(r.URL.Path, apiBasePath+"/admin/")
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
	docs.SwaggerInfo.BasePath = apiBasePath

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

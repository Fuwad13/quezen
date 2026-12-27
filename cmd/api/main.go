package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/Fuwad13/quezen/internal/account"
	"github.com/Fuwad13/quezen/internal/admin"
	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/channel"
	"github.com/Fuwad13/quezen/internal/cleanup"
	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/counter"
	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/history"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/invitation"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/member"
	"github.com/Fuwad13/quezen/internal/meta"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/notify"
	"github.com/Fuwad13/quezen/internal/queue"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/Fuwad13/quezen/internal/ticket"
	"github.com/joho/godotenv"
	"go.uber.org/zap"
)

const redisPingTimeout = 2 * time.Second

var schemaVersion string

//	@title			Quezen API
//	@description	Queue management API: owners create queues and share a public link, and joiners track their place and expected wait in real time.
//	@description
//	@description	The web app authenticates with cookies set at sign-in: `__Host-qa_at` (access token) and `__Secure-qa_rt` (refresh token, sent only to /auth). Send requests with credentials; requests that change data and rely on cookies must come from the app's origin, or they get 403 `origin_mismatch`. Other clients can send the access token as `Authorization: Bearer <token>`.
//	@description
//	@description	Responses send `Cache-Control: no-store` unless a route says otherwise.
//	@description
//	@description	Every error is an RFC 9457 problem (`application/problem+json`) with a stable `code` to branch on. Routes other than /health and /ready can return 429 `rate_limited` with a Retry-After header.

//	@license.name	MIT
//	@license.url	https://opensource.org/licenses/MIT

//	@BasePath	/api/v1

// @securityDefinitions.apikey	BearerAuth
// @in							header
// @name						Authorization
// @description				Type "Bearer" followed by a space and JWT token.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	envErr := godotenv.Load()

	logger := newLogger(config.GetString("ENV", "dev"))
	defer func() { _ = logger.Sync() }()

	if envErr != nil {
		logger.Warnw("no .env file loaded, using the process environment", "error", envErr)
	}

	cfg, err := config.Load()
	if err != nil {
		logger.Fatalw("invalid configuration", "error", err)
	}

	pool, err := postgresql.NewPool(ctx, cfg.DB)
	if err != nil {
		logger.Fatalw("unable to connect to database", "error", err)
	}
	defer pool.Close()
	logger.Infow("connected to database")
	if err := postgresql.CheckSchema(ctx, pool, schemaVersion); err != nil {
		pool.Close()
		logger.Fatalw("database schema check failed", "error", err)
	}
	store := postgresql.NewStore(pool)

	planner := notify.NewPlanner(cfg.VAPID.Enabled())
	adminService := admin.NewService(store, planner, logger)
	if len(os.Args) > 1 && os.Args[1] == "admin" {
		message, err := runAdmin(ctx, adminService, os.Args[2:])
		if err != nil {
			pool.Close()
			logger.Fatalw("admin command failed", "error", err)
		}
		fmt.Println(message)
		return
	}
	metrics.RegisterPool(pool.Stat)

	var cacheClient cache.CacheClient = &cache.NoOpCacheClient{}
	var limitStore ratelimiter.Store
	if cfg.Redis.Enabled {
		cache.SetLogger(logger.Named("redis"))
		redisClient, err := cache.NewRedisClient(cfg.Redis.DSN)
		if err != nil {
			pool.Close()
			logger.Fatalw("invalid redis configuration", "error", err)
		}
		pingCtx, cancel := context.WithTimeout(ctx, redisPingTimeout)
		if err := redisClient.Ping(pingCtx); err != nil {
			logger.Warnw("redis is unreachable, starting without it", "error", err)
		} else {
			logger.Infow("connected to redis")
		}
		cancel()
		cacheClient = redisClient
		limitStore = ratelimiter.NewRedisStore(redisClient.Redis(), ratelimiter.KeyPrefix)
	}
	defer func() { _ = cacheClient.Close() }()

	google, err := auth.NewGoogleOIDC(ctx, auth.GoogleOIDCConfig{
		ClientID:     cfg.Google.ClientID,
		ClientSecret: cfg.Google.ClientSecret,
		RedirectURL:  cfg.Google.RedirectURL,
	})
	if err != nil {
		logger.Fatalw("unable to set up google sign-in", "error", err)
	}
	signer := auth.NewSigner(cfg.JWT.PrivateKey, cfg.JWT.KeyID, cfg.JWT.Issuer, cfg.JWT.Audience)
	authService, err := auth.NewService(auth.NewStore(pool), google, signer, cfg.JWT.SignInCookieKey)
	if err != nil {
		logger.Fatalw("unable to set up auth", "error", err)
	}
	origins, err := httpx.NewOrigins(cfg.App.AppURL, cfg.App.ExtraOrigins)
	if err != nil {
		logger.Fatalw("invalid app origins", "error", err)
	}
	authHandler := auth.NewHandler(authService, origins, logger)

	settings := ratelimiter.NewLiveSettings(store.Queries(), logger)
	if err := settings.Refresh(ctx); err != nil {
		logger.Warnw("rate limit settings not read, starting with the defaults", "error", err)
	}
	var limiter *ratelimiter.Limiter
	if cfg.RateLimiter.Enabled {
		limiter = ratelimiter.New(settings, limitStore, logger)
	}
	authService.WithSignUpLimit(signUpLimit(limiter))

	validate := httpx.NewValidator()
	queueHandler := queue.NewHandler(queue.NewService(store, origins.Home()).WithPlanner(planner), authHandler.RequireUser, validate, logger)
	ticketService := ticket.NewService(store, origins.Home(), cfg.Ticket.TokenSecret).WithWebPush(cfg.VAPID.Enabled()).WithPlanner(planner)
	ticketHandler := ticket.NewHandler(ticketService, logger, limiter).WithAuth(authHandler.OptionalUser, authHandler.RequireUser)
	memberHandler := member.NewHandler(member.NewService(store), authHandler.RequireUser, validate, logger)

	invitationHandler := invitation.NewHandler(invitation.NewService(store), authHandler.RequireUser, validate, logger)

	channelHandler := channel.NewHandler(channel.NewService(store, cfg.VAPID.Enabled()), authHandler.RequireUser, validate, logger)

	hub := live.NewHub(ctx)
	var broadcaster live.Broadcaster = hub
	var workerWG sync.WaitGroup
	defer func() {
		stop()
		workerWG.Wait()
	}()
	if cfg.VAPID.Enabled() {
		worker := notify.NewWorker(store, logger, notify.NewWebPush(store, cfg.VAPID, notify.NewPushClient()))
		broadcaster = worker.WakeOn(hub)
		workerWG.Go(func() { worker.Run(ctx) })
	}
	workerWG.Go(func() { settings.Run(ctx) })
	workerWG.Go(func() { limiter.Run(ctx) })
	cleaner := cleanup.NewJob(store, cfg.Cleanup.DeletedQueueRetentionDays, logger)
	workerWG.Go(func() { cleaner.Run(ctx) })
	go live.NewListener(pool.Config().ConnConfig, broadcaster, logger).Run(ctx)
	streamHandler := ticket.NewStreamHandler(ticketService, hub, authHandler.RequireUser, logger)

	app := newApplication(cfg, logger, pool, cacheClient, validate, authHandler, queueHandler, ticketHandler, meta.NewHandler(cfg.App.APIVersion, cfg.VAPID.PublicKey, store.Queries(), logger), memberHandler, invitationHandler, ticket.NewMemberHandler(ticketService, authHandler.RequireUser, logger), channelHandler, streamHandler, limiter)
	app.counters = counter.NewHandler(counter.NewService(store), authHandler.RequireUser, logger)
	app.history = history.NewHandler(history.NewService(store), authHandler.RequireUser, logger)
	app.admin = admin.NewHandler(adminService.WithRateLimits(settings, limiter), authHandler.RequireUser, logger)
	app.account = account.NewHandler(account.NewService(store), authHandler.RequireUser, authHandler.ClearTokenCookies, logger)
	app.mount()

	if cfg.App.MetricsAddr != "" {
		startMetrics(ctx, cfg.App.MetricsAddr, logger)
	}

	if err := app.run(ctx); err != nil {
		logger.Errorw("server error", "error", err)
		stop()
		pool.Close()
		_ = logger.Sync()
		os.Exit(1)
	}
}

func signUpLimit(limiter *ratelimiter.Limiter) func(ctx context.Context, client string) bool {
	id := ratelimiter.ID{Name: ratelimiter.SignUp, Scope: ratelimiter.IP}
	return func(ctx context.Context, client string) bool {
		return limiter.Allow(ctx, ratelimiter.Check{ID: id, Key: client}).Allowed
	}
}

func newLogger(env string) *zap.SugaredLogger {
	if env == "dev" {
		return zap.Must(zap.NewDevelopment()).Sugar()
	}
	return zap.Must(zap.NewProduction()).Sugar()
}

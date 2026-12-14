package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/config"
	"github.com/Fuwad13/quezen/internal/db/cache"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/jsonx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/joho/godotenv"
	"go.uber.org/zap"
)

//	@title			Quezen API
//	@description	Open-source queue management API: owners create queues and share a public link, and joiners track their place and expected wait in real time.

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

	var cacheClient cache.CacheClient = &cache.NoOpCacheClient{}
	var redisClient *cache.RedisClient
	if cfg.Redis.Enabled {
		redisClient, err = cache.NewRedisClient(cfg.Redis.DSN)
		if err != nil {
			pool.Close()
			logger.Fatalw("unable to connect to redis", "error", err)
		}
		cacheClient = redisClient
		logger.Infow("connected to redis")
	}
	defer func() { _ = cacheClient.Close() }()

	google, err := auth.NewGoogle(ctx, auth.GoogleConfig{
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
	authHandler, err := auth.NewHandler(authService, cfg.App.AppURL, logger)
	if err != nil {
		logger.Fatalw("unable to set up auth", "error", err)
	}

	var rateLimiter ratelimiter.RateLimiter
	if cfg.RateLimiter.Enabled {
		if redisClient != nil {
			rateLimiter = ratelimiter.NewRedisFixedWindowRateLimiter(redisClient.Client(), cfg.RateLimiter.RequestPerTimeFrame, cfg.RateLimiter.TimeFrame)
		} else {
			rateLimiter = ratelimiter.NewFixedWindowRateLimiter(ctx, cfg.RateLimiter.RequestPerTimeFrame, cfg.RateLimiter.TimeFrame)
		}
	}

	app := newApplication(cfg, logger, pool, cacheClient, jsonx.NewValidator(), authHandler, rateLimiter)
	app.mount()

	if err := app.run(ctx); err != nil {
		logger.Errorw("server error", "error", err)
		stop()
		pool.Close()
		_ = logger.Sync()
		os.Exit(1)
	}
}

func newLogger(env string) *zap.SugaredLogger {
	if env == "dev" {
		return zap.Must(zap.NewDevelopment()).Sugar()
	}
	return zap.Must(zap.NewProduction()).Sugar()
}

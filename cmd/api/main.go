package main

import (
	"context"
	"os"

	"github.com/Fuwad13/go-backend-template/internal/auth"
	"github.com/Fuwad13/go-backend-template/internal/config"
	"github.com/Fuwad13/go-backend-template/internal/db/cache"
	"github.com/Fuwad13/go-backend-template/internal/db/postgresql"
	"github.com/Fuwad13/go-backend-template/internal/jsonx"
	"github.com/Fuwad13/go-backend-template/internal/ratelimiter"
	"github.com/joho/godotenv"
	"go.uber.org/zap"
)

//	@title			Go Backend Template API
//	@description	REST API built from the Go backend template (chi, sqlc, Goose, PostgreSQL, Redis).

//	@license.name	MIT
//	@license.url	https://opensource.org/licenses/MIT

//	@BasePath	/v1

// @securityDefinitions.apikey	BearerAuth
// @in							header
// @name						Authorization
// @description				Type "Bearer" followed by a space and JWT token.
func main() {
	ctx := context.Background()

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
	if cfg.Redis.Enabled {
		redisClient, err := cache.NewRedisClient(cfg.Redis.DSN)
		if err != nil {
			logger.Warnw("unable to connect to redis, continuing without cache", "error", err)
		} else {
			cacheClient = redisClient
			logger.Infow("connected to redis")
		}
	}
	defer func() { _ = cacheClient.Close() }()

	jwtAuth := auth.NewJWTAuthenticator(cfg.JWT.Secret, cfg.JWT.Audience, cfg.JWT.Issuer, cfg.JWT.Expiry)

	var rateLimiter ratelimiter.RateLimiter
	if cfg.RateLimiter.Enabled {
		rateLimiter = ratelimiter.NewFixedWindowRateLimiter(cfg.RateLimiter.RequestPerTimeFrame, cfg.RateLimiter.TimeFrame)
	}

	app := newApplication(cfg, logger, pool, cacheClient, jsonx.NewValidator(), jwtAuth, rateLimiter)
	app.mount()

	if err := app.run(); err != nil {
		logger.Errorw("server error", "error", err)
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

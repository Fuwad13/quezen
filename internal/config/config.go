// Package config reads the application's configuration from environment
// variables. It is the only package that reads the environment.
package config

import (
	"errors"
	"fmt"
	"net/netip"
	"time"
)

const minJWTSecretLen = 32

type Config struct {
	App         AppConfig
	DB          DBConfig
	JWT         JWTConfig
	RateLimiter RateLimiterConfig
	Redis       RedisConfig
}

type AppConfig struct {
	Env                string // dev | prod
	Addr               string
	APIVersion         string
	ExternalURL        string // host shown in Swagger
	CORSAllowedOrigins []string
	TrustedProxies     []string
	ShutdownTimeout    time.Duration
}

type DBConfig struct {
	DSN      string
	MaxConns int
	MinConns int
}

type JWTConfig struct {
	Secret   string
	Audience string
	Issuer   string
	Expiry   time.Duration
}

type RateLimiterConfig struct {
	Enabled             bool
	RequestPerTimeFrame int
	TimeFrame           time.Duration
}

type RedisConfig struct {
	Enabled bool
	DSN     string
}

func read[T any](errs *[]error, key string, fallback T, get func(string, T) (T, error)) T {
	v, err := get(key, fallback)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", key, err))
	}
	return v
}

// Load reads the configuration from the environment and validates it.
func Load() (*Config, error) {
	var errs []error

	cfg := &Config{
		App: AppConfig{
			Env:                GetString("ENV", "dev"),
			Addr:               GetString("ADDR", ":8080"),
			APIVersion:         GetString("API_VERSION", "1.0.0"),
			ExternalURL:        GetString("EXTERNAL_URL", "localhost:8080"),
			CORSAllowedOrigins: GetStringArray("CORS_ALLOWED_ORIGINS", []string{"http://localhost:3000"}),
			TrustedProxies:     GetStringArray("TRUSTED_PROXIES", nil),
			ShutdownTimeout:    read(&errs, "SHUTDOWN_TIMEOUT", 10*time.Second, GetDuration),
		},
		DB: DBConfig{
			DSN:      GetString("DATABASE_URL", ""),
			MaxConns: read(&errs, "DB_MAX_CONNS", 25, GetInt),
			MinConns: read(&errs, "DB_MIN_CONNS", 5, GetInt),
		},
		JWT: JWTConfig{
			Secret:   GetString("JWT_SECRET", ""),
			Audience: GetString("JWT_AUDIENCE", "quezen"),
			Issuer:   GetString("JWT_ISSUER", "quezen"),
			Expiry:   read(&errs, "JWT_EXPIRY", 48*time.Hour, GetDuration),
		},
		RateLimiter: RateLimiterConfig{
			Enabled:             read(&errs, "RATELIMITER_ENABLED", true, GetBool),
			RequestPerTimeFrame: read(&errs, "RATELIMITER_REQUESTS_PER_TIME_FRAME", 100, GetInt),
			TimeFrame:           read(&errs, "RATELIMITER_TIMEFRAME", time.Minute, GetDuration),
		},
		Redis: RedisConfig{
			Enabled: read(&errs, "REDIS_ENABLED", false, GetBool),
			DSN:     GetString("REDIS_DSN", "redis://default:pass@localhost:6379/0?protocol=3"),
		},
	}

	if err := errors.Join(append(errs, cfg.Validate())...); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate reports every invalid setting at once.
func (c *Config) Validate() error {
	var errs []error

	if c.App.Env != "dev" && c.App.Env != "prod" {
		errs = append(errs, fmt.Errorf("ENV must be \"dev\" or \"prod\", got %q", c.App.Env))
	}
	if c.App.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("SHUTDOWN_TIMEOUT must be a positive duration"))
	}
	for _, p := range c.App.TrustedProxies {
		if _, err := netip.ParsePrefix(p); err != nil {
			errs = append(errs, fmt.Errorf("TRUSTED_PROXIES: invalid CIDR %q", p))
		}
	}
	if c.DB.DSN == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if c.DB.MaxConns < 1 {
		errs = append(errs, errors.New("DB_MAX_CONNS must be at least 1"))
	}
	if c.DB.MinConns < 0 || c.DB.MinConns > c.DB.MaxConns {
		errs = append(errs, errors.New("DB_MIN_CONNS must be between 0 and DB_MAX_CONNS"))
	}
	if len(c.JWT.Secret) < minJWTSecretLen {
		errs = append(errs, fmt.Errorf("JWT_SECRET must be at least %d bytes", minJWTSecretLen))
	}
	if c.JWT.Expiry <= 0 {
		errs = append(errs, errors.New("JWT_EXPIRY must be a positive duration"))
	}
	if c.RateLimiter.Enabled {
		if c.RateLimiter.RequestPerTimeFrame < 1 {
			errs = append(errs, errors.New("RATELIMITER_REQUESTS_PER_TIME_FRAME must be at least 1"))
		}
		if c.RateLimiter.TimeFrame <= 0 {
			errs = append(errs, errors.New("RATELIMITER_TIMEFRAME must be a positive duration"))
		}
	}
	if c.Redis.Enabled && c.Redis.DSN == "" {
		errs = append(errs, errors.New("REDIS_DSN is required when REDIS_ENABLED is true"))
	}

	return errors.Join(errs...)
}

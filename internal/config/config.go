package config

import (
	"crypto/ed25519"
	"crypto/x509"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"time"
)

const (
	signInCookieKeyLen = 32
	ticketSecretLen    = 32
	minProxySecretLen  = 32
)

type Config struct {
	App         AppConfig
	DB          DBConfig
	Google      GoogleConfig
	JWT         JWTConfig
	Ticket      TicketConfig
	RateLimiter RateLimiterConfig
	Redis       RedisConfig
}

type AppConfig struct {
	Env                string
	Addr               string
	APIVersion         string
	ExternalURL        string
	AppURL             string
	ExtraOrigins       []string
	CORSAllowedOrigins []string
	TrustedProxies     []string
	ProxySecrets       []string
	ShutdownTimeout    time.Duration
}

type DBConfig struct {
	DSN      string
	MaxConns int
	MinConns int
}

type GoogleConfig struct {
	ClientID     string
	ClientSecret string
	RedirectURL  string
}

type JWTConfig struct {
	Audience        string
	Issuer          string
	KeyID           string
	PrivateKey      ed25519.PrivateKey
	SignInCookieKey []byte
}

type TicketConfig struct {
	TokenSecret []byte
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

func Load() (*Config, error) {
	var errs []error

	cfg := &Config{
		App: AppConfig{
			Env:                GetString("ENV", "dev"),
			Addr:               GetString("ADDR", ":8080"),
			APIVersion:         GetString("API_VERSION", "1.0.0"),
			ExternalURL:        GetString("EXTERNAL_URL", "localhost:8080"),
			AppURL:             GetString("APP_URL", "http://localhost:3000"),
			CORSAllowedOrigins: GetStringArray("CORS_ALLOWED_ORIGINS", []string{"http://localhost:3000"}),
			ExtraOrigins:       GetStringArray("APP_EXTRA_ORIGINS", nil),
			TrustedProxies:     GetStringArray("TRUSTED_PROXIES", nil),
			ProxySecrets:       GetStringArray("PROXY_SECRETS", nil),
			ShutdownTimeout:    read(&errs, "SHUTDOWN_TIMEOUT", 10*time.Second, GetDuration),
		},
		DB: DBConfig{
			DSN:      GetString("DATABASE_URL", ""),
			MaxConns: read(&errs, "DB_MAX_CONNS", 25, GetInt),
			MinConns: read(&errs, "DB_MIN_CONNS", 5, GetInt),
		},
		Google: GoogleConfig{
			ClientID:     GetString("GOOGLE_CLIENT_ID", ""),
			ClientSecret: GetString("GOOGLE_CLIENT_SECRET", ""),
			RedirectURL:  GetString("GOOGLE_REDIRECT_URL", ""),
		},
		JWT: JWTConfig{
			Audience:        GetString("JWT_AUDIENCE", "quezen"),
			Issuer:          GetString("JWT_ISSUER", "quezen"),
			KeyID:           GetString("JWT_KEY_ID", ""),
			PrivateKey:      read(&errs, "JWT_PRIVATE_KEY", nil, getEd25519Key),
			SignInCookieKey: read(&errs, "SIGNIN_COOKIE_KEY", nil, GetBase64),
		},
		Ticket: TicketConfig{
			TokenSecret: read(&errs, "TICKET_TOKEN_SECRET", nil, GetBase64),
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
	if err := validateOrigin(c.App.AppURL); err != nil {
		errs = append(errs, fmt.Errorf("APP_URL %w", err))
	}
	for _, s := range c.App.ProxySecrets {
		if len(s) < minProxySecretLen {
			errs = append(errs, fmt.Errorf("PROXY_SECRETS: each secret must be at least %d characters", minProxySecretLen))
			break
		}
	}
	if c.Google.ClientID == "" {
		errs = append(errs, errors.New("GOOGLE_CLIENT_ID is required"))
	}
	if c.Google.ClientSecret == "" {
		errs = append(errs, errors.New("GOOGLE_CLIENT_SECRET is required"))
	}
	if u, err := url.Parse(c.Google.RedirectURL); err != nil || !u.IsAbs() || u.Host == "" {
		errs = append(errs, errors.New("GOOGLE_REDIRECT_URL must be an absolute URL"))
	}
	if c.JWT.Issuer == "" || c.JWT.Audience == "" {
		errs = append(errs, errors.New("JWT_ISSUER and JWT_AUDIENCE are required"))
	}
	if c.JWT.KeyID == "" {
		errs = append(errs, errors.New("JWT_KEY_ID is required"))
	}
	if len(c.JWT.PrivateKey) != ed25519.PrivateKeySize {
		errs = append(errs, errors.New("JWT_PRIVATE_KEY must be a base64 Ed25519 key (32-byte seed or PKCS#8 DER)"))
	}
	if len(c.JWT.SignInCookieKey) != signInCookieKeyLen {
		errs = append(errs, fmt.Errorf("SIGNIN_COOKIE_KEY must be %d bytes, base64 encoded", signInCookieKeyLen))
	}
	if len(c.Ticket.TokenSecret) != ticketSecretLen {
		errs = append(errs, fmt.Errorf("TICKET_TOKEN_SECRET must be %d bytes, base64 encoded", ticketSecretLen))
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

func validateOrigin(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("must be an http or https origin")
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return errors.New("must be an origin with no path, query or fragment")
	}
	return nil
}

func getEd25519Key(key string, fallback ed25519.PrivateKey) (ed25519.PrivateKey, error) {
	raw, err := GetBase64(key, nil)
	if err != nil || raw == nil {
		return fallback, err
	}
	if len(raw) == ed25519.SeedSize {
		return ed25519.NewKeyFromSeed(raw), nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(raw)
	if err != nil {
		return fallback, err
	}
	pk, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return fallback, errors.New("not an Ed25519 key")
	}
	return pk, nil
}

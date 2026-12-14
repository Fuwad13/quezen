package config

import (
	"strings"
	"testing"
	"time"
)

func validConfig() *Config {
	return &Config{
		App:         AppConfig{Env: "dev", ShutdownTimeout: 10 * time.Second},
		DB:          DBConfig{DSN: "host=localhost", MaxConns: 25, MinConns: 5},
		JWT:         JWTConfig{Secret: strings.Repeat("x", 32), Expiry: time.Hour},
		RateLimiter: RateLimiterConfig{Enabled: true, RequestPerTimeFrame: 100, TimeFrame: time.Minute},
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		edit    func(*Config)
		wantErr string
	}{
		{"valid", func(*Config) {}, ""},
		{"empty dsn", func(c *Config) { c.DB.DSN = "" }, "DATABASE_URL"},
		{"short secret", func(c *Config) { c.JWT.Secret = "short" }, "JWT_SECRET"},
		{"bad env", func(c *Config) { c.App.Env = "staging" }, "ENV"},
		{"min over max conns", func(c *Config) { c.DB.MinConns = 30 }, "DB_MIN_CONNS"},
		{"trusted proxies", func(c *Config) { c.App.TrustedProxies = []string{"10.0.0.0/8", "::1/128"} }, ""},
		{"zero shutdown timeout", func(c *Config) { c.App.ShutdownTimeout = 0 }, "SHUTDOWN_TIMEOUT"},
		{"bad trusted proxy", func(c *Config) { c.App.TrustedProxies = []string{"10.0.0.1"} }, "TRUSTED_PROXIES"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := validConfig()
			tt.edit(c)
			err := c.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() error = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() error = %v, want mention of %s", err, tt.wantErr)
			}
		})
	}
}

func TestGetStringArrayTrims(t *testing.T) {
	t.Setenv("TEST_ORIGINS", "http://a, http://b ,,")
	got := GetStringArray("TEST_ORIGINS", nil)
	if len(got) != 2 || got[0] != "http://a" || got[1] != "http://b" {
		t.Fatalf("GetStringArray() = %q", got)
	}
}

func TestLoadReportsParseErrors(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/quezen")
	t.Setenv("JWT_SECRET", strings.Repeat("x", 32))
	t.Setenv("DB_MAX_CONNS", "many")
	t.Setenv("RATELIMITER_TIMEFRAME", "soon")
	t.Setenv("REDIS_ENABLED", "maybe")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want parse errors")
	}
	for _, key := range []string{"DB_MAX_CONNS", "RATELIMITER_TIMEFRAME", "REDIS_ENABLED"} {
		if !strings.Contains(err.Error(), key+":") {
			t.Errorf("Load() error = %v, want mention of %s", err, key)
		}
	}
}

func TestLoadDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/quezen")
	t.Setenv("JWT_SECRET", strings.Repeat("x", 32))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.DB.DSN != "postgres://localhost/quezen" || cfg.DB.MaxConns != 25 || cfg.RateLimiter.TimeFrame != time.Minute || cfg.App.ShutdownTimeout != 10*time.Second {
		t.Fatalf("Load() = %+v", cfg)
	}
}

func TestGetIntReturnsParseError(t *testing.T) {
	t.Setenv("TEST_INT", "x")
	if n, err := GetInt("TEST_INT", 7); err == nil || n != 7 {
		t.Fatalf("GetInt() = %d, %v; want fallback and error", n, err)
	}
	t.Setenv("TEST_INT", "42")
	if n, err := GetInt("TEST_INT", 7); err != nil || n != 42 {
		t.Fatalf("GetInt() = %d, %v", n, err)
	}
}

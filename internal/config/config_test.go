package config

import (
	"strings"
	"testing"
	"time"
)

func validConfig() *Config {
	return &Config{
		App:         AppConfig{Env: "dev"},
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
		{"empty dsn", func(c *Config) { c.DB.DSN = "" }, "GOOSE_DBSTRING"},
		{"short secret", func(c *Config) { c.JWT.Secret = "short" }, "JWT_SECRET"},
		{"bad env", func(c *Config) { c.App.Env = "staging" }, "ENV"},
		{"min over max conns", func(c *Config) { c.DB.MinConns = 30 }, "DB_MIN_CONNS"},
		{"trusted proxies", func(c *Config) { c.App.TrustedProxies = []string{"10.0.0.0/8", "::1/128"} }, ""},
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

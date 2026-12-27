package config

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

func validConfig() *Config {
	_, pk, _ := ed25519.GenerateKey(rand.Reader)
	return &Config{
		App:         AppConfig{Env: "dev", ShutdownTimeout: 10 * time.Second, AppURL: "http://localhost:3000"},
		DB:          DBConfig{DSN: "host=localhost", MaxConns: 25, MinConns: 5},
		Google:      GoogleConfig{ClientID: "id", ClientSecret: "secret", RedirectURL: "http://localhost:3000/api/v1/auth/google/callback"},
		JWT:         JWTConfig{Issuer: "quezen", Audience: "quezen", KeyID: "k1", PrivateKey: pk, SignInCookieKey: make([]byte, 32)},
		Ticket:      TicketConfig{TokenSecret: make([]byte, 32)},
		RateLimiter: RateLimiterConfig{Enabled: true},
		Cleanup:     CleanupConfig{DeletedQueueRetentionDays: 7},
	}
}

func setAuthEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://localhost/quezen")
	t.Setenv("GOOGLE_CLIENT_ID", "id")
	t.Setenv("GOOGLE_CLIENT_SECRET", "secret")
	t.Setenv("GOOGLE_REDIRECT_URL", "http://localhost:3000/api/v1/auth/google/callback")
	t.Setenv("JWT_KEY_ID", "k1")
	t.Setenv("JWT_PRIVATE_KEY", base64.StdEncoding.EncodeToString(make([]byte, ed25519.SeedSize)))
	t.Setenv("SIGNIN_COOKIE_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	t.Setenv("TICKET_TOKEN_SECRET", base64.StdEncoding.EncodeToString(make([]byte, 32)))
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		edit    func(*Config)
		wantErr string
	}{
		{"valid", func(*Config) {}, ""},
		{"empty dsn", func(c *Config) { c.DB.DSN = "" }, "DATABASE_URL"},
		{"missing key", func(c *Config) { c.JWT.PrivateKey = nil }, "JWT_PRIVATE_KEY"},
		{"missing kid", func(c *Config) { c.JWT.KeyID = "" }, "JWT_KEY_ID"},
		{"short cookie key", func(c *Config) { c.JWT.SignInCookieKey = make([]byte, 16) }, "SIGNIN_COOKIE_KEY"},
		{"short ticket secret", func(c *Config) { c.Ticket.TokenSecret = make([]byte, 16) }, "TICKET_TOKEN_SECRET"},
		{"missing ticket secret", func(c *Config) { c.Ticket.TokenSecret = nil }, "TICKET_TOKEN_SECRET"},
		{"missing google client", func(c *Config) { c.Google.ClientID = "" }, "GOOGLE_CLIENT_ID"},
		{"relative redirect", func(c *Config) { c.Google.RedirectURL = "/callback" }, "GOOGLE_REDIRECT_URL"},
		{"app url with path", func(c *Config) { c.App.AppURL = "http://localhost:3000/app" }, "APP_URL"},
		{"app url not http", func(c *Config) { c.App.AppURL = "ftp://localhost" }, "APP_URL"},
		{"proxy secret too short", func(c *Config) { c.App.ProxySecrets = []string{"short"} }, "PROXY_SECRETS"},
		{"bad env", func(c *Config) { c.App.Env = "staging" }, "ENV"},
		{"min over max conns", func(c *Config) { c.DB.MinConns = 30 }, "DB_MIN_CONNS"},
		{"trusted proxies", func(c *Config) { c.App.TrustedProxies = []string{"10.0.0.0/8", "::1/128"} }, ""},
		{"zero shutdown timeout", func(c *Config) { c.App.ShutdownTimeout = 0 }, "SHUTDOWN_TIMEOUT"},
		{"zero retention days", func(c *Config) { c.Cleanup.DeletedQueueRetentionDays = 0 }, "DELETED_QUEUE_RETENTION_DAYS"},
		{"too many retention days", func(c *Config) { c.Cleanup.DeletedQueueRetentionDays = 3651 }, "DELETED_QUEUE_RETENTION_DAYS"},
		{"longest retention", func(c *Config) { c.Cleanup.DeletedQueueRetentionDays = 3650 }, ""},
		{"private metrics address", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":8080", "127.0.0.1:9091" }, ""},
		{"metrics address without host part", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":8080", "9091" }, "METRICS_ADDR"},
		{"metrics address without port number", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":8080", "127.0.0.1:" }, "METRICS_ADDR"},
		{"metrics address same as api", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":8080", ":8080" }, "METRICS_ADDR"},
		{"metrics address on api port", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":8080", "127.0.0.1:8080" }, "METRICS_ADDR"},
		{"metrics port written with a leading zero", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":8080", ":08080" }, "METRICS_ADDR"},
		{"api port written with a leading zero", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":08080", "127.0.0.1:8080" }, "METRICS_ADDR"},
		{"metrics address beside a named api port", func(c *Config) { c.App.Addr, c.App.MetricsAddr = ":http", "127.0.0.1:9091" }, ""},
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
	setAuthEnv(t)
	t.Setenv("DB_MAX_CONNS", "many")
	t.Setenv("SHUTDOWN_TIMEOUT", "soon")
	t.Setenv("REDIS_ENABLED", "maybe")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want parse errors")
	}
	for _, key := range []string{"DB_MAX_CONNS", "SHUTDOWN_TIMEOUT", "REDIS_ENABLED"} {
		if !strings.Contains(err.Error(), key+":") {
			t.Errorf("Load() error = %v, want mention of %s", err, key)
		}
	}
}

func TestLoadDefaults(t *testing.T) {
	setAuthEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.DB.DSN != "postgres://localhost/quezen" || cfg.DB.MaxConns != 25 || !cfg.RateLimiter.Enabled || cfg.App.ShutdownTimeout != 10*time.Second || cfg.Cleanup.DeletedQueueRetentionDays != 7 {
		t.Fatalf("Load() = %+v", cfg)
	}
	if len(cfg.JWT.PrivateKey) != ed25519.PrivateKeySize || cfg.App.AppURL != "http://localhost:3000" {
		t.Fatalf("Load() JWT = %+v, AppURL = %q", cfg.JWT, cfg.App.AppURL)
	}
}

func TestLoadIgnoresTheRemovedRateLimitSettings(t *testing.T) {
	setAuthEnv(t)
	t.Setenv("RATELIMITER_REQUESTS_PER_TIME_FRAME", "0")
	t.Setenv("RATELIMITER_TIMEFRAME", "soon")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
}

func TestLoadMetricsAddr(t *testing.T) {
	setAuthEnv(t)
	for _, want := range []string{"", "127.0.0.1:9091"} {
		t.Setenv("METRICS_ADDR", want)
		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.App.MetricsAddr != want {
			t.Fatalf("MetricsAddr = %q, want %q", cfg.App.MetricsAddr, want)
		}
	}
}

func TestLoadAcceptsPKCS8Key(t *testing.T) {
	setAuthEnv(t)
	_, pk, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(pk)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("JWT_PRIVATE_KEY", base64.StdEncoding.EncodeToString(der))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.JWT.PrivateKey.Equal(pk) {
		t.Fatal("Load() did not decode the PKCS#8 key")
	}
}

func TestLoadRejectsBadKeys(t *testing.T) {
	setAuthEnv(t)
	t.Setenv("JWT_PRIVATE_KEY", base64.StdEncoding.EncodeToString([]byte("not a key")))
	t.Setenv("SIGNIN_COOKIE_KEY", "%%%")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil")
	}
	for _, key := range []string{"JWT_PRIVATE_KEY", "SIGNIN_COOKIE_KEY"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("Load() error = %v, want mention of %s", err, key)
		}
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

func vapidPair(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	priv, err := key.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := key.PublicKey.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	return base64.RawURLEncoding.EncodeToString(pub), base64.RawURLEncoding.EncodeToString(priv)
}

func TestLoadVAPID(t *testing.T) {
	pub, priv := vapidPair(t)
	otherPub, _ := vapidPair(t)
	offCurve := make([]byte, 65)
	offCurve[0] = 4
	offCurve[64] = 1
	tests := []struct {
		name    string
		pub     string
		priv    string
		subject string
		wantErr string
		enabled bool
	}{
		{"none", "", "", "", "", false},
		{"valid mailto", pub, priv, "mailto:ops@example.test", "", true},
		{"valid https", pub, priv, "https://quezen.example.test", "", true},
		{"padded keys", pub + "=", priv + "=", "mailto:ops@example.test", "", true},
		{"missing subject", pub, priv, "", "must be set together", false},
		{"missing private", pub, "", "mailto:ops@example.test", "must be set together", false},
		{"missing public", "", priv, "mailto:ops@example.test", "must be set together", false},
		{"only subject", "", "", "mailto:ops@example.test", "must be set together", false},
		{"bad base64 public", "%%%", priv, "mailto:ops@example.test", "VAPID_PUBLIC_KEY", false},
		{"short public", base64.RawURLEncoding.EncodeToString(make([]byte, 33)), priv, "mailto:ops@example.test", "VAPID_PUBLIC_KEY", false},
		{"public off curve", base64.RawURLEncoding.EncodeToString(offCurve), priv, "mailto:ops@example.test", "does not match", false},
		{"short private", pub, base64.RawURLEncoding.EncodeToString(make([]byte, 16)), "mailto:ops@example.test", "VAPID_PRIVATE_KEY", false},
		{"zero private", pub, base64.RawURLEncoding.EncodeToString(make([]byte, 32)), "mailto:ops@example.test", "VAPID_PRIVATE_KEY", false},
		{"swapped keys", priv, pub, "mailto:ops@example.test", "VAPID_PUBLIC_KEY", false},
		{"mismatched pair", otherPub, priv, "mailto:ops@example.test", "does not match", false},
		{"http subject", pub, priv, "http://quezen.example.test", "VAPID_SUBJECT", false},
		{"empty mailto", pub, priv, "mailto:", "VAPID_SUBJECT", false},
		{"plain subject", pub, priv, "ops@example.test", "VAPID_SUBJECT", false},
		{"https without host", pub, priv, "https:///path", "VAPID_SUBJECT", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setAuthEnv(t)
			t.Setenv("VAPID_PUBLIC_KEY", tt.pub)
			t.Setenv("VAPID_PRIVATE_KEY", tt.priv)
			t.Setenv("VAPID_SUBJECT", tt.subject)
			cfg, err := Load()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Load() error = %v, want mention of %q", err, tt.wantErr)
				}
				if strings.Contains(err.Error(), priv) {
					t.Fatal("Load() error leaks the private key")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.VAPID.Enabled() != tt.enabled {
				t.Fatalf("Enabled() = %v, want %v", cfg.VAPID.Enabled(), tt.enabled)
			}
			if tt.enabled && (cfg.VAPID.PublicKey != pub || cfg.VAPID.Subject != tt.subject) {
				t.Fatalf("VAPID = %q %q", cfg.VAPID.PublicKey, cfg.VAPID.Subject)
			}
			if !tt.enabled && cfg.VAPID.PublicKey != "" {
				t.Fatalf("PublicKey = %q, want empty", cfg.VAPID.PublicKey)
			}
		})
	}
}

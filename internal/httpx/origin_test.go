package httpx

import "testing"

func TestNewOriginsRejectsUnsafePatterns(t *testing.T) {
	for _, extra := range []string{
		"https://quezen-web-*-team.vercel.app",
		"https://*.vercel.app",
		"https://*-preview.netlify.app",
		"https://*.github.io",
		"https://*.com",
		"https://*.co.uk",
		"https://*.localhost",
		"https://a-*-b-*-c.preview.quezen.app",
		"https://app.*.quezen.app",
		"ftp://app.quezen.app",
		"https://app.quezen.app/path",
	} {
		if _, err := NewOrigins("https://quezen.app", []string{extra}); err == nil {
			t.Errorf("NewOrigins accepted %q", extra)
		}
	}
	if _, err := NewOrigins("https://*.quezen.app", nil); err == nil {
		t.Error("NewOrigins accepted a pattern as APP_URL")
	}
	for _, extra := range []string{
		"https://quezen-web-git-main-team.vercel.app",
		"https://*.preview.quezen.app",
		"https://pr-*.quezen.app",
		"https://*.preview.quezen.app:8443",
	} {
		if _, err := NewOrigins("https://quezen.app", []string{extra}); err != nil {
			t.Errorf("NewOrigins rejected %q: %v", extra, err)
		}
	}
}

func TestOriginsAllowedAndFromHost(t *testing.T) {
	s, err := NewOrigins("https://quezen.app", []string{"https://staging.quezen.app", "https://pr-*.preview.quezen.app"})
	if err != nil {
		t.Fatal(err)
	}

	allowed := map[string]bool{
		"https://quezen.app":                       true,
		"https://staging.quezen.app":               true,
		"https://pr-123.preview.quezen.app":        true,
		"https://pr-abc-def.preview.quezen.app":    true,
		"http://pr-123.preview.quezen.app":         false,
		"https://pr-.preview.quezen.app":           false,
		"https://pr-1.2.preview.quezen.app":        false,
		"https://x.pr-1.preview.quezen.app":        false,
		"https://pr-1.preview.quezen.app.evil.com": false,
		"https://pr-1.preview.quezen.ap":           false,
		"https://evil.preview.quezen.app":          false,
		"https://quezen.app.evil.com":              false,
		"null":                                     false,
	}
	for o, want := range allowed {
		if got := s.Allowed(o); got != want {
			t.Errorf("Allowed(%q) = %v, want %v", o, got, want)
		}
	}

	hosts := []struct {
		host   string
		origin string
		home   bool
	}{
		{"quezen.app", "https://quezen.app", true},
		{"", "https://quezen.app", true},
		{"api.internal:8080", "https://quezen.app", true},
		{"STAGING.quezen.app", "https://staging.quezen.app", false},
		{"pr-42.preview.quezen.app", "https://pr-42.preview.quezen.app", false},
		{"pr-4.2.preview.quezen.app", "https://quezen.app", true},
	}
	for _, tt := range hosts {
		origin, home := s.FromHost(tt.host)
		if origin != tt.origin || home != tt.home {
			t.Errorf("FromHost(%q) = %q, %v, want %q, %v", tt.host, origin, home, tt.origin, tt.home)
		}
	}
}

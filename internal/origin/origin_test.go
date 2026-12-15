package origin

import "testing"

func TestNewRejectsUnsafePatterns(t *testing.T) {
	for _, extra := range []string{
		"https://*.vercel.app",
		"https://app-*.vercel.app",
		"https://*-team",
		"https://a-*-b-*-c.vercel.app",
		"https://app.*.example.com",
		"ftp://app.example.com",
		"https://app.example.com/path",
	} {
		if _, err := New("https://quezen.app", []string{extra}); err == nil {
			t.Errorf("New accepted %q", extra)
		}
	}
	if _, err := New("https://*-x.quezen.app", nil); err == nil {
		t.Error("New accepted a pattern as APP_URL")
	}
}

func TestAllowedAndFromHost(t *testing.T) {
	s, err := New("https://quezen.app", []string{"https://staging.quezen.app", "https://quezen-web-*-team.vercel.app"})
	if err != nil {
		t.Fatal(err)
	}

	allowed := map[string]bool{
		"https://quezen.app":                         true,
		"https://staging.quezen.app":                 true,
		"https://quezen-web-abc123-team.vercel.app":  true,
		"http://quezen-web-abc123-team.vercel.app":   false,
		"https://quezen-web--team.vercel.app":        false,
		"https://quezen-web-a.b-team.vercel.app":     false,
		"https://quezen-web-abc-evil-team.vercel.ap": false,
		"https://evil-team.vercel.app":               false,
		"https://quezen.app.evil.com":                false,
		"null":                                       false,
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
		{"quezen-web-abc123-team.vercel.app", "https://quezen-web-abc123-team.vercel.app", false},
		{"quezen-web-a.b-team.vercel.app", "https://quezen.app", true},
	}
	for _, tt := range hosts {
		origin, home := s.FromHost(tt.host)
		if origin != tt.origin || home != tt.home {
			t.Errorf("FromHost(%q) = %q, %v, want %q, %v", tt.host, origin, home, tt.origin, tt.home)
		}
	}
}

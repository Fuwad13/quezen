package httpx

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"golang.org/x/net/publicsuffix"
)

type originPattern struct {
	scheme string
	prefix string
	suffix string
	exact  bool
}

type Origins struct {
	home     string
	homeHost string
	extras   []originPattern
}

func NewOrigins(home string, extras []string) (*Origins, error) {
	h, err := parseOrigin(home)
	if err != nil {
		return nil, fmt.Errorf("APP_URL %w", err)
	}
	if !h.exact {
		return nil, errors.New("APP_URL must not contain *")
	}
	s := &Origins{home: h.scheme + "://" + h.prefix, homeHost: h.prefix}
	for _, raw := range extras {
		p, err := parseOrigin(raw)
		if err != nil {
			return nil, fmt.Errorf("APP_EXTRA_ORIGINS %q %w", raw, err)
		}
		s.extras = append(s.extras, p)
	}
	return s, nil
}

func parseOrigin(raw string) (originPattern, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return originPattern{}, errors.New("must be an http or https origin")
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return originPattern{}, errors.New("must be an origin with no path, query or fragment")
	}
	host := strings.ToLower(u.Host)
	switch strings.Count(host, "*") {
	case 0:
		return originPattern{scheme: u.Scheme, prefix: host, exact: true}, nil
	case 1:
	default:
		return originPattern{}, errors.New("must contain at most one *")
	}
	label, rest, _ := strings.Cut(host, ".")
	prefix, suffix, found := strings.Cut(label, "*")
	if !found {
		return originPattern{}, errors.New("must put * in the first label, such as https://*.preview.example.com")
	}
	_, restHost, _ := strings.Cut(strings.ToLower(u.Hostname()), ".")
	if _, err := publicsuffix.EffectiveTLDPlusOne(restHost); err != nil {
		return originPattern{}, fmt.Errorf("must put * below a domain you own, not directly under the public suffix %q, where anyone can register a matching name", restHost)
	}
	return originPattern{scheme: u.Scheme, prefix: prefix, suffix: suffix + "." + rest}, nil
}

func (p originPattern) match(scheme, host string) bool {
	if scheme != p.scheme {
		return false
	}
	if p.exact {
		return host == p.prefix
	}
	if len(host) <= len(p.prefix)+len(p.suffix) || !strings.HasPrefix(host, p.prefix) || !strings.HasSuffix(host, p.suffix) {
		return false
	}
	for _, r := range host[len(p.prefix) : len(host)-len(p.suffix)] {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
			return false
		}
	}
	return true
}

func (s *Origins) Home() string { return s.home }

func (s *Origins) Allowed(origin string) bool {
	if origin == s.home {
		return true
	}
	scheme, host, ok := strings.Cut(origin, "://")
	if !ok {
		return false
	}
	for _, p := range s.extras {
		if p.match(scheme, host) {
			return true
		}
	}
	return false
}

func (s *Origins) FromHost(host string) (origin string, home bool) {
	host = strings.ToLower(strings.TrimSpace(host))
	if host == "" || host == s.homeHost {
		return s.home, true
	}
	for _, p := range s.extras {
		for _, scheme := range []string{"https", "http"} {
			if p.match(scheme, host) {
				return scheme + "://" + host, false
			}
		}
	}
	return s.home, true
}

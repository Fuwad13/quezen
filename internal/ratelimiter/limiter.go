package ratelimiter

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/Fuwad13/quezen/internal/metrics"
	"go.uber.org/zap"
)

const (
	storeTimeout = 50 * time.Millisecond
	fallbackFor  = 5 * time.Second
)

type Source interface {
	Current() Settings
}

type Check struct {
	ID    ID
	Key   string
	Fixed *Rule
}

type PolicyState struct {
	ID        ID
	Limit     int
	Window    time.Duration
	Remaining int
	Reset     time.Duration
}

type Decision struct {
	Allowed    bool
	RetryAfter time.Duration
	Policy     *PolicyState
}

type Limiter struct {
	source  Source
	primary Store
	memory  Store
	logger  *zap.SugaredLogger
	timeout time.Duration
	now     func() time.Time

	mu       sync.Mutex
	fallback bool
	retryAt  time.Time

	streamsMu sync.Mutex
	streams   map[Lease]streamState
}

func New(source Source, primary Store, logger *zap.SugaredLogger) *Limiter {
	return &Limiter{
		source:  source,
		primary: primary,
		memory:  NewMemoryStore(),
		logger:  logger,
		timeout: storeTimeout,
		now:     time.Now,
		streams: make(map[Lease]streamState),
	}
}

func (l *Limiter) Allow(ctx context.Context, checks ...Check) Decision {
	if l == nil {
		return Decision{Allowed: true}
	}

	settings := l.source.Current()
	ids := make([]ID, 0, len(checks))
	takes := make([]Take, 0, len(checks))
	for _, c := range checks {
		rule, ok := settings[c.ID]
		if c.Fixed != nil {
			rule, ok = *c.Fixed, true
		}
		if !ok || rule.Mode == Off {
			continue
		}
		ids = append(ids, c.ID)
		takes = append(takes, Take{
			Key:     string(c.ID.Name) + ":" + string(c.ID.Scope) + ":" + strconv.Itoa(rule.Limit) + ":" + c.Key,
			Limit:   rule.Limit,
			Window:  rule.Window,
			Enforce: rule.Mode == Enforce,
		})
	}
	if len(takes) == 0 {
		return Decision{Allowed: true}
	}

	var results []Result
	err := l.withStore(ctx, func(ctx context.Context, s Store) (err error) {
		results, err = s.Take(ctx, takes)
		return err
	})
	if err != nil {
		l.logger.Errorw("rate limits not checked, request allowed", "error", err)
		return Decision{Allowed: true}
	}
	recordRefusals(ids, takes, results)
	return decide(ids, takes, results)
}

func (l *Limiter) StoreName() string {
	if l == nil || l.primary == nil {
		return "memory"
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fallback {
		return "memory"
	}
	return "redis"
}

func (l *Limiter) withStore(ctx context.Context, call func(ctx context.Context, s Store) error) error {
	usePrimary, retry := l.choose()
	if !usePrimary {
		return call(ctx, l.memory)
	}

	primaryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.timeout)
	defer cancel()
	if err := call(primaryCtx, l.primary); err != nil {
		l.primaryFailed(err)
		return call(ctx, l.memory)
	}
	if retry {
		l.primaryRecovered()
	}
	return nil
}

func (l *Limiter) choose() (usePrimary, retry bool) {
	if l.primary == nil {
		return false, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.fallback {
		return true, false
	}
	now := l.now()
	if now.Before(l.retryAt) {
		return false, false
	}
	l.retryAt = now.Add(fallbackFor)
	return true, true
}

func (l *Limiter) primaryFailed(err error) {
	metrics.RateLimitStoreFailed()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.retryAt = l.now().Add(fallbackFor)
	if l.fallback {
		return
	}
	l.fallback = true
	metrics.SetRateLimitFallback(true)
	l.logger.Warnw("redis failed, counting rate limits in memory", "error", err)
}

func (l *Limiter) primaryRecovered() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.fallback {
		return
	}
	l.fallback = false
	metrics.SetRateLimitFallback(false)
	l.logger.Infow("redis answered, counting rate limits in redis again")
}

func recordRefusals(ids []ID, takes []Take, results []Result) {
	for i, r := range results {
		if !r.OK {
			recordRefusal(ids[i], takes[i].Enforce)
		}
	}
}

func recordRefusal(id ID, enforced bool) {
	outcome := "would_block"
	if enforced {
		outcome = "blocked"
	}
	metrics.RateLimitRefused(string(id.Name), string(id.Scope), outcome)
}

func decide(ids []ID, takes []Take, results []Result) Decision {
	tightest, refusing := -1, -1
	for i, r := range results {
		if !takes[i].Enforce {
			continue
		}
		if tightest < 0 || r.Remaining < results[tightest].Remaining {
			tightest = i
		}
		if !r.OK && (refusing < 0 || r.RetryAfter > results[refusing].RetryAfter) {
			refusing = i
		}
	}

	if refusing >= 0 {
		return Decision{RetryAfter: results[refusing].RetryAfter, Policy: policyState(ids[refusing], takes[refusing], results[refusing])}
	}
	if tightest >= 0 {
		return Decision{Allowed: true, Policy: policyState(ids[tightest], takes[tightest], results[tightest])}
	}
	return Decision{Allowed: true}
}

func policyState(id ID, t Take, r Result) *PolicyState {
	return &PolicyState{ID: id, Limit: t.Limit, Window: t.Window, Remaining: r.Remaining, Reset: r.Reset}
}

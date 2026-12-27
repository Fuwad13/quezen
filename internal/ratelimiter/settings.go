package ratelimiter

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"go.uber.org/zap"
)

const (
	refreshInterval = 10 * time.Second
	readTimeout     = 5 * time.Second
)

type SettingsReader interface {
	ListRateLimits(ctx context.Context) ([]repo.RateLimit, error)
}

func Merge(rows []repo.RateLimit) Settings {
	settings := Defaults()
	for _, row := range rows {
		id := ID{Name: Name(row.Name), Scope: Scope(row.Scope)}
		rule, ok := settings[id]
		if !ok {
			continue
		}
		if row.Mode.Valid {
			mode := Mode(row.Mode.String)
			if mode != Off && mode != Report && mode != Enforce {
				continue
			}
			rule.Mode = mode
		}
		if row.MaxCount.Valid && row.MaxCount.Int32 >= 1 {
			rule.Limit = int(row.MaxCount.Int32)
		}
		settings[id] = rule
	}
	return settings
}

type LiveSettings struct {
	reader   SettingsReader
	logger   *zap.SugaredLogger
	interval time.Duration

	mu      sync.Mutex
	current atomic.Pointer[Settings]
}

func NewLiveSettings(reader SettingsReader, logger *zap.SugaredLogger) *LiveSettings {
	s := &LiveSettings{reader: reader, logger: logger, interval: refreshInterval}
	defaults := Defaults()
	s.current.Store(&defaults)
	return s
}

func (s *LiveSettings) Current() Settings {
	return *s.current.Load()
}

func (s *LiveSettings) Refresh(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.reader.ListRateLimits(ctx)
	if err != nil {
		return fmt.Errorf("list rate limits: %w", err)
	}
	settings := Merge(rows)
	s.current.Store(&settings)
	return nil
}

func (s *LiveSettings) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	failing := false
	for {
		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		err := s.Refresh(readCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		switch {
		case err != nil && !failing:
			s.logger.Warnw("rate limit settings not refreshed, keeping the last ones read", "error", err)
		case err == nil && failing:
			s.logger.Infow("rate limit settings read again")
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

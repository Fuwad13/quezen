package ratelimiter

import (
	"context"
	"crypto/rand"
	"time"
)

const (
	streamLease      = 45 * time.Second
	renewInterval    = 15 * time.Second
	streamRetryAfter = 30 * time.Second
)

type streamState struct {
	scope     Scope
	overLimit bool
}

func (l *Limiter) HoldStream(ctx context.Context, scope Scope, key string) (release func(), d Decision) {
	if l == nil {
		return func() {}, Decision{Allowed: true}
	}

	id := ID{Name: Streams, Scope: scope}
	lease := Lease{Key: string(id.Name) + ":" + string(id.Scope) + ":" + key, ID: rand.Text()}
	stream := streamState{scope: scope}
	if rule, ok := l.source.Current()[id]; ok && rule.Mode != Off {
		var room bool
		err := l.withStore(ctx, func(ctx context.Context, s Store) (err error) {
			room, err = s.Hold(ctx, lease, rule.Limit, streamLease)
			return err
		})
		switch {
		case err != nil:
			l.logger.Errorw("open streams not checked, stream allowed", "error", err)
		case !room:
			recordRefusal(id, rule.Mode == Enforce)
			if rule.Mode == Enforce {
				return func() {}, Decision{RetryAfter: streamRetryAfter}
			}
			stream.overLimit = true
		}
	}

	l.streamsMu.Lock()
	l.streams[lease] = stream
	l.streamsMu.Unlock()
	return func() { l.closeStream(ctx, lease) }, Decision{Allowed: true}
}

func (l *Limiter) Run(ctx context.Context) {
	if l == nil {
		return
	}
	ticker := time.NewTicker(renewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.renewStreams(ctx)
		}
	}
}

func (l *Limiter) closeStream(ctx context.Context, lease Lease) {
	l.streamsMu.Lock()
	_, open := l.streams[lease]
	delete(l.streams, lease)
	l.streamsMu.Unlock()
	if open {
		l.releaseLease(ctx, lease)
	}
}

func (l *Limiter) renewStreams(ctx context.Context) {
	leases := l.leasesToRenew()
	if len(leases) == 0 {
		return
	}
	err := l.withStore(ctx, func(ctx context.Context, s Store) error {
		return s.Renew(ctx, leases, streamLease)
	})
	if err != nil {
		l.logger.Errorw("open streams not renewed", "error", err)
	}
	for _, lease := range l.closedSince(leases) {
		l.releaseLease(ctx, lease)
	}
}

func (l *Limiter) leasesToRenew() []Lease {
	settings := l.source.Current()
	l.streamsMu.Lock()
	defer l.streamsMu.Unlock()
	leases := make([]Lease, 0, len(l.streams))
	for lease, stream := range l.streams {
		mode := settings[ID{Name: Streams, Scope: stream.scope}].Mode
		if mode == Enforce || mode == Report && !stream.overLimit {
			leases = append(leases, lease)
		}
	}
	return leases
}

func (l *Limiter) closedSince(leases []Lease) []Lease {
	l.streamsMu.Lock()
	defer l.streamsMu.Unlock()
	var closed []Lease
	for _, lease := range leases {
		if _, open := l.streams[lease]; !open {
			closed = append(closed, lease)
		}
	}
	return closed
}

func (l *Limiter) releaseLease(ctx context.Context, lease Lease) {
	err := l.withStore(ctx, func(ctx context.Context, s Store) error {
		return s.Release(ctx, lease)
	})
	if err != nil {
		l.logger.Errorw("closed stream not released", "error", err)
	}
}

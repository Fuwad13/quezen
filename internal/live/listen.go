package live

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

const Channel = "queue_changed"

type Listener struct {
	config     *pgx.ConnConfig
	b          Broadcaster
	logger     *zap.SugaredLogger
	minBackoff time.Duration
	maxBackoff time.Duration
}

func NewListener(config *pgx.ConnConfig, b Broadcaster, logger *zap.SugaredLogger) *Listener {
	return &Listener{config: config, b: b, logger: logger, minBackoff: time.Second, maxBackoff: 30 * time.Second}
}

func (l *Listener) Run(ctx context.Context) {
	backoff := l.minBackoff
	connected := false
	for ctx.Err() == nil {
		err := l.listen(ctx, func() {
			if connected {
				l.b.Resync()
			}
			connected = true
			backoff = l.minBackoff
		})
		if ctx.Err() != nil {
			return
		}
		l.logger.Warnw("queue change listener disconnected", "error", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, l.maxBackoff)
	}
}

func (l *Listener) listen(ctx context.Context, ready func()) error {
	conn, err := pgx.ConnectConfig(ctx, l.config.Copy())
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, "LISTEN "+Channel); err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	metrics.SetListenerConnected(true)
	defer metrics.SetListenerConnected(false)
	ready()
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return fmt.Errorf("wait for notification: %w", err)
		}
		queueID, version, err := ParsePayload(n.Payload)
		if err != nil {
			l.logger.Warnw("ignoring queue change notification", "error", err)
			continue
		}
		l.b.Publish(queueID, version)
	}
}

func ParsePayload(payload string) (int64, int64, error) {
	id, ver, ok := strings.Cut(payload, ":")
	if !ok {
		return 0, 0, errors.New("payload has no separator")
	}
	queueID, err := strconv.ParseInt(id, 10, 64)
	if err != nil || queueID <= 0 {
		return 0, 0, errors.New("payload has a bad queue id")
	}
	version, err := strconv.ParseInt(ver, 10, 64)
	if err != nil || version <= 0 {
		return 0, 0, errors.New("payload has a bad version")
	}
	return queueID, version, nil
}

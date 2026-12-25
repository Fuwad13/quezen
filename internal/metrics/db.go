package metrics

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var lockQueries = []string{
	"LockQueueWithPermission",
	"LockQueueWithPlatformPermission",
	"LockQueueForJoin",
	"LockQueueByTokenHash",
	"LockQueueByUserTicketRef",
	"LockTicketQueue",
	"LockAccountQueues",
	"LockMyInvitation",
}

var queueLockWait = promauto.With(registry).NewHistogram(prometheus.HistogramOpts{
	Name:    "queue_lock_wait_seconds",
	Help:    "Time taken by the queries that lock a queue row, round trip included.",
	Buckets: []float64{0.005, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2},
})

type lockStartKey struct{}

type LockTracer struct{}

func (LockTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !locksQueue(data.SQL) {
		return ctx
	}
	return context.WithValue(ctx, lockStartKey{}, time.Now())
}

func (LockTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if start, ok := ctx.Value(lockStartKey{}).(time.Time); ok {
		queueLockWait.Observe(time.Since(start).Seconds())
	}
}

func locksQueue(sql string) bool {
	rest, ok := strings.CutPrefix(sql, "-- name: ")
	if !ok {
		return false
	}
	name, _, _ := strings.Cut(rest, " ")
	return slices.Contains(lockQueries, name)
}

type poolCollector struct {
	stat func() *pgxpool.Stat

	connections, maxConnections, waits, waitSeconds *prometheus.Desc
}

func newPoolCollector(stat func() *pgxpool.Stat) poolCollector {
	return poolCollector{
		stat:           stat,
		connections:    prometheus.NewDesc("db_pool_connections", "Open database connections.", []string{"state"}, nil),
		maxConnections: prometheus.NewDesc("db_pool_max_connections", "Most database connections the pool may open.", nil, nil),
		waits:          prometheus.NewDesc("db_pool_waits_total", "Acquires that got a connection after waiting for one to be released or opened.", nil, nil),
		waitSeconds:    prometheus.NewDesc("db_pool_wait_seconds_total", "Time spent waiting for a connection to be released or opened, by acquires that got one.", nil, nil),
	}
}

func (c poolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.connections
	ch <- c.maxConnections
	ch <- c.waits
	ch <- c.waitSeconds
}

func (c poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.stat()
	ch <- prometheus.MustNewConstMetric(c.connections, prometheus.GaugeValue, float64(s.AcquiredConns()), "in_use")
	ch <- prometheus.MustNewConstMetric(c.connections, prometheus.GaugeValue, float64(s.IdleConns()), "idle")
	ch <- prometheus.MustNewConstMetric(c.maxConnections, prometheus.GaugeValue, float64(s.MaxConns()))
	ch <- prometheus.MustNewConstMetric(c.waits, prometheus.CounterValue, float64(s.EmptyAcquireCount()))
	ch <- prometheus.MustNewConstMetric(c.waitSeconds, prometheus.CounterValue, s.EmptyAcquireWaitTime().Seconds())
}

func RegisterPool(stat func() *pgxpool.Stat) {
	registry.MustRegister(newPoolCollector(stat))
}

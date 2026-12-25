package metrics

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

var LockQueries = lockQueries

func NewPoolCollector(stat func() *pgxpool.Stat) prometheus.Collector {
	return newPoolCollector(stat)
}

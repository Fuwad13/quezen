# Metrics endpoint: design

Approved on 2026-12-25.

## Why

See production problems before users report them, and check the speed targets in the product plan: request p95 at or under 300 ms (NFR-P-2), live updates at p95 at or under 1 s (NFR-P-1), and basic metrics (NFR-O-4).

## Goals

- Prometheus metrics that Grafana Alloy, on the same server, reads every 60 seconds.
- Nothing new is reachable from the internet.
- Off by default: deploying the code changes nothing until `METRICS_ADDR` is set.
- An estimated 1,500 data series or fewer from one API process in normal use. The number of routes, methods and statuses bounds the HTTP metrics.

## Not included

- Tracing.
- Business numbers such as joins per day.
- Changes to `/ready`. An alert on the live update connection covers that gap without failing `/ready` on every short reconnect.

## Constraints

- Labels never hold ids, ticket tokens, names or IP addresses. Routes are chi patterns such as `/api/v1/queues/{queueId}`.
- A metrics failure never stops the API. If the metrics port can't be opened, the API logs an error and keeps serving.
- No database migration.

## Approaches

| Approach                                         | Trade-off                                                                                 |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| **Prometheus client on a private port (chosen)** | One dependency and a second listener. Fits the Alloy setup already in place               |
| Metrics from the logs in Loki                    | No code, but can't show open streams, pool use, lock waits or notification delay          |
| OpenTelemetry                                    | More code and memory. Mainly useful for tracing across several services, and there is one |

A normal `/metrics` route was ruled out: the reverse proxy forwards every path on the API's port, so it would be public.

## Metrics

| Name                                                | Type          | Labels                                                 |
| --------------------------------------------------- | ------------- | ------------------------------------------------------ |
| `http_requests_total`                               | Counter       | `method`, `route`, `status`                            |
| `http_request_duration_seconds`                     | Histogram     | `method`, `route`                                      |
| `live_connections`                                  | Gauge         | `stream`: `public`, `ticket`, `my_ticket`, `dashboard` |
| `live_listener_connected`                           | Gauge, 0 or 1 |                                                        |
| `live_fanout_latency_seconds`                       | Histogram     |                                                        |
| `queue_lock_wait_seconds`                           | Histogram     |                                                        |
| `notification_attempts_total`                       | Counter       | `channel`, `result`: `sent`, `retry`, `failed`         |
| `notification_lag_seconds`                          | Histogram     | `channel`                                              |
| `db_pool_connections`                               | Gauge         | `state`: `in_use`, `idle`                              |
| `db_pool_max_connections`                           | Gauge         |                                                        |
| `db_pool_waits_total`, `db_pool_wait_seconds_total` | Counter       |                                                        |

The standard Go and process metrics are included.

- Live streams are counted in `http_requests_total` but left out of the duration, because they stay open for minutes.
- A request that ends as 500 after its client left is counted with status `499`, so departed clients don't look like server errors. Only the metric changes, not the answer or the log.
- `live_fanout_latency_seconds` runs from the database's change notice to the view written to a screen. The product plan measures from the commit, which the API can't see exactly. It includes the 50 ms window that groups bursts.
- `queue_lock_wait_seconds` times the queries that lock a queue row, so it includes the round trip to the database.
- `notification_lag_seconds` runs from when a message was first due to when it was sent, for sent messages only. It includes the delays between retries, but not how late or slow the failed attempts were.

## Left to the builder

File layout, histogram buckets and test helpers.

# Hosting

Notes for running the API in production. The [README](README.md#configuration) lists every setting.

## Build and run

`make build` creates `bin/api`, a single binary that reads its settings from the environment. Set `ENV=prod` for JSON logs, and make new keys for production instead of copying your local ones.

`DATABASE_URL` must be a direct or session-mode connection. Live updates use `LISTEN` and `NOTIFY`, which don't work through a transaction pooler. Keep `DB_MAX_CONNS` below your database's connection limit.

Two routes help with monitoring, and neither is rate limited:

- `/api/v1/health` answers when the process is up.
- `/api/v1/ready` also checks PostgreSQL, and Redis when it is enabled. It answers `503` if PostgreSQL is unavailable. A Redis that does not answer shows as `degraded` and the answer stays `200`.

## Metrics

The API can serve Prometheus metrics on a second port. Metrics are off until `METRICS_ADDR` is set.

That port serves only `/metrics` and asks for no sign-in, so keep it private:

- Use `127.0.0.1:9091` when the collector runs on the same server.
- `:9091` listens on every network interface. Use that form only behind a firewall or inside a private container network.

To turn metrics on:

1. Set `METRICS_ADDR` and restart the API.
2. Look for `metrics server is listening` in its log.
3. On the server, run `curl http://127.0.0.1:9091/metrics`.
4. Add the Alloy block at the end of this section and reload Alloy.

`127.0.0.1` doesn't work if the collector runs in its own container, because there it means that container.

`METRICS_ADDR` needs a different port from `ADDR`. Like other invalid settings, a malformed value or the port of `ADDR` stops the API at startup. If the address is valid but the port can't be opened, the API logs `metrics are off` and keeps running.

| Name                            | Labels                      | What it tells you                                                     |
| ------------------------------- | --------------------------- | --------------------------------------------------------------------- |
| `http_requests_total`           | `method`, `route`, `status` | Requests answered                                                     |
| `http_request_duration_seconds` | `method`, `route`           | How long requests take                                                |
| `live_connections`              | `stream`                    | Live streams open now: `public`, `ticket`, `my_ticket` or `dashboard` |
| `live_listener_connected`       |                             | `1` while the connection that receives queue changes is up, else `0`  |
| `live_fanout_latency_seconds`   |                             | How long a change takes to reach an open stream                       |
| `queue_lock_wait_seconds`       |                             | Time taken by the queries that lock a queue row                       |
| `notification_attempts_total`   | `channel`, `result`         | Stored notification attempts: `sent`, `retry` or `failed`             |
| `notification_lag_seconds`      | `channel`                   | Time from when a message was first due to when it was sent            |
| `rate_limit_refusals_total`     | `limit`, `scope`, `outcome` | Refusals by rate limits: `blocked`, or `would_block` in report mode   |
| `rate_limit_redis_errors_total` |                             | Rate limit checks that failed in Redis or took too long               |
| `rate_limit_fallback_active`    |                             | `1` while limits are counted in memory after a Redis error, else `0`  |
| `db_pool_connections`           | `state`                     | Database connections: `in_use` or `idle`                              |
| `db_pool_max_connections`       |                             | Most connections the pool may open                                    |
| `db_pool_waits_total`           |                             | Times a connection had to be waited for                               |
| `db_pool_wait_seconds_total`    |                             | Time spent in those waits                                             |

The standard `go_*` and `process_*` metrics are served too.

To read the numbers correctly:

- Compare the request duration per route. The total includes fast answers such as `/health`, `/ready`, 404 and 429. A route's own numbers still include its 429 answers.
- Status `499` means that the client left before the answer and the request failed because of it. Requests cut off by a restart can be counted that way too. The API never sends this status, and the request log shows 500.
- A live stream is counted in `http_requests_total` when it closes, and is left out of the request duration. A refused stream request is timed like any other.
- `live_connections` includes a client that vanished without closing its connection until a write to it fails.
- The live delay starts when the API receives the database's change notice, not at the commit. It is recorded for each view written to a stream, but not for the refresh after the listening connection reconnects, so watch `live_listener_connected` with it.
- `live_listener_connected` can stay `1` after a connection dies silently, until the operating system notices. A short reconnect can fall between two reads.
- The lock wait includes the round trip to the database.
- `notification_lag_seconds` covers sent messages only. It counts from the first time a message was due and includes the delays between retries, but not how late or slow the failed attempts were.
- A pool wait is a wait for a connection to be released or opened. The two wait counters cover only requests that got a connection in the end, so watch `in_use` against the maximum as well.
- The pool numbers leave out one extra connection, the one that listens for queue changes. Add it when you compare them with the database's connection limit.
- `process_network_*` counts the traffic of the whole machine or container, not only this process.
- `rate_limit_refusals_total` counts refusals, not clients. A page that keeps retrying adds one each time, and no label tells one busy client from many.
- With Redis off, a restart clears the rate limit counts, so `sign_up` can read slightly low after a deploy.
- `route` holds route patterns such as `/api/v1/queues/{queueId}`, never real ids or tokens. Requests that reach no route are `unmatched`, and unknown HTTP methods are `OTHER`. A known path with the wrong method gets the pattern of its group, such as `/api/v1/*`.

To send the metrics on with Grafana Alloy, add this to the Alloy config that already has a `prometheus.remote_write "cloud"` component:

```alloy
prometheus.scrape "quezen" {
	targets         = [{"__address__" = "127.0.0.1:9091", "job" = "quezen", "instance" = constants.hostname}]
	forward_to      = [prometheus.remote_write.cloud.receiver]
	scrape_interval = "60s"
}
```

## Migrations

The API never runs migrations. Run them yourself before you start a release that needs them.

Put the production `DATABASE_URL`, `GOOSE_DRIVER` and `GOOSE_MIGRATION_DIR` in `.env.production`, which git ignores. Percent-encode special characters in the password. Then name the file:

```sh
make migrate-status ENV_FILE=.env.production
make migrate-up ENV_FILE=.env.production
```

Never put the production URL in `.env`. `make run` and `make dev` would then run the cleanup job and send notifications against production.

A binary from `make build` knows its newest migration. It exits at startup if the database is behind. `make run` and `make dev` skip this check.

## Web Push

Notifications need a VAPID key pair. This prints both keys in the right format:

```sh
npx web-push generate-vapid-keys
```

Or use openssl. The commands print the public key, then the private key:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out vapid.pem
openssl ec -in vapid.pem -pubout -outform DER | tail -c 65 | base64 | tr -d '\n=' | tr '+/' '-_'
openssl ec -in vapid.pem -outform DER | tail -c +8 | head -c 32 | base64 | tr -d '\n=' | tr '+/' '-_'
```

Set `VAPID_PUBLIC_KEY`, `VAPID_PRIVATE_KEY` and `VAPID_SUBJECT` together. The API then sends notifications from the same process. It tries a failed message again after 10, 40 and 160 seconds, and removes subscriptions that the push service says are gone.

## Client IPs

The web app forwards `/api` to this API, so requests arrive from the web app's servers, not from browsers. Without more settings, all signed-out requests and everyone's joins would share the same per-IP limits.

**With `PROXY_SECRETS`.** Use this when the web app's addresses aren't fixed, as on Vercel. The web app sends two headers from its server code:

- `X-Proxy-Secret`: one of the secrets. Never send it from the browser.
- `X-Forwarded-For`: the browser's IP as the only entry, replacing anything the browser sent.

To change the secret, list the new and old ones, move the web app to the new one, then remove the old one.

**With `TRUSTED_PROXIES`.** Use this when a proxy with a fixed address adds the client's IP to `X-Forwarded-For`. List only proxies you control.

If neither matches, the API uses the address of the connection. Rate limits count against this IP, with two exceptions for signed-in users: a request with a valid access token counts against their account instead, and their joins count against the join limits for both.

## Rate limits

Change the limits on the web app's admin page, or with `PATCH /api/v1/admin/rate-limits`. Each limit and its mode can go back to its default. A change reaches every instance within about 10 seconds. Changing a limit's number starts its count again for everyone, except for open streams.

Each limit has one of three modes:

- `off`: requests are not counted.
- `report`: requests over the limit are counted in `rate_limit_refusals_total` as `would_block`, and still answered.
- `enforce`: requests over the limit get `429`, except sign-ups.

The `requests` limit counts a request against the account when it has a valid access token, so people on one network don't use up each other's quota, and against the IP otherwise. Both start at 300 per minute.

Admin, sign-in, token refresh and `GET /me` have a fixed limit of 300 requests per minute, counted the same way. Settings can't change it, so a limit set too low doesn't lock you out. Their refusals show in that metric with `limit="requests_protected"`.

Joins also have their own limits, per queue (`join_queue`) and across all queues (`join_total`). By default an IP address gets 20 a minute to one queue and 200 an hour in total, so a venue's customers can join over one Wi-Fi, and a signed-in account gets 5 and 30. A signed-in join counts against both.

The `sign_up` limit caps how many new accounts one IP address can create: 5 an hour, in `report` mode by default. People who already have an account never count. In `enforce` mode a sign-up over the limit creates no account, and the browser goes back to the sign-in page with `error=rate_limited` instead of getting a `429`.

The `streams` limit caps how many live streams are open at once: 300 per IP and 20 per account, both in `report` mode by default. A stream counts like a request: against the account when it has a valid access token, and against the IP otherwise. In `enforce` mode a stream over the limit gets `429` with a wait of 30 seconds. In `report` mode a stream over the limit opens but takes no place, so it doesn't push others over the limit. Lowering the limit closes no open stream. After a crash, the streams that were open stop counting within 45 seconds.

Wherever a limit counts by IP, IPv6 addresses count per /64, because one connection usually has a whole /64 and could otherwise use a new address for every request. The request log keeps the full address.

`api admin reset-rate-limits` puts every limit back to its default, for when the admin page can't be used. `RATELIMITER_ENABLED=false` turns all of them off.

## Redis

Redis is optional. It holds the rate limit counts, so that several instances share them and they survive an API restart. Without it, each instance counts in memory on its own.

To use it, set `REDIS_ENABLED=true` and `REDIS_DSN`. It may be a hosted service or a server next to the API. Keep it in the API's region, as each limited request waits for it, and use a `rediss://` URL when it isn't local. `REDIS_DSN` must point to the primary, through an endpoint without cluster mode: the API writes to Redis and doesn't follow cluster redirects.

If the API signs in as an ACL user, allow it:

- `EVALSHA`, `EVAL`, `TIME`, `GET`, `SET`, `PEXPIRE`, `ZADD`, `ZCARD`, `ZREM`, `ZREMRANGEBYSCORE` and `ZSCORE`, on keys starting with `{quezen:rl}:`
- `PING`
- the connection commands `HELLO`, `AUTH`, `SELECT` and `CLIENT`

`PING` can work while a script is refused. `/api/v1/ready` then shows Redis as `ok`, but the API counts in memory and `rate_limit_fallback_active` is `1`.

A `REDIS_DSN` that can't be parsed stops the API at startup. A Redis that can't be reached doesn't: the API logs a warning and counts in memory. A check that fails or takes longer than 50 ms does the same for five seconds, then Redis is tried again. `rate_limit_redis_errors_total` and `rate_limit_fallback_active` in [Metrics](#metrics) show this.

## Several web app origins

Google sign-in always runs on `APP_URL`, because Google accepts only registered redirect URIs. Other origins, such as preview deployments, go in `APP_EXTRA_ORIGINS`. They need no redirect URI of their own: sign-in runs on `APP_URL` and is handed back to them with a code that works for one minute, only in the browser that started it.

- List only origins you control. Each one receives the cookies of users who sign in there.
- Use an exact origin, or one `*` in the first label below a domain you own, such as `https://*.preview.example.com`. The API refuses a `*` directly under a shared domain such as `vercel.app`, where anyone could register a matching name.
- The proxy in front of the API must send the browser's host in `X-Forwarded-Host`. The API treats a host that isn't listed as `APP_URL`.

## Caching

Responses carry `Cache-Control: no-store` unless a route sets its own. Don't make a proxy or CDN override it.

## Cleanup

The API removes old data at startup and then every hour:

- Stored `Idempotency-Key` answers, after 24 hours.
- Expired sessions.
- Push subscriptions, 7 days after their ticket ended.
- Deleted queues and all their data, after `DELETED_QUEUE_RETENTION_DAYS`.

Tickets of a queue that still exists are kept. Several instances can run the cleanup at the same time.

# Quezen

Quezen is a queue management API. Owners create queues and share a public link; joiners use it to take a place in line and track their position and expected wait in real time.

This is the backend: a Go REST API with JWT auth, PostgreSQL and an optional Redis cache. It is in early development.

**Stack**

- [chi](https://github.com/go-chi/chi) router and [go-chi/cors](https://github.com/go-chi/cors)
- PostgreSQL 17 with [pgx](https://github.com/jackc/pgx) (pgxpool)
- [sqlc](https://sqlc.dev) for queries, [Goose](https://github.com/pressly/goose) for migrations
- Redis via [go-redis](https://github.com/redis/go-redis) (optional)
- [Zap](https://github.com/uber-go/zap) logging
- JWT ([golang-jwt](https://github.com/golang-jwt/jwt)) for API tokens
- [validator](https://github.com/go-playground/validator) for request validation
- [swag](https://github.com/swaggo/swag) for Swagger docs
- [Air](https://github.com/air-verse/air) for live reload, Docker Compose for Postgres and Redis

## Quick start

You need Go, Docker, and these tools on your `PATH`:

```sh
go install github.com/sqlc-dev/sqlc/cmd/sqlc@latest
go install github.com/pressly/goose/v3/cmd/goose@latest
go install github.com/swaggo/swag/cmd/swag@latest
go install github.com/air-verse/air@latest   # only for `make dev`
```

The Makefile needs a POSIX shell. On Windows, use Git Bash or WSL.

```sh
cp .env.example .env    # then set the Google client and the keys (see Configuration)
make db-up              # start Postgres and Redis
make migrate-up         # apply migrations
make run                # start the API on :8080
```

Check that it is up:

```sh
curl localhost:8080/api/v1/health
# {"status":"ok"}
```

Open the Swagger UI at <http://localhost:8080/api/v1/docs>. The spec is at `/api/v1/docs/doc.json`.

### Admins

Admin routes live under `/api/v1/admin` and need the `admin` platform role. To make someone an admin, have them sign in once, then run `make admin-grant email=<email>` (or `bin/api admin grant <email>` on a server). `admin-revoke` takes the role away. Both use the same configuration as the API, and admin actions are recorded in the `admin_action` table.

### Errors

Every error is an [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem, sent as `application/problem+json`:

```json
{
  "type": "about:blank",
  "title": "Sign in again",
  "status": 401,
  "code": "refresh_invalid",
  "request_id": "host/abc123-000024"
}
```

Clients branch on `code`, never on `title`. Validation errors (`422 validation_failed`) add `errors`, a list of `{pointer, code, message}` such as `{"pointer": "/name", "code": "too_short"}`. Other codes that any route can return are `rate_limited` (429, with `Retry-After`), `timeout` (503) and `internal_error` (500).

Routes that change a queue need an `Idempotency-Key` header: a UUID the client makes per user action and reuses on retries. A retry replays the first answer; the same key with a different request answers `422 idempotency_key_reused`. A queue command that cannot get the queue's lock within 2 seconds answers `503 queue_busy` with `Retry-After: 1`, and is safe to retry with the same key.

Joining a queue also needs an `Idempotency-Key`. A retry with the same key and body answers `200` with the same ticket as it is now, so a joiner who lost the first answer gets their token back.

### Endpoints

| Method   | Path                                                                 | Auth              | Description                                                                                                                                                                                                                                                                                                       |
| -------- | -------------------------------------------------------------------- | ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET`    | `/api/v1/health`                                                     | –                 | Liveness: the process is up                                                                                                                                                                                                                                                                                       |
| `GET`    | `/api/v1/ready`                                                      | –                 | Readiness: pings Postgres (and Redis when enabled); `503` names the failing dependency                                                                                                                                                                                                                            |
| `GET`    | `/api/v1/docs`                                                       | –                 | Swagger UI; the spec is at `/api/v1/docs/doc.json`                                                                                                                                                                                                                                                                |
| `GET`    | `/api/v1/meta`                                                       | –                 | Instance configuration: API version, Web Push key, channels and limits; cacheable for 5 minutes                                                                                                                                                                                                                   |
| `GET`    | `/api/v1/auth/google/start`                                          | –                 | Redirect to Google sign-in (PKCE, state, nonce); `return_to` is a same-origin path                                                                                                                                                                                                                                |
| `GET`    | `/api/v1/auth/google/callback`                                       | –                 | Google redirect target; sets the token cookies and redirects into the app, or to `/sign-in?error={code}`                                                                                                                                                                                                          |
| `POST`   | `/api/v1/auth/refresh`                                               | refresh cookie    | Rotate the refresh token and issue a new access token; a reused token ends the session                                                                                                                                                                                                                            |
| `POST`   | `/api/v1/auth/logout`                                                | access or refresh | Sign out this device (`204`)                                                                                                                                                                                                                                                                                      |
| `POST`   | `/api/v1/auth/logout-all`                                            | access            | Sign out every device (`204`)                                                                                                                                                                                                                                                                                     |
| `GET`    | `/api/v1/me`                                                         | access            | The signed-in user                                                                                                                                                                                                                                                                                                |
| `PATCH`  | `/api/v1/me`                                                         | access            | Change the display name (merge patch, 3 to 80 characters)                                                                                                                                                                                                                                                         |
| `GET`    | `/api/v1/queues`                                                     | access            | Queues the user is a member of, newest first, paged with `limit` and `cursor`                                                                                                                                                                                                                                     |
| `POST`   | `/api/v1/queues`                                                     | access            | Create a queue; the caller becomes its host (at most 10 hosted queues unless an admin changed the limit)                                                                                                                                                                                                          |
| `GET`    | `/api/v1/queues/{queueId}`                                           | access            | A queue's settings, join link and the caller's role and permissions                                                                                                                                                                                                                                               |
| `GET`    | `/api/v1/queues/{queueId}/qr`                                        | access            | The join link as a QR code, `?format=png` (default) or `svg`, sent as a file download; any member                                                                                                                                                                                                                 |
| `PATCH`  | `/api/v1/queues/{queueId}`                                           | access            | Edit settings (merge patch), including the `phone_country` and `number_format`: a number prefix of 0 to 3 letters or digits and 1 to 5 digits, so 42 shows as `A042`; host or manager; also `counter_count` (1 to 5, `409 counter_busy` when removing a busy counter) and `public_names` (`none` or `first_name`) |
| `DELETE` | `/api/v1/queues/{queueId}`                                           | access            | Delete a queue and cancel its active tickets; host only                                                                                                                                                                                                                                                           |
| `POST`   | `/api/v1/queues/{queueId}/pause`, `resume`, `close`, `reopen`        | access            | Change the queue's state; host or manager                                                                                                                                                                                                                                                                         |
| `POST`   | `/api/v1/queues/{queueId}/numbering-reset`                           | access            | Restart ticket numbers at 1 (`Idempotency-Key`); `409 numbering_reset_blocked` while anyone is waiting, called or being served; host or manager                                                                                                                                                                   |
| `GET`    | `/api/v1/queues/{queueId}/tickets`                                   | access            | The queue's tickets for members: `status=active` (serving, then called, then waiting in order) or `ended`, paged with `limit` and `cursor`                                                                                                                                                                        |
| `POST`   | `/api/v1/queues/{queueId}/tickets`                                   | access            | Add a walk-in (`ticket.operate`, `Idempotency-Key`, `display_name`, optional `phone`); same cap as a join, paused and closed queues accept; answers the ticket and its `status_url`                                                                                                                               |
| `GET`    | `/api/v1/queues/{queueId}/tickets/{ticketId}`                        | access            | One ticket as members see it                                                                                                                                                                                                                                                                                      |
| `GET`    | `/api/v1/queues/{queueId}/tickets/{ticketId}/link`                   | access            | The ticket's `status_url` again, the same as in the join or walk-in answer (`ticket.operate`); `409 link_unavailable` when it cannot be worked out                                                                                                                                                                |
| `POST`   | `/api/v1/queues/{queueId}/call-next`                                 | access            | Call the first waiting ticket to the counter the caller is on, whatever their role; `409 not_at_counter` on none or another one than the optional body `counter_id`; `409 counter_closed` at a closed counter                                                                                                     |
| `POST`   | `/api/v1/queues/{queueId}/tickets/{ticketId}/call`                   | access            | Call a chosen waiting ticket, in or out of order, to a counter as call-next does                                                                                                                                                                                                                                  |
| `GET`    | `/api/v1/queues/{queueId}/dashboard`                                 | access            | Member dashboard in one snapshot: the queue, counts with served today, estimated wait, service interval, every active ticket and channels                                                                                                                                                                         |
| `GET`    | `/api/v1/queues/{queueId}/stream`                                    | access            | Live member dashboard as server-sent events; ends with `token_expired`, `access_revoked`, `queue_deleted` or `server_shutdown`                                                                                                                                                                                    |
| `POST`   | `/api/v1/queues/{queueId}/tickets/{ticketId}/start-serving`          | access            | Start serving a called ticket (`serving`); one per counter at a time, else `409 counter_busy`; acting on a called or serving ticket needs the caller at its counter, else `409 not_at_counter`                                                                                                                    |
| `POST`   | `/api/v1/queues/{queueId}/tickets/{ticketId}/serve`                  | access            | Mark a serving or called ticket served; any member role                                                                                                                                                                                                                                                           |
| `POST`   | `/api/v1/queues/{queueId}/tickets/{ticketId}/skip`                   | access            | End a called ticket as no-show; any member role                                                                                                                                                                                                                                                                   |
| `POST`   | `/api/v1/queues/{queueId}/tickets/{ticketId}/remove`                 | access            | Remove a waiting or called ticket; any member role                                                                                                                                                                                                                                                                |
| `POST`   | `/api/v1/queues/{queueId}/tickets/{ticketId}/move-back`              | access            | Move a waiting or called ticket back some places or to the end; it waits again; any member role                                                                                                                                                                                                                   |
| `POST`   | `/api/v1/queues/{queueId}/events/{version}/undo`                     | access            | Undo your own started service, or served, skipped, removed or moved-back ticket, within 10 seconds (`ticket.operate`, `Idempotency-Key`); restores its state and place in line                                                                                                                                    |
| `GET`    | `/api/v1/queues/{queueId}/history`                                   | access            | Finished tickets for a day or range of up to 31 days in the queue's time zone (`from`, `to`), with waits, service times, counter and who ended them; filters `outcome` and `counter_id`; host or manager                                                                                                          |
| `GET`    | `/api/v1/queues/{queueId}/history/{ticketId}`                        | access            | One ticket with its timeline of events and who did each; host or manager                                                                                                                                                                                                                                          |
| `GET`    | `/api/v1/queues/{queueId}/history/summary`                           | access            | Per-day counts, average and longest wait and average service, also per counter; host or manager                                                                                                                                                                                                                   |
| `GET`    | `/api/v1/queues/{queueId}/history/day`                               | access            | One day (`date`, default today) in 15-minute steps: joined, served, left before a call, average wait, and the usual wait on the 4 previous same weekdays; host or manager                                                                                                                                         |
| `GET`    | `/api/v1/queues/{queueId}/history.csv`                               | access            | The history rows as a CSV download, named after the queue and the range; host or manager                                                                                                                                                                                                                          |
| `GET`    | `/api/v1/queues/{queueId}/counters`                                  | access            | The queue's 1 to 5 counters with their state, members, called tickets and ticket in service; any member role                                                                                                                                                                                                      |
| `POST`   | `/api/v1/queues/{queueId}/counters`                                  | access            | Add one counter in the last position, optional `name` (1 to 24 characters); `409 counter_limit` at 5; host or manager                                                                                                                                                                                             |
| `DELETE` | `/api/v1/queues/{queueId}/counters/{counterId}`                      | access            | Delete that counter, the ones after it move up; `409 counter_busy` with called or serving tickets, `409 last_counter` for the only one; host or manager                                                                                                                                                           |
| `PATCH`  | `/api/v1/queues/{queueId}/counters/{counterId}`                      | access            | Rename a counter (1 to 24 characters); host or manager                                                                                                                                                                                                                                                            |
| `POST`   | `/api/v1/queues/{queueId}/counters/{counterId}/join`                 | access            | Work at a counter yourself (one counter per member); any member role; `409 counter_busy` when leaving another counter as the last member while it has called or serving tickets                                                                                                                                   |
| `POST`   | `/api/v1/queues/{queueId}/counters/leave`                            | access            | Leave your counter; any member role; `409 counter_busy` for the last member while it has called or serving tickets                                                                                                                                                                                                |
| `POST`   | `/api/v1/queues/{queueId}/counters/{counterId}/close`, `open`        | access            | Close or open a counter; a closed counter refuses calls with `409 counter_closed`; `409 counter_busy` when closing with called or serving tickets; at that counter, or host or manager                                                                                                                            |
| `GET`    | `/api/v1/queues/{queueId}/channels`                                  | access            | The queue's notification channels: whether each is available on the instance and on for the queue                                                                                                                                                                                                                 |
| `PUT`    | `/api/v1/queues/{queueId}/channels/web-push`                         | access            | Turn Web Push on or off for the queue (on by default); host or manager                                                                                                                                                                                                                                            |
| `GET`    | `/api/v1/queues/{queueId}/members`                                   | access            | The queue's members and roles, host first                                                                                                                                                                                                                                                                         |
| `PATCH`  | `/api/v1/queues/{queueId}/members/{userId}`                          | access            | Merge patch: `role` (manager or staff; host only) and `counter_id` (a counter or `null`; host or manager; `409 counter_busy` as for leaving a counter)                                                                                                                                                            |
| `DELETE` | `/api/v1/queues/{queueId}/members/{userId}`                          | access            | Remove a member (host only), or leave the queue yourself; the host cannot be removed; `409 counter_busy` for the last member on a counter with called or serving tickets                                                                                                                                          |
| `GET`    | `/api/v1/queues/{queueId}/invitations`                               | access            | The queue's pending invitations, expired ones marked; host only                                                                                                                                                                                                                                                   |
| `POST`   | `/api/v1/queues/{queueId}/invitations`                               | access            | Invite an email as manager or staff for 7 days (at most 20 members and 20 pending invitations); host only                                                                                                                                                                                                         |
| `DELETE` | `/api/v1/queues/{queueId}/invitations/{invitationId}`                | access            | Revoke a pending invitation; host only                                                                                                                                                                                                                                                                            |
| `GET`    | `/api/v1/me/invitations`                                             | access            | Pending invitations to the signed-in user's email                                                                                                                                                                                                                                                                 |
| `POST`   | `/api/v1/me/invitations/{invitationId}/accept`, `decline`            | access            | Accept (join the queue in the offered role) or decline an invitation                                                                                                                                                                                                                                              |
| `GET`    | `/api/v1/public/queues/{slug}`                                       | –                 | A queue's public page: state, whether it takes joins, waiting count, expected wait, and the serving, front and next ticket numbers                                                                                                                                                                                |
| `POST`   | `/api/v1/public/queues/{slug}/tickets`                               | – or access       | Join as a guest or signed in; answers the ticket and its private `token` (5 a minute per queue and 30 an hour per client, and per account); one active ticket per account per queue                                                                                                                               |
| `GET`    | `/api/v1/public/queues/{slug}/stream`                                | –                 | Live public page as server-sent events: `snapshot`, then a `view` after each change, pings, `end`                                                                                                                                                                                                                 |
| `GET`    | `/api/v1/tickets/{ticketToken}`                                      | ticket token      | The joiner's ticket: state, position, people ahead, expected wait, and the queue's serving and front numbers                                                                                                                                                                                                      |
| `PATCH`  | `/api/v1/tickets/{ticketToken}`                                      | ticket token      | Turn the ticket's notifications on or off with `{notifications_on}`; no `Idempotency-Key`; waiting or called tickets only                                                                                                                                                                                         |
| `POST`   | `/api/v1/tickets/{ticketToken}/leave`                                | ticket token      | Leave the queue; safe to repeat, no `Idempotency-Key`                                                                                                                                                                                                                                                             |
| `POST`   | `/api/v1/tickets/{ticketToken}/push-subscriptions`                   | ticket token      | Store a browser push subscription (201 new, 200 known endpoint, at most 5 per ticket); no `Idempotency-Key`                                                                                                                                                                                                       |
| `DELETE` | `/api/v1/tickets/{ticketToken}/push-subscriptions/{subscriptionId}`  | ticket token      | Remove a push subscription; no `Idempotency-Key`                                                                                                                                                                                                                                                                  |
| `GET`    | `/api/v1/tickets/{ticketToken}/stream`                               | ticket token      | Live ticket as server-sent events; ends with `ticket_ended` after the final view                                                                                                                                                                                                                                  |
| `GET`    | `/api/v1/me/tickets`                                                 | access            | The signed-in user's active tickets in every queue, newest first                                                                                                                                                                                                                                                  |
| `GET`    | `/api/v1/me/tickets/{ticketRef}`                                     | access            | One of the signed-in user's tickets by its public ref                                                                                                                                                                                                                                                             |
| `PATCH`  | `/api/v1/me/tickets/{ticketRef}`                                     | access            | The same toggle for one of the signed-in user's tickets                                                                                                                                                                                                                                                           |
| `GET`    | `/api/v1/me/tickets/{ticketRef}/stream`                              | access            | Live view of one of the signed-in user's tickets; ends with `ticket_ended` after the final view, or `token_expired`                                                                                                                                                                                               |
| `POST`   | `/api/v1/me/tickets/{ticketRef}/leave`                               | access            | Leave with one of the signed-in user's tickets; safe to repeat, no `Idempotency-Key`                                                                                                                                                                                                                              |
| `POST`   | `/api/v1/me/tickets/{ticketRef}/push-subscriptions`                  | access            | Store a push subscription for one of the signed-in user's tickets                                                                                                                                                                                                                                                 |
| `DELETE` | `/api/v1/me/tickets/{ticketRef}/push-subscriptions/{subscriptionId}` | access            | Remove a push subscription from one of the signed-in user's tickets                                                                                                                                                                                                                                               |
| `GET`    | `/api/v1/admin/users`                                                | access            | Admin only. List accounts, newest first; filter by part of the `email` and by `status`                                                                                                                                                                                                                            |
| `GET`    | `/api/v1/admin/users/{userId}`                                       | access            | Admin only. One account: status, platform roles, hosted queues, and who disabled it and why                                                                                                                                                                                                                       |
| `POST`   | `/api/v1/admin/users/{userId}/disable`                               | access            | Admin only. Block an account and revoke its sessions; optional `reason`. Not on yourself: `409 cannot_disable_self`                                                                                                                                                                                               |
| `POST`   | `/api/v1/admin/users/{userId}/enable`                                | access            | Admin only. Let a disabled account sign in again                                                                                                                                                                                                                                                                  |
| `POST`   | `/api/v1/admin/queues/{queueId}/close`                               | access            | Admin only. Close any queue and cancel its active tickets; needs an `Idempotency-Key`                                                                                                                                                                                                                             |
| `GET`    | `/api/v1/admin/limits`                                               | access            | Admin only. The limits on hosted queues per account and active tickets per queue                                                                                                                                                                                                                                  |
| `PATCH`  | `/api/v1/admin/limits`                                               | access            | Admin only. Change either limit (merge patch); lowering one blocks only new queues and joins                                                                                                                                                                                                                      |

### Make targets

| Target                                                | What it does                                                                             |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `make run`                                            | Run the API                                                                              |
| `make dev`                                            | Run with live reload (Air), regenerating Swagger docs on each rebuild                    |
| `make build`                                          | Build `bin/api`                                                                          |
| `make test`                                           | Run tests with the race detector; set `TEST_DATABASE_URL` to also run the database tests |
| `make admin-grant email=x` / `admin-revoke email=x`   | Make an account an admin, or stop it being one                                           |
| `make tidy`                                           | `go mod tidy`                                                                            |
| `make gen-sql`                                        | Generate Go code from SQL with sqlc                                                      |
| `make gen-docs`                                       | Generate Swagger docs with swag                                                          |
| `make db-up` / `make db-down`                         | Start / stop Postgres and Redis                                                          |
| `make migrate-up` / `migrate-down` / `migrate-status` | Run Goose against the database in `.env`                                                 |
| `make migrate-create name=x`                          | Create a new SQL migration                                                               |

The database tests create a temporary database for each test from `TEST_DATABASE_URL`, an admin connection such as `postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable`, and drop it afterwards. They never use `DATABASE_URL`. Without the variable they are skipped locally; CI sets it and fails if it is missing.

## Project structure

```
cmd/api/                       entry point: config, wiring, routes, server
internal/
  admin/                       admin routes: accounts, closing any queue, limits, granting the admin role
  auth/                        JWT issuing and validation, the signed-in user
  config/                      typed config loaded and validated from the environment
  db/
    postgresql/
      postgres.go              connection pool setup
      store.go                 Store: the interface services use to run queries, transactions and snapshots
      tx.go                    WithTx and WithSnapshot: run sqlc queries in one transaction
      migrations/              Goose SQL migrations
      queries/                 SQL queries that sqlc compiles
      sqlc/                    generated query code (do not edit)
    cache/                     cache interface, Redis client, no-op fallback
  db/postgresql/pgtest/        test helper: a fresh migrated database per test
  health/                      liveness and readiness routes
  httpx/                       middleware, JSON responses, request decoding and validation errors
  member/                      queue members: list, change role, remove, leave
  notify/                      notifications: the planner adds jobs inside queue commands; the worker sends them by Web Push
  queue/                       queues: create, list, settings, pause, close, reopen, delete
  queuecmd/                    shared queue command transaction: idempotency, queue lock, events, errors
  live/                        live updates: queue change listener, broadcaster, server-sent event writer
  ticket/                      tickets: public queue page, guest and signed-in join, ticket view and leave, my tickets, ticket token, wait estimate
  ratelimiter/                 rate limiter interface and in-memory fixed window
docs/                          generated Swagger docs (do not edit)
```

Each feature package follows the same layout:

- `dto.go`: request and response types and the mapping from database rows.
- `errors.go`: sentinel errors the service returns.
- `service.go`: business logic. It takes a `postgresql.Store`, never the connection pool. The generated `repo.Querier` is the repository layer, so there is no other one. A feature whose rules live in SQL, such as locking a queue, tests against a real database with `pgtest.New(t)`. A feature with logic worth testing with a fake declares its own narrower store, as `internal/auth/store.go` does.
- `handler.go`: HTTP handlers with swag annotations, a `handleError` that maps errors to status codes, and a `Routes(r chi.Router)` method that registers the feature's paths.

## Adding a feature

Follow these steps for a new feature, say `projects`.

1. **Migration.** Create a migration and write the schema:

   ```sh
   make migrate-create name=create_projects
   ```

   Edit the new file in `internal/db/postgresql/migrations/` with `-- +goose Up` and `-- +goose Down` sections.

2. **Apply it.**

   ```sh
   make migrate-up
   ```

3. **Queries.** Add `internal/db/postgresql/queries/projects.sql`. Each query has a name and a kind, for example:

   ```sql
   -- name: GetUserByID :one
   SELECT id, email, display_name FROM app_user WHERE id = $1;
   ```

4. **Generate code.**

   ```sh
   make gen-sql
   ```

   This writes the methods and row types to `internal/db/postgresql/sqlc/` (package `repo`).

5. **Service.** In `internal/projects/service.go`, take a `postgresql.Store` in the constructor; `cmd/api/main.go` passes the shared one. Use `store.Queries()` for a single read, `store.InTx` for writes that span several queries, `store.InSnapshot` for several reads that must agree, and `queuecmd.Run` for commands that change a queue. See `internal/member/service.go`.

6. **Errors and tests.** Translate database errors into your package's errors, for example `pgx.ErrNoRows` into `ErrProjectNotFound`, and wrap anything else with `fmt.Errorf("...: %w", err)`. Test rules that live in SQL against a real database, as in `internal/member/member_test.go`, and other logic with a fake of a narrow store, as in `internal/auth/auth_test.go` and `fakes_test.go`.

7. **Handler.** In `handler.go`, decode and validate input with `httpx.ReadAndValidate`, call the service, and write the result with `httpx.Write`. Send every service error through `handleError`, which maps known errors to status codes and writes them with `httpx.WriteProblem` (see Errors below), and logs unknown ones with the request ID. Add swag annotations above each handler, including an `@Failure` line for every status it can return with its `code` values as the description (see `internal/auth/handler.go`). Give response types a schema name with `//@name`, and mark nullable fields with `extensions:"x-nullable"`. Use `auth.PrincipalFromContext` to get the signed-in user.

8. **Routes.** Give the handler a `Routes(r chi.Router)` method that registers its paths:

   ```go
   func (h *Handler) Routes(r chi.Router) {
       r.Route("/projects", func(r chi.Router) {
           r.Get("/", h.listProjects)
       })
   }
   ```

   Feature paths live in each feature's `Routes`. `cmd/api/main.go` builds the service and handler and passes the handler to `newApplication`; `mount()` in `cmd/api/api.go` only mounts them, inside the request-timeout group. Put routes that need a signed-in user in a group behind the auth handler's `RequireUser`:

   ```go
   r.Group(func(r chi.Router) {
       r.Use(app.auth.RequireUser)
       app.projects.Routes(r)
   })
   ```

9. **Docs.**

   ```sh
   make gen-docs
   ```

Commit the generated files in `internal/db/postgresql/sqlc/` and `docs/` with your change. Never edit them by hand; change the SQL or the annotations and regenerate. CI regenerates `docs/` and fails if it differs from what is committed.

## Configuration

The API reads environment variables and loads `.env` if it exists. Variables already set in the environment take precedence over `.env`. The server exits with an error message at startup if a value is invalid.

| Variable                              | Default                                            | Required              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------------------- | -------------------------------------------------- | --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ENV`                                 | `dev`                                              | no                    | `dev` or `prod`. Selects the Zap development (readable) or production (JSON) logger.                                                                                                                                                                                                                                                                                                                                                                             |
| `ADDR`                                | `:8080`                                            | no                    | Address the server listens on.                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `API_VERSION`                         | `1.0.0`                                            | no                    | Version shown in Swagger.                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `EXTERNAL_URL`                        | `localhost:8080`                                   | no                    | Host shown in Swagger.                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `APP_URL`                             | `http://localhost:3000`                            | no                    | Main origin of the web app. Google sign-in runs here, and cookie requests that change data must come from it or from `APP_EXTRA_ORIGINS`.                                                                                                                                                                                                                                                                                                                        |
| `APP_EXTRA_ORIGINS`                   | –                                                  | no                    | Comma-separated other web-app origins, such as a staging alias or preview deployments. Each is exact, such as `https://quezen-web-git-main-team.vercel.app`, or has one `*` in its first label below a domain you own, such as `https://*.preview.quezen.app`. The server refuses a `*` directly under a public suffix such as `vercel.app`, where anyone can register a matching name. They sign in through a handoff from `APP_URL` (see Hosting the web app). |
| `CORS_ALLOWED_ORIGINS`                | `http://localhost:3000`                            | no                    | Comma-separated list of allowed origins.                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `TRUSTED_PROXIES`                     | –                                                  | no                    | Comma-separated CIDRs of proxies trusted to set `X-Forwarded-For`. Empty means the client IP is the connection's remote address.                                                                                                                                                                                                                                                                                                                                 |
| `PROXY_SECRETS`                       | –                                                  | no                    | Comma-separated secrets, at least 32 characters each. A request whose `X-Proxy-Secret` header matches one has its client IP read from the leftmost `X-Forwarded-For` entry. List two during rotation. Generate with `openssl rand -base64 32`.                                                                                                                                                                                                                   |
| `SHUTDOWN_TIMEOUT`                    | `10s`                                              | no                    | On `SIGINT`/`SIGTERM`, request contexts are cancelled and the server waits this long for in-flight requests to finish.                                                                                                                                                                                                                                                                                                                                           |
| `GOOSE_DRIVER`                        | –                                                  | for the goose CLI     | Always `postgres`. Read by the goose CLI only.                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `DATABASE_URL`                        | –                                                  | **yes**               | PostgreSQL connection URL. Used by the API, and passed to the goose CLI as `GOOSE_DBSTRING` by the Makefile.                                                                                                                                                                                                                                                                                                                                                     |
| `GOOSE_MIGRATION_DIR`                 | –                                                  | for the goose CLI     | Migration folder. Read by the goose CLI only.                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `DB_MAX_CONNS`                        | `25`                                               | no                    | Maximum pool connections.                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `DB_MIN_CONNS`                        | `5`                                                | no                    | Minimum idle pool connections. Must not exceed `DB_MAX_CONNS`.                                                                                                                                                                                                                                                                                                                                                                                                   |
| `GOOGLE_CLIENT_ID`                    | –                                                  | **yes**               | OAuth client ID of a Google "Web application" client.                                                                                                                                                                                                                                                                                                                                                                                                            |
| `GOOGLE_CLIENT_SECRET`                | –                                                  | **yes**               | Its client secret.                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `GOOGLE_REDIRECT_URL`                 | –                                                  | **yes**               | Absolute callback URL on `APP_URL`, `{APP_URL}/api/v1/auth/google/callback`, registered in the Google client as an authorized redirect URI. Other origins don't need their own.                                                                                                                                                                                                                                                                                  |
| `JWT_AUDIENCE`                        | `quezen`                                           | no                    | Access token audience (`aud`).                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `JWT_ISSUER`                          | `quezen`                                           | no                    | Access token issuer (`iss`).                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `JWT_KEY_ID`                          | –                                                  | **yes**               | Key ID sent in the access token's `kid` header.                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `JWT_PRIVATE_KEY`                     | –                                                  | **yes**               | Ed25519 signing key, base64: a 32-byte seed (`openssl rand -base64 32`) or PKCS#8 DER (`openssl genpkey -algorithm ed25519 -outform DER \| base64 -w0`).                                                                                                                                                                                                                                                                                                         |
| `SIGNIN_COOKIE_KEY`                   | –                                                  | **yes**               | 32 random bytes, base64 (`openssl rand -base64 32`). Encrypts the short-lived sign-in cookie.                                                                                                                                                                                                                                                                                                                                                                    |
| `TICKET_TOKEN_SECRET`                 | –                                                  | **yes**               | 32 random bytes, base64 (`openssl rand -base64 32`). Derives each ticket's private link token from the queue and the join's `Idempotency-Key`. Existing links keep working after a change, but a retry of a join made before the change fails.                                                                                                                                                                                                                   |
| `VAPID_PUBLIC_KEY`                    | –                                                  | no                    | Web Push public key: an uncompressed P-256 point (65 bytes), base64url. Set the three `VAPID_*` variables together, or leave all three empty to run without Web Push. `GET /meta` hands this key to the web app. See below for generating a pair.                                                                                                                                                                                                                |
| `VAPID_PRIVATE_KEY`                   | –                                                  | with the public key   | Web Push private key: the 32-byte P-256 scalar, base64url, matching `VAPID_PUBLIC_KEY`. Never sent to clients or logged.                                                                                                                                                                                                                                                                                                                                         |
| `VAPID_SUBJECT`                       | –                                                  | with the public key   | Contact for push services: a `mailto:` address or an `https` URL.                                                                                                                                                                                                                                                                                                                                                                                                |
| `RATELIMITER_ENABLED`                 | `true`                                             | no                    | Enable the per-IP rate limiter.                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `RATELIMITER_REQUESTS_PER_TIME_FRAME` | `100`                                              | no                    | Requests allowed per IP in each window.                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `RATELIMITER_TIMEFRAME`               | `1m`                                               | no                    | Window length, as a Go duration.                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `REDIS_ENABLED`                       | `false`                                            | no                    | Connect to Redis. If it is unreachable at startup, the API exits; if a ping fails later, `/api/v1/ready` returns `503`.                                                                                                                                                                                                                                                                                                                                          |
| `REDIS_DSN`                           | `redis://default:pass@localhost:6379/0?protocol=3` | when Redis is enabled | Redis URL. The default matches `docker-compose.yml`.                                                                                                                                                                                                                                                                                                                                                                                                             |

Generate a VAPID key pair with `npx web-push generate-vapid-keys`, which prints both keys in the expected format, or with openssl:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out vapid.pem
openssl ec -in vapid.pem -pubout -outform DER | tail -c 65 | base64 -w0 | tr '+/' '-_' | tr -d '='           # VAPID_PUBLIC_KEY
openssl ec -in vapid.pem -outform DER | tail -c +8 | head -c 32 | base64 -w0 | tr '+/' '-_' | tr -d '='      # VAPID_PRIVATE_KEY
```

With the three `VAPID_*` variables set, the API also runs the notification worker in the same process. It sends due notification jobs as encrypted Web Push messages signed with this key, retries a temporary failure after 10 s, 40 s and 160 s, deletes a subscription the push service reports gone (404 or 410), and records each ticket's last delivery result. It only connects to push endpoints on public IP addresses, and it stops with the server on shutdown.

The rate limiter keeps its counts in memory, so each instance limits on its own. `/api/v1/health` and `/api/v1/ready` are not rate limited. It reads the client IP from `X-Forwarded-For` only when the connection comes from a proxy listed in `TRUSTED_PROXIES`; otherwise it uses the connection's remote address.

The web app proxies `/api/*` to this API through Next.js rewrites, so in that setup every request comes from the Next.js server, and with `TRUSTED_PROXIES` empty all users share one rate-limit bucket. Next.js forwards the `X-Forwarded-For` header it receives without adding the client's address, so a client can set it to anything. List the Next.js server in `TRUSTED_PROXIES` only when a proxy in front of Next.js, such as a load balancer or CDN, appends the real client IP to `X-Forwarded-For`. When the proxy's addresses aren't fixed, as on Vercel, use `PROXY_SECRETS` instead.

## Hosting the web app

The web app proxies `/api/*` to this API and calls it from server code, so the API sees the web app's servers rather than browsers. Three settings make that work on a host such as Vercel.

**Client IP.** Set `PROXY_SECRETS`. The web app sends, from server code only (never from the browser):

- `X-Proxy-Secret`: one of the secrets.
- `X-Forwarded-For`: the browser's IP, as the only entry. The app must set this header, replacing any value the browser sent, not append to it. The API reads the leftmost entry, so hops added after the app, such as Vercel's own proxy, don't matter.

A request without a matching secret falls back to `TRUSTED_PROXIES`, then to the connection's address. The API removes `X-Proxy-Secret` before handlers see it. To rotate, list the new and old secrets, move the app to the new one, then drop the old one.

**Caching.** Every response carries `Cache-Control: no-store`, so a shared cache never stores one user's data or a response that sets cookies. A route that should be cacheable sets its own `Cache-Control`.

**Several origins.** Google accepts only registered redirect URIs, so Google sign-in always runs on `APP_URL`. Another origin listed in `APP_EXTRA_ORIGINS`, such as a preview deployment, signs in through a handoff:

1. The preview's `/api/v1/auth/google/start` sets a random `__Secure-qa_handoff` cookie on the preview and redirects to the same route on `APP_URL`, carrying a sealed request with the preview's origin and a hash of that cookie.
2. Google sign-in runs on `APP_URL`. Its callback sets no cookies there and redirects to the preview's `/api/v1/auth/handoff` with a sealed code that is valid for one minute.
3. `/api/v1/auth/handoff` checks that the code was issued for this origin and that the browser holds the matching `__Secure-qa_handoff` cookie, then starts the session and sets the token cookies on the preview.

A leaked code is useless without the browser that started sign-in.

Every origin in `APP_EXTRA_ORIGINS` receives signed-in users' cookies, so list only origins you control. A `*` is safe only below a domain you own: on Vercel, give previews a custom preview domain, or list exact aliases. A pattern such as `https://quezen-web-*.vercel.app` would also match a project anyone could create, which could then take over accounts, so the server refuses it. The API tells origins apart by `X-Forwarded-Host`, else `Host`, so the proxy in front of it must forward the browser's host in `X-Forwarded-Host`. Requests whose host isn't listed are treated as `APP_URL`.

## Migrations

Migrations are plain SQL files in `internal/db/postgresql/migrations/`.

**In development**, use the goose CLI through the Makefile. It reads `GOOSE_DRIVER`, `GOOSE_MIGRATION_DIR` and `DATABASE_URL` from `.env` and passes `DATABASE_URL` to goose as `GOOSE_DBSTRING`:

```sh
make migrate-create name=add_projects
make migrate-up
make migrate-status
make migrate-down       # roll back the last migration
```

## License

[MIT](LICENSE)

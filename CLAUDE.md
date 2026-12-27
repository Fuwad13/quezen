# Quezen backend

Go REST API for Quezen, a queue management app. The web frontend is the separate repo `Fuwad13/quezen-web` (Next.js, hosted separately and forwarding `/api` to this server), which generates its API types from this repo's Swagger spec. README.md covers setup, usage and configuration, CONTRIBUTING.md has the make targets and the step-by-step guide for adding a feature, and HOSTING.md covers production.

`Fuwad13/quezen-plan` holds the product plan: requirements (`docs/01-requirements-srs.md`), system design, data model and a draft OpenAPI contract. Build features from it, but treat it as a blueprint, not a strict spec. Known, intended differences:

- The queue role the plan calls `owner` is `host` here, in the database, code, API and error codes (`host_queue_limit`).
- Display names are 3 to 80 characters (the plan says 1).
- The plan's static export of the web app served by Go no longer applies.

## Stack and layout

Go 1.27, chi, pgx v5 with sqlc, goose migrations, zap, go-playground/validator, swag (Swagger 2.0). Postgres 17 and Redis run from `docker-compose.yml`.

```
cmd/api/                 config, wiring (main.go) and the router (api.go)
internal/<feature>/      one package per feature: auth, queue, ...
internal/httpx/          middleware, JSON and problem responses, request decoding, allowed origins
internal/queuecmd/       shared queue command transaction: idempotency, queue lock, events, errors
internal/config/         typed config from the environment, validated at startup
internal/metrics/        Prometheus registry and the functions that record metrics
internal/limits/         what a host or a queue may have
internal/ratelimiter/    rate limit rules, the Redis and memory stores and the limiter
internal/db/postgresql/  pool, Store, WithTx, migrations/, queries/, sqlc/ (generated), pgtest/
docs/                    generated Swagger spec
```

Host and queue limits come only from `internal/limits` (`ForHost`, `ForQueue`, `Default`); feature code never checks a plan name.

A feature package has `dto.go` (request and response types), `errors.go`, `service.go` (logic and query calls) and `handler.go` (annotated handlers and a `Routes(r chi.Router)` method). `cmd/api/main.go` builds the service and handler; `mount()` in `cmd/api/api.go` mounts `Routes` inside the request-timeout group. Routes for signed-in users sit behind `auth.Handler.RequireUser`, and the handler reads the user with `auth.PrincipalFromContext`. The join route, open to guests and signed-in users, sits behind `auth.Handler.OptionalUser`.

Services take a `postgresql.Store`, never the pool: `Queries()` for single reads, `InTx` for writes, `InSnapshot` for reads that must agree with each other, and `queuecmd.Run` for queue commands. Helpers take a `repo.Querier`. A cache wraps `Store` and overrides reads on `Queries()` only; `InTx` and `InSnapshot` always go to Postgres, and permission checks are never cached. `internal/auth` declares its own narrower store so its tests can use a fake.

## The API docs are the frontend's contract

The spec is generated from swag annotations into `docs/` and served at `/api/v1/docs`, with the JSON at `/api/v1/docs/doc.json`. Whatever the annotations say becomes the frontend's TypeScript types, so every handler must document exactly what it returns.

For every new or changed handler:

- Annotate it with `@Summary`, `@Description`, `@Tags`, `@Produce json,application/problem+json` (errors are sent as problem+json), `@Router` and, for routes behind `RequireUser`, `@Security BearerAuth`. Say in the description which credentials it accepts, which permission it needs, and anything the client must send, such as the Origin check for cookie requests or an `Idempotency-Key`.
- Add `@Param` for every path, query and header parameter, and `@Param body body <type> true "..."` for request bodies.
- Add `@Success` with the response type, and a `@Failure <status> {object} httpx.Problem "<codes>"` line for every error status the route can return. The description lists the `code` values for that status. Include what the middleware and shared helpers add: 429 `rate_limited` with `@Header 429 {integer} Retry-After` on rate-limited routes, 503 `timeout` and 500 `internal_error` on routes in the request-timeout group, and 400 `malformed_request` and 422 `validation_failed` on routes that read a body.
- Document response headers the client relies on with `@Header`, for example `Set-Cookie`, `Location` and `Retry-After`.
- Give request and response types a schema name with `//@name Name` after the struct. Fields are required unless `omitempty`. Mark fields that can be JSON null with `extensions:"x-nullable"`, and add `format` (`uuid`, `date-time`, `email`, `uri`), `enums`, `minimum`/`maximum`, `maxLength` and `example` tags where they apply. A custom type such as `queue.Field[T]` needs a `swaggertype` tag.
- Return every error as an `httpx.Problem` with a stable snake_case `code`. Add new codes to the `enums` tag on `httpx.Problem.Code`, and prefer codes from the plan's `ErrorCode` list.
- Every response is `Cache-Control: no-store` by default. A route that may be cached sets its own `Cache-Control` and says so in its description; never cache a response that depends on the caller or sets cookies.
- Run `make gen-docs` and commit `docs/` with the change. CI fails if `docs/` is out of date. Never edit `docs/` by hand.
- Check the result in `/api/v1/docs` or `docs/swagger.json`: required fields, nullable fields, and every status code are there.

## API conventions

- Base path `/api/v1`, JSON with snake_case names, timestamps in UTC (RFC 3339). Unknown request fields are refused with 422 (`httpx.ReadAndValidate` and `httpx.ReadBody` do this).
- Users have UUIDv7 ids; every other table has a bigint identity id. Public links use random slugs or tokens, never integer ids.
- Commands are POST sub-resources (`/queues/{queueId}/pause`), not field updates. Settings edits are `PATCH` merge patches: absent means unchanged, `null` clears a nullable field.
- Lists use opaque cursors: `limit` 1 to 200 (default 50) and `next_cursor`, null on the last page.
- Permissions, not role names, decide access. A caller who is not a member gets 404 `not_found`, never 403, so ids reveal nothing. A member without the permission gets 403 `forbidden` with `required_permission`. A command in the wrong state gets 409 `invalid_transition` with `current_state`.
- Every state-changing queue route needs an `Idempotency-Key` UUID header. A retry with the same key replays the first stored answer; the same key on a different request is 422 `idempotency_key_reused`. The exceptions are `POST /tickets/{ticketToken}/leave`, `POST /me/tickets/{ticketRef}/leave`, `PATCH /tickets/{ticketToken}` and `PATCH /me/tickets/{ticketRef}`: leaving and setting the notification toggle are safe to repeat, so they run in `queuecmd.RunLocked` (lock timeout and `queue_busy`, no stored answer). `DELETE /me` runs there too: once the account is gone, a retry answers 401.
- Ticket tokens are credentials. They never reach logs, queue events or `idempotency_record`, and neither the token nor `ticket.token_key`, the key it is derived from, is ever in a list, dashboard, stream or history; only the join and walk-in answers and `GET /queues/{queueId}/tickets/{ticketId}/link` return the link. The request logger logs routes under `/api/v1/tickets/` by their route pattern.

## Commands that change a queue

Use `internal/queuecmd` (`Run`, `LockQueue`, `InsertEvent`), as `internal/queue/service.go` does. It follows the plan's concurrency section:

1. One transaction: `SET LOCAL lock_timeout = '2s'`, then take the idempotency key's advisory lock and replay a stored answer if there is one.
2. Check the permission and lock the queue row in one query (`LockQueueWithPermission`, `FOR UPDATE OF q`). Do every other read in later statements.
3. Check the rule, then write. Raise `queue.version` by exactly 1 and insert exactly one `queue_event` with that version.
4. Store the answer in `idempotency_record` in the same transaction.
5. A lock timeout (`55P03`) answers 503 `queue_busy` with `Retry-After: 1`.

`InsertEvent` also sends `pg_notify('queue_changed', '{queue_id}:{version}')`, delivered on commit, which drives the live streams in `internal/live`. Every committed change must go through it. The two exceptions remove a queue's rows, events included: `DELETE /me` (`internal/account`), which calls `NotifyQueueChanged` itself, and the cleanup job (`internal/cleanup`), which purges queues whose streams ended when they were deleted. A new table that holds queue or user data needs a foreign key with the right `ON DELETE`, and an index on it, so that both clear it. A new table whose rows go stale needs a step in the cleanup job.

## Go style

- No code comments. Swag annotations, `//@name` and goose markers are directives, not comments.
- Format with gopls (`gopls format -w`, `gopls imports -w`, one file per call). `go vet` and `staticcheck` must pass.
- `context.Context` is the first parameter. Constructors are `NewX`. Keep request and response types unexported in their feature package.
- Wrap errors with what failed: `fmt.Errorf("lock queue: %w", err)`. Map `pgx.ErrNoRows` to the package's not-found error, and Postgres errors by code and constraint name (`23505` with `queue_slug_key`), never by message.
- Service errors that reach the client carry their status and `code` (see `queuecmd.Error` and the auth errors). The handler maps them to an `httpx.Problem`, logs unknown errors with the request ID, and answers 503 `timeout` when the request deadline passed, else 500 `internal_error`.
- Validate input with `validate` struct tags where they fit and by hand where they don't (trimmed names, time zones, merge patches). Report field errors as `httpx.FieldError` with a JSON pointer (`/name`) and a code from the `FieldError.Code` enum.
- New configuration goes in `internal/config` with validation, in `.env.example` with a one-line comment if it isn't obvious, and in the README's configuration table.
- Metric labels hold route patterns or fixed values only, never ids, tokens, names or IP addresses. Other packages call functions in `internal/metrics` and never import the Prometheus client. A new query that locks a queue row with `FOR UPDATE` goes into `lockQueries`, which a test enforces.

## Database

- Migrations live in `internal/db/postgresql/migrations/`, made with `make migrate-create name=x`, each with a working Down. Never edit a merged migration; add a new one.
- Production migrations are run by hand before the code that needs them is merged, never by the API or the deploy. Every migration must also work with the release already running: add in one release, remove in a later one. Say in the PR when it has a migration.
- Name every constraint (`queue_cap_min`) so the server can map violations. Closed sets are `text` with a named `CHECK`, not enums. Set `updated_at` in the query, not with triggers.
- Write queries in `internal/db/postgresql/queries/<feature>.sql` and run `make gen-sql`. Never edit `internal/db/postgresql/sqlc/`.
- Format SQL with sql-formatter as the editor does: PostgreSQL, 4 spaces, keyword, data type, function and identifier case preserved, `indentStyle: standard`, `logicalOperatorNewline: before`, `expressionWidth: 50`, one line between queries.
- No SQL comments and no `COMMENT ON`.

## Tests

- Run `make test` (`go test -race ./...`). Set `TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable` to run the database tests; `pgtest.New(t)` gives each test a fresh migrated database and drops it afterwards, so tests never touch the dev `quezen` database. CI runs them against Postgres 17 and fails if the variable is missing.
- Set `TEST_REDIS_URL=redis://default:pass@localhost:6379/15?protocol=3` to run the Redis tests. Each test writes under its own key prefix and deletes those keys; never flush the database. CI fails if the variable is missing.
- Test logic that lives in SQL (locks, constraints, idempotency, versions) against a real database through the HTTP router. Test other logic with a small fake of the service's query interface, as in `internal/auth`.
- Cover every status a route documents. After writing a test for a rule, break the rule on purpose once and check the test fails.

## Workflow

- Branch from `main` as `feat/<name>`, `fix/<name>`, `docs/<name>`, `refactor/<name>` or `test/<name>`. One feature per PR.
- Commit messages are Conventional Commits in the imperative, lower case: `feat(queue): create and list queues`, `fix(auth): ...`, `docs: ...`. Types in use: `feat`, `fix`, `refactor`, `docs`, `test`, `ci`, `chore`.
- Before opening a PR: `go vet ./...`, `staticcheck ./...`, `make test` with `TEST_DATABASE_URL`, `make gen-sql` and `make gen-docs` with no further changes, and the README updated for new config and CONTRIBUTING.md for new make targets. Routes are documented only in the Swagger spec, never listed in the README.
- The PR description says what changed and why, what was checked, and what is left out or differs from the plan. Open it and wait for CI; merge only when asked.
- When a merged change affects the API, leave instructions for the quezen-web agent (new routes, error codes, required headers) and remind it to run `npm run gen:api`.
- The developer's own API usually runs on :8080. Run any live check of a built binary on another port such as :8081, and stop only the processes you started.

## Rules

- No `Co-Authored-By` trailer in commits and no "Generated with Claude Code" line in PR descriptions.
- Format Markdown, YAML and JSON with Prettier.
- Never edit generated code in `docs/` or `internal/db/postgresql/sqlc/`; change the source and regenerate.
- Never commit `.env`, and never print secret values from it in output, logs, commits, issues or PRs.

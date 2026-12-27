# Contributing

Start with the [quick start](README.md#quick-start) to run the API locally. The [README](README.md#development-and-contributing) lists the tools to install and the checks to run before you open a pull request.

## Pull requests

- Branch from `main` as `feat/<name>`, `fix/<name>`, `docs/<name>`, `refactor/<name>` or `test/<name>`. Keep one feature per pull request.
- Write commit messages as [Conventional Commits](https://www.conventionalcommits.org), such as `feat(queue): create and list queues`.
- Say in the description what changed, why, and what you checked. Say so if it has a migration.

## Make targets

| Target                                                  | What it does                                                                            |
| ------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `make run`                                              | Run the API                                                                             |
| `make dev`                                              | Run with live reload, regenerating the Swagger docs on each rebuild                     |
| `make build`                                            | Build `bin/api`, which refuses to start on a database that is missing migrations        |
| `make test`                                             | Run the tests with the race detector                                                    |
| `make tidy`                                             | Run `go mod tidy`                                                                       |
| `make gen-sql`                                          | Generate Go code from the SQL queries                                                   |
| `make gen-docs`                                         | Generate the Swagger docs                                                               |
| `make db-up`, `make db-down`                            | Start or stop Postgres and Redis                                                        |
| `make migrate-up`, `make migrate-down`                  | Apply all migrations, or roll back the last one                                         |
| `make migrate-status`                                   | Show which migrations are applied                                                       |
| `make migrate-create name=x`                            | Create a migration                                                                      |
| `make admin-grant email=x`, `make admin-revoke email=x` | Make an account an admin, or stop it being one                                          |
| `make admin-reset-rate-limits`                          | Put every rate limit back to its default; a running API follows within about 10 seconds |

`make dev` also needs [Air](https://github.com/air-verse/air) and swag:

```sh
go install github.com/air-verse/air@latest
```

## Tests

Set `TEST_DATABASE_URL` to run the database tests, as the [README](README.md#development-and-contributing) shows. Each test creates its own database there and drops it afterwards. The tests never use `DATABASE_URL`. Without the variable, database tests are skipped on your machine and fail in CI.

Set `TEST_REDIS_URL` to run the Redis tests, also shown there. Each test writes under its own random key prefix and deletes those keys afterwards. Without the variable, Redis tests are skipped on your machine and fail in CI.

Test rules that live in SQL, such as locks and constraints, against a real database with `pgtest.New(t)`. Test other logic with a small fake, as `internal/auth` does.

## Code layout

Each feature is a package in `internal/`. Most have these files:

- `dto.go`: request and response types.
- `errors.go`: the errors the service returns.
- `service.go`: the logic. It takes a `postgresql.Store`, never the connection pool.
- `handler.go`: HTTP handlers with Swagger annotations, and a `Routes` method that registers the paths.

## Adding a feature

These steps add a feature called `projects`.

1. **Create a migration.**

   ```sh
   make migrate-create name=create_projects
   ```

   Write the schema in the new file in `internal/db/postgresql/migrations/`, with `-- +goose Up` and `-- +goose Down` sections. Then apply it with `make migrate-up`.

2. **Write the queries** in `internal/db/postgresql/queries/projects.sql`. Each one has a name and a kind:

   ```sql
   -- name: GetUserByID :one
   SELECT id, email, display_name FROM app_user WHERE id = $1;
   ```

   Run `make gen-sql` to generate the Go code in `internal/db/postgresql/sqlc/`.

3. **Write the service** in `internal/projects/service.go`. See `internal/member/service.go` for an example. On the store, use:
   - `Queries()` for a single read.
   - `InTx` for writes.
   - `InSnapshot` for several reads that must agree with each other.

   Use `queuecmd.Run` for every command that changes a queue. It handles retries, locking and events.

4. **Map the errors.** Turn database errors into your package's own, such as `pgx.ErrNoRows` into a not-found error. Wrap the rest with `fmt.Errorf("get project: %w", err)`.

5. **Write the handler** in `handler.go`:
   - Read and check input with `httpx.ReadAndValidate`, and write the result with `httpx.Write`.
   - Return errors as an `httpx.Problem` with a stable `code`.
   - Get the signed-in user with `auth.PrincipalFromContext`.
   - Document every response and error code with Swagger annotations. See `internal/auth/handler.go`.

6. **Register the routes.**

   ```go
   func (h *Handler) Routes(r chi.Router) {
       r.Route("/projects", func(r chi.Router) {
           r.Use(h.requireUser)
           r.Get("/", h.listProjects)
       })
   }
   ```

   Build the service and handler in `cmd/api/main.go`, and mount the routes in `mount()` in `cmd/api/api.go`.

7. **Add tests**, then run `make gen-docs`.

Commit the generated files in `internal/db/postgresql/sqlc/` and `docs/` with your change. Don't edit them by hand: CI regenerates them and fails if they differ.

## Migrations

- Never edit a migration that is on `main`. Add a new one.
- Every migration must also work with the release that is already running. Add a column in one release, and drop the old one in a later release.

[HOSTING.md](HOSTING.md#migrations) explains how to run them in production.

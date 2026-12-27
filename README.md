<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/quezen-lockup-dark.svg">
    <img src=".github/assets/quezen-lockup-light.svg" alt="Quezen" width="220">
  </picture>
</p>

<p align="center">Queue management: share a link, and everyone sees their place in line.</p>

<p align="center">
  <a href="https://github.com/Fuwad13/quezen/actions/workflows/audit.yaml"><img src="https://github.com/Fuwad13/quezen/actions/workflows/audit.yaml/badge.svg?branch=main" alt="Audit workflow status"></a>
  <a href="go.mod"><img src="https://img.shields.io/github/go-mod/go-version/Fuwad13/quezen" alt="Go version"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/Fuwad13/quezen" alt="License"></a>
</p>

<p align="center">
  <a href="https://quezen-app.vercel.app">Live app</a> ·
  <a href="https://quezen-app.vercel.app/api/v1/docs/index.html">API docs</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="CONTRIBUTING.md">Contributing</a>
</p>

https://github.com/user-attachments/assets/14b379f8-b490-4006-931d-b35d774310ea

<p align="center"><sub>Meet Quezen. The video uses sample data.</sub></p>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/line-dark.png">
  <img src=".github/assets/line-light.png" alt="A host's live line in the web app, with the ticket at the counter and the people waiting">
</picture>

<p align="center"><sub>A host's view of the line. Sample data.</sub></p>

## About

Quezen replaces standing in line. A host creates a queue and shares its link or QR code. People join from their phone and see their place and expected wait, while the host calls them one by one.

It is for places where people wait their turn, such as shops, clinics, offices and events.

This repository is the backend: an open source REST API written in Go. The web app is a separate Next.js project that uses this API.

## Features

- **Join without an account.** Guests join with a name. People who sign in with Google see their tickets on any device.
- **Live updates.** Places and expected waits update over server-sent events. The wait is based on how fast the queue has moved in the last hour.
- **Running the line.** Call the next ticket or a chosen one, serve, skip, move back, remove, add walk-ins, and undo an action within 10 seconds.
- **Counters.** Several people can serve one queue, each at their own counter.
- **Teams.** Add managers and staff, with different permissions. They accept the invitation in the app.
- **Web Push notifications.** Joiners hear when they are near the front and when they are called. Each queue can change the texts.
- **History.** Daily summaries, details for each ticket and CSV export.
- **Safe retries.** A retry with the same `Idempotency-Key` within 24 hours gets the first result instead of joining or calling twice.

## How it works

```mermaid
flowchart LR
    Browser["Browser"] -->|"pages and /api"| Web["Web app (Next.js)"]
    Web -->|"/api"| API["API (Go)"]
    API -->|"queries"| DB[("PostgreSQL")]
    DB -->|"queue changed"| API
    API -->|"sign-in"| Google["Google"]
    API -->|"notifications"| Push["Web Push services"]
```

Each change to a queue locks the queue, saves the change and records an event in one transaction. When it commits, PostgreSQL notifies the API, which sends the new state to everyone watching that queue.

## Quick start

You need [Go](https://go.dev/dl/) 1.27.3 or later, Docker, `make`, `openssl` and [goose](https://github.com/pressly/goose), which runs the migrations:

```sh
go install github.com/pressly/goose/v3/cmd/goose@v3.30.2
```

On Windows, run everything in Git Bash or WSL. Then paste this:

```sh
git clone https://github.com/Fuwad13/quezen.git
cd quezen
cp .env.example .env
for key in JWT_PRIVATE_KEY SIGNIN_COOKIE_KEY TICKET_TOKEN_SECRET; do
  sed -i.bak "s|^$key=.*|$key=\"$(openssl rand -base64 32)\"|" .env
done
rm .env.bak
make db-up
until docker compose exec -T postgres pg_isready -q -h localhost; do sleep 1; done
make migrate-up
make run
```

In a second terminal, check that it is ready:

```sh
curl localhost:8080/api/v1/ready
# {"status":"ok","checks":{"postgres":"ok"}}
```

The API docs are at <http://localhost:8080/api/v1/docs>.

### Sign in

Creating a queue needs a signed-in user, and Google is the only sign-in. To sign in without the web app:

1. Create a Google OAuth client of type "Web application" with the redirect URI `http://localhost:8080/api/v1/auth/google/callback`.
2. In `.env`, set `GOOGLE_CLIENT_ID` and `GOOGLE_CLIENT_SECRET`, set `GOOGLE_REDIRECT_URL` to that URI and `APP_URL` to `http://localhost:8080`, then restart the API.
3. Open <http://localhost:8080/api/v1/auth/google/start?return_to=/api/v1/docs/index.html> in Chrome or Firefox. After sign-in you land in the API docs, and "Try it out" uses your account.

To make yourself an admin, sign in once, then run `make admin-grant email=you@example.com`.

## Usage

Create a queue with `POST /queues` in the API docs and copy the `slug` from the answer. Anyone can now join it, with no account:

```sh
SLUG=uwKi9msddaSx
curl "localhost:8080/api/v1/public/queues/$SLUG/tickets" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 3f0c6a52-8a2e-4b0e-9c1d-2f6b7a9e4d10' \
  -d '{"display_name": "Mina"}'
```

The answer, shortened, when one person is already waiting:

```json
{
  "token": "1wDMu3dgJOZZTGp9KKFx8x",
  "ticket": {
    "number": 2,
    "state": "waiting",
    "position": 2,
    "people_ahead": 1,
    "ewt": { "status": "estimate", "minutes": 5 }
  }
}
```

`ewt` is the expected wait. The `token` is the joiner's private key to the ticket. Use it to follow the ticket live:

```sh
curl -N "localhost:8080/api/v1/tickets/1wDMu3dgJOZZTGp9KKFx8x/stream"
```

Every route, with its permissions and error codes, is in the [API docs](https://quezen-app.vercel.app/api/v1/docs/index.html). The same spec is in [docs/swagger.json](docs/swagger.json).

## Configuration

The API reads environment variables, and `.env` if it exists. Variables already set in the environment win. If a value is invalid, the API exits at startup and says which one.

**Required**

| Variable               | Description                                                                             |
| ---------------------- | --------------------------------------------------------------------------------------- |
| `DATABASE_URL`         | PostgreSQL URL. It must allow `LISTEN`, so use a direct or session-mode connection.     |
| `GOOGLE_CLIENT_ID`     | ID of a Google OAuth client of type "Web application".                                  |
| `GOOGLE_CLIENT_SECRET` | Secret of that client.                                                                  |
| `GOOGLE_REDIRECT_URL`  | `{APP_URL}/api/v1/auth/google/callback`, also registered in the Google client.          |
| `JWT_KEY_ID`           | Name of the signing key, sent in each access token.                                     |
| `JWT_PRIVATE_KEY`      | Ed25519 key that signs access tokens, base64: a 32-byte seed or PKCS#8 DER.             |
| `SIGNIN_COOKIE_KEY`    | 32 random bytes, base64. Encrypts the sign-in cookie and derives refresh tokens.        |
| `TICKET_TOKEN_SECRET`  | 32 random bytes, base64. Derives ticket links. Links made before a change keep working. |

**Optional**

| Variable                              | Default                 | Description                                                                                  |
| ------------------------------------- | ----------------------- | -------------------------------------------------------------------------------------------- |
| `ENV`                                 | `dev`                   | `dev` for readable logs, `prod` for JSON logs.                                               |
| `ADDR`                                | `:8080`                 | Address the API listens on.                                                                  |
| `METRICS_ADDR`                        | –                       | Private address for Prometheus metrics, such as `127.0.0.1:9091`. Empty turns them off.      |
| `API_VERSION`                         | `1.0.0`                 | Version shown in the API docs.                                                               |
| `EXTERNAL_URL`                        | `localhost:8080`        | Host shown in the API docs.                                                                  |
| `APP_URL`                             | `http://localhost:3000` | Main origin of the web app. Cookie requests that change data must come from an app origin.   |
| `APP_EXTRA_ORIGINS`                   | –                       | Other web app origins, comma-separated. List only origins you control.                       |
| `CORS_ALLOWED_ORIGINS`                | `http://localhost:3000` | Origins allowed by CORS, comma-separated.                                                    |
| `TRUSTED_PROXIES`                     | –                       | CIDRs allowed to set `X-Forwarded-For`, comma-separated.                                     |
| `PROXY_SECRETS`                       | –                       | Secrets the web app sends to pass on the client's IP, comma-separated, 32+ characters each.  |
| `SHUTDOWN_TIMEOUT`                    | `10s`                   | How long to wait for open requests on shutdown.                                              |
| `DB_MAX_CONNS`                        | `25`                    | Most connections in the pool.                                                                |
| `DB_MIN_CONNS`                        | `5`                     | Fewest connections kept open.                                                                |
| `JWT_AUDIENCE`                        | `quezen`                | Audience of access tokens.                                                                   |
| `JWT_ISSUER`                          | `quezen`                | Issuer of access tokens.                                                                     |
| `VAPID_PUBLIC_KEY`                    | –                       | Web Push public key. Set all three `VAPID_*` variables, or none to run without Web Push.     |
| `VAPID_PRIVATE_KEY`                   | –                       | Web Push private key.                                                                        |
| `VAPID_SUBJECT`                       | –                       | `mailto:` address or `https` URL that push services can contact.                             |
| `DELETED_QUEUE_RETENTION_DAYS`        | `7`                     | Days before a deleted queue's data is removed for good, 1 to 3650.                           |
| `RATELIMITER_ENABLED`                 | `true`                  | Turn on every rate limit: requests per client IP and joins per client and account.           |
| `RATELIMITER_REQUESTS_PER_TIME_FRAME` | `100`                   | Requests allowed per client IP in each window.                                               |
| `RATELIMITER_TIMEFRAME`               | `1m`                    | Length of the window.                                                                        |
| `REDIS_ENABLED`                       | `false`                 | Count rate limits in Redis. The API starts without it and counts in memory until it answers. |
| `REDIS_DSN`                           | matches Docker Compose  | Redis URL.                                                                                   |

Each rate limit allows its full number at once, then refills evenly over its window.

The goose command also reads `GOOSE_DRIVER` and `GOOSE_MIGRATION_DIR` from `.env`. Keep the values from `.env.example`.

[HOSTING.md](HOSTING.md) covers production: Web Push keys, client IPs behind a proxy, several web app origins, metrics and migrations.

## Project structure

```text
cmd/api/                  startup, wiring and the router
internal/<feature>/       one package per feature, such as queue, ticket and history
internal/live/            live updates
internal/notify/          notifications and the Web Push worker
internal/queuecmd/        the transaction that every queue change runs in
internal/limits/          what a host or a queue may have
internal/ratelimiter/     rate limits, counted in Redis or in memory
internal/httpx/           middleware, requests and responses
internal/metrics/         Prometheus metrics
internal/config/          settings from the environment
internal/db/postgresql/   migrations, SQL queries and generated query code
docs/                     generated Swagger spec
```

## Development and contributing

[CONTRIBUTING.md](CONTRIBUTING.md) explains the code layout, the make targets and how to add a feature.

Install the tools at the versions CI uses:

```sh
go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1
go install github.com/swaggo/swag/cmd/swag@v1.16.6
go install honnef.co/go/tools/cmd/staticcheck@latest
```

Run the checks before you open a pull request:

```sh
export TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
export TEST_REDIS_URL='redis://default:pass@localhost:6379/15?protocol=3'
go mod verify
go build ./...
go vet ./...
staticcheck ./...
make gen-sql gen-docs && git diff --exit-code
make test
```

The race detector in `make test` needs a C compiler. Each database test creates its own database and drops it afterwards, and each Redis test deletes the keys it wrote.

## License

[MIT](LICENSE)

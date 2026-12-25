# Hosting

Notes for running the API in production. The [README](README.md#configuration) lists every setting.

## Build and run

`make build` creates `bin/api`, a single binary that reads its settings from the environment. Set `ENV=prod` for JSON logs, and make new keys for production instead of copying your local ones.

`DATABASE_URL` must be a direct or session-mode connection. Live updates use `LISTEN` and `NOTIFY`, which don't work through a transaction pooler. Keep `DB_MAX_CONNS` below your database's connection limit.

Two routes help with monitoring, and neither is rate limited:

- `/api/v1/health` answers when the process is up.
- `/api/v1/ready` also checks PostgreSQL, and Redis when it is enabled. It answers `503` if one is unavailable.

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

The web app forwards `/api` to this API, so requests arrive from the web app's servers, not from browsers. Without more settings, all users would share one rate limit.

**With `PROXY_SECRETS`.** Use this when the web app's addresses aren't fixed, as on Vercel. The web app sends two headers from its server code:

- `X-Proxy-Secret`: one of the secrets. Never send it from the browser.
- `X-Forwarded-For`: the browser's IP as the only entry, replacing anything the browser sent.

To change the secret, list the new and old ones, move the web app to the new one, then remove the old one.

**With `TRUSTED_PROXIES`.** Use this when a proxy with a fixed address adds the client's IP to `X-Forwarded-For`. List only proxies you control.

If neither matches, the API uses the address of the connection. The rate limiter keeps its counts in memory, so each instance counts on its own.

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

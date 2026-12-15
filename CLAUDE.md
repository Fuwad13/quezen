# Quezen backend

Go REST API for Quezen, an open-source queue management app. The web frontend is the separate repo `Fuwad13/quezen-web`, which generates its API types from this repo's Swagger spec. README.md covers setup, configuration and the step-by-step guide for adding a feature. `Fuwad13/quezen-plan` holds the product plan and a draft OpenAPI contract: follow it as a blueprint, not a strict spec.

## The API docs are the frontend's contract

The spec is generated from swag annotations into `docs/` and served at `/api/v1/docs`, with the JSON at `/api/v1/docs/doc.json`. Whatever the annotations say becomes the frontend's TypeScript types, so every handler must document exactly what it returns.

For every new or changed handler:

- Annotate it with `@Summary`, `@Description`, `@Tags`, `@Produce json,application/problem+json` (errors are sent as problem+json), `@Router` and, for routes behind `RequireUser`, `@Security BearerAuth`. Say in the description which credentials it accepts and anything the client must send, such as the Origin check for cookie requests.
- Add `@Param` for every path, query and header parameter, and `@Param body body <type> true "..."` for request bodies.
- Add `@Success` with the response type, and a `@Failure <status> {object} httpx.Problem "<codes>"` line for every error status the route can return. The description lists the `code` values for that status. Include what the middleware adds: 429 `rate_limited` with `@Header 429 {integer} Retry-After` on rate-limited routes, 503 `timeout` and 500 `internal_error` on routes in the request-timeout group, and 400 `malformed_request` and 422 `validation_failed` on routes that read a body.
- Document response headers the client relies on with `@Header`, for example `Set-Cookie`, `Location` and `Retry-After`.
- Give request and response types a schema name with `//@name Name` after the struct. Fields are required unless `omitempty`. Mark fields that can be JSON null with `extensions:"x-nullable"`, and add `format` (`uuid`, `date-time`, `email`, `uri`), `enums` and `example` tags where they apply.
- Return every error through `httpx.WriteProblem` with a stable snake_case `code`. Add new codes to the `enums` tag on `httpx.Problem.Code`, and prefer codes from the plan's `ErrorCode` list.
- Every response is `Cache-Control: no-store` by default. A route that may be cached sets its own `Cache-Control` and says so in its description; never cache a response that depends on the caller or sets cookies.
- Run `make gen-docs` and commit `docs/` with the change. CI fails if `docs/` is out of date. Never edit `docs/` by hand.
- Check the result in `/api/v1/docs` or `docs/swagger.json`: required fields, nullable fields, and every status code are there.

## Rules

- No `Co-Authored-By` trailer in commits and no "Generated with Claude Code" line in PR descriptions.
- No code or SQL comments. Swag annotations, `//@name` and goose markers are directives, not comments.
- Format Go with gopls and Markdown, YAML and JSON with Prettier.
- Never edit generated code in `docs/` or `internal/db/postgresql/sqlc/`; change the source and regenerate.
- Never commit `.env`.

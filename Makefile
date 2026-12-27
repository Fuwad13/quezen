# Requires a POSIX shell. On Windows use Git Bash or WSL.

# Load .env for the goose targets. Values in .env are quoted for godotenv, so
# strip the quotes before exporting them to goose. ENV_FILE picks another file.
ENV_FILE ?= .env
ifneq ($(ENV_FILE),.env)
ifeq ($(wildcard $(ENV_FILE)),)
$(error ENV_FILE $(ENV_FILE) does not exist)
endif
endif
-include $(ENV_FILE)
unquote = $(strip $(subst ",,$(1)))
export GOOSE_DRIVER := $(call unquote,$(GOOSE_DRIVER))
export GOOSE_DBSTRING := $(call unquote,$(DATABASE_URL))
export GOOSE_MIGRATION_DIR := $(call unquote,$(GOOSE_MIGRATION_DIR))

.PHONY: run
run:
	go run ./cmd/api

.PHONY: dev
dev:
	air

schema_version = $(firstword $(subst _, ,$(notdir $(lastword $(sort $(wildcard internal/db/postgresql/migrations/*.sql))))))

.PHONY: build
build:
	go build -trimpath -ldflags="-s -w -X main.schemaVersion=$(schema_version)" -o bin/api ./cmd/api

.PHONY: test
test:
	go test -race ./...

.PHONY: tidy
tidy:
	go mod tidy

.PHONY: gen-sql
gen-sql:
	@sqlc generate

.PHONY: gen-docs
gen-docs:
	@swag init -g cmd/api/main.go -d . --requiredByDefault && swag fmt

.PHONY: admin-grant
admin-grant:
	@if [ -z "$(email)" ]; then echo "Usage: make admin-grant email=<email>"; exit 1; fi
	go run ./cmd/api admin grant "$(email)"

.PHONY: admin-revoke
admin-revoke:
	@if [ -z "$(email)" ]; then echo "Usage: make admin-revoke email=<email>"; exit 1; fi
	go run ./cmd/api admin revoke "$(email)"

.PHONY: admin-reset-rate-limits
admin-reset-rate-limits:
	go run ./cmd/api admin reset-rate-limits

.PHONY: db-up
db-up:
	docker compose up -d

.PHONY: db-down
db-down:
	docker compose down

.PHONY: migrate-up
migrate-up:
	goose up

.PHONY: migrate-down
migrate-down:
	goose down

.PHONY: migrate-status
migrate-status:
	goose status

.PHONY: migrate-create
migrate-create:
	@if [ -z "$(name)" ]; then echo "Usage: make migrate-create name=<migration_name>"; exit 1; fi
	goose create $(name) sql

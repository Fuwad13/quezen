#!/usr/bin/env sh
# Rename a fresh copy of the template.
#
#   ./scripts/rename.sh github.com/you/project project-name
#
# Rewrites the Go module path, then replaces the placeholder name "app" in the
# Compose file (container and database names), .env.example and the JWT
# audience/issuer defaults. Finally runs go mod tidy, sqlc and swag.
set -eu

OLD_MODULE="github.com/Fuwad13/go-backend-template"

if [ "$#" -ne 2 ]; then
	echo "usage: $0 <new-module-path> <new-name>" >&2
	echo "example: $0 github.com/you/project project" >&2
	exit 1
fi

NEW_MODULE="$1"
NEW_NAME="$2"

case "$NEW_NAME" in
	*[!a-z0-9_-]* | "" | [-_]*)
		echo "new-name must be lowercase letters, digits, '-' or '_' (it is used as a database and container name)" >&2
		exit 1
		;;
esac

cd "$(dirname "$0")/.."

# Portable in-place sed (GNU and BSD).
sedi() {
	sed "$@" > "$file.tmp" && mv "$file.tmp" "$file"
}

echo "Module: $OLD_MODULE -> $NEW_MODULE"
for file in go.mod $(grep -rl --include='*.go' "$OLD_MODULE" .); do
	sedi -e "s#$OLD_MODULE#$NEW_MODULE#g" "$file"
done

echo "Name: app -> $NEW_NAME"
file=docker-compose.yml
sedi -e "s/container_name: app-postgres/container_name: $NEW_NAME-postgres/" \
	-e "s/container_name: app-redis/container_name: $NEW_NAME-redis/" \
	-e "s/POSTGRES_DB: app\$/POSTGRES_DB: $NEW_NAME/" "$file"

for file in .env.example .env; do
	[ -f "$file" ] || continue
	sedi -e "s/dbname=app /dbname=$NEW_NAME /" \
		-e "s/^JWT_AUDIENCE=\"app\"/JWT_AUDIENCE=\"$NEW_NAME\"/" \
		-e "s/^JWT_ISSUER=\"app\"/JWT_ISSUER=\"$NEW_NAME\"/" "$file"
done

file=internal/config/config.go
sedi -e "s/GetString(\"JWT_AUDIENCE\", \"app\")/GetString(\"JWT_AUDIENCE\", \"$NEW_NAME\")/" \
	-e "s/GetString(\"JWT_ISSUER\", \"app\")/GetString(\"JWT_ISSUER\", \"$NEW_NAME\")/" "$file"

echo "Regenerating..."
go mod tidy
make gen-sql
make gen-docs

echo "Done. Review the changes with 'git diff', then update the README and the Swagger title in cmd/api/main.go."

-- name: ListRateLimits :many
SELECT
    name,
    scope,
    max_count,
    mode,
    updated_by,
    updated_at
FROM
    rate_limit
ORDER BY
    name,
    scope;

-- name: UpsertRateLimit :exec
INSERT INTO
    rate_limit (name, scope, max_count, mode, updated_by)
VALUES
    ($1, $2, $3, $4, $5)
ON CONFLICT (name, scope) DO UPDATE
SET
    max_count = excluded.max_count,
    mode = excluded.mode,
    updated_by = excluded.updated_by,
    updated_at = now();

-- name: DeleteRateLimit :exec
DELETE FROM rate_limit
WHERE
    name = $1
    AND scope = $2;

-- name: DeleteRateLimits :execrows
DELETE FROM rate_limit;

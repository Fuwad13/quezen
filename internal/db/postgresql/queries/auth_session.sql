-- name: CreateAuthSession :one
INSERT INTO
    auth_session (user_id, user_agent, expires_at)
VALUES
    ($1, $2, $3)
RETURNING
    id,
    user_id,
    user_agent,
    created_at,
    last_used_at,
    expires_at,
    revoked_at,
    revoke_reason;

-- name: GetAuthSession :one
SELECT
    id,
    user_id,
    user_agent,
    created_at,
    last_used_at,
    expires_at,
    revoked_at,
    revoke_reason
FROM
    auth_session
WHERE
    id = $1;

-- name: TouchAuthSession :exec
UPDATE auth_session
SET
    last_used_at = now()
WHERE
    id = $1;

-- name: RevokeAuthSession :execrows
UPDATE auth_session
SET
    revoked_at = now(),
    revoke_reason = sqlc.arg (revoke_reason)
WHERE
    id = sqlc.arg (id)
    AND revoked_at IS NULL;

-- name: RevokeUserAuthSessions :execrows
UPDATE auth_session
SET
    revoked_at = now(),
    revoke_reason = sqlc.arg (revoke_reason)
WHERE
    user_id = sqlc.arg (user_id)
    AND revoked_at IS NULL;

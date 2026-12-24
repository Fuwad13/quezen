-- name: CreateRefreshToken :exec
INSERT INTO
    refresh_token (session_id, token_hash, expires_at)
VALUES
    ($1, $2, $3);

-- name: GetRefreshTokenByHash :one
SELECT
    rt.id,
    rt.session_id,
    rt.expires_at,
    rt.used_at,
    COALESCE(rt.used_at > now() - interval '30 seconds', false)::boolean AS used_recently,
    s.user_id,
    s.expires_at AS session_expires_at,
    s.revoked_at AS session_revoked_at
FROM
    refresh_token rt
    JOIN auth_session s ON s.id = rt.session_id
WHERE
    rt.token_hash = sqlc.arg (token_hash)
FOR UPDATE OF
    rt;

-- name: MarkRefreshTokenUsed :execrows
UPDATE refresh_token
SET
    used_at = now()
WHERE
    id = $1
    AND used_at IS NULL;

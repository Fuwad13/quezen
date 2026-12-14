-- name: GetUserByID :one
SELECT
    id,
    email,
    display_name,
    avatar_url,
    status,
    last_login_at,
    created_at,
    updated_at
FROM
    app_user
WHERE
    id = $1;

-- name: GetUserByEmail :one
SELECT
    id,
    email,
    display_name,
    avatar_url,
    status,
    last_login_at,
    created_at,
    updated_at
FROM
    app_user
WHERE
    lower(email) = lower(sqlc.arg (email));

-- name: CreateUser :one
INSERT INTO
    app_user (id, email, display_name, avatar_url)
VALUES
    ($1, $2, $3, $4)
RETURNING
    id,
    email,
    display_name,
    avatar_url,
    status,
    last_login_at,
    created_at,
    updated_at;

-- name: UpdateUserDisplayName :one
UPDATE app_user
SET
    display_name = $2,
    updated_at = now()
WHERE
    id = $1
RETURNING
    id,
    email,
    display_name,
    avatar_url,
    status,
    last_login_at,
    created_at,
    updated_at;

-- name: UpdateUserLastLogin :exec
UPDATE app_user
SET
    last_login_at = now()
WHERE
    id = $1;

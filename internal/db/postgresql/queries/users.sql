-- name: CreateUser :one
INSERT INTO
  "user" (id, username, email, password_hash)
VALUES
  ($1, $2, $3, $4)
RETURNING
  id,
  username,
  email,
  created_at,
  updated_at;

-- name: GetUserByID :one
SELECT
  id,
  username,
  email,
  created_at,
  updated_at
FROM
  "user"
WHERE
  id = $1
LIMIT
  1;

-- name: GetUserForLoginByEmail :one
-- Includes password_hash. Use only in the auth flow.
SELECT
  *
FROM
  "user"
WHERE
  email = $1
LIMIT
  1;

-- name: ListUsers :many
SELECT
  id,
  username,
  email,
  created_at,
  updated_at
FROM
  "user"
ORDER BY
  created_at DESC,
  id DESC
LIMIT
  $1
OFFSET
  $2;

-- name: CountUsers :one
SELECT
  count(*)
FROM
  "user";

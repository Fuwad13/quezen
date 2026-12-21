-- name: GetUserActiveTicketInQueue :one
SELECT
    token_hash
FROM
    ticket
WHERE
    queue_id = $1
    AND user_id = $2
    AND state IN ('waiting', 'called', 'serving');

-- name: ListUserActiveTickets :many
SELECT
    t.*
FROM
    ticket t
    JOIN queue q ON q.id = t.queue_id
WHERE
    t.user_id = $1
    AND t.state IN ('waiting', 'called', 'serving')
    AND q.deleted_at IS NULL
ORDER BY
    t.joined_at DESC,
    t.id DESC
LIMIT
    200;

-- name: GetUserTicketByRef :one
SELECT
    *
FROM
    ticket
WHERE
    user_id = $1
    AND substring(
        token_hash
        FROM
            1 FOR 16
    ) = sqlc.arg (ref)::bytea;

-- name: LockQueueByUserTicketRef :one
SELECT
    q.*
FROM
    queue q
    JOIN ticket t ON t.queue_id = q.id
WHERE
    t.user_id = $1
    AND substring(
        t.token_hash
        FROM
            1 FOR 16
    ) = sqlc.arg (ref)::bytea
FOR UPDATE OF
    q;

-- name: LockUserTicketByRef :one
SELECT
    *
FROM
    ticket
WHERE
    user_id = $1
    AND substring(
        token_hash
        FROM
            1 FOR 16
    ) = sqlc.arg (ref)::bytea
FOR UPDATE;

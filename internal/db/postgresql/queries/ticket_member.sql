-- name: HasQueuePermission :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            queue_member m
            JOIN role_permission rp ON rp.role = m.role
            AND rp.permission = sqlc.arg (permission)
        WHERE
            m.queue_id = sqlc.arg (queue_id)
            AND m.user_id = sqlc.arg (user_id)
    );

-- name: ListActiveTickets :many
SELECT
    *
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND state IN ('waiting', 'called')
    AND (
        NOT sqlc.arg (has_cursor)::boolean
        OR (
            (state = 'waiting')::integer,
            COALESCE(called_at, 'epoch'::timestamptz),
            CASE
                WHEN state = 'waiting' THEN order_key
                ELSE 0
            END,
            id
        ) > (
            sqlc.arg (after_group)::integer,
            sqlc.arg (after_called_at)::timestamptz,
            sqlc.arg (after_order_key)::bigint,
            sqlc.arg (after_id)::bigint
        )
    )
ORDER BY
    (state = 'waiting')::integer,
    COALESCE(called_at, 'epoch'::timestamptz),
    CASE
        WHEN state = 'waiting' THEN order_key
        ELSE 0
    END,
    id
LIMIT
    sqlc.arg (row_limit);

-- name: ListEndedTickets :many
SELECT
    *
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND ended_at IS NOT NULL
    AND (
        NOT sqlc.arg (has_cursor)::boolean
        OR (ended_at, id) < (
            sqlc.arg (after_ended_at)::timestamptz,
            sqlc.arg (after_id)::bigint
        )
    )
ORDER BY
    ended_at DESC,
    id DESC
LIMIT
    sqlc.arg (row_limit);

-- name: GetTicketInQueue :one
SELECT
    *
FROM
    ticket
WHERE
    id = $1
    AND queue_id = $2;

-- name: LockFirstWaiting :one
SELECT
    *
FROM
    ticket
WHERE
    queue_id = $1
    AND state = 'waiting'
ORDER BY
    order_key
LIMIT
    1
FOR UPDATE;

-- name: LockTicketInQueue :one
SELECT
    *
FROM
    ticket
WHERE
    id = $1
    AND queue_id = $2
FOR UPDATE;

-- name: CallTicket :one
UPDATE ticket
SET
    state = 'called',
    called_at = now()
WHERE
    id = $1
RETURNING
    *;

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
    AND state IN ('waiting', 'called', 'serving')
    AND (
        NOT sqlc.arg (has_cursor)::boolean
        OR (
            CASE state
                WHEN 'serving' THEN -1
                WHEN 'called' THEN 0
                ELSE 1
            END,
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
    CASE state
        WHEN 'serving' THEN -1
        WHEN 'called' THEN 0
        ELSE 1
    END,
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

-- name: StartServingTicket :one
UPDATE ticket
SET
    state = 'serving',
    service_started_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: OtherServingTicket :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            ticket
        WHERE
            queue_id = $1
            AND state = 'serving'
            AND id <> $2
    );

-- name: NeighbourOrderKeys :many
SELECT
    order_key
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND state = 'waiting'
    AND id <> sqlc.arg (ticket_id)
ORDER BY
    order_key
OFFSET
    sqlc.arg (skip)
LIMIT
    2;

-- name: MoveTicketBack :one
UPDATE ticket
SET
    state = 'waiting',
    called_at = NULL,
    service_started_at = NULL,
    order_key = $2
WHERE
    id = $1
RETURNING
    *;

-- name: RenumberWaitingNegative :exec
UPDATE ticket
SET
    order_key = - order_key
WHERE
    queue_id = $1
    AND state = 'waiting';

-- name: RenumberWaiting :exec
UPDATE ticket t
SET
    order_key = r.rank * 1024
FROM
    (
        SELECT
            w.id,
            row_number() OVER (
                ORDER BY
                    w.order_key DESC
            ) AS rank
        FROM
            ticket w
        WHERE
            w.queue_id = $1
            AND w.state = 'waiting'
    ) r
WHERE
    t.id = r.id;

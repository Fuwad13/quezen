-- name: GetQueueBySlug :one
SELECT
    *
FROM
    queue
WHERE
    slug = $1;

-- name: LockQueueForJoin :one
SELECT
    *
FROM
    queue
WHERE
    id = $1
FOR UPDATE;

-- name: CountActiveTickets :one
SELECT
    (
        count(*) FILTER (
            WHERE
                state = 'waiting'
        )
    )::integer AS waiting,
    count(*)::integer AS active
FROM
    ticket
WHERE
    queue_id = $1
    AND state IN ('waiting', 'called', 'serving');

-- name: MaxWaitingOrderKey :one
SELECT
    COALESCE(max(order_key), 0)::bigint
FROM
    ticket
WHERE
    queue_id = $1
    AND state = 'waiting';

-- name: TakeTicketNumber :one
UPDATE queue
SET
    next_number = next_number + 1,
    version = version + 1,
    updated_at = now()
WHERE
    id = $1
    AND deleted_at IS NULL
RETURNING
    *;

-- name: InsertTicket :one
INSERT INTO
    ticket (
        queue_id,
        number_epoch,
        number,
        display_name,
        token_hash,
        order_key,
        user_id,
        added_by,
        phone,
        token_key
    )
VALUES
    (
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        sqlc.narg (user_id),
        sqlc.narg (added_by),
        sqlc.narg (phone),
        sqlc.narg (token_key)
    )
RETURNING
    *;

-- name: GetTicketByTokenHash :one
SELECT
    *
FROM
    ticket
WHERE
    token_hash = $1;

-- name: CountWaitingAhead :one
SELECT
    count(*)::integer
FROM
    ticket
WHERE
    queue_id = $1
    AND state = 'waiting'
    AND order_key < $2;

-- name: ListEstimatorEvents :many
SELECT
    e.type,
    e.at,
    COALESCE((e.payload ->> 'counter_id')::bigint, 0)::bigint AS counter_id,
    t.joined_at
FROM
    queue_event e
    LEFT JOIN ticket t ON t.id = e.ticket_id
WHERE
    e.queue_id = $1
    AND e.type IN (
        'ticket_called',
        'queue_paused',
        'queue_resumed',
        'counter_closed'
    )
    AND e.version >= (
        SELECT
            min(recent.version)
        FROM
            (
                SELECT
                    c.version
                FROM
                    queue_event c
                WHERE
                    c.queue_id = $1
                    AND c.type = 'ticket_called'
                ORDER BY
                    c.at DESC
                LIMIT
                    sqlc.arg (calls)::integer
            ) AS recent
    )
ORDER BY
    e.version;

-- name: OldestWaitingJoin :one
SELECT
    COALESCE(min(joined_at), 'epoch'::timestamptz)::timestamptz
FROM
    ticket
WHERE
    queue_id = $1
    AND state = 'waiting';

-- name: GetQueue :one
SELECT
    *
FROM
    queue
WHERE
    id = $1;

-- name: LockQueueByTokenHash :one
SELECT
    q.*
FROM
    queue q
    JOIN ticket t ON t.queue_id = q.id
WHERE
    t.token_hash = $1
FOR UPDATE OF
    q;

-- name: LockTicketByTokenHash :one
SELECT
    *
FROM
    ticket
WHERE
    token_hash = $1
FOR UPDATE;

-- name: EndTicket :one
UPDATE ticket
SET
    state = $2,
    ended_at = now(),
    ended_by = $3
WHERE
    id = $1
RETURNING
    *;

-- name: SetTicketNotifications :one
UPDATE ticket
SET
    notifications_on = $2
WHERE
    id = $1
RETURNING
    *;

-- name: ListRailNumbers :many
(
    SELECT
        c.state,
        c.number,
        c.order_key
    FROM
        ticket c
    WHERE
        c.queue_id = sqlc.arg (queue_id)
        AND c.state = 'called'
    ORDER BY
        c.called_at DESC,
        c.id DESC
    LIMIT
        1
)
UNION ALL
(
    SELECT
        s.state,
        s.number,
        row_number() OVER (
            ORDER BY
                s.service_started_at,
                s.id
        ) AS order_key
    FROM
        ticket s
    WHERE
        s.queue_id = sqlc.arg (queue_id)
        AND s.state = 'serving'
)
UNION ALL
(
    SELECT
        w.state,
        w.number,
        w.order_key
    FROM
        ticket w
    WHERE
        w.queue_id = sqlc.arg (queue_id)
        AND w.state = 'waiting'
    ORDER BY
        w.order_key,
        w.id
    LIMIT
        sqlc.arg (front_limit)
)
ORDER BY
    state,
    order_key;

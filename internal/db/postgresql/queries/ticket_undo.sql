-- name: GetQueueEvent :one
SELECT
    *
FROM
    queue_event
WHERE
    queue_id = $1
    AND version = $2;

-- name: ListUndoableEvents :many
SELECT
    *
FROM
    queue_event
WHERE
    queue_id = sqlc.arg (queue_id)
    AND type IN (
        'ticket_serving_started',
        'ticket_served',
        'ticket_skipped',
        'ticket_removed',
        'ticket_moved_back'
    )
    AND at >= sqlc.arg (since)
ORDER BY
    version DESC;

-- name: NextEventBlockingUndo :one
SELECT
    type
FROM
    queue_event
WHERE
    queue_id = $1
    AND (
        ticket_id = $2
        OR type = 'numbering_reset'
    )
    AND version > $3
    AND type <> 'delivery_status_changed'
ORDER BY
    version
LIMIT
    1;

-- name: RestoreTicket :one
UPDATE ticket
SET
    state = $2,
    order_key = $3,
    called_at = $4,
    service_started_at = $5,
    counter_id = $6,
    ended_at = NULL,
    ended_by = NULL
WHERE
    id = $1
RETURNING
    *;

-- name: WaitingKeyAround :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            ticket AS a
        WHERE
            a.queue_id = $1
            AND a.state = 'waiting'
            AND a.id <> $2
            AND a.order_key = $3
    ) AS taken,
    COALESCE(
        (
            SELECT
                max(b.order_key)
            FROM
                ticket AS b
            WHERE
                b.queue_id = $1
                AND b.state = 'waiting'
                AND b.id <> $2
                AND b.order_key < $3
        ),
        0
    )::bigint AS previous;

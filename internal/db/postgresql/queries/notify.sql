-- name: GetPlanEvent :one
SELECT
    id,
    type,
    ticket_id,
    payload
FROM
    queue_event
WHERE
    queue_id = $1
    AND version = $2;

-- name: GetJoinedEventID :one
SELECT
    id
FROM
    queue_event
WHERE
    ticket_id = $1
    AND type = 'ticket_joined'
ORDER BY
    version
LIMIT
    1;

-- name: GetPlanTicket :one
SELECT
    id,
    state,
    called_at
FROM
    ticket
WHERE
    id = $1;

-- name: ListWaitingTicketIDs :many
SELECT
    id
FROM
    ticket
WHERE
    queue_id = $1
    AND state = 'waiting'
ORDER BY
    order_key;

-- name: ListCancelledNowTicketIDs :many
SELECT
    id
FROM
    ticket
WHERE
    queue_id = $1
    AND state = 'cancelled'
    AND ended_at = now()
ORDER BY
    id;

-- name: InsertNotificationJobs :execrows
INSERT INTO
    notification_job (
        ticket_id,
        event_id,
        trigger,
        channel,
        params,
        idem_key,
        run_at
    )
SELECT
    t.id,
    sqlc.arg (event_id)::bigint,
    sqlc.arg (trigger)::text,
    'web_push',
    sqlc.arg (params)::jsonb,
    t.id::text || ':' || sqlc.arg (trigger)::text || ':' || sqlc.arg (discriminator)::text || ':web_push',
    now() + (
        sqlc.arg (delay_seconds)::integer * interval '1 second'
    )
FROM
    ticket t
WHERE
    t.id = ANY (sqlc.arg (ticket_ids)::bigint[])
    AND sqlc.arg (web_push)::boolean
    AND t.notifications_on
    AND EXISTS (
        SELECT
            1
        FROM
            push_subscription ps
        WHERE
            ps.ticket_id = t.id
    )
    AND NOT EXISTS (
        SELECT
            1
        FROM
            channel_setting cs
        WHERE
            cs.queue_id = t.queue_id
            AND cs.channel = 'web_push'
            AND NOT cs.enabled
    )
ON CONFLICT (idem_key) DO NOTHING;

-- name: SetNearFrontQuietly :exec
UPDATE ticket t
SET
    near_front_armed = (
        SELECT
            count(*)
        FROM
            ticket a
        WHERE
            a.queue_id = t.queue_id
            AND a.state = 'waiting'
            AND a.order_key < t.order_key
    ) > q.near_front_threshold
FROM
    queue q
WHERE
    t.id = $1
    AND t.state = 'waiting'
    AND q.id = t.queue_id;

-- name: ArmNearFront :many
WITH
    ranked AS (
        SELECT
            t.id,
            t.near_front_armed,
            (
                row_number() OVER (
                    ORDER BY
                        t.order_key
                ) - 1
            )::integer AS people_ahead,
            q.near_front_threshold
        FROM
            ticket t
            JOIN queue q ON q.id = t.queue_id
        WHERE
            t.queue_id = $1
            AND t.state = 'waiting'
    ),
    rearmed AS (
        UPDATE ticket t
        SET
            near_front_armed = true
        FROM
            ranked r
        WHERE
            t.id = r.id
            AND NOT r.near_front_armed
            AND r.people_ahead > r.near_front_threshold
        RETURNING
            t.id
    )
UPDATE ticket t
SET
    near_front_armed = false,
    near_front_crossings = t.near_front_crossings + 1
FROM
    ranked r
WHERE
    t.id = r.id
    AND r.near_front_armed
    AND r.people_ahead <= r.near_front_threshold
RETURNING
    t.id,
    t.near_front_crossings,
    r.people_ahead;

-- name: CancelPendingTicketJobs :execrows
UPDATE notification_job
SET
    status = 'cancelled',
    finished_at = now()
WHERE
    event_id = (
        SELECT
            e.id
        FROM
            queue_event e
        WHERE
            e.queue_id = sqlc.arg (queue_id)
            AND e.version = sqlc.arg (undone_version)
    )
    AND notification_job.ticket_id = sqlc.arg (ticket_id)
    AND status = 'pending';

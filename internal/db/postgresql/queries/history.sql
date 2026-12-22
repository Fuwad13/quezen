-- name: ListHistory :many
SELECT
    t.id,
    t.number,
    t.display_name,
    t.phone,
    t.state,
    t.joined_at,
    t.first_called_at,
    t.service_started_at,
    t.ended_at,
    t.counter_id,
    c.position AS counter_position,
    c.name AS counter_name,
    t.ended_by,
    u.display_name AS ended_by_name
FROM
    ticket t
    LEFT JOIN counter c ON c.id = t.counter_id
    LEFT JOIN app_user u ON u.id = t.ended_by
WHERE
    t.queue_id = sqlc.arg (queue_id)
    AND t.ended_at >= sqlc.arg (from_at)
    AND t.ended_at < sqlc.arg (to_at)
    AND (
        sqlc.narg (outcome)::text IS NULL
        OR t.state = sqlc.narg (outcome)
    )
    AND (
        sqlc.narg (counter_id)::bigint IS NULL
        OR t.counter_id = sqlc.narg (counter_id)
    )
    AND (
        sqlc.narg (before_at)::timestamptz IS NULL
        OR (t.ended_at, t.id) < (
            sqlc.narg (before_at),
            sqlc.narg (before_id)::bigint
        )
    )
ORDER BY
    t.ended_at DESC,
    t.id DESC
LIMIT
    sqlc.arg (row_limit);

-- name: GetHistoryTicket :one
SELECT
    t.id,
    t.number,
    t.display_name,
    t.phone,
    t.state,
    t.joined_at,
    t.first_called_at,
    t.service_started_at,
    t.ended_at,
    t.counter_id,
    c.position AS counter_position,
    c.name AS counter_name,
    t.ended_by,
    u.display_name AS ended_by_name
FROM
    ticket t
    LEFT JOIN counter c ON c.id = t.counter_id
    LEFT JOIN app_user u ON u.id = t.ended_by
WHERE
    t.id = sqlc.arg (id)
    AND t.queue_id = sqlc.arg (queue_id);

-- name: ListTicketTimeline :many
SELECT
    e.version,
    e.type,
    e.at,
    e.actor_type,
    e.actor_user_id,
    u.display_name AS actor_name,
    c.id AS counter_id,
    c.position AS counter_position,
    c.name AS counter_name
FROM
    queue_event e
    LEFT JOIN app_user u ON u.id = e.actor_user_id
    LEFT JOIN counter c ON e.type = 'ticket_called'
    AND c.id = (e.payload ->> 'counter_id')::bigint
WHERE
    e.queue_id = sqlc.arg (queue_id)
    AND e.ticket_id = sqlc.arg (ticket_id)
ORDER BY
    e.version;

-- name: HistoryOutcomes :many
SELECT
    (
        t.ended_at AT TIME ZONE sqlc.arg (time_zone)::text
    )::date AS day,
    t.counter_id,
    t.state,
    count(*)::integer AS tickets,
    count(t.first_called_at)::integer AS waits,
    coalesce(
        sum(
            extract(
                epoch
                FROM
                    t.first_called_at - t.joined_at
            )
        ),
        0
    )::float8 AS wait_total,
    coalesce(
        max(
            extract(
                epoch
                FROM
                    t.first_called_at - t.joined_at
            )
        ),
        0
    )::float8 AS wait_max,
    count(t.service_started_at)::integer AS services,
    coalesce(
        sum(
            extract(
                epoch
                FROM
                    t.ended_at - t.service_started_at
            )
        ),
        0
    )::float8 AS service_total
FROM
    ticket t
WHERE
    t.queue_id = sqlc.arg (queue_id)
    AND t.ended_at >= sqlc.arg (from_at)
    AND t.ended_at < sqlc.arg (to_at)
GROUP BY
    1,
    2,
    3;

-- name: HistoryJoins :many
SELECT
    (joined_at AT TIME ZONE sqlc.arg (time_zone)::text)::date AS day,
    count(*)::integer AS tickets
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND joined_at >= sqlc.arg (from_at)
    AND joined_at < sqlc.arg (to_at)
GROUP BY
    1;

-- name: HistoryStepJoins :many
SELECT
    date_bin('15 minutes', joined_at, to_timestamp(0))::timestamptz AS step,
    count(*)::integer AS tickets
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND joined_at >= sqlc.arg (from_at)
    AND joined_at < sqlc.arg (to_at)
GROUP BY
    1;

-- name: HistoryStepEnds :many
SELECT
    date_bin('15 minutes', ended_at, to_timestamp(0))::timestamptz AS step,
    (
        count(*) FILTER (
            WHERE
                state = 'served'
        )
    )::integer AS served,
    (
        count(*) FILTER (
            WHERE
                state = 'left'
                AND first_called_at IS NULL
        )
    )::integer AS left_uncalled
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND ended_at >= sqlc.arg (from_at)
    AND ended_at < sqlc.arg (to_at)
GROUP BY
    1;

-- name: HistoryStepCalls :many
SELECT
    date_bin('15 minutes', first_called_at, to_timestamp(0))::timestamptz AS step,
    count(*)::integer AS calls,
    sum(
        extract(
            epoch
            FROM
                first_called_at - joined_at
        )
    )::float8 AS wait_total,
    coalesce(
        max(service_started_at) FILTER (
            WHERE
                service_started_at < sqlc.arg (to_at)
        ),
        max(first_called_at)
    )::timestamptz AS last_at
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND first_called_at >= sqlc.arg (from_at)
    AND first_called_at < sqlc.arg (to_at)
    AND (
        first_called_at AT TIME ZONE sqlc.arg (time_zone)::text
    )::date = ANY (sqlc.arg (days)::date[])
GROUP BY
    1;

-- name: ListHistoryCounters :many
SELECT
    id,
    position,
    name
FROM
    counter
WHERE
    queue_id = $1
ORDER BY
    position,
    id;

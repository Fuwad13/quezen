-- name: CountDashboardTickets :one
SELECT
    (
        count(*) FILTER (
            WHERE
                state = 'waiting'
        )
    )::integer AS waiting,
    (
        count(*) FILTER (
            WHERE
                state = 'called'
        )
    )::integer AS called,
    (
        count(*) FILTER (
            WHERE
                state = 'serving'
        )
    )::integer AS serving,
    (
        count(*) FILTER (
            WHERE
                state = 'served'
                AND ended_at >= sqlc.arg (served_since)::timestamptz
        )
    )::integer AS served_today
FROM
    ticket
WHERE
    queue_id = sqlc.arg (queue_id)
    AND (
        state IN ('waiting', 'called', 'serving')
        OR ended_at >= sqlc.arg (served_since)::timestamptz
    );

-- name: NotifyQueueChanged :exec
SELECT
    pg_notify (
        'queue_changed',
        sqlc.arg (queue_id)::bigint || ':' || sqlc.arg (version)::bigint
    );

-- name: ListStreamTickets :many
SELECT
    *
FROM
    ticket
WHERE
    queue_id = $1
    AND state IN ('waiting', 'called', 'serving')
ORDER BY
    order_key,
    id;

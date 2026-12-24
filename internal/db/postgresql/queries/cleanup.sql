-- name: DeleteOldIdempotencyRecords :execrows
DELETE FROM idempotency_record
WHERE
    id IN (
        SELECT
            id
        FROM
            idempotency_record
        WHERE
            created_at < now() - interval '24 hours'
        ORDER BY
            created_at
        LIMIT
            sqlc.arg (batch)::integer
        FOR UPDATE
            SKIP LOCKED
    );

-- name: DeleteExpiredAuthSessions :execrows
DELETE FROM auth_session
WHERE
    id IN (
        SELECT
            id
        FROM
            auth_session
        WHERE
            expires_at < now()
        ORDER BY
            expires_at
        LIMIT
            sqlc.arg (batch)::integer
        FOR UPDATE
            SKIP LOCKED
    );

-- name: DeleteOldPushSubscriptions :execrows
DELETE FROM push_subscription
WHERE
    id IN (
        SELECT
            s.id
        FROM
            push_subscription s
            JOIN ticket t ON t.id = s.ticket_id
        WHERE
            t.ended_at < now() - interval '7 days'
        LIMIT
            sqlc.arg (batch)::integer
        FOR UPDATE OF
            s SKIP LOCKED
    );

-- name: ListPurgeableQueues :many
SELECT
    id
FROM
    queue
WHERE
    deleted_at < now() - sqlc.arg (retention_days)::integer * interval '1 day'
ORDER BY
    deleted_at;

-- name: PurgeQueue :execrows
DELETE FROM queue
WHERE
    id = sqlc.arg (id)
    AND deleted_at < now() - sqlc.arg (retention_days)::integer * interval '1 day';

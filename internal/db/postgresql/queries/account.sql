-- name: LockAccountQueues :many
SELECT
    q.id
FROM
    queue q
WHERE
    q.id IN (
        SELECT
            m.queue_id
        FROM
            queue_member m
        WHERE
            m.user_id = $1
    )
ORDER BY
    q.id
FOR UPDATE;

-- name: LockAccount :one
SELECT
    email,
    status
FROM
    app_user
WHERE
    id = $1
FOR UPDATE;

-- name: ListAccountQueues :many
SELECT
    q.id,
    q.name,
    q.version,
    m.role,
    (q.deleted_at IS NOT NULL)::boolean AS deleted
FROM
    queue_member m
    JOIN queue q ON q.id = m.queue_id
WHERE
    m.user_id = $1
ORDER BY
    q.id;

-- name: DeleteQueueAnswers :exec
DELETE FROM idempotency_record r
WHERE
    r.scope IN (
        SELECT
            prefix || q.id
        FROM
            unnest(sqlc.arg (queue_ids)::bigint[]) AS q (id)
            CROSS JOIN unnest(ARRAY['join:', 'walkin:']) AS prefix
    )
    OR (
        r.scope IN (
            SELECT
                'user:' || m.user_id
            FROM
                queue_member m
            WHERE
                m.queue_id = ANY (sqlc.arg (queue_ids)::bigint[])
            UNION
            SELECT
                'user:' || e.actor_user_id
            FROM
                queue_event e
            WHERE
                e.queue_id = ANY (sqlc.arg (queue_ids)::bigint[])
                AND e.actor_user_id IS NOT NULL
        )
        AND (
            EXISTS (
                SELECT
                    1
                FROM
                    ticket t
                WHERE
                    t.id = (r.response_body #>> '{ticket,id}')::bigint
                    AND t.queue_id = ANY (sqlc.arg (queue_ids)::bigint[])
            )
            OR EXISTS (
                SELECT
                    1
                FROM
                    counter c
                WHERE
                    c.id = (r.response_body #>> '{counters,0,id}')::bigint
                    AND c.queue_id = ANY (sqlc.arg (queue_ids)::bigint[])
            )
        )
    );

-- name: DeleteAccountAnswers :exec
DELETE FROM idempotency_record
WHERE
    scope = 'user:' || sqlc.arg (user_id)::uuid;

-- name: DeleteQueues :exec
DELETE FROM queue
WHERE
    id = ANY (sqlc.arg (queue_ids)::bigint[]);

-- name: DeleteAnsweredInvitations :exec
DELETE FROM queue_invitation
WHERE
    lower(email) = lower(sqlc.arg (email))
    AND status <> 'pending';

-- name: DeleteAccount :execrows
DELETE FROM app_user
WHERE
    id = $1;

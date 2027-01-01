-- name: SetLockTimeout :exec
SET
    LOCAL lock_timeout = '2s';

-- name: LockUserForUpdate :one
SELECT
    id
FROM
    app_user
WHERE
    id = $1
FOR UPDATE;

-- name: CountHostedQueues :one
SELECT
    count(*)
FROM
    queue_member m
    JOIN queue q ON q.id = m.queue_id
WHERE
    m.user_id = $1
    AND m.role = 'host'
    AND q.deleted_at IS NULL;

-- name: CreateQueue :one
INSERT INTO
    queue (
        slug,
        name,
        description,
        cap,
        near_front_threshold,
        default_service_min,
        time_zone,
        number_prefix,
        number_digits,
        public_names,
        version,
        created_by,
        phone_country,
        tv_view,
        wait_display,
        join_access
    )
VALUES
    (
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7,
        $8,
        $9,
        $10,
        1,
        $11,
        $12,
        $13,
        $14,
        $15
    )
RETURNING
    *;

-- name: AddQueueMember :exec
INSERT INTO
    queue_member (queue_id, user_id, role, added_by)
VALUES
    ($1, $2, $3, $4);

-- name: InsertQueueEvent :exec
INSERT INTO
    queue_event (
        queue_id,
        version,
        type,
        actor_type,
        actor_user_id,
        ticket_id,
        payload
    )
VALUES
    (
        sqlc.arg (queue_id),
        sqlc.arg (version),
        sqlc.arg (type),
        sqlc.arg (actor_type),
        sqlc.narg (actor_user_id),
        sqlc.narg (ticket_id),
        sqlc.arg (payload)
    );

-- name: BumpQueueVersion :one
UPDATE queue
SET
    version = version + 1,
    updated_at = now()
WHERE
    id = $1
    AND deleted_at IS NULL
RETURNING
    *;

-- name: LockQueueWithPermission :one
SELECT
    q.*
FROM
    queue q
    JOIN queue_member m ON m.queue_id = q.id
    AND m.user_id = sqlc.arg (user_id)
    JOIN role_permission rp ON rp.role = m.role
    AND rp.permission = sqlc.arg (permission)
WHERE
    q.id = sqlc.arg (queue_id)
    AND q.deleted_at IS NULL
FOR UPDATE OF
    q;

-- name: GetQueueWithPermission :one
SELECT
    q.*
FROM
    queue q
    JOIN queue_member m ON m.queue_id = q.id
    AND m.user_id = sqlc.arg (user_id)
    JOIN role_permission rp ON rp.role = m.role
    AND rp.permission = sqlc.arg (permission)
WHERE
    q.id = sqlc.arg (queue_id)
    AND q.deleted_at IS NULL;

-- name: GetMemberRole :one
SELECT
    m.role
FROM
    queue_member m
    JOIN queue q ON q.id = m.queue_id
WHERE
    m.queue_id = $1
    AND m.user_id = $2
    AND q.deleted_at IS NULL;

-- name: ListRolePermissions :many
SELECT
    permission
FROM
    role_permission
WHERE
    role = $1
ORDER BY
    permission;

-- name: UpdateQueueSettings :one
UPDATE queue
SET
    name = $2,
    description = $3,
    cap = $4,
    near_front_threshold = $5,
    default_service_min = $6,
    time_zone = $7,
    number_prefix = $8,
    number_digits = $9,
    public_names = $10,
    phone_country = $11,
    tv_view = $12,
    wait_display = $13,
    join_access = $14,
    version = version + 1,
    updated_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: SetQueueState :one
UPDATE queue
SET
    state = $2,
    version = version + 1,
    updated_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: ResetQueueNumbering :one
UPDATE queue
SET
    number_epoch = number_epoch + 1,
    next_number = 1,
    version = version + 1,
    updated_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: SoftDeleteQueue :one
UPDATE queue
SET
    state = 'closed',
    deleted_at = now(),
    version = version + 1,
    updated_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: CancelActiveTickets :execrows
UPDATE ticket
SET
    state = 'cancelled',
    ended_at = now()
WHERE
    queue_id = $1
    AND state IN ('waiting', 'called', 'serving');

-- name: ListMyQueues :many
SELECT
    q.id,
    q.slug,
    q.name,
    q.state,
    q.version,
    m.role,
    (
        SELECT
            count(*)
        FROM
            ticket t
        WHERE
            t.queue_id = q.id
            AND t.state IN ('waiting', 'called', 'serving')
    )::integer AS active_count
FROM
    queue_member m
    JOIN queue q ON q.id = m.queue_id
WHERE
    m.user_id = sqlc.arg (user_id)
    AND q.deleted_at IS NULL
    AND (
        sqlc.narg (before_id)::bigint IS NULL
        OR q.id < sqlc.narg (before_id)::bigint
    )
ORDER BY
    q.id DESC
LIMIT
    sqlc.arg (row_limit);

-- name: LockIdempotencyKey :exec
SELECT
    pg_advisory_xact_lock(hashtextextended (sqlc.arg (lock_key)::text, 0));

-- name: GetIdempotencyRecord :one
SELECT
    request_hash,
    response_status,
    response_body
FROM
    idempotency_record
WHERE
    scope = $1
    AND key = $2;

-- name: CreateIdempotencyRecord :exec
INSERT INTO
    idempotency_record (
        scope,
        key,
        request_hash,
        response_status,
        response_body
    )
VALUES
    ($1, $2, $3, $4, $5);

-- name: HasPlatformPermission :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            user_platform_role upr
            JOIN role_permission rp ON rp.role = upr.role
        WHERE
            upr.user_id = sqlc.arg (user_id)
            AND rp.permission = sqlc.arg (permission)
    );

-- name: ListUsersForAdmin :many
SELECT
    u.id,
    u.email,
    u.display_name,
    u.avatar_url,
    u.status,
    u.last_login_at,
    u.created_at,
    ARRAY(
        SELECT
            upr.role
        FROM
            user_platform_role upr
        WHERE
            upr.user_id = u.id
        ORDER BY
            upr.role
    )::text[] AS platform_roles
FROM
    app_user u
WHERE
    (
        sqlc.narg (email)::text IS NULL
        OR strpos(lower(u.email), lower(sqlc.narg (email)::text)) > 0
    )
    AND (
        sqlc.narg (status)::text IS NULL
        OR u.status = sqlc.narg (status)::text
    )
    AND (
        sqlc.narg (before_id)::uuid IS NULL
        OR u.id < sqlc.narg (before_id)::uuid
    )
ORDER BY
    u.id DESC
LIMIT
    sqlc.arg (row_limit);

-- name: ListHostedQueuesForAdmin :many
SELECT
    q.id,
    q.slug,
    q.name,
    q.state,
    q.version,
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
    m.user_id = $1
    AND m.role = 'host'
    AND q.deleted_at IS NULL
ORDER BY
    q.id DESC;

-- name: SetUserStatus :execrows
UPDATE app_user
SET
    status = sqlc.arg (status),
    updated_at = now()
WHERE
    id = sqlc.arg (id)
    AND status <> sqlc.arg (status);

-- name: InsertAdminAction :exec
INSERT INTO
    admin_action (
        action,
        actor_user_id,
        target_user_id,
        queue_id,
        reason,
        details
    )
VALUES
    (
        sqlc.arg (action),
        sqlc.narg (actor_user_id),
        sqlc.narg (target_user_id),
        sqlc.narg (queue_id),
        sqlc.narg (reason),
        sqlc.narg (details)
    );

-- name: GetLastUserAdminAction :one
SELECT
    actor_user_id,
    reason,
    at
FROM
    admin_action
WHERE
    target_user_id = sqlc.arg (user_id)
    AND action = sqlc.arg (action)
ORDER BY
    id DESC
LIMIT
    1;

-- name: GrantPlatformRole :execrows
INSERT INTO
    user_platform_role (user_id, role)
VALUES
    ($1, $2)
ON CONFLICT (user_id, role) DO NOTHING;

-- name: RevokePlatformRole :execrows
DELETE FROM user_platform_role
WHERE
    user_id = $1
    AND role = $2;

-- name: LockQueueWithPlatformPermission :one
SELECT
    q.*
FROM
    queue q
WHERE
    q.id = sqlc.arg (queue_id)
    AND q.deleted_at IS NULL
    AND EXISTS (
        SELECT
            1
        FROM
            user_platform_role upr
            JOIN role_permission rp ON rp.role = upr.role
        WHERE
            upr.user_id = sqlc.arg (user_id)
            AND rp.permission = sqlc.arg (permission)
    )
FOR UPDATE OF
    q;

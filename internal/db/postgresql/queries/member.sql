-- name: ListQueueMembers :many
SELECT
    m.user_id,
    u.display_name,
    u.email,
    u.avatar_url,
    m.role,
    m.created_at
FROM
    queue_member m
    JOIN app_user u ON u.id = m.user_id
WHERE
    m.queue_id = $1
ORDER BY
    (m.role = 'host') DESC,
    m.created_at,
    m.user_id;

-- name: GetQueueMember :one
SELECT
    m.user_id,
    u.display_name,
    u.email,
    u.avatar_url,
    m.role,
    m.created_at
FROM
    queue_member m
    JOIN app_user u ON u.id = m.user_id
WHERE
    m.queue_id = $1
    AND m.user_id = $2;

-- name: SetQueueMemberRole :exec
UPDATE queue_member
SET role = $3
WHERE
    queue_id = $1
    AND user_id = $2;

-- name: DeleteQueueMember :execrows
DELETE FROM queue_member
WHERE
    queue_id = $1
    AND user_id = $2;

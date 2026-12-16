-- name: ExpireLapsedInvitations :exec
UPDATE queue_invitation
SET
    status = 'expired',
    responded_at = expires_at
WHERE
    queue_id = $1
    AND status = 'pending'
    AND expires_at <= now();

-- name: CountInvitationQueueMembers :one
SELECT
    count(*)
FROM
    queue_member
WHERE
    queue_id = $1;

-- name: CountPendingInvitations :one
SELECT
    count(*)
FROM
    queue_invitation
WHERE
    queue_id = $1
    AND status = 'pending'
    AND expires_at > now();

-- name: InvitationEmailIsMember :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            queue_member m
            JOIN app_user u ON u.id = m.user_id
        WHERE
            m.queue_id = sqlc.arg (queue_id)
            AND lower(u.email) = lower(sqlc.arg (email))
    );

-- name: InvitationEmailIsPending :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            queue_invitation
        WHERE
            queue_id = sqlc.arg (queue_id)
            AND lower(email) = lower(sqlc.arg (email))
            AND status = 'pending'
            AND expires_at > now()
    );

-- name: InsertInvitation :one
INSERT INTO
    queue_invitation (queue_id, email, role, invited_by, expires_at)
VALUES
    (
        sqlc.arg (queue_id),
        sqlc.arg (email),
        sqlc.arg (role),
        sqlc.arg (invited_by),
        now() + make_interval(secs => sqlc.arg (ttl_seconds)::double precision)
    )
RETURNING
    id,
    email,
    role,
    status,
    created_at,
    expires_at;

-- name: ListQueueInvitations :many
SELECT
    id,
    email,
    role,
    (
        CASE
            WHEN expires_at <= now() THEN 'expired'
            ELSE 'pending'
        END
    )::text AS status,
    created_at,
    expires_at
FROM
    queue_invitation
WHERE
    queue_id = $1
    AND status = 'pending'
ORDER BY
    created_at DESC,
    id DESC;

-- name: RevokeInvitation :execrows
UPDATE queue_invitation
SET
    status = 'revoked',
    responded_at = now()
WHERE
    id = $1
    AND queue_id = $2
    AND status = 'pending';

-- name: InvitationExistsInQueue :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            queue_invitation
        WHERE
            id = $1
            AND queue_id = $2
    );

-- name: ListMyInvitations :many
SELECT
    i.id,
    q.name AS queue_name,
    i.role,
    inviter.display_name AS invited_by_name,
    i.created_at,
    i.expires_at
FROM
    queue_invitation i
    JOIN queue q ON q.id = i.queue_id
    AND q.deleted_at IS NULL
    JOIN app_user me ON me.id = sqlc.arg (user_id)
    AND lower(me.email) = lower(i.email)
    LEFT JOIN app_user inviter ON inviter.id = i.invited_by
WHERE
    i.status = 'pending'
    AND i.expires_at > now()
ORDER BY
    i.created_at DESC,
    i.id DESC;

-- name: LockMyInvitation :one
SELECT
    i.id,
    i.queue_id,
    i.role,
    i.status,
    i.invited_by,
    (i.expires_at <= now())::boolean AS lapsed,
    q.name AS queue_name
FROM
    queue_invitation i
    JOIN queue q ON q.id = i.queue_id
    AND q.deleted_at IS NULL
    JOIN app_user me ON me.id = sqlc.arg (user_id)
    AND lower(me.email) = lower(i.email)
WHERE
    i.id = sqlc.arg (id)
FOR UPDATE OF
    q,
    i;

-- name: LockMyInvitationForDecline :one
SELECT
    i.id,
    i.status,
    (i.expires_at <= now())::boolean AS lapsed
FROM
    queue_invitation i
    JOIN queue q ON q.id = i.queue_id
    AND q.deleted_at IS NULL
    JOIN app_user me ON me.id = sqlc.arg (user_id)
    AND lower(me.email) = lower(i.email)
WHERE
    i.id = sqlc.arg (id)
FOR UPDATE OF
    i;

-- name: AcceptInvitation :exec
UPDATE queue_invitation
SET
    status = 'accepted',
    accepted_by = $2,
    responded_at = now()
WHERE
    id = $1
    AND status = 'pending';

-- name: DeclineInvitation :exec
UPDATE queue_invitation
SET
    status = 'declined',
    responded_at = now()
WHERE
    id = $1
    AND status = 'pending';

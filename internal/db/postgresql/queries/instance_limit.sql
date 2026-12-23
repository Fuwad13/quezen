-- name: GetInstanceLimits :one
SELECT
    queues_per_host,
    active_tickets_per_queue,
    updated_by,
    updated_at
FROM
    instance_limit;

-- name: LockInstanceLimits :one
SELECT
    queues_per_host,
    active_tickets_per_queue,
    updated_by,
    updated_at
FROM
    instance_limit
FOR UPDATE;

-- name: SetInstanceLimits :one
UPDATE instance_limit
SET
    queues_per_host = $1,
    active_tickets_per_queue = $2,
    updated_by = $3,
    updated_at = now()
RETURNING
    queues_per_host,
    active_tickets_per_queue,
    updated_by,
    updated_at;

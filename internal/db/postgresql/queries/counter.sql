-- name: CreateCounters :exec
INSERT INTO
    counter (queue_id, position, name)
SELECT
    sqlc.arg (queue_id),
    p,
    'Counter ' || p
FROM
    generate_series(
        sqlc.arg (from_position)::integer,
        sqlc.arg (to_position)::integer
    ) AS p;

-- name: AddCounter :one
INSERT INTO
    counter (queue_id, position, name)
VALUES
    ($1, $2, $3)
RETURNING
    *;

-- name: ListCounters :many
SELECT
    *
FROM
    counter
WHERE
    queue_id = $1
    AND removed_at IS NULL
ORDER BY
    position;

-- name: CountCounters :one
SELECT
    count(*)::integer AS active,
    (
        count(*) FILTER (
            WHERE
                c.state = 'open'
        )
    )::integer AS open,
    (
        count(*) FILTER (
            WHERE
                c.state = 'open'
                AND EXISTS (
                    SELECT
                        1
                    FROM
                        counter_member m
                    WHERE
                        m.counter_id = c.id
                )
        )
    )::integer AS staffed
FROM
    counter c
WHERE
    c.queue_id = $1
    AND c.removed_at IS NULL;

-- name: GetCounter :one
SELECT
    *
FROM
    counter
WHERE
    id = $1
    AND queue_id = $2
    AND removed_at IS NULL;

-- name: RenameCounter :one
UPDATE counter
SET
    name = $2,
    updated_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: SetCounterState :one
UPDATE counter
SET
    state = $2,
    updated_at = now()
WHERE
    id = $1
RETURNING
    *;

-- name: RemoveCounter :exec
UPDATE counter
SET
    removed_at = now(),
    updated_at = now()
WHERE
    id = $1;

-- name: SetCounterPosition :exec
UPDATE counter
SET
    position = $2,
    updated_at = now()
WHERE
    id = $1;

-- name: UnassignCounterMembers :exec
DELETE FROM counter_member
WHERE
    counter_id = $1;

-- name: CountBusyCountersFrom :one
SELECT
    count(*)::integer
FROM
    ticket t
    JOIN counter c ON c.id = t.counter_id
WHERE
    c.queue_id = sqlc.arg (queue_id)
    AND c.removed_at IS NULL
    AND c.position > sqlc.arg (keep)::integer
    AND t.state IN ('called', 'serving');

-- name: UnassignCountersFrom :exec
DELETE FROM counter_member m USING counter c
WHERE
    c.id = m.counter_id
    AND c.queue_id = sqlc.arg (queue_id)
    AND c.removed_at IS NULL
    AND c.position > sqlc.arg (keep)::integer;

-- name: RemoveCountersFrom :exec
UPDATE counter
SET
    removed_at = now(),
    updated_at = now()
WHERE
    queue_id = sqlc.arg (queue_id)
    AND removed_at IS NULL
    AND position > sqlc.arg (keep)::integer;

-- name: ListCounterMembers :many
SELECT
    m.counter_id,
    m.user_id,
    u.display_name
FROM
    counter_member m
    JOIN app_user u ON u.id = m.user_id
WHERE
    m.queue_id = $1
ORDER BY
    m.assigned_at,
    m.user_id;

-- name: GetMemberCounter :one
SELECT
    counter_id
FROM
    counter_member
WHERE
    queue_id = $1
    AND user_id = $2;

-- name: AssignCounterMember :exec
INSERT INTO
    counter_member (queue_id, user_id, counter_id, assigned_by)
VALUES
    ($1, $2, $3, $4)
ON CONFLICT (queue_id, user_id) DO UPDATE
SET
    counter_id = excluded.counter_id,
    assigned_by = excluded.assigned_by,
    assigned_at = now();

-- name: UnassignCounterMember :execrows
DELETE FROM counter_member
WHERE
    queue_id = $1
    AND user_id = $2;

-- name: ListCounterTickets :many
SELECT
    id,
    counter_id,
    state,
    number,
    display_name,
    called_at,
    service_started_at
FROM
    ticket
WHERE
    queue_id = $1
    AND state IN ('called', 'serving')
ORDER BY
    called_at,
    id;

-- name: OtherServingAtCounter :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            ticket
        WHERE
            counter_id = $1
            AND state = 'serving'
            AND id <> $2
    );

-- name: CounterHasUnfinishedTicket :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            ticket
        WHERE
            counter_id = $1
            AND state IN ('called', 'serving')
    );

-- name: CountCounterMembers :one
SELECT
    count(*)::integer
FROM
    counter_member
WHERE
    counter_id = $1;

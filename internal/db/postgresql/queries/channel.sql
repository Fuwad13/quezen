-- name: ListChannelSettings :many
SELECT
    channel,
    enabled,
    health
FROM
    channel_setting
WHERE
    queue_id = $1
ORDER BY
    channel;

-- name: GetChannelSetting :one
SELECT
    enabled,
    health
FROM
    channel_setting
WHERE
    queue_id = $1
    AND channel = $2;

-- name: UpsertWebPushSetting :one
INSERT INTO
    channel_setting (
        queue_id,
        channel,
        enabled,
        updated_by,
        updated_at
    )
VALUES
    (
        sqlc.arg (queue_id),
        'web_push',
        sqlc.arg (enabled),
        sqlc.arg (updated_by),
        now()
    )
ON CONFLICT ON CONSTRAINT channel_setting_queue_channel_key DO UPDATE
SET
    enabled = EXCLUDED.enabled,
    updated_by = EXCLUDED.updated_by,
    updated_at = now()
RETURNING
    enabled,
    health;

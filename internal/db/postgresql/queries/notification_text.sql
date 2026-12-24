-- name: ListNotificationTexts :many
SELECT
    message,
    title,
    body
FROM
    notification_text
WHERE
    queue_id = $1;

-- name: GetNotificationText :one
SELECT
    title,
    body
FROM
    notification_text
WHERE
    queue_id = $1
    AND message = $2;

-- name: UpsertNotificationText :exec
INSERT INTO
    notification_text (queue_id, message, title, body)
VALUES
    ($1, $2, $3, $4)
ON CONFLICT ON CONSTRAINT notification_text_queue_message_key DO UPDATE
SET
    title = EXCLUDED.title,
    body = EXCLUDED.body,
    updated_at = now();

-- name: DeleteNotificationText :exec
DELETE FROM notification_text
WHERE
    queue_id = $1
    AND message = $2;

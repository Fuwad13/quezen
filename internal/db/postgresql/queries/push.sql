-- name: CountPushSubscriptions :one
SELECT
    count(*)
FROM
    push_subscription
WHERE
    ticket_id = $1;

-- name: PushSubscriptionExists :one
SELECT
    EXISTS (
        SELECT
            1
        FROM
            push_subscription
        WHERE
            ticket_id = $1
            AND endpoint = $2
    );

-- name: UpsertPushSubscription :one
INSERT INTO
    push_subscription (ticket_id, endpoint, p256dh, auth)
VALUES
    ($1, $2, $3, $4)
ON CONFLICT ON CONSTRAINT push_subscription_ticket_endpoint_key DO UPDATE
SET
    p256dh = EXCLUDED.p256dh,
    auth = EXCLUDED.auth
RETURNING
    id,
    (xmax = 0)::boolean AS created;

-- name: DeletePushSubscription :execrows
DELETE FROM push_subscription
WHERE
    id = $1
    AND ticket_id = $2;

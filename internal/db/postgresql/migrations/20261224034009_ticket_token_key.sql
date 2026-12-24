-- +goose Up
ALTER TABLE ticket
ADD COLUMN token_key uuid;

UPDATE ticket t
SET
    token_key = r.key
FROM
    idempotency_record r
WHERE
    r.created_at = t.joined_at
    AND r.scope IN ('join:' || t.queue_id, 'walkin:' || t.queue_id);

-- +goose Down
ALTER TABLE ticket
DROP COLUMN token_key;

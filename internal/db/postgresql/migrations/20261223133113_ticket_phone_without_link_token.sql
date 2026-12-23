-- +goose Up
ALTER TABLE ticket
DROP CONSTRAINT ticket_link_token_with_phone,
ADD CONSTRAINT ticket_link_token_with_phone CHECK (
    link_token_hash IS NULL
    OR phone IS NOT NULL
);

-- +goose Down
UPDATE ticket
SET
    link_token_hash = sha256(token_hash)
WHERE
    phone IS NOT NULL
    AND link_token_hash IS NULL;

ALTER TABLE ticket
DROP CONSTRAINT ticket_link_token_with_phone,
ADD CONSTRAINT ticket_link_token_with_phone CHECK ((link_token_hash IS NULL) = (phone IS NULL));

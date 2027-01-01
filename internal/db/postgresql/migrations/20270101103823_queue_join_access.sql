-- +goose Up
ALTER TABLE queue
ADD COLUMN join_access text NOT NULL DEFAULT 'anyone',
ADD CONSTRAINT queue_join_access_valid CHECK (join_access IN ('anyone', 'signed_in'));

-- +goose Down
ALTER TABLE queue
DROP CONSTRAINT queue_join_access_valid,
DROP COLUMN join_access;

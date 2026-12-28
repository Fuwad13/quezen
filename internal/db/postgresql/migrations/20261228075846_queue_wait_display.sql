-- +goose Up
ALTER TABLE queue
ADD COLUMN wait_display text NOT NULL DEFAULT 'range',
ADD CONSTRAINT queue_wait_display_valid CHECK (wait_display IN ('range', 'single'));

-- +goose Down
ALTER TABLE queue
DROP CONSTRAINT queue_wait_display_valid,
DROP COLUMN wait_display;

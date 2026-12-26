-- +goose Up
ALTER TABLE queue
ADD COLUMN tv_view text NOT NULL DEFAULT 'counters',
ADD CONSTRAINT queue_tv_view_valid CHECK (tv_view IN ('counters', 'list'));

-- +goose Down
ALTER TABLE queue
DROP CONSTRAINT queue_tv_view_valid,
DROP COLUMN tv_view;

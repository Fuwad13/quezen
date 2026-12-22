-- +goose Up
CREATE INDEX ticket_first_called_idx ON ticket (queue_id, first_called_at)
WHERE
    first_called_at IS NOT NULL;

-- +goose Down
DROP INDEX ticket_first_called_idx;

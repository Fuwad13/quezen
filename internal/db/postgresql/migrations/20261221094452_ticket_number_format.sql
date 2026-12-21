-- +goose Up
ALTER TABLE queue
ADD COLUMN number_prefix text NOT NULL DEFAULT '',
ADD COLUMN number_digits smallint NOT NULL DEFAULT 1,
ADD CONSTRAINT queue_number_prefix_format CHECK (number_prefix ~ '^[A-Z0-9]{0,3}$'),
ADD CONSTRAINT queue_number_digits_range CHECK (number_digits BETWEEN 1 AND 5);

-- +goose Down
ALTER TABLE queue
DROP CONSTRAINT queue_number_digits_range,
DROP CONSTRAINT queue_number_prefix_format,
DROP COLUMN number_digits,
DROP COLUMN number_prefix;

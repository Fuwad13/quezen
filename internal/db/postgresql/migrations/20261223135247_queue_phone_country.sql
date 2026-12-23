-- +goose Up
ALTER TABLE queue
ADD COLUMN phone_country text,
ADD CONSTRAINT queue_phone_country_format CHECK (
    phone_country IS NULL
    OR phone_country ~ '^[A-Z]{2}$'
);

-- +goose Down
ALTER TABLE queue
DROP CONSTRAINT queue_phone_country_format,
DROP COLUMN phone_country;

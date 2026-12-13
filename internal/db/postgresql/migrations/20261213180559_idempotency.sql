-- +goose Up
CREATE TABLE idempotency_record (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope text NOT NULL,
    key uuid NOT NULL,
    request_hash bytea NOT NULL,
    response_status integer NOT NULL,
    response_body jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT idempotency_record_scope_key_key UNIQUE (scope, key),
    CONSTRAINT idempotency_record_scope_len CHECK (char_length(scope) BETWEEN 1 AND 100),
    CONSTRAINT idempotency_record_request_hash_len CHECK (octet_length(request_hash) = 32),
    CONSTRAINT idempotency_record_status_range CHECK (response_status BETWEEN 200 AND 599)
);

CREATE INDEX idempotency_record_created_idx ON idempotency_record (created_at);

-- +goose Down
DROP TABLE idempotency_record;

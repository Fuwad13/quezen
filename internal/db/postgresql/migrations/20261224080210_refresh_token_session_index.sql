-- +goose Up
CREATE INDEX refresh_token_session_idx ON refresh_token (session_id);

-- +goose Down
DROP INDEX refresh_token_session_idx;

-- +goose Up
DROP INDEX notification_job_event_idx;

CREATE INDEX notification_job_event_idx ON notification_job (event_id);

-- +goose Down
DROP INDEX notification_job_event_idx;

CREATE INDEX notification_job_event_idx ON notification_job (event_id)
WHERE
    status = 'pending';

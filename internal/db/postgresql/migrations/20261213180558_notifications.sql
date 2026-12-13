-- +goose Up
CREATE TABLE notification_job (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ticket_id bigint NOT NULL REFERENCES ticket (id) ON DELETE CASCADE,
    event_id bigint NOT NULL REFERENCES queue_event (id) ON DELETE CASCADE,
    trigger text NOT NULL,
    channel text NOT NULL,
    params jsonb NOT NULL DEFAULT '{}'::jsonb,
    idem_key text NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 4,
    run_at timestamptz NOT NULL DEFAULT now(),
    lease_until timestamptz,
    last_error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CONSTRAINT notification_job_idem_key UNIQUE (idem_key),
    CONSTRAINT notification_job_trigger_valid CHECK (
        trigger IN (
            'joined',
            'near_front',
            'called',
            'queue_status',
            'ended'
        )
    ),
    CONSTRAINT notification_job_channel_valid CHECK (channel IN ('web_push', 'sms')),
    CONSTRAINT notification_job_status_valid CHECK (
        status IN (
            'pending',
            'running',
            'sent',
            'failed',
            'cancelled',
            'stale'
        )
    ),
    CONSTRAINT notification_job_params_object CHECK (jsonb_typeof(params) = 'object'),
    CONSTRAINT notification_job_attempts_range CHECK (attempts BETWEEN 0 AND max_attempts),
    CONSTRAINT notification_job_lease_iff_running CHECK ((status = 'running') = (lease_until IS NOT NULL)),
    CONSTRAINT notification_job_finished_iff_done CHECK (
        (finished_at IS NOT NULL) = (
            status IN ('sent', 'failed', 'cancelled', 'stale')
        )
    )
);

CREATE INDEX notification_job_due_idx ON notification_job (run_at)
WHERE
    status = 'pending';

CREATE INDEX notification_job_lease_idx ON notification_job (lease_until)
WHERE
    status = 'running';

CREATE INDEX notification_job_event_idx ON notification_job (event_id)
WHERE
    status = 'pending';

CREATE INDEX notification_job_ticket_idx ON notification_job (ticket_id);

CREATE TABLE notification_attempt (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id bigint NOT NULL REFERENCES notification_job (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    outcome text NOT NULL,
    error_code text,
    provider_status integer,
    at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT notification_attempt_job_attempt_key UNIQUE (job_id, attempt),
    CONSTRAINT notification_attempt_outcome_valid CHECK (
        outcome IN (
            'delivered',
            'transient',
            'permanent',
            'credentials_rejected'
        )
    ),
    CONSTRAINT notification_attempt_error_code_len CHECK (
        error_code IS NULL
        OR char_length(error_code) <= 64
    )
);

-- +goose Down
DROP TABLE notification_attempt;

DROP TABLE notification_job;

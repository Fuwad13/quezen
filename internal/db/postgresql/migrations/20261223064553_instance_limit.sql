-- +goose Up
CREATE TABLE instance_limit (
    id boolean PRIMARY KEY DEFAULT true,
    queues_per_host integer NOT NULL DEFAULT 10,
    active_tickets_per_queue integer NOT NULL DEFAULT 500,
    updated_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT instance_limit_one_row CHECK (id),
    CONSTRAINT instance_limit_queues_per_host_min CHECK (queues_per_host >= 1),
    CONSTRAINT instance_limit_active_tickets_min CHECK (active_tickets_per_queue >= 1)
);

INSERT INTO
    instance_limit
DEFAULT VALUES;

ALTER TABLE admin_action
ADD COLUMN details jsonb,
ADD CONSTRAINT admin_action_details_object CHECK (
    details IS NULL
    OR jsonb_typeof(details) = 'object'
),
DROP CONSTRAINT admin_action_action_valid,
ADD CONSTRAINT admin_action_action_valid CHECK (
    action IN (
        'user_disabled',
        'user_enabled',
        'admin_granted',
        'admin_revoked',
        'queue_closed',
        'limits_changed'
    )
);

-- +goose Down
DELETE FROM admin_action
WHERE
    action = 'limits_changed';

ALTER TABLE admin_action
DROP CONSTRAINT admin_action_action_valid,
DROP COLUMN details,
ADD CONSTRAINT admin_action_action_valid CHECK (
    action IN (
        'user_disabled',
        'user_enabled',
        'admin_granted',
        'admin_revoked',
        'queue_closed'
    )
);

DROP TABLE instance_limit;

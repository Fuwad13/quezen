-- +goose Up
CREATE TABLE rate_limit (
    name text NOT NULL,
    scope text NOT NULL,
    max_count integer,
    mode text,
    updated_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT rate_limit_pkey PRIMARY KEY (name, scope),
    CONSTRAINT rate_limit_name_valid CHECK (
        name IN (
            'requests',
            'join_queue',
            'join_total',
            'sign_up',
            'streams'
        )
    ),
    CONSTRAINT rate_limit_scope_valid CHECK (scope IN ('ip', 'user')),
    CONSTRAINT rate_limit_max_count_range CHECK (max_count BETWEEN 1 AND 1000000),
    CONSTRAINT rate_limit_mode_valid CHECK (mode IN ('off', 'report', 'enforce')),
    CONSTRAINT rate_limit_not_empty CHECK (
        max_count IS NOT NULL
        OR mode IS NOT NULL
    )
);

CREATE INDEX rate_limit_updated_by_idx ON rate_limit (updated_by)
WHERE
    updated_by IS NOT NULL;

ALTER TABLE admin_action
DROP CONSTRAINT admin_action_action_valid,
ADD CONSTRAINT admin_action_action_valid CHECK (
    action IN (
        'user_disabled',
        'user_enabled',
        'admin_granted',
        'admin_revoked',
        'queue_closed',
        'limits_changed',
        'rate_limits_changed'
    )
);

-- +goose Down
DELETE FROM admin_action
WHERE
    action = 'rate_limits_changed';

ALTER TABLE admin_action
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

DROP TABLE rate_limit;

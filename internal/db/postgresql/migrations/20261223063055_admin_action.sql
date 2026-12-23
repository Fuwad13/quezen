-- +goose Up
CREATE TABLE admin_action (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    action text NOT NULL,
    actor_user_id uuid REFERENCES app_user (id) ON DELETE SET NULL,
    target_user_id uuid REFERENCES app_user (id) ON DELETE SET NULL,
    queue_id bigint REFERENCES queue (id) ON DELETE SET NULL,
    reason text,
    at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT admin_action_action_valid CHECK (
        action IN (
            'user_disabled',
            'user_enabled',
            'admin_granted',
            'admin_revoked',
            'queue_closed'
        )
    ),
    CONSTRAINT admin_action_reason_len CHECK (
        reason IS NULL
        OR char_length(reason) BETWEEN 1 AND 500
    )
);

CREATE INDEX admin_action_target_user_idx ON admin_action (target_user_id, id)
WHERE
    target_user_id IS NOT NULL;

CREATE INDEX admin_action_actor_idx ON admin_action (actor_user_id)
WHERE
    actor_user_id IS NOT NULL;

CREATE INDEX admin_action_queue_idx ON admin_action (queue_id)
WHERE
    queue_id IS NOT NULL;

-- +goose Down
DROP TABLE admin_action;

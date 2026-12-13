-- +goose Up
CREATE TABLE queue_event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    version bigint NOT NULL,
    type text NOT NULL,
    actor_type text NOT NULL,
    actor_user_id uuid REFERENCES app_user (id) ON DELETE SET NULL,
    ticket_id bigint REFERENCES ticket (id) ON DELETE CASCADE,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT queue_event_queue_version_key UNIQUE (queue_id, version),
    CONSTRAINT queue_event_version_min CHECK (version >= 1),
    CONSTRAINT queue_event_actor_type_valid CHECK (actor_type IN ('user', 'joiner', 'system')),
    CONSTRAINT queue_event_actor_user CHECK (
        actor_type = 'user'
        OR actor_user_id IS NULL
    ),
    CONSTRAINT queue_event_payload_object CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT queue_event_type_valid CHECK (
        type IN (
            'queue_created',
            'queue_updated',
            'queue_paused',
            'queue_resumed',
            'queue_closed',
            'queue_reopened',
            'queue_deleted',
            'numbering_reset',
            'channel_updated',
            'member_added',
            'member_role_changed',
            'member_removed',
            'ticket_joined',
            'ticket_called',
            'ticket_served',
            'ticket_skipped',
            'ticket_moved_back',
            'ticket_removed',
            'ticket_left',
            'ticket_cancelled',
            'ticket_notifications_changed',
            'action_undone',
            'delivery_status_changed'
        )
    )
);

CREATE INDEX queue_event_estimator_idx ON queue_event (queue_id, at)
WHERE
    type IN ('ticket_called', 'queue_paused', 'queue_resumed');

CREATE INDEX queue_event_ticket_idx ON queue_event (ticket_id, version)
WHERE
    ticket_id IS NOT NULL;

CREATE INDEX queue_event_actor_idx ON queue_event (actor_user_id)
WHERE
    actor_user_id IS NOT NULL;

CREATE INDEX queue_event_at_idx ON queue_event (at);

-- +goose Down
DROP TABLE queue_event;

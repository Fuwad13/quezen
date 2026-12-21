-- +goose Up
ALTER TABLE ticket
DROP CONSTRAINT ticket_state_valid;

ALTER TABLE ticket
ADD CONSTRAINT ticket_state_valid CHECK (
    state IN (
        'waiting',
        'called',
        'serving',
        'served',
        'no_show',
        'left',
        'removed',
        'cancelled'
    )
);

ALTER TABLE ticket
ADD COLUMN service_started_at timestamptz,
ADD CONSTRAINT ticket_serving_started_set CHECK (
    state <> 'serving'
    OR service_started_at IS NOT NULL
);

DROP INDEX ticket_active_idx;

DROP INDEX ticket_user_active_key;

CREATE INDEX ticket_active_idx ON ticket (queue_id, state, order_key)
WHERE
    state IN ('waiting', 'called', 'serving');

CREATE UNIQUE INDEX ticket_user_active_key ON ticket (user_id, queue_id)
WHERE
    user_id IS NOT NULL
    AND state IN ('waiting', 'called', 'serving');

ALTER TABLE queue_event
DROP CONSTRAINT queue_event_type_valid;

ALTER TABLE queue_event
ADD CONSTRAINT queue_event_type_valid CHECK (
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
        'ticket_serving_started',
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
);

-- +goose Down
UPDATE ticket
SET
    state = 'called'
WHERE
    state = 'serving';

DELETE FROM queue_event
WHERE
    type = 'ticket_serving_started';

ALTER TABLE queue_event
DROP CONSTRAINT queue_event_type_valid;

ALTER TABLE queue_event
ADD CONSTRAINT queue_event_type_valid CHECK (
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
);

DROP INDEX ticket_active_idx;

DROP INDEX ticket_user_active_key;

CREATE INDEX ticket_active_idx ON ticket (queue_id, state, order_key)
WHERE
    state IN ('waiting', 'called');

CREATE UNIQUE INDEX ticket_user_active_key ON ticket (user_id, queue_id)
WHERE
    user_id IS NOT NULL
    AND state IN ('waiting', 'called');

ALTER TABLE ticket
DROP CONSTRAINT ticket_serving_started_set,
DROP COLUMN service_started_at;

ALTER TABLE ticket
DROP CONSTRAINT ticket_state_valid;

ALTER TABLE ticket
ADD CONSTRAINT ticket_state_valid CHECK (
    state IN (
        'waiting',
        'called',
        'served',
        'no_show',
        'left',
        'removed',
        'cancelled'
    )
);

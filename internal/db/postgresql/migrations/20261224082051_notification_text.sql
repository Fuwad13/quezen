-- +goose Up
CREATE TABLE notification_text (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    message text NOT NULL,
    title text NOT NULL,
    body text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT notification_text_queue_message_key UNIQUE (queue_id, message),
    CONSTRAINT notification_text_message_valid CHECK (
        message IN (
            'joined',
            'near_front',
            'called',
            'queue_paused',
            'queue_resumed',
            'ticket_skipped',
            'ticket_removed',
            'queue_closed',
            'queue_deleted'
        )
    ),
    CONSTRAINT notification_text_title_len CHECK (char_length(title) BETWEEN 1 AND 80),
    CONSTRAINT notification_text_body_len CHECK (char_length(body) BETWEEN 1 AND 200)
);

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
        'delivery_status_changed',
        'counters_changed',
        'counter_member_assigned',
        'counter_opened',
        'counter_closed',
        'notification_text_changed'
    )
);

-- +goose Down
DELETE FROM queue_event
WHERE
    type = 'notification_text_changed';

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
        'delivery_status_changed',
        'counters_changed',
        'counter_member_assigned',
        'counter_opened',
        'counter_closed'
    )
);

DROP TABLE notification_text;

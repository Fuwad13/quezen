-- +goose Up
CREATE TABLE counter (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    position integer NOT NULL,
    name text NOT NULL,
    state text NOT NULL DEFAULT 'open',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    removed_at timestamptz,
    CONSTRAINT counter_position_range CHECK (position BETWEEN 1 AND 5),
    CONSTRAINT counter_name_len CHECK (char_length(name) BETWEEN 1 AND 24),
    CONSTRAINT counter_state_valid CHECK (state IN ('open', 'closed')),
    CONSTRAINT counter_id_queue_key UNIQUE (id, queue_id)
);

CREATE UNIQUE INDEX counter_queue_position_key ON counter (queue_id, position)
WHERE
    removed_at IS NULL;

CREATE TABLE counter_member (
    queue_id bigint NOT NULL,
    user_id uuid NOT NULL,
    counter_id bigint NOT NULL,
    assigned_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    assigned_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_id, user_id),
    CONSTRAINT counter_member_member_fk FOREIGN KEY (queue_id, user_id) REFERENCES queue_member (queue_id, user_id) ON DELETE CASCADE,
    CONSTRAINT counter_member_counter_fk FOREIGN KEY (counter_id, queue_id) REFERENCES counter (id, queue_id) ON DELETE CASCADE
);

CREATE INDEX counter_member_counter_idx ON counter_member (counter_id);

ALTER TABLE ticket
ADD COLUMN counter_id bigint,
ADD CONSTRAINT ticket_counter_fk FOREIGN KEY (counter_id, queue_id) REFERENCES counter (id, queue_id);

CREATE INDEX ticket_counter_active_idx ON ticket (counter_id, state)
WHERE
    state IN ('called', 'serving');

ALTER TABLE queue
ADD COLUMN public_names text NOT NULL DEFAULT 'none',
ADD CONSTRAINT queue_public_names_valid CHECK (public_names IN ('none', 'first_name'));

INSERT INTO
    counter (queue_id, position, name)
SELECT
    id,
    1,
    'Counter 1'
FROM
    queue;

UPDATE ticket t
SET
    counter_id = c.id
FROM
    counter c
WHERE
    c.queue_id = t.queue_id
    AND c.position = 1
    AND t.state IN ('called', 'serving');

ALTER TABLE ticket
ADD CONSTRAINT ticket_active_has_counter CHECK (
    state NOT IN ('called', 'serving')
    OR counter_id IS NOT NULL
);

INSERT INTO
    permission (key, scope, description)
VALUES
    (
        'counter.manage',
        'queue',
        'Set the number of counters, rename them and put members on them.'
    ),
    (
        'ticket.operate_any_counter',
        'queue',
        'Call to and act on tickets at any counter.'
    );

INSERT INTO
    role_permission (role, permission, scope)
VALUES
    ('host', 'counter.manage', 'queue'),
    ('host', 'ticket.operate_any_counter', 'queue'),
    ('manager', 'counter.manage', 'queue'),
    ('manager', 'ticket.operate_any_counter', 'queue');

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

-- +goose Down
DELETE FROM queue_event
WHERE
    type IN (
        'counters_changed',
        'counter_member_assigned',
        'counter_opened',
        'counter_closed'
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
        'delivery_status_changed'
    )
);

DELETE FROM permission
WHERE
    key IN ('counter.manage', 'ticket.operate_any_counter');

ALTER TABLE queue
DROP CONSTRAINT queue_public_names_valid,
DROP COLUMN public_names;

ALTER TABLE ticket
DROP CONSTRAINT ticket_active_has_counter,
DROP CONSTRAINT ticket_counter_fk,
DROP COLUMN counter_id;

DROP TABLE counter_member;

DROP TABLE counter;

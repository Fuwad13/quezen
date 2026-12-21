-- +goose Up
ALTER TABLE ticket
ADD COLUMN first_called_at timestamptz,
ADD COLUMN ended_by uuid REFERENCES app_user (id) ON DELETE SET NULL;

UPDATE ticket t
SET
    first_called_at = coalesce(
        (
            SELECT
                min(e.at)
            FROM
                queue_event e
            WHERE
                e.ticket_id = t.id
                AND e.type = 'ticket_called'
        ),
        t.called_at
    )
WHERE
    t.called_at IS NOT NULL
    OR EXISTS (
        SELECT
            1
        FROM
            queue_event e
        WHERE
            e.ticket_id = t.id
            AND e.type = 'ticket_called'
    );

UPDATE ticket t
SET
    ended_by = (
        SELECT
            e.actor_user_id
        FROM
            queue_event e
        WHERE
            e.ticket_id = t.id
            AND e.type = CASE t.state
                WHEN 'served' THEN 'ticket_served'
                WHEN 'no_show' THEN 'ticket_skipped'
                ELSE 'ticket_removed'
            END
        ORDER BY
            e.version DESC
        LIMIT
            1
    )
WHERE
    t.state IN ('served', 'no_show', 'removed');

CREATE INDEX ticket_joined_idx ON ticket (queue_id, joined_at);

INSERT INTO
    permission (key, scope, description)
VALUES
    (
        'queue.view_history',
        'queue',
        'See finished tickets, day summaries and the CSV export.'
    );

INSERT INTO
    role_permission (role, permission, scope)
VALUES
    ('host', 'queue.view_history', 'queue'),
    ('manager', 'queue.view_history', 'queue');

-- +goose Down
DELETE FROM permission
WHERE
    key = 'queue.view_history';

DROP INDEX ticket_joined_idx;

ALTER TABLE ticket
DROP COLUMN ended_by,
DROP COLUMN first_called_at;

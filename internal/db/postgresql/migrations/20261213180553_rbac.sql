-- +goose Up
CREATE TABLE role (
    key text NOT NULL PRIMARY KEY,
    scope text NOT NULL,
    name text NOT NULL,
    description text NOT NULL,
    CONSTRAINT role_key_format CHECK (key ~ '^[a-z][a-z_]{1,39}$'),
    CONSTRAINT role_scope_valid CHECK (scope IN ('platform', 'queue')),
    CONSTRAINT role_key_scope_key UNIQUE (key, scope)
);

CREATE TABLE permission (
    key text NOT NULL PRIMARY KEY,
    scope text NOT NULL,
    description text NOT NULL,
    CONSTRAINT permission_key_format CHECK (key ~ '^[a-z][a-z_]*\.[a-z][a-z_]*$'),
    CONSTRAINT permission_scope_valid CHECK (scope IN ('platform', 'queue')),
    CONSTRAINT permission_key_scope_key UNIQUE (key, scope)
);

CREATE TABLE role_permission (
    role text NOT NULL,
    permission text NOT NULL,
    scope text NOT NULL,
    PRIMARY KEY (role, permission),
    CONSTRAINT role_permission_role_fk FOREIGN KEY (role, scope) REFERENCES role (key, scope) ON DELETE CASCADE,
    CONSTRAINT role_permission_permission_fk FOREIGN KEY (permission, scope) REFERENCES permission (key, scope) ON DELETE CASCADE
);

CREATE INDEX role_permission_permission_idx ON role_permission (permission);

CREATE TABLE user_platform_role (
    user_id uuid NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
    role text NOT NULL,
    scope text NOT NULL DEFAULT 'platform',
    granted_at timestamptz NOT NULL DEFAULT now(),
    granted_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    PRIMARY KEY (user_id, role),
    CONSTRAINT user_platform_role_scope CHECK (scope = 'platform'),
    CONSTRAINT user_platform_role_role_fk FOREIGN KEY (role, scope) REFERENCES role (key, scope)
);

INSERT INTO
    role (key, scope, name, description)
VALUES
    (
        'admin',
        'platform',
        'Instance admin',
        'Runs this installation: limits, disabling accounts.'
    ),
    (
        'host',
        'queue',
        'Host',
        'Created the queue or received it. Full control, including deleting it and managing members.'
    ),
    (
        'manager',
        'queue',
        'Manager',
        'Runs the queue and its settings, but cannot delete it or change members.'
    ),
    (
        'staff',
        'queue',
        'Staff',
        'Serves the line: calls, serves, skips, moves back, removes, adds walk-ins.'
    );

INSERT INTO
    permission (key, scope, description)
VALUES
    (
        'instance.manage',
        'platform',
        'Change instance limits and disable or enable accounts.'
    ),
    (
        'queue.view',
        'queue',
        'Open the dashboard and see the line.'
    ),
    (
        'queue.update',
        'queue',
        'Edit settings; pause, resume, close, reopen; reset numbering.'
    ),
    ('queue.delete', 'queue', 'Delete the queue.'),
    (
        'queue.manage_members',
        'queue',
        'Invite, remove and change the role of members.'
    ),
    (
        'queue.manage_channels',
        'queue',
        'Turn notification channels on or off and set SMS credentials.'
    ),
    (
        'ticket.operate',
        'queue',
        'Call, serve, skip, move back, remove, undo, add walk-ins.'
    ),
    (
        'ticket.view_phone',
        'queue',
        'See full phone numbers when the queue shows them (NFR-PR-2).'
    );

INSERT INTO
    role_permission (role, permission, scope)
SELECT
    r,
    p,
    s
FROM
    (
        VALUES
            ('admin', 'instance.manage', 'platform'),
            ('host', 'queue.view', 'queue'),
            ('host', 'queue.update', 'queue'),
            ('host', 'queue.delete', 'queue'),
            ('host', 'queue.manage_members', 'queue'),
            ('host', 'queue.manage_channels', 'queue'),
            ('host', 'ticket.operate', 'queue'),
            ('host', 'ticket.view_phone', 'queue'),
            ('manager', 'queue.view', 'queue'),
            ('manager', 'queue.update', 'queue'),
            ('manager', 'queue.manage_channels', 'queue'),
            ('manager', 'ticket.operate', 'queue'),
            ('manager', 'ticket.view_phone', 'queue'),
            ('staff', 'queue.view', 'queue'),
            ('staff', 'ticket.operate', 'queue')
    ) AS v (r, p, s);

-- +goose Down
DROP TABLE user_platform_role;

DROP TABLE role_permission;

DROP TABLE permission;

DROP TABLE role;

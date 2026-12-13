-- +goose Up
CREATE TABLE queue (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    slug text NOT NULL,
    name text NOT NULL,
    description text,
    state text NOT NULL DEFAULT 'open',
    cap integer,
    near_front_threshold integer NOT NULL DEFAULT 3,
    default_service_min integer NOT NULL DEFAULT 5,
    time_zone text NOT NULL DEFAULT 'UTC',
    show_full_phone boolean NOT NULL DEFAULT false,
    number_epoch integer NOT NULL DEFAULT 1,
    next_number integer NOT NULL DEFAULT 1,
    version bigint NOT NULL DEFAULT 0,
    created_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CONSTRAINT queue_slug_key UNIQUE (slug),
    CONSTRAINT queue_slug_format CHECK (slug ~ '^[0-9A-Za-z]{12}$'),
    CONSTRAINT queue_name_len CHECK (char_length(name) BETWEEN 1 AND 80),
    CONSTRAINT queue_description_len CHECK (
        description IS NULL
        OR char_length(description) <= 500
    ),
    CONSTRAINT queue_state_valid CHECK (state IN ('open', 'paused', 'closed')),
    CONSTRAINT queue_cap_min CHECK (
        cap IS NULL
        OR cap >= 1
    ),
    CONSTRAINT queue_near_front_range CHECK (near_front_threshold BETWEEN 1 AND 20),
    CONSTRAINT queue_default_service_range CHECK (default_service_min BETWEEN 1 AND 240),
    CONSTRAINT queue_time_zone_len CHECK (char_length(time_zone) BETWEEN 1 AND 64),
    CONSTRAINT queue_number_epoch_min CHECK (number_epoch >= 1),
    CONSTRAINT queue_next_number_min CHECK (next_number >= 1),
    CONSTRAINT queue_version_min CHECK (version >= 0),
    CONSTRAINT queue_deleted_is_closed CHECK (
        deleted_at IS NULL
        OR state = 'closed'
    )
);

CREATE INDEX queue_deleted_idx ON queue (deleted_at)
WHERE
    deleted_at IS NOT NULL;

CREATE TABLE queue_member (
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES app_user (id) ON DELETE RESTRICT,
    role text NOT NULL,
    scope text NOT NULL DEFAULT 'queue',
    added_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_id, user_id),
    CONSTRAINT queue_member_scope CHECK (scope = 'queue'),
    CONSTRAINT queue_member_role_fk FOREIGN KEY (role, scope) REFERENCES role (key, scope)
);

CREATE UNIQUE INDEX queue_member_one_host ON queue_member (queue_id)
WHERE
    role = 'host';

CREATE INDEX queue_member_user_idx ON queue_member (user_id, role);

CREATE TABLE queue_invitation (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    email text NOT NULL,
    role text NOT NULL,
    scope text NOT NULL DEFAULT 'queue',
    status text NOT NULL DEFAULT 'pending',
    invited_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    accepted_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    responded_at timestamptz,
    CONSTRAINT queue_invitation_email_len CHECK (char_length(email) BETWEEN 3 AND 320),
    CONSTRAINT queue_invitation_scope CHECK (scope = 'queue'),
    CONSTRAINT queue_invitation_not_host CHECK (role <> 'host'),
    CONSTRAINT queue_invitation_role_fk FOREIGN KEY (role, scope) REFERENCES role (key, scope),
    CONSTRAINT queue_invitation_status_valid CHECK (
        status IN (
            'pending',
            'accepted',
            'declined',
            'revoked',
            'expired'
        )
    ),
    CONSTRAINT queue_invitation_expiry CHECK (expires_at > created_at),
    CONSTRAINT queue_invitation_responded CHECK ((status = 'pending') = (responded_at IS NULL)),
    CONSTRAINT queue_invitation_accepted_by CHECK (
        accepted_by IS NULL
        OR status = 'accepted'
    )
);

CREATE UNIQUE INDEX queue_invitation_one_pending ON queue_invitation (queue_id, lower(email))
WHERE
    status = 'pending';

CREATE INDEX queue_invitation_email_pending_idx ON queue_invitation (lower(email))
WHERE
    status = 'pending';

-- +goose Down
DROP TABLE queue_invitation;

DROP TABLE queue_member;

DROP TABLE queue;

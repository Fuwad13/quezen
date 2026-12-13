-- +goose Up
CREATE TABLE ticket (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    number_epoch integer NOT NULL,
    number integer NOT NULL,
    display_name text NOT NULL,
    phone text,
    token_hash bytea NOT NULL,
    link_token_hash bytea,
    state text NOT NULL DEFAULT 'waiting',
    order_key bigint NOT NULL,
    near_front_armed boolean NOT NULL DEFAULT true,
    near_front_crossings integer NOT NULL DEFAULT 0,
    notifications_on boolean NOT NULL DEFAULT true,
    sms_sent integer NOT NULL DEFAULT 0,
    last_delivery_status text,
    last_delivery_at timestamptz,
    added_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    user_id uuid REFERENCES app_user (id) ON DELETE SET NULL,
    joined_at timestamptz NOT NULL DEFAULT now(),
    called_at timestamptz,
    ended_at timestamptz,
    CONSTRAINT ticket_number_key UNIQUE (queue_id, number_epoch, number),
    CONSTRAINT ticket_token_hash_key UNIQUE (token_hash),
    CONSTRAINT ticket_token_hash_len CHECK (octet_length(token_hash) = 32),
    CONSTRAINT ticket_link_token_hash_key UNIQUE (link_token_hash),
    CONSTRAINT ticket_link_token_hash_len CHECK (
        link_token_hash IS NULL
        OR octet_length(link_token_hash) = 32
    ),
    CONSTRAINT ticket_link_token_with_phone CHECK ((link_token_hash IS NULL) = (phone IS NULL)),
    CONSTRAINT ticket_number_min CHECK (number >= 1),
    CONSTRAINT ticket_state_valid CHECK (
        state IN (
            'waiting',
            'called',
            'served',
            'no_show',
            'left',
            'removed',
            'cancelled'
        )
    ),
    CONSTRAINT ticket_display_name_len CHECK (char_length(display_name) BETWEEN 1 AND 40),
    CONSTRAINT ticket_phone_e164 CHECK (
        phone IS NULL
        OR phone ~ '^\+[1-9][0-9]{6,14}$'
    ),
    CONSTRAINT ticket_called_at_set CHECK (
        state <> 'called'
        OR called_at IS NOT NULL
    ),
    CONSTRAINT ticket_ended_at_iff_final CHECK (
        (ended_at IS NOT NULL) = (
            state IN (
                'served',
                'no_show',
                'left',
                'removed',
                'cancelled'
            )
        )
    ),
    CONSTRAINT ticket_crossings_min CHECK (near_front_crossings >= 0),
    CONSTRAINT ticket_sms_sent_range CHECK (sms_sent BETWEEN 0 AND 5),
    CONSTRAINT ticket_delivery_status_valid CHECK (
        last_delivery_status IS NULL
        OR last_delivery_status IN ('sent', 'failed')
    ),
    CONSTRAINT ticket_delivery_pair CHECK (
        (last_delivery_status IS NULL) = (last_delivery_at IS NULL)
    )
);

CREATE UNIQUE INDEX ticket_waiting_order_key ON ticket (queue_id, order_key)
WHERE
    state = 'waiting';

CREATE INDEX ticket_active_idx ON ticket (queue_id, state, order_key)
WHERE
    state IN ('waiting', 'called');

CREATE UNIQUE INDEX ticket_user_active_key ON ticket (user_id, queue_id)
WHERE
    user_id IS NOT NULL
    AND state IN ('waiting', 'called');

CREATE INDEX ticket_user_idx ON ticket (user_id)
WHERE
    user_id IS NOT NULL;

CREATE INDEX ticket_ended_idx ON ticket (queue_id, ended_at)
WHERE
    ended_at IS NOT NULL;

-- +goose Down
DROP TABLE ticket;

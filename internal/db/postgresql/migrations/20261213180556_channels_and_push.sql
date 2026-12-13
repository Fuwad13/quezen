-- +goose Up
CREATE TABLE channel_setting (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue_id bigint NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    channel text NOT NULL,
    enabled boolean NOT NULL,
    provider text,
    config jsonb NOT NULL DEFAULT '{}'::jsonb,
    credentials_enc bytea,
    credentials_key integer,
    verified_at timestamptz,
    health text NOT NULL DEFAULT 'ok',
    updated_by uuid REFERENCES app_user (id) ON DELETE SET NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT channel_setting_queue_channel_key UNIQUE (queue_id, channel),
    CONSTRAINT channel_setting_channel_valid CHECK (channel IN ('web_push', 'sms')),
    CONSTRAINT channel_setting_health_valid CHECK (health IN ('ok', 'credentials_rejected')),
    CONSTRAINT channel_setting_config_object CHECK (jsonb_typeof(config) = 'object'),
    CONSTRAINT channel_setting_credentials_pair CHECK (
        (credentials_enc IS NULL) = (credentials_key IS NULL)
    ),
    CONSTRAINT channel_setting_sms_ready CHECK (
        channel <> 'sms'
        OR NOT enabled
        OR (
            provider IS NOT NULL
            AND credentials_enc IS NOT NULL
            AND verified_at IS NOT NULL
        )
    ),
    CONSTRAINT channel_setting_push_no_secrets CHECK (
        channel <> 'web_push'
        OR credentials_enc IS NULL
    )
);

CREATE TABLE push_subscription (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ticket_id bigint NOT NULL REFERENCES ticket (id) ON DELETE CASCADE,
    endpoint text NOT NULL,
    p256dh bytea NOT NULL,
    auth bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT push_subscription_ticket_endpoint_key UNIQUE (ticket_id, endpoint),
    CONSTRAINT push_subscription_endpoint_https CHECK (
        endpoint ~ '^https://'
        AND char_length(endpoint) <= 2048
    ),
    CONSTRAINT push_subscription_p256dh_len CHECK (octet_length(p256dh) = 65),
    CONSTRAINT push_subscription_auth_len CHECK (octet_length(auth) = 16)
);

-- +goose Down
DROP TABLE push_subscription;

DROP TABLE channel_setting;

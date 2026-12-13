-- +goose Up
CREATE TABLE app_user (
    id uuid PRIMARY KEY,
    email text NOT NULL,
    display_name text NOT NULL,
    avatar_url text,
    status text NOT NULL DEFAULT 'active',
    last_login_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT app_user_email_len CHECK (char_length(email) BETWEEN 3 AND 320),
    CONSTRAINT app_user_display_name_len CHECK (char_length(display_name) BETWEEN 3 AND 80),
    CONSTRAINT app_user_avatar_url_https CHECK (
        avatar_url IS NULL
        OR (
            avatar_url ~ '^https://'
            AND char_length(avatar_url) <= 2048
        )
    ),
    CONSTRAINT app_user_status_valid CHECK (status IN ('active', 'disabled'))
);

CREATE UNIQUE INDEX app_user_email_key ON app_user (lower(email));

CREATE TABLE user_identity (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
    provider text NOT NULL,
    provider_subject text NOT NULL,
    provider_email text,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT user_identity_provider_valid CHECK (provider IN ('google')),
    CONSTRAINT user_identity_subject_len CHECK (char_length(provider_subject) BETWEEN 1 AND 255),
    CONSTRAINT user_identity_provider_subject_key UNIQUE (provider, provider_subject),
    CONSTRAINT user_identity_user_provider_key UNIQUE (user_id, provider)
);

CREATE TABLE auth_session (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
    user_agent text,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    revoke_reason text,
    CONSTRAINT auth_session_user_agent_len CHECK (
        user_agent IS NULL
        OR char_length(user_agent) <= 512
    ),
    CONSTRAINT auth_session_expiry CHECK (expires_at > created_at),
    CONSTRAINT auth_session_revoke_reason_valid CHECK (
        revoke_reason IS NULL
        OR revoke_reason IN (
            'sign_out',
            'sign_out_all',
            'refresh_reuse',
            'account_disabled',
            'admin'
        )
    ),
    CONSTRAINT auth_session_revoked_has_reason CHECK ((revoked_at IS NULL) = (revoke_reason IS NULL))
);

CREATE INDEX auth_session_user_live_idx ON auth_session (user_id)
WHERE
    revoked_at IS NULL;

CREATE INDEX auth_session_expires_idx ON auth_session (expires_at);

CREATE TABLE refresh_token (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id bigint NOT NULL REFERENCES auth_session (id) ON DELETE CASCADE,
    token_hash bytea NOT NULL,
    issued_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    CONSTRAINT refresh_token_hash_key UNIQUE (token_hash),
    CONSTRAINT refresh_token_hash_len CHECK (octet_length(token_hash) = 32),
    CONSTRAINT refresh_token_expiry CHECK (expires_at > issued_at),
    CONSTRAINT refresh_token_used_after_issue CHECK (
        used_at IS NULL
        OR used_at >= issued_at
    )
);

CREATE UNIQUE INDEX refresh_token_one_live_per_session ON refresh_token (session_id)
WHERE
    used_at IS NULL;

-- +goose Down
DROP TABLE refresh_token;

DROP TABLE auth_session;

DROP TABLE user_identity;

DROP TABLE app_user;

-- +goose Up
CREATE TABLE IF NOT EXISTS "user" (
    id uuid PRIMARY KEY,                       -- uuid v7, generated in Go
    username varchar(50) NOT NULL UNIQUE,
    email varchar(255) NOT NULL UNIQUE,
    password_hash varchar(255),                -- nullable: OAuth-only users
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS user_identity (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES "user" (id) ON DELETE CASCADE,
    provider varchar(50) NOT NULL CHECK (provider IN ('google', 'github')),
    provider_user_id varchar(255) NOT NULL,
    provider_email varchar(255),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider, provider_user_id),
    UNIQUE (user_id, provider)
);

-- +goose Down
DROP TABLE IF EXISTS user_identity;
DROP TABLE IF EXISTS "user";

-- name: GetIdentityByProviderSubject :one
SELECT
    id,
    user_id,
    provider,
    provider_subject,
    provider_email,
    created_at,
    last_used_at
FROM
    user_identity
WHERE
    provider = $1
    AND provider_subject = $2;

-- name: CreateIdentity :one
INSERT INTO
    user_identity (
        user_id,
        provider,
        provider_subject,
        provider_email
    )
VALUES
    ($1, $2, $3, $4)
RETURNING
    id,
    user_id,
    provider,
    provider_subject,
    provider_email,
    created_at,
    last_used_at;

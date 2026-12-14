-- name: ListUserPlatformRoles :many
SELECT
    role
FROM
    user_platform_role
WHERE
    user_id = $1
ORDER BY
    role;

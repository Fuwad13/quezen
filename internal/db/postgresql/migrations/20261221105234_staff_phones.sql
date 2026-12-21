-- +goose Up
INSERT INTO
    role_permission (role, permission, scope)
VALUES
    ('staff', 'ticket.view_phone', 'queue');

UPDATE permission
SET
    description = 'See full phone numbers.'
WHERE
    key = 'ticket.view_phone';

ALTER TABLE queue
DROP COLUMN show_full_phone;

-- +goose Down
ALTER TABLE queue
ADD COLUMN show_full_phone boolean NOT NULL DEFAULT false;

UPDATE permission
SET
    description = 'See full phone numbers when the queue shows them (NFR-PR-2).'
WHERE
    key = 'ticket.view_phone';

DELETE FROM role_permission
WHERE
    role = 'staff'
    AND permission = 'ticket.view_phone';

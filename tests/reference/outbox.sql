-- The exercise uses each ticket as a unique operation ID. The business
-- identity is a separate key checked for absence by the proposing client.
-- New owner outputs can supersede old ones without erasing past requests.
CREATE VIEW outbox AS
SELECT ticket AS operation, k AS resource, val AS payload
FROM committed_writes
WHERE scope = 'send';

CREATE INDEX outbox_idx ON outbox (operation);

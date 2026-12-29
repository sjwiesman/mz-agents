-- What people and applications write, and what says which build runs. inputs.sql
-- turns it into input for the engine. A DDIR runtime reads the tables themselves.

-- Every build of the application, which is one version of its declarations and
-- code. The fingerprint identifies the encoded artifact. The runtime needs
-- nothing else to know the application.
CREATE TABLE deployment (artifact bytea, fingerprint text);

-- The newest activation says which build runs. An older build can come back, so
-- the same fingerprint can appear again under a higher number.
CREATE TABLE activations (n bigint, fingerprint text);
CREATE VIEW activation AS SELECT n, fingerprint FROM activations ORDER BY n DESC LIMIT 1;
CREATE VIEW installed AS SELECT fingerprint FROM activation;
CREATE DEFAULT INDEX ON installed;

-- What each build declares. A view over each table shows the active build, so an
-- activation switches all of them at one timestamp.
--
-- Rules read the live fields when the engine decides. A pool whose limit is a
-- field of a view, or comes from a provider, has no fixed limit here.
CREATE TABLE live_fields (fingerprint text, source text, field text);
CREATE TABLE build_pools (fingerprint text, pool text, fixed_limit bigint, priced boolean);
CREATE TABLE build_counters (fingerprint text, counter text);
CREATE TABLE page_fields (fingerprint text, workflow text, driver text, items text, member text);

-- A person who found out inserts one row here. With a receipt the action
-- happened, and the receipt must fit what the action returns. Without one it did
-- not happen, and refusal can say why. A null target in
-- unknown_outcomes marks an undo, whose receipt is the JSON value null.
--
--   INSERT INTO mw.settlements (operation, receipt) VALUES ('...', '"truck 9"')
--   INSERT INTO mw.settlements (operation, refusal) VALUES ('...', 'no such booking')
CREATE TABLE settlements (operation text NOT NULL, receipt jsonb, refusal text);

-- A person asks here to try something that has failed again, see the view failures.
CREATE TABLE retries (workflow text NOT NULL, row_key text NOT NULL);

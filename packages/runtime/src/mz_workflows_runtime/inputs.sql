-- All projections share one frontier with the signed rows. The original
-- payload remains available for exact evidence and for the worker.
CREATE TABLE page_fields (fingerprint text, workflow text, driver text, items text, member text);

CREATE VIEW policy_rows AS
SELECT source, k, payload, CASE WHEN source <> '' AND k IS NOT NULL THEN payload::jsonb END AS fields
FROM input_rows WHERE source <> '' AND k IS NOT NULL;

-- Validate the JSON type and the range of numbers in rules before casting. There is one
-- row for each live field that holds a whole number in range. A value
-- that is missing or malformed leaves the requests that need it waiting.
CREATE VIEW live_facts AS
SELECT source, k, field,
       CASE WHEN CASE WHEN v::text ~ '^-?[0-9]{1,19}$'
                      THEN v::text::numeric BETWEEN -1000000000000000 AND 1000000000000000 END
            THEN v::text::bigint END AS n
FROM (
    SELECT source, k, field, fields -> field AS v
    FROM policy_rows JOIN live_fields USING (source) JOIN installed USING (fingerprint)
) candidates;

-- Keep every position, including malformed members. DDIR checks the
-- distinct nonempty keys against the original length and the page bound.
CREATE VIEW page_items AS
SELECT workflow, k, ord, jsonb_array_length(items) AS size,
       CASE WHEN jsonb_typeof(item -> member) = 'string' THEN item ->> member ELSE '' END AS id
FROM (
    SELECT workflow, k, member,
           CASE WHEN jsonb_typeof(fields -> items) = 'array' THEN fields -> items ELSE '[]'::jsonb END AS items
    FROM policy_rows JOIN page_fields ON driver = source JOIN installed USING (fingerprint)
) pages, jsonb_array_elements(items) WITH ORDINALITY AS elements(item, ord);

CREATE VIEW source_events AS
SELECT 'rows'::text AS channel, source, k, payload, NULL::text AS label,
       NULL::bigint AS n, NULL::bigint AS p FROM input_rows
UNION ALL
SELECT 'facts', source, k, '', field, n, NULL::bigint FROM live_facts WHERE n IS NOT NULL
UNION ALL
SELECT 'labels', source, k, payload, fields ->> 'outcome', NULL::bigint, NULL::bigint
FROM policy_rows WHERE jsonb_typeof(fields -> 'outcome') = 'string'
UNION ALL
SELECT 'by_hand', action, operation, coalesce(receipt::text, refusal, 'it did not happen'), NULL,
       (receipt IS NOT NULL)::int::bigint, (target IS NULL)::int::bigint
FROM settlements JOIN unknown_outcomes USING (operation)
UNION ALL
SELECT 'builds', fingerprint, '', encode(artifact, 'base64'), NULL, NULL::bigint, NULL::bigint FROM deployment
UNION ALL
SELECT 'active', fingerprint, '', '', NULL, NULL::bigint, NULL::bigint FROM installed
UNION ALL
SELECT 'retries', workflow, row_key, '', NULL, NULL::bigint, NULL::bigint FROM retries
UNION ALL
SELECT 'members', workflow, k, id, NULL, ord::bigint, size::bigint FROM page_items;

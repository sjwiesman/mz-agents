-- All projections share one frontier with the signed rows. The original
-- payload remains available for exact evidence and for the worker.
CREATE TABLE page_fields (workflow text, driver text, items text, member text);

CREATE VIEW policy_rows AS
SELECT source, k, payload, CASE WHEN source <> '' AND k IS NOT NULL THEN payload::jsonb END AS fields
FROM input_rows WHERE source <> '' AND k IS NOT NULL;

-- Validate the JSON type and the integer range before casting. A bad
-- count cannot become zero supply. A missing configured price cannot
-- take the default for a capacity with no price field.
CREATE VIEW capacity_fields AS
SELECT source, k, prefix,
       CASE WHEN a::text ~ '^[0-9]{1,19}$' AND
                 (length(a::text) < 19 OR a::text <= '9223372036854775807')
            THEN a::text::bigint END AS amount,
       CASE WHEN p::text ~ '^[1-9][0-9]{0,18}$' AND
                 (length(p::text) < 19 OR p::text <= '9223372036854775807')
            THEN p::text::bigint END AS price
FROM (
    SELECT source, k, prefix, fields -> field AS a,
           CASE WHEN price_field IS NULL THEN '1'::jsonb ELSE fields -> price_field END AS p
    FROM policy_rows JOIN registrations USING (source) WHERE field IS NOT NULL
) candidates;

-- One row for each live field that holds a whole number in range. A value
-- that is missing or malformed leaves the requests that need it waiting.
CREATE VIEW live_facts AS
SELECT source, k, field,
       CASE WHEN CASE WHEN v::text ~ '^-?[0-9]{1,19}$'
                      THEN v::text::numeric BETWEEN -9223372036854775808 AND 9223372036854775807 END
            THEN v::text::bigint END AS n
FROM (
    SELECT source, k, field, fields -> field AS v FROM policy_rows JOIN live_fields USING (source)
) candidates;

-- Keep every position, including malformed members. DDIR checks the
-- distinct nonempty keys against the original length and the page bound.
CREATE VIEW page_items AS
SELECT workflow, k, ord, jsonb_array_length(items) AS size,
       CASE WHEN jsonb_typeof(item -> member) = 'string' THEN item ->> member ELSE '' END AS id
FROM (
    SELECT workflow, k, member,
           CASE WHEN jsonb_typeof(fields -> items) = 'array' THEN fields -> items ELSE '[]'::jsonb END AS items
    FROM policy_rows JOIN page_fields ON driver = source
) pages, jsonb_array_elements(items) WITH ORDINALITY AS elements(item, ord);

CREATE VIEW source_events AS
SELECT 'rows'::text AS channel, source, k, payload, NULL::text AS label,
       NULL::bigint AS n, NULL::bigint AS p FROM input_rows
UNION ALL
SELECT 'limits', source, k, prefix, NULL, amount, price
FROM capacity_fields WHERE amount IS NOT NULL AND price IS NOT NULL
UNION ALL
SELECT 'facts', source, k, '', field, n, NULL::bigint FROM live_facts WHERE n IS NOT NULL
UNION ALL
SELECT 'labels', source, k, payload, fields ->> 'outcome', NULL::bigint, NULL::bigint
FROM policy_rows WHERE jsonb_typeof(fields -> 'outcome') = 'string'
UNION ALL
SELECT 'members', workflow, k, id, NULL, ord::bigint, size::bigint FROM page_items;

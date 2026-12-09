WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    SELECT
        issue_id,
        person
    FROM source_data
    CROSS JOIN UNNEST(person_credits) AS person

),

transformed AS (

    SELECT
        issue_id,
        SAFE_CAST(JSON_VALUE(person, '$.id') AS INT64) AS person_id,
        JSON_VALUE(person, '$.role') AS raw_role
    FROM unnested

),

normalized AS (

    SELECT
        issue_id,
        person_id,
        COALESCE(NULLIF(LOWER(TRIM(role)), ''), 'unknown') AS role
    FROM transformed
    CROSS JOIN UNNEST(
        SPLIT(COALESCE(NULLIF(TRIM(raw_role), ''), 'unknown'), ',')
    ) AS role

),

deduplicated AS (

    SELECT DISTINCT
        issue_id,
        person_id,
        role
    FROM normalized

)

SELECT *
FROM deduplicated
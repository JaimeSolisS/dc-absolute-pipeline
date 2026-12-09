WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    -- Expand character_credits
    -- Preserve issue_id and character JSON
    SELECT
        issue_id,
        character
    FROM source_data
    CROSS JOIN UNNEST(character_credits) AS character

),

transformed AS (

    -- Extract issue_id and character_id
    SELECT
        issue_id, 
        SAFE_CAST (JSON_VALUE(character, '$.id') AS INT64) as character_id
    FROM unnested

),

deduplicated AS (

    SELECT 
        DISTINCT issue_id, character_id
    FROM transformed

)

SELECT *
FROM deduplicated
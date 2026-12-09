WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    -- Expand character_credits
    -- Preserve extraction metadata for deduplication

    SELECT
        issue_id,
        character,
        extracted_at,
        run_id
    FROM source_data
    CROSS JOIN UNNEST(character_credits) AS character
     
),

transformed AS (

   SELECT
        issue_id,
        SAFE_CAST(JSON_VALUE(character, '$.id') AS INT64) AS character_id,
        JSON_VALUE(character, '$.name') AS name,
        JSON_VALUE(character, '$.api_detail_url') AS api_detail_url,
        JSON_VALUE(character, '$.site_detail_url') AS site_detail_url,
        extracted_at,
        run_id
    FROM unnested

),

deduplicated AS (

    -- Select one record per character_id
    SELECT *
    FROM transformed
    QUALIFY ROW_NUMBER() OVER (PARTITION BY character_id ORDER BY extracted_at DESC, run_id DESC, issue_id DESC) = 1

)

SELECT
    character_id,
    name,
    api_detail_url,
    site_detail_url
FROM deduplicated
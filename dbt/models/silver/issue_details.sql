WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'issue_details') }}

),

deduplicated AS (

    SELECT *
    FROM source_data
    QUALIFY ROW_NUMBER() OVER (PARTITION BY issue_id ORDER BY extracted_at DESC, run_id DESC) = 1

),

transformed AS (

    SELECT
        -- Identification
        issue_id,
        -- Credits
        JSON_QUERY_ARRAY(payload, '$.character_credits') AS character_credits,
        JSON_QUERY_ARRAY(payload, '$.person_credits') AS person_credits,
        JSON_QUERY_ARRAY(payload, '$.concept_credits') AS concept_credits,
        JSON_QUERY_ARRAY(payload, '$.location_credits') AS location_credits,
        JSON_QUERY_ARRAY(payload, '$.object_credits') AS object_credits,
        JSON_QUERY_ARRAY(payload, '$.team_credits') AS team_credits,
        -- Special events
        -- REMOVED: JSON_QUERY_ARRAY(payload, '$.character_died_in') AS character_died_in,
        -- Additional images
        -- REMOVED: JSON_QUERY_ARRAY(payload, '$.associated_images') AS associated_images,
        -- Metadata & lineage
        SAFE_CAST(JSON_VALUE(payload, '$.date_added') AS DATETIME) AS source_date_added,
        SAFE_CAST(JSON_VALUE(payload, '$.date_last_updated') AS DATETIME) AS source_date_last_updated,
        source_updated_at,
        extracted_at,
        run_id

    FROM deduplicated

)

SELECT *
FROM transformed
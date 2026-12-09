WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'issues') }}

),

deduplicated AS (

    SELECT *
    FROM source_data
    QUALIFY ROW_NUMBER() OVER (PARTITION BY issue_id ORDER BY extracted_at DESC, run_id DESC) = 1

),


transformed AS (

   SELECT
    -- Issue
    issue_id,
    volume_id,
    JSON_VALUE(payload, '$.issue_number') AS issue_number, 
    JSON_VALUE(payload, '$.name') AS name, 
    JSON_VALUE(payload, '$.aliases') AS aliases, 
    JSON_VALUE(payload, '$.deck') AS deck, 
    JSON_VALUE(payload, '$.description') AS description, 
    SAFE_CAST(JSON_VALUE(payload, '$.has_staff_review') AS BOOL) AS has_staff_review,
    -- Release Information
    SAFE_CAST(JSON_VALUE(payload, '$.cover_date') AS DATE) AS cover_date,
    SAFE_CAST(JSON_VALUE(payload, '$.store_date') AS DATE) AS store_date,
      -- URLS & images
    JSON_VALUE(payload, '$.api_detail_url') AS api_detail_url,
    JSON_VALUE(payload, '$.site_detail_url') AS site_detail_url,
    JSON_VALUE(payload, '$.image.original_url') AS image_original_url,
    JSON_VALUE(payload, '$.image.medium_url') AS image_medium_url,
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
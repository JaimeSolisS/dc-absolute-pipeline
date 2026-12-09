WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'volumes') }}

),

deduplicated AS (

    SELECT *
    FROM source_data
    QUALIFY ROW_NUMBER() OVER (PARTITION BY volume_id ORDER BY extracted_at DESC, run_id DESC) = 1

),

transformed AS (

   SELECT
    -- Volume
    volume_id,
    JSON_VALUE(payload, '$.name') AS name, 
    JSON_VALUE(payload, '$.aliases') AS aliases, 
    SAFE_CAST(JSON_VALUE(payload, '$.start_year') AS INT64) AS start_year,
    JSON_VALUE(payload, '$.deck') AS deck, 
    JSON_VALUE(payload, '$.description') AS description, 
    -- Publisher
    SAFE_CAST(JSON_VALUE(payload, '$.publisher.id') AS INT64) AS publisher_id,
    JSON_VALUE(payload, '$.publisher.name') AS publisher_name,
    -- Issues
    SAFE_CAST(JSON_VALUE(payload, '$.count_of_issues') AS INT64) AS issue_count,
    SAFE_CAST(JSON_VALUE(payload, '$.first_issue.id') AS INT64) AS first_issue_id,
    JSON_VALUE(payload, '$.first_issue.issue_number') AS first_issue_number,
    SAFE_CAST(JSON_VALUE(payload, '$.last_issue.id') AS INT64) AS last_issue_id,
    JSON_VALUE(payload, '$.last_issue.issue_number') AS last_issue_number,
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
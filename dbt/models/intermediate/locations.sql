WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    SELECT
        issue_id,
        credit,
        extracted_at,
        run_id
    FROM source_data
    CROSS JOIN UNNEST(location_credits) AS credit

),

transformed AS (

    SELECT
        issue_id,
        SAFE_CAST(JSON_VALUE(credit, '$.id') AS INT64) AS location_id,
        JSON_VALUE(credit, '$.name') AS name,
        JSON_VALUE(credit, '$.api_detail_url') AS api_detail_url,
        JSON_VALUE(credit, '$.site_detail_url') AS site_detail_url,
        extracted_at,
        run_id
    FROM unnested

),

deduplicated AS (

    SELECT *
    FROM transformed
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY location_id
        ORDER BY extracted_at DESC, run_id DESC, issue_id DESC
    ) = 1

)

SELECT
    location_id,
    name,
    api_detail_url,
    site_detail_url
FROM deduplicated

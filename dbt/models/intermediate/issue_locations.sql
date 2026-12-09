WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    SELECT
        issue_id,
        credit
    FROM source_data
    CROSS JOIN UNNEST(location_credits) AS credit

),

transformed AS (

    SELECT
        issue_id,
        SAFE_CAST(JSON_VALUE(credit, '$.id') AS INT64) AS location_id
    FROM unnested

),

deduplicated AS (

    SELECT DISTINCT
        issue_id,
        location_id
    FROM transformed

)

SELECT *
FROM deduplicated

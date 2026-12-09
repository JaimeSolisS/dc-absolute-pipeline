WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    SELECT
        issue_id,
        credit
    FROM source_data
    CROSS JOIN UNNEST(object_credits) AS credit

),

transformed AS (

    SELECT
        issue_id,
        SAFE_CAST(JSON_VALUE(credit, '$.id') AS INT64) AS object_id
    FROM unnested

),

deduplicated AS (

    SELECT DISTINCT
        issue_id,
        object_id
    FROM transformed

)

SELECT *
FROM deduplicated

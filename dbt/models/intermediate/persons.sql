WITH source_data AS (

    SELECT *
    FROM {{ ref('issue_details') }}

),

unnested AS (

    -- Expand person_credits
    -- Preserve extraction metadata for deduplication

    SELECT
        issue_id,
        person,
        extracted_at,
        run_id
    FROM source_data
    CROSS JOIN UNNEST(person_credits) AS person
     
),

transformed AS (

   SELECT
        issue_id,
        SAFE_CAST(JSON_VALUE(person, '$.id') AS INT64) AS person_id,
        JSON_VALUE(person, '$.name') AS name,
        JSON_VALUE(person, '$.api_detail_url') AS api_detail_url,
        JSON_VALUE(person, '$.site_detail_url') AS site_detail_url,
        extracted_at,
        run_id
    FROM unnested

),

deduplicated AS (

    -- Select one record per person_id
    SELECT *
    FROM transformed
    QUALIFY ROW_NUMBER() OVER (PARTITION BY person_id ORDER BY extracted_at DESC, run_id DESC, issue_id DESC) = 1

)

SELECT
    person_id,
    name,
    api_detail_url,
    site_detail_url
FROM deduplicated
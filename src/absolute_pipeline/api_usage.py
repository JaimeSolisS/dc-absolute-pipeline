from datetime import datetime
from uuid import uuid4
from google.cloud import bigquery
from absolute_pipeline.ingestion import append_records

def prepare_api_usage_record(
    run_id: str,
    source: str,
    resource: str,
    requested_at: datetime,
    status_code: int | None = None,
    api_status_code: int | None = None,
    duration_ms: int | None = None
) -> dict:
    record = {
        "request_id": str(uuid4()),
        "run_id": run_id,
        "source": source,
        "resource": resource,
        "requested_at": requested_at.isoformat(),
        "status_code": status_code,
        "api_status_code": api_status_code,
        "duration_ms": duration_ms
    }

    return record

def persist_api_usage_records(
    client: bigquery.Client,
    records: list[dict],
    table_id: str
) -> int:

    if not records:
        return 0

    job = append_records(client, records, table_id)

    if job.output_rows != len(records):
        raise RuntimeError(
            f"Expected {len(records)} records, "
            f"but loaded {job.output_rows}"
        )

    return job.output_rows

def get_recent_api_usage(
    client: bigquery.Client,
    table_id: str,
    source: str,
    window_minutes: int = 60
) -> dict[str, dict]:

    if window_minutes <= 0:
        raise ValueError("window_minutes must be positive")

    query = f"""
        SELECT
            resource,
            COUNT(DISTINCT request_id) AS request_count,
            MIN(requested_at) AS oldest_request_at,
            MAX(requested_at) AS latest_request_at
        FROM `{table_id}`
        WHERE source = @source
            AND requested_at > TIMESTAMP_SUB(
                CURRENT_TIMESTAMP(),
                INTERVAL @window_minutes MINUTE
            )
            AND requested_at <= CURRENT_TIMESTAMP()
        GROUP BY resource
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "source",
                "STRING",
                source
            ),
            bigquery.ScalarQueryParameter(
                "window_minutes",
                "INT64",
                window_minutes
            )
        ]
    )

    results = client.query(
        query,
        job_config=job_config
    ).result()

    records =  {row["resource"]: dict(row) for row in results}

    return records
       
    
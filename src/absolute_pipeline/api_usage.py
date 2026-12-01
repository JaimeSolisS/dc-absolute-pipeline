from datetime import datetime
from uuid import uuid4
from google.cloud import bigquery
from absolute_pipeline.ingestion import append_records

from datetime import datetime, timedelta, timezone
from uuid import uuid4


def prepare_reservation_records(
    run_id: str,
    source: str,
    resource: str,
    batch_size: int = 10,
    reservation_minutes: int = 5,
    window_minutes: int = 60
) -> list[dict]:

    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    if reservation_minutes <= 0:
        raise ValueError("reservation_minutes must be positive")

    if window_minutes <= 0:
        raise ValueError("window_minutes must be positive")

    reserved_at = datetime.now(timezone.utc)

    send_deadline_at = reserved_at + timedelta(
        minutes=reservation_minutes
    )

    reservation_expires_at = send_deadline_at + timedelta(
        minutes=window_minutes
    )

    records = []

    for _ in range(batch_size):

        record = {
            "request_id": str(uuid4()),
            "run_id": run_id,
            "source": source,
            "resource": resource,
            "reserved_at": reserved_at.isoformat(),
            "send_deadline_at": send_deadline_at.isoformat(),
            "reservation_expires_at": reservation_expires_at.isoformat(),
            "requested_at": None,
            "status": "reserved",
            "status_code": None,
            "api_status_code": None,
            "duration_ms": None
        }

        records.append(record)

    return records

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
        WITH request_expirations AS (
            SELECT
                request_id,
                resource,
                CASE
                    WHEN requested_at IS NULL
                        THEN reservation_expires_at
                    ELSE TIMESTAMP_ADD(
                        requested_at,
                        INTERVAL @window_minutes MINUTE
                    )
                END AS expires_at
            FROM `{table_id}`
            WHERE source = @source
        )

        SELECT
            resource,
            COUNT(DISTINCT request_id) AS request_count,
            MIN(expires_at) AS next_available_at
        FROM request_expirations
        WHERE expires_at > CURRENT_TIMESTAMP()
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
       
    
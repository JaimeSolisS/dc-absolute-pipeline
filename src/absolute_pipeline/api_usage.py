from datetime import datetime
from uuid import uuid4
from google.cloud import bigquery
from absolute_pipeline.ingestion import append_records
from absolute_pipeline.control import load_staging_records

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
       

def prepare_request_result(
    reservation: dict,
    requested_at: datetime,
    status_code: int | None,
    api_status_code: int | None,
    duration_ms: int
) -> dict:
    if reservation["status"] != "reserved":
        raise ValueError("Reservation must have reserved status")

    if duration_ms < 0:
        raise ValueError("duration_ms cannot be negative")

    if requested_at.tzinfo is None or requested_at.utcoffset() is None:
        raise ValueError("requested_at must be timezone-aware")

    record = reservation.copy()

    record["requested_at"] = requested_at.isoformat()
    record["status_code"] = status_code
    record["api_status_code"] = api_status_code
    record["duration_ms"] = duration_ms

    record["status"] = (
        "completed"
        if status_code == 200 and api_status_code == 1
        else "failed"
    )

    return record

def update_request_results(
    client: bigquery.Client,
    records: list[dict],
    table_id: str,
    staging_table_id: str
) -> int:

    if not records:
        return 0

    request_ids = [record["request_id"] for record in records]

    if len(request_ids) != len(set(request_ids)):
        raise ValueError("Duplicate request IDs found")

    for record in records:

        if record["status"] not in {"completed", "failed"}:
            raise ValueError("Invalid request status")

        if record["requested_at"] is None:
            raise ValueError("requested_at cannot be None")

    job = load_staging_records(
        client=client,
        records=records,
        table_id=staging_table_id
    )

    if job.output_rows != len(records):
        raise RuntimeError(
            f"Expected {len(records)} staging records, "
            f"but loaded {job.output_rows}"
        )

    query = f"""
        MERGE `{table_id}` AS T
        USING `{staging_table_id}` AS S
        ON T.request_id = S.request_id

        WHEN MATCHED AND T.status = 'reserved' THEN
            UPDATE SET
                T.requested_at = S.requested_at,
                T.status = S.status,
                T.status_code = S.status_code,
                T.api_status_code = S.api_status_code,
                T.duration_ms = S.duration_ms
    """

    query_job = client.query(query)
    query_job.result()

    affected_rows = query_job.num_dml_affected_rows

    if affected_rows != len(records):
        raise RuntimeError(
            f"Expected {len(records)} updated records, "
            f"but updated {affected_rows}"
        )

    return affected_rows

def flush_pending_results(
    client: bigquery.Client,
    pending_results: list[dict],
    table_id: str,
    staging_table_id: str,
    batch_size: int = 10,
    force: bool = False
) -> int:

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    if not pending_results:
        return 0

    if not force and len(pending_results) < batch_size:
        return 0

    updated_rows = update_request_results(
        client=client,
        records=pending_results,
        table_id=table_id,
        staging_table_id=staging_table_id
    )

    pending_results.clear()

    return updated_rows
    
from datetime import datetime, timezone
from uuid import uuid4

from google.cloud import bigquery
from absolute_pipeline.ingestion import append_records

def prepare_run_record(
    pipeline_name: str,
    trigger_type: str = "manual"
) -> dict:

    if not pipeline_name.strip():
        raise ValueError("pipeline_name cannot be empty")

    if trigger_type not in {"manual", "scheduled", "retry"}:
        raise ValueError("Invalid trigger_type")

    run_id = str(uuid4())

    now = datetime.now(timezone.utc).isoformat()

    record = {
         "run_id" : run_id, 
         "pipeline_name" : pipeline_name, 
         "trigger_type" : trigger_type, 
         "status" : "running", 
         "started_at": now,
         "finished_at": None, 
         "duration_ms": None, 
         "error_type": None, 
         "error_message": None
    }

    return record

def start_pipeline_run(
    client: bigquery.Client,
    table_id: str,
    pipeline_name: str,
    trigger_type: str = "manual"
) -> dict:

    record = prepare_run_record(pipeline_name, trigger_type)

    job = append_records(client, [record], table_id)

    if job.output_rows != 1:
        raise RuntimeError(
            f"Expected 1 pipeline run record, "
            f"but loaded {job.output_rows}"
        )
    
    return record

def finish_pipeline_run(
    client: bigquery.Client,
    table_id: str,
    run: dict,
    status: str,
    error: BaseException | None = None
) -> dict:

    if status not in {"completed", "failed", "cancelled"}:
        raise ValueError("Invalid status")

    if run["status"] != "running":
        raise ValueError("Pipeline run must be running")

    if status == "completed" and error is not None:
        raise ValueError("Completed runs cannot contain an error")

    started_at = datetime.fromisoformat(run["started_at"])
    finished_at = datetime.now(timezone.utc)

    duration_ms = int((finished_at - started_at).total_seconds() * 1000)

    error_type = (
        type(error).__name__
        if error is not None
        else None
    )

    error_message = (
        "See execution logs for details"
        if error is not None
        else None
    )

    query = f"""
        UPDATE `{table_id}`
        SET
            status = @status,
            finished_at = @finished_at,
            duration_ms = @duration_ms,
            error_type = @error_type,
            error_message = @error_message
        WHERE run_id = @run_id
            AND status = 'running'
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "status", "STRING", status
            ),
            bigquery.ScalarQueryParameter(
                "finished_at", "TIMESTAMP", finished_at
            ),
            bigquery.ScalarQueryParameter(
                "duration_ms", "INT64", duration_ms
            ),
            bigquery.ScalarQueryParameter(
                "error_type", "STRING", error_type
            ),
            bigquery.ScalarQueryParameter(
                "error_message", "STRING", error_message
            ),
            bigquery.ScalarQueryParameter(
                "run_id", "STRING", run["run_id"]
            )
        ]
    )

    query_job = client.query(
        query,
        job_config=job_config
    )

    query_job.result()

    if query_job.num_dml_affected_rows != 1:
        raise RuntimeError(
            f"Expected 1 updated pipeline run, "
            f"but updated {query_job.num_dml_affected_rows}"
        )

    record = run.copy()

    record.update({
        "status": status,
        "finished_at": finished_at.isoformat(),
        "duration_ms": duration_ms,
        "error_type": error_type,
        "error_message": error_message
    })

    return record

def prepare_step_record(
    run_id: str,
    step_name: str
) -> dict:

    if not run_id.strip():
        raise ValueError("run_id cannot be empty")

    if not step_name.strip():
        raise ValueError("step_name cannot be empty")

    step_id = str(uuid4())
    started_at = datetime.now(timezone.utc).isoformat()

    record = {
        "step_id": step_id,
        "run_id": run_id,
        "step_name": step_name,
        "status": "running",
        "started_at": started_at,
        "finished_at": None,
        "duration_ms": None,
        "records_extracted": None,
        "records_new": None,
        "records_updated": None,
        "records_unchanged": None,
        "records_persisted": None,
        "error_type": None,
        "error_message": None
    }

    return record

def start_pipeline_step(
    client: bigquery.Client,
    table_id: str,
    run_id: str,
    step_name: str
) -> dict:

    record = prepare_step_record(
        run_id=run_id,
        step_name=step_name
    )

    job = append_records(
        client=client,
        records=[record],
        table_id=table_id
    )

    if job.output_rows != 1:
        raise RuntimeError(
            f"Expected 1 pipeline step record, "
            f"but loaded {job.output_rows}"
        )

    return record

def finish_pipeline_step(
    client: bigquery.Client,
    table_id: str,
    step: dict,
    status: str,
    records_extracted: int | None = None,
    records_new: int | None = None,
    records_updated: int | None = None,
    records_unchanged: int | None = None,
    records_persisted: int | None = None,
    error: BaseException | None = None
) -> dict:

    if status not in {"completed", "failed", "cancelled", "skipped"}:
        raise ValueError("Invalid status")

    if step["status"] != "running":
        raise ValueError("Pipeline step must be running")

    if status in {"completed", "skipped"} and error is not None:
        raise ValueError("Completed or skipped steps cannot contain an error")

    metrics = {
        "records_extracted": records_extracted,
        "records_new": records_new,
        "records_updated": records_updated,
        "records_unchanged": records_unchanged,
        "records_persisted": records_persisted
    }

    for name, value in metrics.items():
        if value is not None and value < 0:
            raise ValueError(f"{name} cannot be negative")

    started_at = datetime.fromisoformat(step["started_at"])
    finished_at = datetime.now(timezone.utc)

    duration_ms = int((finished_at - started_at).total_seconds() * 1000)

    error_type = (
        type(error).__name__
        if error is not None
        else None
    )

    error_message = (
        "See execution logs for details"
        if error is not None
        else None
    )

    query = f"""
        UPDATE `{table_id}`
        SET
            status = @status,
            finished_at = @finished_at,
            duration_ms = @duration_ms,
            records_extracted = @records_extracted,
            records_new = @records_new,
            records_updated = @records_updated,
            records_unchanged = @records_unchanged,
            records_persisted = @records_persisted,
            error_type = @error_type,
            error_message = @error_message
        WHERE step_id = @step_id
            AND run_id = @run_id
            AND status = 'running'
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "step_id", "STRING", step["step_id"]
            ),
            bigquery.ScalarQueryParameter(
                "run_id", "STRING", step["run_id"]
            ),
            bigquery.ScalarQueryParameter(
                "status", "STRING", status
            ),
            bigquery.ScalarQueryParameter(
                "finished_at", "TIMESTAMP", finished_at
            ),
            bigquery.ScalarQueryParameter(
                "duration_ms", "INT64", duration_ms
            ),
            bigquery.ScalarQueryParameter(
                "error_type", "STRING", error_type
            ),
            bigquery.ScalarQueryParameter(
                "error_message", "STRING", error_message
            ),
            *[
                bigquery.ScalarQueryParameter(
                    name, "INT64", value
                )
                for name, value in metrics.items()
            ]
        ]
    )

    query_job = client.query(
        query,
        job_config=job_config
    )

    query_job.result()

    if query_job.num_dml_affected_rows != 1:
        raise RuntimeError(
            f"Expected 1 updated pipeline step, "
            f"but updated {query_job.num_dml_affected_rows}"
        )

    record = step.copy()

    record.update({
        "status": status,
        "finished_at": finished_at.isoformat(),
        "duration_ms": duration_ms,
        "error_type": error_type,
        "error_message": error_message,
        **metrics
    })

    return record
        
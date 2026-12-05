from google.cloud import bigquery

from collections.abc import Callable
from absolute_pipeline.run_tracking import (
    start_pipeline_run,
    finish_pipeline_run,
    start_pipeline_step,
    finish_pipeline_step
)

from absolute_pipeline.pipeline import (
    run_volume_pipeline,
    run_issue_pipeline,
    run_issue_details_pipeline
)
from absolute_pipeline.rate_limiter import ReservationPool

def run_comicvine_pipeline(
    client: bigquery.Client,
    api_key: str,
    base_url: str,
    trigger_type: str = "manual",
    batch_size: int = 20
) -> dict:

    if not api_key or not api_key.strip():
        raise ValueError("API key must not be empty")

    if not base_url or not base_url.strip():
        raise ValueError("Base URL must not be empty")

    if batch_size <= 0:
        raise ValueError("Batch size must be positive")

    if trigger_type not in {"manual", "scheduled", "retry"}:
        raise ValueError("Invalid trigger type")

    project_id = client.project
    volume_bronze_table_id = f"{project_id}.bronze.volumes"
    issue_bronze_table_id = f"{project_id}.bronze.issues"
    issue_details_bronze_table_id = f"{project_id}.bronze.issue_details"
    volume_control_table_id = f"{project_id}.control.volumes"
    issue_control_table_id = f"{project_id}.control.issues"
    issue_details_control_table_id = f"{project_id}.control.issue_details"
    volume_staging_control_table_id = f"{project_id}.control.volumes_staging"
    issue_staging_control_table_id = f"{project_id}.control.issues_staging"
    issue_details_staging_control_table_id = f"{project_id}.control.issue_details_staging"
    api_usage_control_table_id = f"{project_id}.control.api_usage"
    api_usage_staging_control_table_id = f"{project_id}.control.api_usage_staging"
    pipeline_runs_control_table_id = f"{project_id}.control.pipeline_runs"
    pipeline_run_steps_control_table_id = f"{project_id}.control.pipeline_run_steps"

    run = start_pipeline_run(client=client, 
                            table_id=pipeline_runs_control_table_id, 
                            pipeline_name="comicvine", 
                            trigger_type=trigger_type
                            )

    run_id = run["run_id"]

    try:

        volume_pool = ReservationPool(
            client=client,
            table_id=api_usage_control_table_id,
            run_id=run_id,
            source="comicvine",
            resource="volumes",
            request_limit=180,
            batch_size=10,
            reservation_minutes=5,
            window_minutes=60
        )

        issue_pool = ReservationPool(
                client=client,
                table_id=api_usage_control_table_id,
                run_id=run_id,
                source="comicvine",
                resource="issues",
                request_limit=180,
                batch_size=10,
                reservation_minutes=5,
                window_minutes=60
            )

        issue_details_pool = ReservationPool(
                    client=client,
                    table_id=api_usage_control_table_id,
                    run_id=run_id,
                    source="comicvine",
                    resource="issue",
                    request_limit=180,
                    batch_size=10,
                    reservation_minutes=5,
                    window_minutes=60
                )

        volume_pending_results = []
        issue_pending_results = []
        issue_details_pending_results = []

        #volume_step = start_pipeline_step(client=client,
        #                                  table_id=pipeline_run_steps_control_table_id,
        #                                  run_id=run_id,
        #                                  step_name="volumes")

        #volume_metrics = run_volume_pipeline(client,
        #                                    api_key=api_key, 
        #                                    base_url=base_url, 
        #                                    pool=volume_pool, 
        #                                    pending_results=volume_pending_results, 
        #                                    volume_bronze_table_id=volume_bronze_table_id, 
        #                                    volume_control_table_id=volume_control_table_id, 
        #                                    volume_staging_control_table_id=volume_staging_control_table_id, 
        #                                    api_usage_staging_control_table_id=api_usage_staging_control_table_id, 
        #                                    run_id=run_id)

        #finish_pipeline_step(client=client,
        #                    table_id=pipeline_run_steps_control_table_id, 
        #                    step=volume_step, 
        #                    status="completed", 
        #                    records_extracted=volume_metrics["records_extracted"],
        #                    records_new=volume_metrics["records_new"], 
        #                    records_updated=volume_metrics["records_updated"], 
        #                    records_unchanged=volume_metrics["records_unchanged"], 
        #                    records_persisted=volume_metrics["records_persisted"]
        #                    )

        volume_metrics = execute_pipeline_step(
            client=client,
            table_id=pipeline_run_steps_control_table_id,
            run_id=run_id,
            step_name="volumes",
            execute=lambda: run_volume_pipeline(
                client=client,
                api_key=api_key,
                base_url=base_url,
                pool=volume_pool,
                pending_results=volume_pending_results,
                volume_bronze_table_id=volume_bronze_table_id,
                volume_control_table_id=volume_control_table_id,
                volume_staging_control_table_id=volume_staging_control_table_id,
                api_usage_staging_control_table_id=api_usage_staging_control_table_id,
                run_id=run_id
            )
        )

        issue_metrics = execute_pipeline_step(
                client=client,
                table_id=pipeline_run_steps_control_table_id,
                run_id=run_id,
                step_name="issues",
                execute=lambda: run_issue_pipeline(
                    client=client,
                    api_key=api_key,
                    base_url=base_url,
                    pool=issue_pool,
                    pending_results=issue_pending_results,
                    volume_control_table_id=volume_control_table_id,
                    issue_bronze_table_id=issue_bronze_table_id,
                    issue_control_table_id=issue_control_table_id,
                    issue_staging_control_table_id=issue_staging_control_table_id,
                    api_usage_staging_control_table_id=api_usage_staging_control_table_id,
                    run_id=run_id
                )
            )

        issue_details_metrics = execute_pipeline_step(
                client=client,
                table_id=pipeline_run_steps_control_table_id,
                run_id=run_id,
                step_name="issue_details",
                execute=lambda: run_issue_details_pipeline(
                    client=client,
                        api_key=api_key,
                        base_url=base_url,
                        pool=issue_details_pool,
                        pending_results=issue_details_pending_results,
                        issue_control_table_id=issue_control_table_id,
                        issue_details_bronze_table_id=issue_details_bronze_table_id,
                        issue_details_control_table_id=issue_details_control_table_id,
                        issue_details_staging_control_table_id=issue_details_staging_control_table_id,
                        api_usage_staging_control_table_id=api_usage_staging_control_table_id,
                        run_id=run_id,
                        batch_size=batch_size
                )
            )

        finished_run = finish_pipeline_run(client=client, 
                            table_id=pipeline_runs_control_table_id, 
                            run=run, 
                            status="completed")

        return {
            "run_id": run_id,
            "status": finished_run["status"],
            "started_at": finished_run["started_at"],
            "finished_at": finished_run["finished_at"],
            "duration_ms": finished_run["duration_ms"],
            "volumes": volume_metrics,
            "issues": issue_metrics,
            "issue_details": issue_details_metrics
        }

    except BaseException as error:
        status = (
            "cancelled"
            if isinstance(error, KeyboardInterrupt)
            else "failed"
        )

        try:
            finish_pipeline_run(
                client=client,
                table_id=pipeline_runs_control_table_id,
                run=run,
                status=status,
                error=error
            )

        except Exception as tracking_error:
            error.add_note(
                f"Pipeline tracking also failed: "
                f"{type(tracking_error).__name__}"
            )

        raise

def execute_pipeline_step(
    client: bigquery.Client,
    table_id: str,
    run_id: str,
    step_name: str,
    execute: Callable[[], dict]
) -> dict:

    step = start_pipeline_step(client=client, 
                            table_id=table_id, 
                            run_id=run_id, 
                            step_name=step_name)

    try:

        metrics = execute()
        status = "completed"

        if step_name == "issues":
            if metrics["volumes_processed"] == 0:
                status = "skipped"

        elif step_name == "issue_details":
            # Check if no batches were processed
            if metrics["batches_processed"] == 0:
                status = "skipped"

        finish_pipeline_step(client=client, 
                             table_id=table_id,
                             step=step,
                             status=status,
                             records_extracted=metrics["records_extracted"],
                             records_new=metrics["records_new"],
                             records_updated=metrics["records_updated"],
                             records_unchanged=metrics["records_unchanged"],
                             records_persisted=metrics["records_persisted"])

        return metrics

    except BaseException as error:

        status = (
            "cancelled"
            if isinstance(error, KeyboardInterrupt)
            else "failed"
        )

        try:
            finish_pipeline_step(
                client=client,
                table_id=table_id,
                step=step,
                status=status,
                error=error
            )

        except Exception as tracking_error:
            error.add_note(
                f"Step tracking also failed: "
                f"{type(tracking_error).__name__}"
            )

        raise
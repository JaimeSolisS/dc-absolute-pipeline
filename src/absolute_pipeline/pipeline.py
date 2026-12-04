from google.cloud import bigquery

from datetime import datetime, timezone

from absolute_pipeline.rate_limiter import ReservationPool
from absolute_pipeline.comicvine import fetch_pending_issue_details

from absolute_pipeline.control import (
    get_control_state,
    detect_record_changes,
    update_issue_detail_control_state,
    mark_issues_synced
)

from absolute_pipeline.ingestion import (
    prepare_issue_records,
    persist_record_changes
)

from absolute_pipeline.api_usage import flush_pending_results

def process_issue_details_batch(
    client: bigquery.Client,
    api_key: str,
    base_url: str,
    batch: list[dict],
    pool: ReservationPool,
    pending_results: list[dict],
    issue_control_table_id: str,
    issue_details_bronze_table_id: str,
    issue_details_control_table_id: str,
    issue_details_staging_table_id: str,
    api_usage_staging_table_id: str,
    run_id: str
) -> dict:

    if not batch:
        raise ValueError("batch cannot be empty")

    if pool.run_id != run_id:
        raise ValueError("Reservation pool run ID mismatch")

    issue_ids = [issue["issue_id"] for issue in batch]

    if len(issue_ids) != len(set(issue_ids)):
        raise ValueError("Batch contains duplicate issue IDs")

    extracted_at = datetime.now(timezone.utc)

    print(f"Issues to process: {len(batch)}")

    processing_error = None

    try:
        # 1. Retrieve current Control State
        issue_details_control_state = get_control_state(
            client=client,
            table_id=issue_details_control_table_id,
            key_field="issue_id"
        )

        # 2. Fetch issue details
        issue_details = fetch_pending_issue_details(
            api_key=api_key,
            base_url=base_url,
            pending_issues=batch,
            pool=pool,
            pending_results=pending_results
        )

        # 3. Validate extracted records
        if len(issue_details) != len(batch):
            raise RuntimeError(
                f"Expected {len(batch)} issue details, "
                f"but received {len(issue_details)}"
            )

        fetched_issue_ids = {
            detail["id"] for detail in issue_details
        }

        if fetched_issue_ids != set(issue_ids):
            raise RuntimeError("Fetched issue IDs do not match batch IDs")

        # 4. Detect changes
        changes = detect_record_changes(
            records=issue_details,
            control_state=issue_details_control_state,
            key_field="id"
        )

        # 5. Persist Bronze records
        persisted_rows = persist_record_changes(
            client=client,
            changes=changes,
            table_id=issue_details_bronze_table_id,
            run_id=run_id,
            extracted_at=extracted_at,
            prepare_records=prepare_issue_records
        )

        expected_rows = (
            len(changes["new"]) + len(changes["updated"])
        )

        if persisted_rows != expected_rows:
            raise RuntimeError(
                f"Expected {expected_rows} persisted rows, "
                f"but received {persisted_rows}"
            )

        # 6. Update Control State
        affected_rows = update_issue_detail_control_state(
            client=client,
            changes=changes,
            control_state=issue_details_control_state,
            control_table_id=issue_details_control_table_id,
            staging_table_id=issue_details_staging_table_id,
            run_id=run_id,
            extracted_at=extracted_at
        )

        if affected_rows != len(batch):
            raise RuntimeError(
                f"Expected {len(batch)} control updates, "
                f"but received {affected_rows}"
            )

        # 7. Mark issues as synchronized
        synced_rows = mark_issues_synced(
            client=client,
            table_id=issue_control_table_id,
            issues=batch,
            synced_at=datetime.now(timezone.utc)
        )

        if synced_rows != len(batch):
            raise RuntimeError(
                f"Expected {len(batch)} synchronized issues, "
                f"but received {synced_rows}"
            )

    except BaseException as error:
        processing_error = error
        raise

    finally:
        try:
            flush_pending_results(
                client=client,
                pending_results=pending_results,
                table_id=pool.table_id,
                staging_table_id=api_usage_staging_table_id,
                batch_size=pool.batch_size,
                force=True
            )

        except Exception as flush_error:
            if processing_error is None:
                raise

            processing_error.add_note(
                f"Final buffer flush also failed: "
                f"{type(flush_error).__name__}"
            )

    # 8. Return processing metrics
    return {
        "records_extracted": len(issue_details),
        "records_new": len(changes["new"]),
        "records_updated": len(changes["updated"]),
        "records_unchanged": len(changes["unchanged"]),
        "records_persisted": persisted_rows,
        "records_control_updated": affected_rows,
        "records_synchronized": synced_rows,
        "pending_api_results": len(pending_results)
    }
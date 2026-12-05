import pandas as pd
from google.cloud import bigquery

from datetime import datetime, timezone
from collections import Counter

from absolute_pipeline.rate_limiter import ReservationPool
from absolute_pipeline.comicvine import (
    fetch_pending_issue_details, 
    fetch_paginated_results,
    fetch_issues
    )

from absolute_pipeline.control import (
    get_control_state,
    detect_record_changes,
    update_issue_detail_control_state,
    mark_issues_synced,
    update_volume_control_state,
    get_pending_volumes,
    update_issue_control_state,
    mark_volumes_synced,
    get_pending_issues
)

from absolute_pipeline.ingestion import (
    prepare_issue_records,
    persist_record_changes,
    prepare_volume_records
)

from absolute_pipeline.api_usage import flush_pending_results

from absolute_pipeline.utils import create_batches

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

def run_volume_pipeline(
    client: bigquery.Client,
    api_key: str,
    base_url: str,
    pool: ReservationPool,
    pending_results: list[dict],
    volume_bronze_table_id: str,
    volume_control_table_id: str,
    volume_staging_control_table_id: str,
    api_usage_staging_control_table_id: str,
    run_id: str
) -> dict:

    if pool.resource != "volumes":
        raise ValueError("Reservation pool resource mismatch")

    if pool.run_id != run_id:
        raise ValueError("Reservation pool run ID mismatch")

    extracted_at = datetime.now(timezone.utc)

    processing_error = None

    filters = "name:Absolute"

    try: 
        # 1. Retrieve current Control State
        volume_control_state = get_control_state(
            client=client,
            table_id=volume_control_table_id,
            key_field="volume_id"
        )

        # 2. Fetch volumes
        all_volumes = fetch_paginated_results(api_key=api_key,
                                                base_url=base_url,
                                                endpoint="volumes/",
                                                pool=pool,
                                                pending_results=pending_results,
                                                limit=100,
                                                filters=filters,
                                                request_delay=2)

        if not all_volumes:
            raise RuntimeError("volumes are empty")

        volume_ids = [volume["id"] for volume in all_volumes]
        
        if len(all_volumes) != len(set(volume_ids)):
            raise RuntimeError("Duplicate volume IDs detected")

        # 3. Determine tracked volume IDs
        raw_df = pd.json_normalize(all_volumes, sep="_")

        raw_df["start_year"] = pd.to_numeric(
            raw_df["start_year"],
            errors="coerce"
        )

        filtered_df = raw_df[
            (raw_df["publisher_name"] == "DC Comics")
            & (raw_df["start_year"] >= 2024)
            & (~raw_df["name"].str.contains("Absolute Power", na=False))
        ].copy()

        tracked_volume_ids = set(filtered_df["id"].astype(int))

        # 4. Detect changes
        changes = detect_record_changes(
            records=all_volumes,
            control_state=volume_control_state,
            key_field="id"
        )

        expected_persisted_rows = len(changes["new"]) + len(changes["updated"])

        # 5. Persist Bronze records
        persisted_rows = persist_record_changes(
            client=client,
            changes=changes,
            table_id=volume_bronze_table_id,
            run_id=run_id,
            extracted_at=extracted_at,
            prepare_records=prepare_volume_records
        )

        if persisted_rows != expected_persisted_rows:
            raise RuntimeError(
                f"Expected {expected_persisted_rows} persisted rows, "
                f"but got {persisted_rows}"
        )

        # 6. Update Control State
        affected_rows = update_volume_control_state(
            client=client,
            changes=changes,
            control_state=volume_control_state,
            tracked_volume_ids=tracked_volume_ids,
            control_table_id=volume_control_table_id,
            staging_table_id=volume_staging_control_table_id,
            run_id=run_id,
            extracted_at=extracted_at
        )

        if affected_rows != len(all_volumes):
            raise RuntimeError(
                f"Expected {len(all_volumes)} control updates, "
                f"but received {affected_rows}"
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
                staging_table_id=api_usage_staging_control_table_id,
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
        "records_extracted": len(all_volumes),
        "records_new": len(changes["new"]),
        "records_updated": len(changes["updated"]),
        "records_unchanged": len(changes["unchanged"]),
        "records_persisted": persisted_rows,
        "records_control_updated": affected_rows,
        "pending_api_results": len(pending_results)
    }

def run_issue_pipeline(
    client: bigquery.Client,
    api_key: str,
    base_url: str,
    pool: ReservationPool,
    pending_results: list[dict],
    volume_control_table_id: str,
    issue_bronze_table_id: str,
    issue_control_table_id: str,
    issue_staging_control_table_id: str,
    api_usage_staging_control_table_id: str,
    run_id: str
) -> dict:

    if pool.resource != "issues":
        raise ValueError("Reservation pool resource mismatch")

    if pool.run_id != run_id:
        raise ValueError("Reservation pool run ID mismatch")

    extracted_at = datetime.now(timezone.utc)

    processing_error = None

    if pending_results:
        raise ValueError("Pending API results must be empty")

     # 1. Retrieve pending volumes
    pending_volumes = get_pending_volumes(
        client=client,
        table_id=volume_control_table_id
    )

    if not pending_volumes:
        print("No pending volumes. Skipping issue extraction.")

        return {
            "volumes_processed":0,
            "records_extracted":0,
            "records_new":0,
            "records_updated":0,
            "records_unchanged":0,
            "records_persisted":0,
            "records_control_updated":0,
            "volumes_synchronized":0,
            "pending_api_results":0,
        }

    pending_volume_ids = [volume["volume_id"] for volume in pending_volumes]

    try: 
        # 1. Retrieve current Control State
        issue_control_state = get_control_state(
            client=client,
            table_id=issue_control_table_id,
            key_field="issue_id"
        )

        # 2. Fetch Issues
        all_issues = fetch_issues(api_key=api_key, 
                                base_url=base_url,
                                volume_ids=pending_volume_ids, 
                                pool=pool, 
                                pending_results=pending_results, 
                                request_delay=2.0
                    )

        # 3. Validate Issue counts
        issue_ids = [issue["id"] for issue in all_issues]
        
        if len(all_issues) != len(set(issue_ids)):
            raise RuntimeError("Duplicate issue IDs detected")

        extracted_volume_ids = {issue["volume"]["id"] for issue in all_issues}

        if not extracted_volume_ids.issubset(set(pending_volume_ids)):
            raise RuntimeError("Issues from unexpected volumes detected")

        expected_counts = {volume["volume_id"]: volume["issue_count"] for volume in pending_volumes}

        actual_counts = Counter( issue["volume"]["id"] for issue in all_issues)

        for volume_id, expected_count in expected_counts.items():
            if expected_count is None:
                raise RuntimeError(f"Volume {volume_id} has an unknown issue count")

            actual_count = actual_counts.get(volume_id,0)

            if actual_count != expected_count:
                raise RuntimeError(
                    f"Volume {volume_id}: expected {expected_count} issues, but received {actual_count}"
                )

        # 4. Detect changes
        changes = detect_record_changes(
            records=all_issues,
            control_state=issue_control_state,
            key_field="id"
        )

        expected_persisted_rows = len(changes["new"]) + len(changes["updated"])

         # 5. Persist Bronze records
        persisted_rows = persist_record_changes(
            client=client,
            changes=changes,
            table_id=issue_bronze_table_id,
            run_id=run_id,
            extracted_at=extracted_at,
            prepare_records=prepare_issue_records
        )

        if persisted_rows != expected_persisted_rows:
            raise RuntimeError(
                f"Expected {expected_persisted_rows} persisted rows, "
                f"but got {persisted_rows}"
        )

        # 6. Update Control State
        affected_rows = update_issue_control_state(
            client=client,
            changes=changes,
            control_state=issue_control_state,
            control_table_id=issue_control_table_id,
            staging_table_id=issue_staging_control_table_id,
            run_id=run_id,
            extracted_at=extracted_at
        )

        if affected_rows != len(all_issues):
            raise RuntimeError(
                f"Expected {len(all_issues)} control updates, "
                f"but received {affected_rows}"
            )

        # 7. Mark volumes as synchronized
        synced_rows = mark_volumes_synced(
            client=client,
            table_id=volume_control_table_id,
            volumes=pending_volumes,
            synced_at=datetime.now(timezone.utc)
        )

        if synced_rows != len(pending_volumes):
            raise RuntimeError(
                f"Expected {len(pending_volumes)} synchronized volumes, "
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
                staging_table_id=api_usage_staging_control_table_id,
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
        "volumes_processed": len(pending_volumes),
        "records_extracted": len(all_issues),
        "records_new": len(changes["new"]),
        "records_updated": len(changes["updated"]),
        "records_unchanged": len(changes["unchanged"]),
        "records_persisted": persisted_rows,
        "records_control_updated": affected_rows,
        "volumes_synchronized" : synced_rows,
        "pending_api_results": len(pending_results)
    }

def run_issue_details_pipeline(
    client: bigquery.Client,
    api_key: str,
    base_url: str,
    pool: ReservationPool,
    pending_results: list[dict],
    issue_control_table_id: str,
    issue_details_bronze_table_id: str,
    issue_details_control_table_id: str,
    issue_details_staging_control_table_id: str,
    api_usage_staging_control_table_id: str,
    run_id: str,
    batch_size: int = 20
) -> dict:

        if pool.resource != "issue":
            raise ValueError("Reservation pool resource mismatch")
    
        if pool.run_id != run_id:
            raise ValueError("Reservation pool run ID mismatch")

        if pending_results:
            raise ValueError("Pending API results must be empty")

        if batch_size <= 0:
            raise ValueError("Batch size must be positive")

        pending_issues = get_pending_issues(client=client, 
                                            table_id=issue_control_table_id
                                            )

        if not pending_issues:
            print("No pending issues. Skipping issue details extraction.")
            return {
                "batches_processed": 0,
                "records_extracted"	:0,
                "records_new":0,
                "records_updated":0,
                "records_unchanged":0,
                "records_persisted":0,
                "records_control_updated":0,
                "records_synchronized":0,
                "pending_api_results":0
            }

        batches = create_batches(pending_issues, batch_size)
        batch_metrics = []

        for batch_number, batch in enumerate(batches, 1):
            print(f"Processing batch {batch_number}/{len(batches)}")
            metrics= process_issue_details_batch(client=client, 
                                        api_key=api_key, 
                                        base_url=base_url, 
                                        batch=batch,
                                        pool=pool, 
                                        pending_results=pending_results, 
                                        issue_control_table_id=issue_control_table_id, 
                                        issue_details_bronze_table_id=issue_details_bronze_table_id,
                                        issue_details_control_table_id=issue_details_control_table_id, 
                                        issue_details_staging_table_id=issue_details_staging_control_table_id, 
                                        api_usage_staging_table_id=api_usage_staging_control_table_id, 
                                        run_id=run_id
                                        )
            batch_metrics.append(metrics)

        metric_keys = [
            "records_extracted",
            "records_new",
            "records_updated",
            "records_unchanged",
            "records_persisted",
            "records_control_updated",
            "records_synchronized"
        ]

        total_metrics = {
            key: sum(metrics[key] for metrics in batch_metrics)
            for key in metric_keys
        }

        total_metrics["batches_processed"] = len(batch_metrics)
        total_metrics["pending_api_results"] = len(pending_results)

        # Validate extracted records
        if total_metrics["records_extracted"] != len(pending_issues):
            raise RuntimeError(
                f"Expected {len(pending_issues)} extracted records, "
                f"but got {total_metrics['records_extracted']}"
            )

        # Validate synchronized records
        if total_metrics["records_synchronized"] != len(pending_issues):
            raise RuntimeError(
                f"Expected {len(pending_issues)} synchronized records, "
                f"but got {total_metrics['records_synchronized']}"
            )

        # Validate Bronze persistence
        expected_persisted_rows = (
            total_metrics["records_new"]
            + total_metrics["records_updated"]
        )

        if total_metrics["records_persisted"] != expected_persisted_rows:
            raise RuntimeError(
                f"Expected {expected_persisted_rows} persisted records, "
                f"but got {total_metrics['records_persisted']}"
            )

        # Validate Control updates
        if total_metrics["records_control_updated"] != len(pending_issues):
            raise RuntimeError(
                f"Expected {len(pending_issues)} Control updates, "
                f"but got {total_metrics['records_control_updated']}"
            )

        # Validate processed batches
        if total_metrics["batches_processed"] != len(batches):
            raise RuntimeError(
                f"Expected {len(batches)} processed batches, "
                f"but got {total_metrics['batches_processed']}"
            )

        # Validate API results buffer
        if pending_results:
            raise RuntimeError("Pending API results buffer is not empty")


        return total_metrics

        
from google.cloud import bigquery
import json
from absolute_pipeline.utils import calculate_record_hash
from datetime import datetime as DateTime

def get_control_state( client: bigquery.Client, table_id: str, key_field: str = "volume_id") -> dict[int, dict]:

    query = f"""
        SELECT *
        FROM `{table_id}`
    """

    query_job = client.query(query)
    results = query_job.result()

    control_state = { row[key_field]: dict(row) for row in results}

    return control_state

def prepare_control_records(volumes: list[dict],tracked_volume_ids: set[int]) -> list[dict]:

    records = []

    for volume in volumes:

        # Prepare payload
        payload = volume["payload"]

        if isinstance(payload, str):
            payload = json.loads(payload)

        # Calculate record hash
        record_hash = calculate_record_hash(payload)

        # Prepare timestamps
        extracted_at = volume["extracted_at"].isoformat()

        source_updated_at = (
            volume["source_updated_at"].isoformat()
            if volume["source_updated_at"] is not None
            else None
        )

        # Build control record
        record = {
            "volume_id": volume["volume_id"],
            "issue_count": volume["issue_count"],
            "last_issue_id": volume["last_issue_id"],
            "source_updated_at": source_updated_at,
            "last_checked_at": extracted_at,
            "last_fetched_at": extracted_at,
            "record_hash": record_hash,
            "is_tracked": volume["volume_id"] in tracked_volume_ids,
            "run_id": volume["run_id"]
        }

        records.append(record)

    return records

def load_staging_records(client: bigquery.Client, records: list[dict], table_id: str):

    table = client.get_table(table_id)
    
    # Configure the load job
    job_config = bigquery.LoadJobConfig(
        schema=table.schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )

    # Submit the load job
    job = client.load_table_from_json(json_rows=records, destination=table_id, job_config=job_config)

    # Wait for completion
    job.result()

    # Print the number of loaded rows
    print(f"Job ID: {job.job_id}")
    print(f"State: {job.state}")
    print(f"Loaded rows: {job.output_rows}")
    print(f"Errors: {job.errors}")
    return job

def detect_record_changes(records: list[dict], control_state: dict[int, dict], key_field: str = "id") -> dict[str, list[dict]]:

    changes = {
        "new": [],
        "updated": [],
        "unchanged": []
    }

    for record in records:

        record_id = record[key_field]

        # Calculate incoming record hash
        record_hash = calculate_record_hash(record)

        # Get previous state
        previous_state = control_state.get(record_id)

        # Classify record
        if previous_state is None:
            changes["new"].append(record)

        elif record_hash != previous_state["record_hash"]:
            changes["updated"].append(record)

        else:
            changes["unchanged"].append(record)

    return changes

def prepare_volume_control_updates(
    changes: dict[str, list[dict]],
    control_state: dict[int, dict],
    tracked_volume_ids: set[int],
    run_id: str,
    extracted_at: DateTime
) -> list[dict]:

    records = []
    timestamp = extracted_at.isoformat()

    # Unchanged volumes
    for volume in changes["unchanged"]:

        volume_id = volume["id"]
        previous_state = control_state[volume_id]

        record = previous_state.copy()

        record["last_checked_at"] = timestamp
        record["run_id"] = run_id

        for field in [
            "source_updated_at",
            "last_fetched_at",
            "issues_last_synced_at"
        ]:
            if isinstance(record[field], DateTime):
                record[field] = record[field].isoformat()

        records.append(record)

    # New and updated volumes
    changed_volumes = changes["new"] + changes["updated"]

    for volume in changed_volumes:

        volume_id = volume["id"]
        previous_state = control_state.get(volume_id)
        last_issue = volume.get("last_issue") or {}

        if previous_state is None:
            is_tracked = volume_id in tracked_volume_ids
            issues_last_synced_at = None
            issues_synced_volume_hash = None

        else:
            is_tracked = previous_state["is_tracked"]

            issues_last_synced_at = previous_state[
                "issues_last_synced_at"
            ]

            issues_synced_volume_hash = previous_state[
                "issues_synced_volume_hash"
            ]

        if isinstance(issues_last_synced_at, DateTime):
            issues_last_synced_at = (
                issues_last_synced_at.isoformat()
            )

        record = {
            "volume_id": volume_id,
            "issue_count": volume.get("count_of_issues"),
            "last_issue_id": last_issue.get("id"),
            "source_updated_at": None,
            "last_checked_at": timestamp,
            "last_fetched_at": timestamp,
            "record_hash": calculate_record_hash(volume),
            "is_tracked": is_tracked,
            "run_id": run_id,
            "issues_sync_pending": is_tracked,
            "issues_last_synced_at": issues_last_synced_at,
            "issues_synced_volume_hash": issues_synced_volume_hash
        }

        records.append(record)

    return records


    return records

def merge_volume_control_records(client: bigquery.Client, control_table_id: str, staging_table_id: str,) -> int:

    merge_query = f"""
        MERGE `{control_table_id}` AS T
        USING `{staging_table_id}` AS S
        ON T.volume_id = S.volume_id

        WHEN MATCHED THEN
            UPDATE SET
                T.issue_count = S.issue_count,
                T.last_issue_id = S.last_issue_id,
                T.source_updated_at = S.source_updated_at,
                T.last_checked_at = S.last_checked_at,
                T.last_fetched_at = S.last_fetched_at,
                T.record_hash = S.record_hash,
                T.is_tracked = S.is_tracked,
                T.run_id = S.run_id

        WHEN NOT MATCHED THEN
            INSERT (
                volume_id,
                issue_count,
                last_issue_id,
                source_updated_at,
                last_checked_at,
                last_fetched_at,
                record_hash,
                is_tracked,
                run_id
            )
            VALUES (
                S.volume_id,
                S.issue_count,
                S.last_issue_id,
                S.source_updated_at,
                S.last_checked_at,
                S.last_fetched_at,
                S.record_hash,
                S.is_tracked,
                S.run_id
            );
    """

    merge_job = client.query(merge_query)
    merge_job.result()

    affected_rows = merge_job.num_dml_affected_rows

    print(f"Affected rows: {affected_rows}")

    return affected_rows

def update_volume_control_state(client: bigquery.Client, changes: dict[str, list[dict]], control_state: dict[int, dict], tracked_volume_ids: set[int], control_table_id: str, staging_table_id: str, run_id: str, extracted_at: DateTime) -> int:

    control_records = prepare_volume_control_updates(
    changes=changes,
    control_state=control_state,
    tracked_volume_ids=tracked_volume_ids,
    run_id=run_id,
    extracted_at=extracted_at,
    )

    print(f"Prepared control records: {len(control_records)}")

    if not control_records:
        return 0


    staging_job = load_staging_records(
        client=client,
        records=control_records,
        table_id=staging_table_id,
    )

    if staging_job.output_rows != len(control_records):
        raise RuntimeError(
            f"Staging row count mismatch: "
            f"expected {len(control_records)}, "
            f"loaded {staging_job.output_rows}"
        )

    affected_rows = merge_control_records(
        client=client,
        control_table_id=control_table_id,
        staging_table_id=staging_table_id,
        key_field="volume_id"
    )
    
    if affected_rows != len(control_records):
        raise RuntimeError(
            f"MERGE row count mismatch: "
            f"expected {len(control_records)}, "
            f"affected {affected_rows}"
        )

    return affected_rows

def prepare_issue_control_updates(changes: dict[str, list[dict]], control_state: dict[int, dict], run_id: str, extracted_at: DateTime,
) -> list[dict]:

    records = []
    timestamp = extracted_at.isoformat()

    for issue in changes["unchanged"]:
        issue_id = issue["id"]

        previous_state = control_state[issue_id]

        record = previous_state.copy()

        record["last_checked_at"] = timestamp
        record["run_id"] = run_id

        for field in ["source_updated_at", "last_fetched_at", "details_last_synced_at"]:
            if isinstance(record[field], DateTime):
                record[field] = record[field].isoformat()

        records.append(record)

    changed_issues = changes["new"] + changes["updated"]

    for issue in changed_issues:

        issue_id = issue["id"]
        volume_id = issue["volume"]["id"]

        previous_state = control_state.get(issue_id)

        if previous_state is None:
            details_last_synced_at = None
            details_synced_issue_hash = None
        else:
            details_last_synced_at = previous_state["details_last_synced_at"]
            details_synced_issue_hash = previous_state["details_synced_issue_hash"]

            if isinstance(details_last_synced_at, DateTime):
                details_last_synced_at = details_last_synced_at.isoformat()

        record = {
            "issue_id": issue_id,
            "volume_id": volume_id,
            "source_updated_at": None,
            "last_checked_at": timestamp,
            "last_fetched_at": timestamp,
            "record_hash": calculate_record_hash(issue),
            "run_id": run_id,
            "details_sync_pending" : True,
            "details_last_synced_at" : details_last_synced_at,
            "details_synced_issue_hash" : details_synced_issue_hash
        }
        records.append(record)

    return records

def merge_control_records(client: bigquery.Client, control_table_id: str, staging_table_id: str, key_field: str) -> int:

    control_table = client.get_table(control_table_id)
    staging_table = client.get_table(staging_table_id)

    columns = [column.name for column in control_table.schema]
    update_columns = [column for column in columns if column != key_field]

    if control_table.schema != staging_table.schema:
        raise ValueError("Control and staging schemas do not match")

    if key_field not in columns:
        raise ValueError(f"Key field '{key_field}' not found in schema")

    if not update_columns:
        raise ValueError("No columns available for update")

    update_clause = ",\n".join(
        f"T.{column} = S.{column}"
        for column in update_columns
    )

    insert_columns = ", ".join(columns)

    insert_values = ", ".join(
        f"S.{column}"
        for column in columns
    )

    merge_query = f"""
        MERGE `{control_table_id}` AS T
        USING `{staging_table_id}` AS S
        ON T.{key_field} = S.{key_field}

        WHEN MATCHED THEN
            UPDATE SET
                {update_clause}

        WHEN NOT MATCHED THEN
            INSERT ({insert_columns})
            VALUES ({insert_values});
    """

    merge_job = client.query(merge_query)
    merge_job.result()

    affected_rows = merge_job.num_dml_affected_rows

    print(f"Affected rows: {affected_rows}")

    return affected_rows

def update_issue_control_state(client: bigquery.Client, changes: dict[str, list[dict]], control_state: dict[int, dict], control_table_id: str, staging_table_id: str, run_id: str, extracted_at: DateTime) -> int:

    control_records = prepare_issue_control_updates(
        changes=changes,
        control_state=control_state,
        run_id=run_id,
        extracted_at=extracted_at,
    )

    print(f"Prepared control records: {len(control_records)}")

    if not control_records:
        return 0


    staging_job = load_staging_records(
        client=client,
        records=control_records,
        table_id=staging_table_id,
    )

    if staging_job.output_rows != len(control_records):
        raise RuntimeError(
            f"Staging row count mismatch: "
            f"expected {len(control_records)}, "
            f"loaded {staging_job.output_rows}"
        )

    affected_rows = merge_control_records(
        client=client,
        control_table_id=control_table_id,
        staging_table_id=staging_table_id,
        key_field="issue_id"
    )
    
    if affected_rows != len(control_records):
        raise RuntimeError(
            f"MERGE row count mismatch: "
            f"expected {len(control_records)}, "
            f"affected {affected_rows}"
        )

    return affected_rows

def get_pending_volumes(
    client: bigquery.Client,
    table_id: str
) -> list[dict]:

    query = f"""
        SELECT volume_id, record_hash, issue_count
        FROM `{table_id}`
        WHERE is_tracked IS TRUE AND issues_sync_pending IS TRUE
        ORDER BY volume_id
    """

    query_job = client.query(query)
    results = query_job.result()

    records = [dict(row) for row in results]
   
    return records

def get_pending_issues(
    client: bigquery.Client,
    table_id: str
) -> list[dict]:

    query = f"""
        SELECT issue_id, volume_id, record_hash
        FROM `{table_id}`
        WHERE details_sync_pending IS TRUE
        ORDER BY volume_id, issue_id
    """

    query_job = client.query(query)
    results = query_job.result()

    records = [dict(row) for row in results]
   
    return records

def mark_volumes_synced(
    client: bigquery.Client,
    table_id: str,
    volumes: list[dict],
    synced_at: DateTime
) -> int:
    if not volumes:
        return 0

    volume_ids = [volume['volume_id'] for volume in volumes]

    if len(volume_ids) != len(set(volume_ids)):
        raise ValueError("Duplicate volume IDs are not allowed")

    volume_structs = []

    for volume in volumes:

        struct = bigquery.StructQueryParameter(
            None,
            bigquery.ScalarQueryParameter(
                "volume_id", "INT64", volume["volume_id"]
            ),
            bigquery.ScalarQueryParameter(
                "record_hash", "STRING", volume["record_hash"]
            )
        )

        volume_structs.append(struct)

    volume_parameter = bigquery.ArrayQueryParameter(
        "volumes",
        "STRUCT",
        volume_structs
    )

    query = f"""
    UPDATE `{table_id}` AS T
    SET
        issues_sync_pending = FALSE,
        issues_last_synced_at = @synced_at,
        issues_synced_volume_hash = S.record_hash
    FROM UNNEST(@volumes) AS S
    WHERE
        T.volume_id = S.volume_id
        AND T.record_hash = S.record_hash
        AND T.is_tracked IS TRUE
        AND T.issues_sync_pending IS TRUE
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            volume_parameter,
            bigquery.ScalarQueryParameter(
                "synced_at", "TIMESTAMP", synced_at
            )
        ]
    )

    query_job = client.query(
        query,
        job_config=job_config
    )

    query_job.result()

    affected_rows = query_job.num_dml_affected_rows

    if affected_rows != len(volumes):
        raise RuntimeError(    
            f"Expected to synchronize {len(volumes)} volumes, "
            f"but synchronized {affected_rows}")

    return affected_rows

def mark_issues_synced(
    client: bigquery.Client,
    table_id: str,
    issues: list[dict],
    synced_at: DateTime
) -> int:

    if not issues:
        return 0

    issue_ids = [issue["issue_id"] for issue in issues]

    if len(issue_ids) != len(set(issue_ids)):
        raise ValueError("Duplicate issue IDs are not allowed")

    issue_structs = []

    for issue in issues:

        struct = bigquery.StructQueryParameter(
            None,
            bigquery.ScalarQueryParameter(
                "issue_id", "INT64", issue["issue_id"]
            ),
            bigquery.ScalarQueryParameter(
                "record_hash", "STRING", issue["record_hash"]
            )
        )

        issue_structs.append(struct)

    issue_parameter = bigquery.ArrayQueryParameter(
        "issues",
        "STRUCT",
        issue_structs
    )

    query = f"""
        UPDATE `{table_id}` AS T
        SET
            details_sync_pending = FALSE,
            details_last_synced_at = @synced_at,
            details_synced_issue_hash = S.record_hash
        FROM UNNEST(@issues) AS S
        WHERE
            T.issue_id = S.issue_id
            AND T.record_hash = S.record_hash
            AND T.details_sync_pending IS TRUE
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            issue_parameter,
            bigquery.ScalarQueryParameter(
                "synced_at", "TIMESTAMP", synced_at
            )
        ]
    )

    query_job = client.query(
        query,
        job_config=job_config
    )

    query_job.result()

    affected_rows = query_job.num_dml_affected_rows

    if affected_rows != len(issues):
        raise RuntimeError(
            f"Expected to synchronize {len(issues)} issues, "
            f"but synchronized {affected_rows}"
        )

    return affected_rows

def prepare_issue_detail_control_updates(
    changes: dict[str, list[dict]],
    control_state: dict[int, dict],
    run_id: str,
    extracted_at: DateTime
) -> list[dict]:

    records = []

    for detail in changes["unchanged"]:

        issue_id = detail["id"]
        record = control_state[issue_id].copy()

        record["last_checked_at"] = extracted_at.isoformat()
        record["run_id"] = run_id

        for field in ["source_updated_at", "last_fetched_at"]:
            if isinstance(record[field], DateTime):
                record[field] = record[field].isoformat()

        records.append(record)

    for detail in changes["new"] + changes["updated"]:

        record = {
            "issue_id": detail["id"],
            "volume_id": detail["volume"]["id"],
            "source_updated_at": None,
            "last_checked_at": extracted_at.isoformat(),
            "last_fetched_at": extracted_at.isoformat(),
            "record_hash": calculate_record_hash(detail),
            "run_id": run_id
        }

        records.append(record)

    return records

def update_issue_detail_control_state(
    client: bigquery.Client,
    changes: dict[str, list[dict]],
    control_state: dict[int, dict],
    control_table_id: str,
    staging_table_id: str,
    run_id: str,
    extracted_at: DateTime
) -> int:

    records = prepare_issue_detail_control_updates(
        changes=changes,
        control_state=control_state,
        run_id=run_id,
        extracted_at=extracted_at
    )

    if not records:
        return 0

    job = load_staging_records(
        client=client,
        records=records,
        table_id=staging_table_id
    )

    if job.output_rows != len(records):
        raise RuntimeError(
            f"Expected {len(records)} staging rows, "
            f"but loaded {job.output_rows}"
        )

    affected_rows = merge_control_records(
        client=client,
        control_table_id=control_table_id,
        staging_table_id=staging_table_id,
        key_field="issue_id"
    )

    if affected_rows != len(records):
        raise RuntimeError(
            f"Expected {len(records)} affected rows, "
            f"but received {affected_rows}"
        )

    return affected_rows


def get_pending_locg_issues(
    client: bigquery.Client,
    issue_sync_table_id: str,
    issue_mapping_table_id: str,
    volume_mapping_table_id: str,
    volume_control_table_id: str,
    silver_issues_table_id: str,
) -> list[dict]:
    """Retrieve mapped LoCG issues requiring variant synchronization."""

    query = f"""
    SELECT
        s.issue_id,
        s.volume_id,
        m.locg_issue_url,
        i.store_date,
        s.variant_count,
        s.last_checked_at,
        s.last_synced_at,
        s.next_check_at,
        s.sync_pending
    FROM `{issue_sync_table_id}` AS s
    INNER JOIN `{issue_mapping_table_id}` AS m
        ON s.issue_id = m.issue_id
        AND s.volume_id = m.volume_id
    INNER JOIN `{volume_mapping_table_id}` AS v
        ON s.volume_id = v.volume_id
    INNER JOIN `{volume_control_table_id}` AS c
        ON s.volume_id = c.volume_id
    INNER JOIN `{silver_issues_table_id}` AS i
        ON s.issue_id = i.issue_id
        AND s.volume_id = i.volume_id
    WHERE v.is_active = TRUE
        AND c.is_tracked = TRUE
        AND v.locg_url IS NOT NULL
        AND m.locg_issue_url IS NOT NULL
        AND (
            s.sync_pending = TRUE
            OR s.next_check_at <= CURRENT_TIMESTAMP()
        )
    ORDER BY
        s.sync_pending DESC,
        s.next_check_at ASC,
        s.issue_id ASC
    """

    rows = client.query(query).result()

    return [dict(row) for row in rows]
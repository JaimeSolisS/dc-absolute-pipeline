from google.cloud import bigquery
from datetime import datetime
from absolute_pipeline.utils import calculate_record_hash
from absolute_pipeline.control import load_staging_records

def get_variant_control_state(
    client: bigquery.Client,
    table_id: str
) -> dict[tuple[int, int], dict]:

    query = f"""
        SELECT *
        FROM `{table_id}`
    """

    query_job = client.query(query)
    results = query_job.result()

    control_state = {}

    for row in results:
        key = (row["issue_id"], row["variant_id"])

        if key in control_state:
            raise RuntimeError(
                f"Duplicate variant control key detected: {key}"
            )

        control_state[key] = dict(row)

    return control_state

def detect_variant_changes(
    records: list[dict],
    control_state: dict[tuple[int, int], dict]
) -> dict[str, list[dict]]:

    changes = {
        "new": [],
        "updated": [],
        "unchanged": []
    }

    for record in records:

        # Build composite key
        key = (record["issue_id"], record["variant_id"])

        # Calculate incoming record hash
        record_hash = calculate_record_hash(record)

        # Retrieve previous control state
        previous_state = control_state.get(key)

        # Classify record
        if previous_state is None:
            changes["new"].append(record)

        elif record_hash != previous_state["record_hash"]:
            changes["updated"].append(record)

        else:
            changes["unchanged"].append(record)

    return changes

def prepare_variant_control_records(
    changes: dict[str, list[dict]],
    control_state: dict[tuple[int, int], dict],
    run_id: str,
    extracted_at: datetime
) -> list[dict]:

    records = []
    timestamp = extracted_at.isoformat()

    # 1. Prepare unchanged variants
    for variant in changes["unchanged"]:

        key = (variant["issue_id"], variant["variant_id"])

        previous_state = control_state[key]

        record = previous_state.copy()

        record["last_checked_at"] = timestamp
        record["run_id"] = run_id

        if isinstance(record["last_fetched_at"], datetime):
            record["last_fetched_at"] = (
                record["last_fetched_at"].isoformat()
            )

        records.append(record)

    # 2. Prepare new and updated variants
    changed_variants = changes["new"] + changes["updated"]

    for variant in changed_variants:

        record = {
            "variant_id": variant["variant_id"],
            "issue_id": variant["issue_id"],
            "volume_id": variant["volume_id"],
            "record_hash": calculate_record_hash(variant),
            "last_checked_at": timestamp,
            "last_fetched_at": timestamp,
            "run_id": run_id
        }

        records.append(record)

    return records

def merge_variant_control_records(
    client: bigquery.Client,
    control_table_id: str,
    staging_table_id: str
) -> int:

    control_table = client.get_table(control_table_id)
    staging_table = client.get_table(staging_table_id)

    if control_table.schema != staging_table.schema:
        raise ValueError("Control and staging schemas do not match")

    merge_query = f"""
        MERGE `{control_table_id}` AS T
        USING `{staging_table_id}` AS S
        ON T.issue_id = S.issue_id
            AND T.variant_id = S.variant_id

        WHEN MATCHED THEN
            UPDATE SET
                T.volume_id = S.volume_id,
                T.record_hash = S.record_hash,
                T.last_checked_at = S.last_checked_at,
                T.last_fetched_at = S.last_fetched_at,
                T.run_id = S.run_id

        WHEN NOT MATCHED THEN
            INSERT (
                variant_id,
                issue_id,
                volume_id,
                record_hash,
                last_checked_at,
                last_fetched_at,
                run_id
            )
            VALUES (
                S.variant_id,
                S.issue_id,
                S.volume_id,
                S.record_hash,
                S.last_checked_at,
                S.last_fetched_at,
                S.run_id
            )
    """

    merge_job = client.query(merge_query)
    merge_job.result()

    affected_rows = merge_job.num_dml_affected_rows

    print(f"Affected rows: {affected_rows}")

    return affected_rows

def update_variant_control_state(
    client: bigquery.Client,
    changes: dict[str, list[dict]],
    control_state: dict[tuple[int, int], dict],
    control_table_id: str,
    staging_table_id: str,
    run_id: str,
    extracted_at: datetime
) -> int:

    # 1. Prepare control records
    control_records = prepare_variant_control_records(
        changes=changes,
        control_state=control_state,
        run_id=run_id,
        extracted_at=extracted_at
    )

    print(f"Prepared control records: {len(control_records)}")

    if not control_records:
        return 0

    # 2. Validate composite-key uniqueness
    keys = [
        (record["issue_id"], record["variant_id"])
        for record in control_records
    ]

    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate variant control keys detected")

    # 3. Load staging records
    staging_job = load_staging_records(
        client=client,
        records=control_records,
        table_id=staging_table_id
    )

    # 4. Validate loaded rows
    if staging_job.output_rows != len(control_records):
        raise RuntimeError(
            f"Staging row count mismatch: "
            f"expected {len(control_records)}, "
            f"loaded {staging_job.output_rows}"
        )

    # 5. Merge control records
    affected_rows = merge_variant_control_records(
        client=client,
        control_table_id=control_table_id,
        staging_table_id=staging_table_id
    )

    # 6. Validate affected rows
    if affected_rows != len(control_records):
        raise RuntimeError(
            f"MERGE row count mismatch: "
            f"expected {len(control_records)}, "
            f"affected {affected_rows}"
        )

    return affected_rows
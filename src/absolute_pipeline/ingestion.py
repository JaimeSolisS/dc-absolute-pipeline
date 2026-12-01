from google.cloud import bigquery
import datetime
from collections.abc import Callable

def prepare_volume_records(volumes, run_id, extracted_at):
    records = []

    for volume in volumes:
        record = {
            "volume_id": volume["id"], 
            "payload": volume, 
            "source_updated_at": None, 
            "extracted_at" : extracted_at.isoformat(), 
            "run_id" : run_id
        }
        records.append(record)

    return records

def load_bronze_records(client, records, table_id):

    table = client.get_table(table_id)

    # Configure the load job
    job_config = bigquery.LoadJobConfig(
        schema=table.schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND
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

def persist_record_changes(client: bigquery.Client, changes: dict[str, list[dict]], table_id: str, run_id: str, extracted_at: datetime, prepare_records: Callable) -> int:

    changed_records = changes["new"] + changes["updated"]

    if not changed_records:
        return 0

    records = prepare_records(changed_records, run_id, extracted_at)

    job = load_bronze_records(client, records, table_id)

    return job.output_rows
 
def prepare_issue_records(issues, run_id, extracted_at):
    records = []

    for issue in issues:
        record = {
            "issue_id": issue["id"], 
            "volume_id": issue["volume"]["id"], 
            "payload": issue, 
            "source_updated_at": None, 
            "extracted_at" : extracted_at.isoformat(), 
            "run_id" : run_id
        }
        records.append(record)

    return records
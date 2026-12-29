from datetime import datetime


def prepare_variant_records(
    variants: list[dict],
    run_id: str,
    extracted_at: datetime
) -> list[dict]:

    records = []
    timestamp = extracted_at.isoformat()

    for variant in variants:

        record = {
            "variant_id": variant["variant_id"],
            "issue_id": variant["issue_id"],
            "volume_id": variant["volume_id"],
            "payload": variant,
            "extracted_at": timestamp,
            "run_id": run_id
        }

        records.append(record)

    return records
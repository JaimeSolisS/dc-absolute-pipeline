from datetime import datetime, timedelta, timezone, date
from google.cloud import bigquery

def calculate_next_check_at(
    store_date: date | None,
    checked_at: datetime,
) -> datetime:
    """Calculate the next synchronization date based on issue age."""

    if store_date is None:
        interval_days = 7
    else:
        age_days = (checked_at.date() - store_date).days

        if age_days <= 30:
            interval_days = 1
        elif age_days <= 90:
            interval_days = 7
        elif age_days <= 365:
            interval_days = 30
        else:
            interval_days = 90

    return checked_at + timedelta(days=interval_days)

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
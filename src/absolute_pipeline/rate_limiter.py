from datetime import datetime, timedelta, timezone
import time

from google.cloud import bigquery
from absolute_pipeline.api_usage import get_recent_api_usage

def calculate_available_budget(
    usage: dict[str, dict],
    resource: str,
    request_limit: int = 180
) -> int:

    if request_limit <= 0:
        raise ValueError("request_limit must be positive")

    request_count = usage.get(resource, {}).get("request_count", 0)

    return max(0, request_limit - request_count)


def calculate_wait_time(
    usage: dict[str, dict],
    resource: str,
    request_limit: int = 180,
    window_minutes: int = 60
) -> float:

    if window_minutes <= 0:
        raise ValueError("window_minutes must be positive")

    available_budget = calculate_available_budget(usage, resource, request_limit)

    if available_budget > 0:
        return 0

    oldest_request_at = usage[resource]["oldest_request_at"]

    expires_at = oldest_request_at + timedelta(
        minutes=window_minutes
    )

    now = datetime.now(timezone.utc)

    wait_time = (expires_at - now).total_seconds()

    return max(0.0, wait_time)


def wait_for_available_budget(
    client: bigquery.Client,
    table_id: str,
    source: str,
    resource: str,
    request_limit: int = 180,
    window_minutes: int = 60
) -> int:

    while True:
        api_usage = get_recent_api_usage(client, table_id, source, window_minutes)

        available_budget = calculate_available_budget(api_usage, resource, request_limit)

        if available_budget > 0:
            return available_budget

        wait_time = calculate_wait_time(api_usage, resource, request_limit, window_minutes)

        sleep_seconds = max(1.0, wait_time)

        print(f"Rate limit reached for {resource}. " 
              f"Waiting {wait_time:.2f} seconds."
            )

        time.sleep(sleep_seconds)

from datetime import datetime, timedelta, timezone
import time
from collections import deque

from google.cloud import bigquery
from absolute_pipeline.api_usage import get_recent_api_usage
from absolute_pipeline.api_usage import (
    get_recent_api_usage,
    prepare_reservation_records,
    persist_api_usage_records
)

class ReservationPool:

    def __init__(
        self,
        client: bigquery.Client,
        table_id: str,
        run_id: str,
        source: str,
        resource: str,
        request_limit: int = 180,
        batch_size: int = 10,
        reservation_minutes: int = 5,
        window_minutes: int = 60
    ):
        self.client = client
        self.table_id = table_id
        self.run_id = run_id
        self.source = source
        self.resource = resource
        self.request_limit = request_limit
        self.batch_size = batch_size
        self.reservation_minutes = reservation_minutes
        self.window_minutes = window_minutes

        self._reservations: deque[dict] = deque()


    def _discard_expired(self) -> None:
        while self._reservations:
            now = datetime.now(timezone.utc)
            reservation = self._reservations[0]
            deadline = datetime.fromisoformat(reservation["send_deadline_at"])
            if now >= deadline:
                self._reservations.popleft()
            else:
                break

    def _refill(self) -> None:
        records = reserve_request_batch(self.client, self.table_id, self.run_id, self.source, self.resource, self.request_limit, self.batch_size, self.reservation_minutes, self.window_minutes)

        self._reservations.extend(records)

    def acquire(self) -> dict:

        while True:
            self._discard_expired()

            if self._reservations:
                return self._reservations.popleft()

            self._refill()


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
    request_limit: int = 180
) -> float:

    available_budget = calculate_available_budget(usage, resource, request_limit)

    if available_budget > 0:
        return 0.0

    next_available_at = usage[resource]["next_available_at"]

    now = datetime.now(timezone.utc)

    wait_time = (next_available_at - now).total_seconds()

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

        wait_time = calculate_wait_time(api_usage, resource, request_limit)

        sleep_seconds = max(1.0, wait_time)

        print(f"Rate limit reached for {resource}. " 
              f"Waiting {wait_time:.2f} seconds."
            )

        time.sleep(sleep_seconds)

def reserve_request_batch(
    client: bigquery.Client,
    table_id: str,
    run_id: str,
    source: str,
    resource: str,
    request_limit: int = 180,
    batch_size: int = 10,
    reservation_minutes: int = 5,
    window_minutes: int = 60
) -> list[dict]:

    if request_limit <= 0:
        raise ValueError("request_limit must be positive")

    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    if reservation_minutes <= 0:
        raise ValueError("reservation_minutes must be positive")

    if window_minutes <= 0:
        raise ValueError("window_minutes must be positive")

    available_budget = wait_for_available_budget(
        client=client,
        table_id=table_id,
        source=source,
        resource=resource,
        request_limit=request_limit,
        window_minutes=window_minutes
    )

    effective_batch_size = min(batch_size, available_budget)

    records = prepare_reservation_records(
        run_id=run_id,
        source=source,
        resource=resource,
        batch_size=effective_batch_size,
        reservation_minutes=reservation_minutes,
        window_minutes=window_minutes
    )

    persist_api_usage_records(
        client=client,
        records=records,
        table_id=table_id
    )

    return records


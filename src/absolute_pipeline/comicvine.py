import requests
import time

from datetime import datetime, timezone

from absolute_pipeline.rate_limiter import ReservationPool
from absolute_pipeline.api_usage import prepare_request_result, flush_pending_results

def fetch_paginated_results(
    api_key: str,
    base_url: str,
    endpoint: str,
    pool: ReservationPool,
    pending_results: list[dict],
    filters: str | None = None,
    limit: int = 100,
    request_delay: float = 2.0
) -> list[dict]:

    if not api_key:
        raise ValueError("API key is required")

    if not 1 <= limit <= 100:
        raise ValueError("Limit must be between 1 and 100")

    if request_delay < 0:
        raise ValueError("Request delay cannot be negative")

    resource = endpoint.strip("/")

    if pool.resource != resource:
        raise ValueError(
            f"Reservation pool resource '{pool.resource}' "
            f"does not match endpoint '{resource}'"
        )

    url = f"{base_url.rstrip('/')}/{endpoint.lstrip('/')}"

    headers = {
        "User-Agent": "absolutePipeline"  
    }   

    all_results = []
    offset = 0

    while True:
        params = {
            "api_key": api_key,
            "format": "json", 
            "limit" : limit,
            "offset" : offset, 
            #"field_list": "id,name,count_of_issues,date_last_updated,last_issue,publisher,start_year"
        }

        if filters is not None:
            params["filter"] = filters

        ##response = requests.get(url=url, params=params, headers=headers, timeout=30)
        ##response.raise_for_status()
        ##data = response.json()

        data = execute_api_request(
            url=url,
            params=params,
            headers=headers,
            pool=pool,
            pending_results=pending_results
        )

        #if data["status_code"] != 1:
        #    raise RuntimeError(f"Comic Vine API error: {data.get('error')}")

        flush_pending_results(
                    client=pool.client,
                    pending_results=pending_results,
                    table_id=pool.table_id,
                    staging_table_id=f"{pool.table_id}_staging",
                    batch_size=pool.batch_size
                )

        results = data["results"]
        number_of_total_results = data["number_of_total_results"]
        all_results.extend(results)

        print(f"Fetched {len(results)} records. Accum Records: {len(all_results)}. Number of total results: {number_of_total_results}")

        if len(all_results) >= number_of_total_results:
            break

        if not results:
            raise RuntimeError("Unexpected empty page before pagination completed")

        offset += len(results)
        print("waiting...")
        time.sleep(request_delay)

    print(f"Final count: {len(all_results)}")

    return all_results


def fetch_issues( api_key: str, base_url: str, volume_ids: list[int],  pool: ReservationPool, pending_results: list[dict],request_delay: float = 2.0) -> list[dict]: 
    
    if pool.resource != "issues":
        raise ValueError("Reservation pool must use issues resource")

    if request_delay < 0:
        raise ValueError("Request delay cannot be negative")
    
    all_issues = []
    for index, volume_id in enumerate(volume_ids):
        filters = f"volume:{volume_id}"
        print(f"Fetching volume {volume_id} "f"({index + 1}/{len(volume_ids)})")
        issues = fetch_paginated_results(api_key=api_key,
                                        base_url=base_url,
                                        endpoint="issues/",
                                        pool=pool,
                                        pending_results=pending_results,
                                        filters=filters,
                                        limit=100,
                                        request_delay=request_delay)
        all_issues.extend(issues)

        if index < len(volume_ids) - 1:
            time.sleep(request_delay)

    print(f"Total issues fetched: {len(all_issues)}")
    return all_issues

def fetch_issue_details(
    api_key: str,
    base_url: str,
    issue_id: int,
    pool: ReservationPool,
    pending_results: list[dict]
) -> dict:

    if not api_key:
        raise ValueError("api_key cannot be empty")

    if issue_id <= 0:
        raise ValueError("issue_id must be positive")

    if pool.resource != "issue":
            raise ValueError("Reservation pool must use issue resource")

    url = f"{base_url.rstrip('/')}/issue/4000-{issue_id}/"

    headers = {
            "User-Agent": "absolutePipeline"  
        }   

    params = {
                "api_key": api_key,
                "format": "json", 
   }

    data = execute_api_request(
                url=url,
                params=params,
                headers=headers,
                pool=pool,
                pending_results=pending_results
    )

    flush_pending_results(
                        client=pool.client,
                        pending_results=pending_results,
                        table_id=pool.table_id,
                        staging_table_id=f"{pool.table_id}_staging",
                        batch_size=pool.batch_size
                    )

    results = data.get("results")

    if not isinstance(results, dict):
         raise RuntimeError("Expected issue details to be a dictionary")

    if results.get("id") != issue_id:
        raise RuntimeError(
        f"Expected issue ID {issue_id}, "
        f"but received {results.get('id')}"
    )

    volume = results.get("volume")

    if not isinstance(volume, dict):
        raise RuntimeError(
            f"Invalid volume object for issue {issue_id}"
        )

    volume_id = volume.get("id")

    if type(volume_id) is not int or volume_id <= 0:
        raise RuntimeError(
            f"Invalid volume ID for issue {issue_id}: {volume_id}"
        )

    return results

def fetch_pending_issue_details(
    api_key: str,
    base_url: str,
    pending_issues: list[dict],
    pool: ReservationPool,
    pending_results: list[dict],
    request_delay: float = 2.0
) -> list[dict]:

    if request_delay < 0:
        raise ValueError("request_delay cannot be negative")

    if pool.resource != "issue":
        raise ValueError("Reservation pool must use issue resource")

    all_results = []

    for index, issue in enumerate(pending_issues):

        issue_id = issue["issue_id"]
        expected_volume_id = issue["volume_id"]

        results = fetch_issue_details(
            api_key=api_key,
            base_url=base_url,
            issue_id=issue_id,
            pool=pool,
            pending_results=pending_results
        )

        received_volume_id = results["volume"]["id"]

        if received_volume_id != expected_volume_id:
            raise RuntimeError(
                f"Volume ID mismatch for issue {issue_id}: "
                f"expected {expected_volume_id}, "
                f"received {received_volume_id}"
            )

        all_results.append(results)

        if index < len(pending_issues) - 1:
            time.sleep(request_delay)

    return all_results

    
def execute_api_request(
    url: str,
    params: dict,
    headers: dict,
    pool: ReservationPool,
    pending_results: list[dict],
    timeout: int = 30
) -> dict:

    while True:

        reservation = pool.acquire()

        deadline = datetime.fromisoformat(
            reservation["send_deadline_at"]
        )

        requested_at = datetime.now(timezone.utc)

        if requested_at < deadline:
            break

    status_code = None
    api_status_code = None
    start_time = time.perf_counter()

    try:
        response = requests.get(
            url=url,
            params=params,
            headers=headers,
            timeout=timeout,
            allow_redirects=False
        )

        status_code = response.status_code

        if status_code != 200:
            raise RuntimeError(
                f"HTTP request failed: {status_code}"
            )

        data = response.json()

        api_status_code = data.get("status_code")

        if api_status_code != 1:
            raise RuntimeError(
                f"Comic Vine API error: {data.get('error')}"
            )

        return data

    finally:

        duration_ms = int(
            (time.perf_counter() - start_time) * 1000
        )

        result = prepare_request_result(
            reservation=reservation,
            requested_at=requested_at,
            status_code=status_code,
            api_status_code=api_status_code,
            duration_ms=duration_ms
        )

        pending_results.append(result)







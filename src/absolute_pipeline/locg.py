"""League of Comic Geeks metadata retrieval and HTML parsing.

Use network functions only with authorized automated access. The caller is
responsible for request pacing and pagination. No images are downloaded.
"""

from urllib.parse import parse_qs, urljoin, urlparse
import re

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://leagueofcomicgeeks.com"
REQUEST_TIMEOUT = 30
CRAWL_DELAY = 30  # Provisional; verify the current source policy.
DEFAULT_HEADERS = {
    "User-Agent": "AbsolutePipeline/0.1 (Personal research project)",
    "Accept": "text/html,application/xhtml+xml,application/json",
}


def extract_series_id(series_url: str) -> int:
    """Extract the numeric series ID from a LoCG series URL."""
    parsed = urlparse(series_url)
    match = re.fullmatch(r"/comics/series/([0-9]+)(?:/[^/]+)?/?", parsed.path)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "leagueofcomicgeeks.com"
        or match is None
    ):
        raise ValueError(f"Invalid LoCG series URL: {series_url!r}")
    return int(match.group(1))


def fetch_series_issues(
    series_url: str,
    *,
    offset: int = 0,
    formats: tuple[int, ...] = (1,),
    title: str = "absolute",
    timeout: int = REQUEST_TIMEOUT,
) -> dict:
    """Fetch one filtered listing response, not necessarily the full series.

    Format 1 selects regular issues. Other publication formats and pagination
    semantics must be validated separately. HTTP errors propagate to the caller.
    """
    if offset < 0 or not formats:
        raise ValueError("A nonnegative offset and at least one format are required.")

    params = {
        "addons": 1,
        "list": "search",
        "list_mode_offset": offset,
        "list_option": "",
        "list_filter": "",
        "list_refinement": "",
        "user_id": 0,
        "view": "thumbs",
        "order": "date-desc",
        "format[]": list(formats),
        "media_format": "",
        "date_type": "",
        "date": "",
        "date_end": "",
        "series_id": extract_series_id(series_url),
        "character": "",
        "title": title,
    }
    response = requests.get(
        f"{BASE_URL}/comic/get_comics",
        params=params,
        headers=DEFAULT_HEADERS,
        timeout=timeout,
    )
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, dict) or not isinstance(data.get("list"), str):
        raise ValueError("Unexpected LoCG listing response: missing HTML list.")
    return data


def extract_issue_urls(html: str) -> list[str]:
    """Extract unique main issue URLs, ignoring variant links."""
    soup = BeautifulSoup(html, "html.parser")
    issue_urls = set()
    for link in soup.select("a[href]"):
        url = urljoin(BASE_URL, link["href"])
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.hostname != "leagueofcomicgeeks.com":
            continue
        if not re.fullmatch(r"/comic/[0-9]+/[^/]+/?", parsed.path):
            continue
        if "variant" in parse_qs(parsed.query, keep_blank_values=True):
            continue
        issue_urls.add(f"{BASE_URL}{parsed.path.rstrip('/')}")
    return sorted(issue_urls)


def extract_issue_number(issue_url: str) -> str:
    """Extract a regular numeric issue number; reject unsupported slugs."""
    slug = urlparse(issue_url).path.rstrip("/").rsplit("/", 1)[-1]
    match = re.search(r"-([0-9]+)$", slug)
    if match is None:
        raise ValueError(f"Unsupported issue number in URL: {issue_url!r}")
    return match.group(1)


def prepare_issue_records(volume_id: int, issue_urls: list[str]) -> list[dict]:
    """Prepare regular-series candidates for matching against Comic Vine."""
    records = []
    seen_numbers = set()
    for url in dict.fromkeys(issue_urls):
        issue_number = extract_issue_number(url)
        if issue_number in seen_numbers:
            raise ValueError(f"Ambiguous issue number {issue_number} for volume {volume_id}.")
        seen_numbers.add(issue_number)
        records.append({
            "volume_id": volume_id,
            "issue_number": issue_number,
            "locg_issue_url": url,
        })
    return records


def fetch_issue_page(issue_url: str, *, timeout: int = REQUEST_TIMEOUT) -> str:
    """Retrieve an individual main issue page without downloading images."""
    parsed = urlparse(issue_url)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "leagueofcomicgeeks.com"
        or not re.fullmatch(r"/comic/[0-9]+/[^/]+/?", parsed.path)
        or "variant" in parse_qs(parsed.query, keep_blank_values=True)
    ):
        raise ValueError(f"Invalid main issue URL: {issue_url!r}")
    response = requests.get(issue_url, headers=DEFAULT_HEADERS, timeout=timeout)
    response.raise_for_status()
    return response.text


def extract_variant_covers(
    html: str,
    volume_id: int,
    issue_id: int,
    issue_url: str,
) -> list[dict]:
    """Extract variant records from the matched issue's HTML.

    Large image URLs are derived, not verified. Conflicting duplicate IDs or
    incomplete metadata raise errors instead of silently dropping records.
    An empty result does not establish that the source has no variants.
    """
    soup = BeautifulSoup(html, "html.parser")
    parent_path = urlparse(issue_url).path.rstrip("/")
    records = {}
    for link in soup.select("a[href]"):
        variant_url = urljoin(BASE_URL, link["href"])
        parsed = urlparse(variant_url)
        if parsed.hostname != "leagueofcomicgeeks.com" or parsed.scheme != "https":
            continue
        if parsed.path.rstrip("/") != parent_path:
            continue
        params = parse_qs(parsed.query, keep_blank_values=True)
        if "variant" not in params:
            continue
        # Ignore text-only navigation links; cover cards contain an image.
        image = link.select_one("img")
        if image is None:
            continue
        ids = params["variant"]
        if len(ids) != 1 or not re.fullmatch(r"[0-9]+", ids[0]):
            raise ValueError(f"Invalid variant ID: {variant_url!r}")
        variant_id = int(ids[0])
        variant_name = link.get("title", "").strip()
        medium_url = image.get("data-src", "").strip()
        if not variant_name or not medium_url:
            raise ValueError(f"Incomplete metadata for variant {variant_id}.")
        image_parsed = urlparse(medium_url)
        if image_parsed.scheme != "https" or "/medium-" not in image_parsed.path:
            raise ValueError(f"Unsupported image URL for variant {variant_id}.")
        large_url = image_parsed._replace(
            path=image_parsed.path.replace("/medium-", "/large-", 1)
        ).geturl()
        record = {
            "volume_id": volume_id,
            "issue_id": issue_id,
            "variant_id": variant_id,
            "variant_name": variant_name,
            "image_medium_url": medium_url,
            "image_large_url": large_url,
            "variant_url": f"{BASE_URL}{parent_path}?variant={variant_id}",
        }
        if variant_id in records and records[variant_id] != record:
            raise ValueError(f"Conflicting metadata for variant {variant_id}.")
        records[variant_id] = record
    return list(records.values())

from datetime import date, datetime, timedelta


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
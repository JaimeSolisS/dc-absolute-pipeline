from .extraction import extract_issue_number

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
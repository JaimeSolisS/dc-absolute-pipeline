# Absolute Pipeline

An end-to-end data engineering project designed to collect, process, store, and serve comic book metadata and variant covers from DC Comics' Absolute Universe.

The project focuses on incremental data ingestion, efficient API consumption, data quality, historical tracking, cloud infrastructure, and automated data pipelines.

**Project status:** In development — Incremental volume, issue and issue detail ingestion implemented. Initial issue detail backfill completed; final integrity checks and pipeline integration remain.

**Last updated:** December 3, 2026.

## Overview

Absolute Pipeline integrates two independent data sources:

- **Comic Vine:** Primary source for comic book volumes, issues, and detailed issue metadata.
- **League of Comic Geeks (LoCG):** Secondary source for variant cover metadata and cover images.

The data will eventually power a web application where users can explore the Absolute Universe, browse comic book releases, and discover their variant covers.

The project is also intended as a hands-on learning experience covering the complete data engineering lifecycle, from source exploration to production deployment.

## Objectives

- Build a reliable and maintainable data ingestion pipeline.
- Minimize external API calls through cascading incremental extraction.
- Preserve historical source records.
- Detect new and modified records using content hashing.
- Maintain synchronization state across pipeline executions.
- Implement idempotent data processing.
- Transform raw data into analytics-ready and application-ready datasets.
- Collect variant cover metadata through an independent pipeline.
- Automate infrastructure provisioning and pipeline execution.
- Serve curated comic book metadata and cover images through a web application.

## Architecture

### Current Architecture

```mermaid
flowchart TD
    A[Comic Vine API] --> V[Volume Extraction]
    V --> VC[Volume Change Detection]
    CV[Control Volumes] --> VC
    VC --> VB[Bronze Volumes - changed records]
    VB --> VS[Volume Control Staging and MERGE]
    VS --> CV
    CV --> SEL[Tracked Volume Selection - notebook]
    A --> I[Paginated Issue Extraction]
    SEL --> I
    I --> IC[Issue Change Detection]
    CI[Control Issues] --> IC
    IC --> IB[Bronze Issues - changed records]
    IB --> IS[Issue Control Staging and MERGE]
    IS --> CI
    CV --> PV[Pending volume selection and hash-guarded confirmation]
    CI --> PI[Pending issue selection and hash-guarded confirmation]
    PI --> D[Issue Detail Extraction - batches of 20]
    A --> D
    D --> DC[Detail Change Detection]
    CD[Control Issue Details] --> DC
    DC --> DB[Bronze Issue Details - changed records]
    DB --> DS[Detail Control Staging and MERGE]
    DS --> CD
    CD --> CONF[Hash-guarded issue synchronization confirmation]
    CONF --> CI
    AU[API usage and reservation helpers] --> RL[Per-resource rate limiter]
    RL --> HTTP[Shared HTTP request wrapper]
    RT[Run and step tracking helpers] --> CT[BigQuery Control]
    AU --> CT
```

Volume, issue and issue detail workflows are implemented in separate notebooks using reusable Python modules. Bronze writes are skipped for unchanged records; Control preparation preserves their last fetched timestamp. The diagram shows the logical flow and separately implemented safeguards, not an automated orchestrator. The original notebooks still require regression validation with the new helpers.

The latest volume extraction returned 174 unchanged volumes, including 23 tracked volumes. Phase 3 ingested 162 unique issues from the tracked catalog. A read-only BigQuery consistency check passed, and replaying the same payloads classified all 162 as unchanged. Persistent API reservations, rate limiting, run tracking and downstream synchronization helpers are now implemented and component-tested. Live issue detail HTTP extraction and batch processing have been exercised successfully. Automated cascading execution, volume/issue regression and failure recovery remain pending.

### Target Architecture

```mermaid
flowchart TD
    subgraph Sources
        CV[Comic Vine API]
        LOCG[League of Comic Geeks]
    end

    subgraph ComicVinePipeline
        V[Volume Extraction]
        VC[Volume Change Detection]
        I[Issue Extraction]
        IC[Issue Change Detection]
        ID[Issue Details Extraction]

        V --> VC --> VS[Volume Issue Sync Selection] --> I --> IC --> DS[Issue Detail Sync Selection] --> ID
    end

    subgraph VariantCoverPipeline
        SM[Source ID Mapping]
        VE[Variant Cover Extraction]
        VD[Variant Change Detection]

        SM --> VE --> VD
    end

    CV --> RL[Shared per-resource rate limiter]
    RL --> V
    RL --> I
    RL --> ID
    RT[Run and step tracking] --> C
    RL <--> C
    LOCG --> SM

    VC --> B
    IC --> B
    ID --> B
    VD --> B

    B[BigQuery Bronze] --> S[dbt Silver]
    S --> G[dbt Gold]

    C[BigQuery Control] <--> VC
    C <--> IC
    C <--> VD

    G --> D[Amazon DynamoDB]
    VD --> S3[Amazon S3]

    D --> W[Web Application]
    S3 --> W
```

The target architecture is subject to refinement as the project evolves. The orchestration, deployment, and serving-layer technologies have not been finalized.

## Technology Stack

| Technology            | Purpose                               | Status           |
| --------------------- | ------------------------------------- | ---------------- |
| Python 3.13           | Data ingestion and processing         | Implemented      |
| uv                    | Dependency and environment management | Implemented      |
| Jupyter               | Data exploration and prototyping      | Implemented      |
| requests              | HTTP client                           | Implemented      |
| pandas                | Data exploration and validation       | Implemented      |
| python-dotenv         | Environment configuration             | Implemented      |
| Google BigQuery       | Data warehouse                        | Implemented      |
| hashlib / SHA-256     | Record change detection               | Implemented      |
| BeautifulSoup         | Variant cover HTML parsing            | Proof of concept |
| Hatchling             | Python package management             | Implemented      |
| pytest                | Automated testing                     | Planned          |
| Ruff                  | Linting and formatting                | Planned          |
| dbt                   | Data transformation                   | Planned          |
| Google Cloud Storage  | Optional raw object storage           | Under evaluation |
| Google Cloud Run Jobs | Pipeline execution                    | Proposed         |
| Apache Airflow        | Pipeline orchestration                | Under evaluation |
| Terraform             | Infrastructure as Code                | Planned          |
| GitHub Actions        | CI/CD                                 | Planned          |
| Amazon S3             | Cover image storage                   | Proposed         |
| Amazon DynamoDB       | Application serving layer             | Proposed         |

## Data Sources

### Comic Vine

Comic Vine is the primary source of comic book metadata.

- Website: https://comicvine.gamespot.com/
- API: https://comicvine.gamespot.com/api/

The pipeline will consume the following resources:

| Resource      | Description                                |
| ------------- | ------------------------------------------ |
| Volumes       | Comic book series and volume metadata      |
| Issues        | Individual comic book issues               |
| Issue Details | Detailed information for individual issues |

The initial volume discovery process searches for volumes containing the term `Absolute`.

A preliminary tracking rule identifies relevant volumes using:

- DC Comics as the publisher.
- A starting year of 2024 or later.
- Exclusion of unrelated Absolute Power volumes.

This rule is provisional and will eventually be replaced or complemented by an explicitly maintained catalog of tracked volumes.

Raw source records are preserved independently of these filtering rules. All discovered volumes remain in Bronze and Control; only tracked volumes are eligible for downstream issue extraction. This design was explicitly retained rather than restricting Bronze or Control to tracked volumes.

### Comic Vine Usage Constraints

The supplied Terms of Use specify non-commercial use, 200 requests per resource per hour, velocity detection, response caching recommendations, attribution with links back to Comic Vine, and restrictions on competing products, manipulation, reproduction, and redistribution.

The project is a personal learning exercise. Comic Vine data use for the current ingestion was confirmed by the project owner. Public redistribution and application publication rights have not been independently verified. Non-commercial use alone does not establish permission for redistribution.

### League of Comic Geeks

League of Comic Geeks is the selected secondary source for variant cover information.

- Website: https://leagueofcomicgeeks.com/

Example series:

https://leagueofcomicgeeks.com/comics/series/178012/absolute-batman

Example issue:

https://leagueofcomicgeeks.com/comic/1669159/absolute-batman-23

Variant covers are collected independently from Comic Vine and are not part of the Comic Vine ingestion pipeline.

#### API Investigation

The Himon Python library was identified as a potential API client.

- Repository: https://github.com/Buried-In-Code/Himon
- Documentation: https://himon.readthedocs.io/en/stable/

Himon documents support for comic variants and cover metadata. However, official API access, credential availability, and image URL retrieval have not been confirmed.

Himon is not currently a project dependency.

#### HTML Extraction Proof of Concept

An initial HTML extraction experiment was successfully performed using `requests` and `BeautifulSoup`.

Initial HTTP requests returned a Cloudflare HTTP 403 response. A subsequent request using an application-identifying User-Agent and standard HTTP headers returned HTTP 200.

The retrieved page contained the expected comic information and variant cover links.

| Validation                  | Result                      |
| --------------------------- | --------------------------- |
| Comic                       | Absolute Batman #23         |
| LoCG series ID              | 178012                      |
| LoCG issue ID               | 1669159                     |
| HTTP status                 | 200                         |
| Page title                  | Absolute Batman #23 Reviews |
| Variant links discovered    | 144                         |
| HTML parsing                | Successful                  |
| Browser automation required | Not for the tested request  |
| Unique variant count        | Pending validation          |
| Image completeness          | Pending validation          |

Each variant link contains useful metadata, including:

- Issue identifier.
- Variant identifier.
- Variant title.
- Full comic and variant title.
- Cover image URL.
- Variant page URL.

Example extracted record:

```json
{
    "issue_id": 1669159,
    "variant_id": 2337629,
    "variant_name": "Cover B Jeffrey Spokes Variant",
    "full_title": "Absolute Batman #23 Cover B Jeffrey Spokes Variant",
    "image_url": "https://s3.amazonaws.com/comicgeeks/comics/covers/medium-2337629.jpg?1791656318",
    "variant_url": "https://leagueofcomicgeeks.com/comic/1669159/absolute-batman-23?variant=2337629"
}
```

Cover images use lazy loading. Their original URLs are available through the HTML `data-src` attribute.

This makes it technically possible to extract multiple variant cover records from a single issue page without requesting every individual variant page.

#### Access and Usage Constraints

The inspected `robots.txt` contains:

```text
User-agent: *
Crawl-delay: 30.00
```

The proposed extraction strategy will respect a minimum 30-second interval between page requests and avoid concurrent requests.

Successful HTML retrieval does not establish permission to scrape, download, store, or redistribute content.

Automated access permissions, terms of use, image usage rights, and long-term extraction stability must be verified before production implementation.

The variant cover pipeline is deferred until the primary Comic Vine pipeline is completed.

## Data Architecture

The project follows a layered data architecture using BigQuery.

### Bronze Layer

The Bronze layer stores raw source records with minimal transformations.

Records are append-only, allowing historical versions of source data to be preserved.

| Table                   | Description                       | Status      |
| ----------------------- | --------------------------------- | ----------- |
| `bronze.volumes`        | Raw Comic Vine volume records     | Implemented |
| `bronze.issues`         | Raw Comic Vine issue records      | Implemented |
| `bronze.issue_details`  | Detailed Comic Vine issue records | Implemented |
| `bronze.variant_covers` | Raw LoCG variant cover records    | Planned     |

#### Volume Schema

Table: `bronze.volumes`

| Column              | Type      | Mode     |
| ------------------- | --------- | -------- |
| `volume_id`         | INT64     | REQUIRED |
| `payload`           | JSON      | REQUIRED |
| `source_updated_at` | TIMESTAMP | NULLABLE |
| `extracted_at`      | TIMESTAMP | REQUIRED |
| `run_id`            | STRING    | REQUIRED |

Partitioning:

- Daily partitioning by `extracted_at`.

Clustering:

- `volume_id`.

The original source response is preserved in the `payload` column.

The `source_updated_at` field remains nullable until the source timestamp format and timezone semantics are validated.

#### Issue Schema

Table: `bronze.issues`

| Column              | Type      | Mode     |
| ------------------- | --------- | -------- |
| `issue_id`          | INT64     | REQUIRED |
| `volume_id`         | INT64     | REQUIRED |
| `payload`           | JSON      | REQUIRED |
| `source_updated_at` | TIMESTAMP | NULLABLE |
| `extracted_at`      | TIMESTAMP | REQUIRED |
| `run_id`            | STRING    | REQUIRED |

Daily partitioning by `extracted_at`; clustering by `volume_id`, `issue_id`. Source timestamps remain nullable pending timezone verification.

#### Issue Detail Schema

Table: `bronze.issue_details`. Uses the same schema, daily partitioning and clustering as `bronze.issues`. Full detail payloads are preserved as JSON, including available character, person, team, location, concept, object and story arc credits and first appearances. `source_updated_at` remains nullable until source timezone semantics are verified.

### Control Layer

The Control layer maintains synchronization state independently from historical Bronze records.

| Table                           | Purpose                              | Status      |
| ------------------------------- | ------------------------------------ | ----------- |
| `control.volumes`               | Volume synchronization state         | Implemented |
| `control.volumes_staging`       | Temporary volume state loading       | Implemented |
| `control.issues`                | Issue synchronization state          | Implemented |
| `control.issues_staging`        | Temporary issue state loading        | Implemented |
| `control.issue_details`         | Issue detail synchronization state   | Implemented |
| `control.issue_details_staging` | Temporary detail state loading       | Implemented |
| `control.pipeline_runs`         | Pipeline execution tracking          | Implemented |
| `control.pipeline_run_steps`    | Step execution and record metrics    | Implemented |
| `control.api_usage`             | API reservations and request results | Implemented |
| `control.api_usage_staging`     | Batched request result updates       | Implemented |
| `control.volume_source_mapping` | Comic Vine to LoCG volume mapping    | Planned     |
| `control.issue_source_mapping`  | Comic Vine to LoCG issue mapping     | Planned     |
| `control.variant_covers`        | Variant cover synchronization state  | Planned     |

#### Volume Control Schema

Table: `control.volumes` (same schema as `control.volumes_staging`)

| Column                      | Type      | Mode     |
| --------------------------- | --------- | -------- |
| `volume_id`                 | INT64     | REQUIRED |
| `issue_count`               | INT64     | NULLABLE |
| `last_issue_id`             | INT64     | NULLABLE |
| `source_updated_at`         | TIMESTAMP | NULLABLE |
| `last_checked_at`           | TIMESTAMP | REQUIRED |
| `last_fetched_at`           | TIMESTAMP | REQUIRED |
| `record_hash`               | STRING    | REQUIRED |
| `is_tracked`                | BOOL      | REQUIRED |
| `run_id`                    | STRING    | REQUIRED |
| `issues_sync_pending`       | BOOL      | NULLABLE |
| `issues_last_synced_at`     | TIMESTAMP | NULLABLE |
| `issues_synced_volume_hash` | STRING    | NULLABLE |

Important field definitions:

- `issue_count`: Number of issues reported by the source, not the number currently stored in BigQuery.
- `last_checked_at`: Most recent successful source verification.
- `last_fetched_at`: Most recent successful persistence of the source record in Bronze.
- `record_hash`: SHA-256 hash of the source payload.
- `is_tracked`: Indicates whether the volume is included in the monitored catalog.
- `run_id`: Identifier of the pipeline execution associated with the state.

#### Control State Initialization

The initial control state is generated from the latest available Bronze record for each volume.

The initialization process:

1. Retrieves the latest Bronze record per volume.
2. Extracts relevant metadata from the JSON payload.
3. Calculates the record hash.
4. Determines whether the volume is tracked.
5. Loads records into a staging table.
6. Executes an insert-only BigQuery `MERGE`.

The staging load uses an explicit schema and `WRITE_TRUNCATE`.

Existing control records are not overwritten during initialization.

#### Incremental Control Synchronization

After successful Bronze persistence, prepare Control records, load staging using the explicit target schema and `WRITE_TRUNCATE`, validate the loaded row count, and execute an upsert MERGE. New records are inserted; existing records are updated. Unchanged records advance `last_checked_at` without advancing `last_fetched_at` or changing the source hash. The shared staging table assumes a single active execution.

#### Issue Control Schema

Table: `control.issues` (same schema as `control.issues_staging`)

| Column                      | Type      | Mode     |
| --------------------------- | --------- | -------- |
| `issue_id`                  | INT64     | REQUIRED |
| `volume_id`                 | INT64     | REQUIRED |
| `source_updated_at`         | TIMESTAMP | NULLABLE |
| `last_checked_at`           | TIMESTAMP | REQUIRED |
| `last_fetched_at`           | TIMESTAMP | REQUIRED |
| `record_hash`               | STRING    | REQUIRED |
| `run_id`                    | STRING    | REQUIRED |
| `details_sync_pending`      | BOOL      | NULLABLE |
| `details_last_synced_at`    | TIMESTAMP | NULLABLE |
| `details_synced_issue_hash` | STRING    | NULLABLE |

One logical row per issue ID; no partitioning or clustering. Staging uses WRITE_TRUNCATE and the destination schema. The initial load and Control MERGE were validated through BigQuery consistency queries.

#### Issue Detail Control Schema

Tables: `control.issue_details` and `control.issue_details_staging`.

| Column              | Type      | Mode     |
| ------------------- | --------- | -------- |
| `issue_id`          | INT64     | REQUIRED |
| `volume_id`         | INT64     | REQUIRED |
| `source_updated_at` | TIMESTAMP | NULLABLE |
| `last_checked_at`   | TIMESTAMP | REQUIRED |
| `last_fetched_at`   | TIMESTAMP | REQUIRED |
| `record_hash`       | STRING    | REQUIRED |
| `run_id`            | STRING    | REQUIRED |

One logical row per issue ID; no partitioning or clustering. Staging uses WRITE_TRUNCATE with the destination schema. Detail hashes represent full detail payloads, independently of the parent issue-list hash.

#### Downstream Synchronization State

Implemented directly in the volume and issue Control tables and their staging schemas rather than in a separate state table. The migration initializes tracked volumes using existing issue-ingestion evidence and marks existing issues as pending detail synchronization. Exact post-migration counts are not reported here as independently verified.

| Event                                   | Pending state | Previous successful synchronization |
| --------------------------------------- | ------------- | ----------------------------------- |
| New tracked volume or new issue         | TRUE          | NULL                                |
| New untracked volume                    | FALSE         | NULL                                |
| Changed tracked volume or changed issue | TRUE          | Preserve timestamp and hash         |
| Unchanged record                        | Preserve      | Preserve                            |
| Successful downstream synchronization   | FALSE         | Set timestamp and processed hash    |

`get_pending_volumes()` selects tracked pending volumes; `get_pending_issues()` selects pending issues. Both return identifier/hash snapshots. Issue selection currently assumes issues belong to tracked volumes. Existing volume tracking flags are preserved; catalog membership changes require additional handling.

`mark_volumes_synced()` and `mark_issues_synced()` use parameterized `ARRAY<STRUCT>` batch updates. Confirmation requires matching identifiers and current hashes, a pending flag, and (for volumes) active tracking. Duplicate input IDs are rejected and empty input returns zero. Confirm only after successful downstream Bronze persistence and Control updates. A row-count mismatch raises an error but does not roll back successful rows. The helpers are component-tested; coordinator integration and concurrency safeguards remain pending.

#### API Usage Schema

Table: `control.api_usage` (daily partition by `reserved_at`, clustered by `source`, `resource`). `control.api_usage_staging` uses the same schema without partitioning.

| Column(s)                                                   | Type      | Mode     |
| ----------------------------------------------------------- | --------- | -------- |
| `request_id`, `run_id`, `source`, `resource`                | STRING    | REQUIRED |
| `reserved_at`, `send_deadline_at`, `reservation_expires_at` | TIMESTAMP | REQUIRED |
| `requested_at`                                              | TIMESTAMP | NULLABLE |
| `status`                                                    | STRING    | REQUIRED |
| `status_code`, `api_status_code`, `duration_ms`             | INT64     | NULLABLE |

Statuses: `reserved`, `completed`, `failed`. Reservations are persisted before HTTP calls; results update existing reserved rows in batches.

#### Pipeline Run Tracking Schemas

Table: `control.pipeline_runs` (daily partition by `started_at`, clustered by `pipeline_name`, `status`).

| Column(s)                                           | Type      | Mode     |
| --------------------------------------------------- | --------- | -------- |
| `run_id`, `pipeline_name`, `trigger_type`, `status` | STRING    | REQUIRED |
| `started_at`                                        | TIMESTAMP | REQUIRED |
| `finished_at`                                       | TIMESTAMP | NULLABLE |
| `duration_ms`                                       | INT64     | NULLABLE |
| `error_type`, `error_message`                       | STRING    | NULLABLE |

Run statuses: `running`, `completed`, `failed`, `cancelled`. Trigger types: `manual`, `scheduled`, `retry`. The generated run ID is intended to correlate ingestion, API usage and step records.

Table: `control.pipeline_run_steps` (daily partition by `started_at`, clustered by `run_id`, `step_name`, `status`).

| Column(s)                                                                                                      | Type      | Mode     |
| -------------------------------------------------------------------------------------------------------------- | --------- | -------- |
| `step_id`, `run_id`, `step_name`, `status`                                                                     | STRING    | REQUIRED |
| `started_at`                                                                                                   | TIMESTAMP | REQUIRED |
| `finished_at`                                                                                                  | TIMESTAMP | NULLABLE |
| `duration_ms`, `records_extracted`, `records_new`, `records_updated`, `records_unchanged`, `records_persisted` | INT64     | NULLABLE |
| `error_type`, `error_message`                                                                                  | STRING    | NULLABLE |

Steps additionally support `skipped`. Unknown metrics remain NULL rather than zero; persisted records count Bronze writes. Terminal updates require a running record and validate affected rows. Error messages are intentionally generic to avoid exposing credentials. Abandoned runs and idempotent terminal updates remain unresolved.

### Silver Layer

The Silver layer will contain cleaned, standardized, and deduplicated source data.

Planned models:

- `silver.volumes`
- `silver.issues`
- `silver.issue_details`
- `silver.variant_covers`

Transformations will include:

- JSON payload extraction.
- Data type normalization.
- Latest-record selection.
- Deduplication.
- Source identifier mapping.
- Data quality validation.
- Relationship validation.

### Gold Layer

The Gold layer will contain business-ready and application-ready data models.

Potential models:

- `gold.comic_catalog`
- `gold.series_catalog`
- `gold.release_calendar`
- `gold.issue_variants`
- `gold.collection_summary`

Final models will be defined during the dbt development phase.

## Comic Vine Ingestion Pipeline

### Cascading Incremental Extraction

The primary ingestion strategy is designed to minimize API calls by evaluating changes before requesting downstream resources.

```text
Fetch Volumes -> Detect Changes -> Persist Bronze and Control
    |
    v
Select Pending Tracked Volumes
    | (if any)
    v
Fetch Issues -> Detect Changes -> Persist Bronze and Control
    |
    v
Confirm Volume Synchronization
    |
    v
Select Pending Issues (independent of volume changes)
    | (if any)
    v
Fetch Issue Details -> Detect Changes -> Persist Bronze and Control
    |
    v
Confirm Issue Synchronization -> Finish
```

This is the intended coordinator flow. Empty upstream work must not prevent checking existing downstream pending work. Pending selection and confirmation helpers are implemented; issue detail batch ingestion is implemented; full coordinator integration and reconciliation remain planned.

### Record Change Detection

Source records are serialized deterministically and hashed using SHA-256.

```python
import hashlib
import json


def calculate_record_hash(record: dict) -> str:
    serialized = json.dumps(record, sort_keys=True)
    encoded = serialized.encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()
```

Only the source payload is included in the hash.

Pipeline-generated metadata such as extraction timestamps and run identifiers is excluded.

Records are classified into three categories:

| Category  | Condition                                         |
| --------- | ------------------------------------------------- |
| New       | Record identifier does not exist in control state |
| Updated   | Record exists but its hash has changed            |
| Unchanged | Record exists and its hash is identical           |

Volume change detection has been implemented and validated using mock records and a real extraction returning 174 unchanged records.

### Incremental Persistence

The implemented persistence strategy is:

| Record category | Bronze action      | Control action                |
| --------------- | ------------------ | ----------------------------- |
| New             | Append record      | Insert state                  |
| Updated         | Append new version | Update state                  |
| Unchanged       | No write           | Update verification timestamp |

Control state must only be advanced after the corresponding Bronze persistence succeeds.

Records missing from a source response must not automatically be treated as deleted.

### Latest Volume Execution

| Metric                   | Count |
| ------------------------ | ----: |
| Discovered volumes       |   174 |
| Tracked volumes          |    23 |
| Untracked volumes        |   151 |
| New volumes              |     0 |
| Updated volumes          |     0 |
| Unchanged volumes        |   174 |
| Required Bronze writes   |     0 |
| Prepared Control records |   174 |

`persist_record_changes()` skips the Bronze load when there are no changes. The new and updated paths and final Control MERGE results still require end-to-end validation.

### Latest Issue Execution

| Metric                                             | Count |
| -------------------------------------------------- | ----: |
| Tracked volumes                                    |    23 |
| Expected issues                                    |   162 |
| Fetched unique issues                              |   162 |
| Estimated issue-list requests                      |    23 |
| Initial new issues                                 |   162 |
| Latest Bronze issues                               |   162 |
| Control issues                                     |   162 |
| Matched issues                                     |   162 |
| Missing records / volume ID / timestamp mismatches |     0 |
| Duplicate Control IDs                              |     0 |
| Unchanged issues on cached replay                  |   162 |

Bronze and Control record preparation, JSON serialization, hash consistency, stored IDs and timestamps, and unchanged Control timestamp preparation passed validation. Cached replay is not a second live extraction. Updated issue persistence and a second persisted Control update remain unvalidated.

### Issue Detail Batch Ingestion

The detail endpoint `/issue/4000-{issue_id}/` returns one full payload per request. `fetch_issue_details()` validates the response identity and volume; `fetch_pending_issue_details()` validates the expected parent volume and reuses the shared reservation pool. No field projection is used, preserving the full payload without additional requests.

`create_batches()` splits pending snapshots into processing batches of 20. API reservations remain independent, with batches of 10 and a 180-request internal hourly budget per resource. `process_issue_details_batch()` retrieves fresh detail Control state, assigns a batch timestamp, extracts and validates IDs, detects changes, appends changed Bronze records, merges detail Control, then confirms parent synchronization using the original issue-list hash. API results are flushed in `finally`; the original processing exception is preserved if flushing also fails. Metrics are returned only after successful processing and flushing. Empty and duplicate-ID batches and mismatched run IDs are rejected. Operational validations use explicit exceptions.

| Initial backfill stage          | Extracted and synchronized |
| ------------------------------- | -------------------------: |
| Pilot                           |                          1 |
| First notebook batch            |                         20 |
| Reusable coordinator validation |                         20 |
| Remaining seven batches         |                        121 |
| Total                           |                        162 |

The final seven batches reported 121 extracted, 121 new, zero updated, zero unchanged, 121 persisted, 121 Control updates and 121 synchronized. These are user-reported execution metrics. Final warehouse-wide integrity checks have not yet been confirmed. Expected final counts are 162 unique issues in each detail table and zero pending issues. No additional API calls are needed for those checks.

The coordinator assumes a single sequential runner. Do not rerun stale batches after success; refresh pending snapshots. A failure between Bronze and Control may produce duplicate historical records on retry. A failed final API flush can occur after synchronization has already been committed. Automatic recovery, periodic reconciliation and full idempotency are deferred to Phase 9.

### Reusable Python Functions

| Module            | Functions                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `comicvine.py`    | `execute_api_request()`, `fetch_paginated_results()`, `fetch_issues()`, `fetch_issue_details()`, `fetch_pending_issue_details()`                                                                                                                                                                                                                                                                                                                              |
| `utils.py`        | `calculate_record_hash()`, `create_batches()`                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `ingestion.py`    | `prepare_volume_records()`, `prepare_issue_records()`, `append_records()`, `persist_record_changes()`                                                                                                                                                                                                                                                                                                                                                         |
| `control.py`      | `get_control_state()`, `detect_record_changes()`, `load_staging_records()`, `merge_control_records()`, `prepare_control_records()`, `prepare_volume_control_updates()`, `prepare_issue_control_updates()`, `update_volume_control_state()`, `update_issue_control_state()`, `get_pending_volumes()`, `get_pending_issues()`, `mark_volumes_synced()`, `mark_issues_synced()`, `prepare_issue_detail_control_updates()`, `update_issue_detail_control_state()` |
| `api_usage.py`    | `persist_api_usage_records()`, `get_recent_api_usage()`, `prepare_reservation_records()`, `prepare_request_result()`, `update_request_results()`, `flush_pending_results()`                                                                                                                                                                                                                                                                                   |
| `rate_limiter.py` | `calculate_available_budget()`, `calculate_wait_time()`, `wait_for_available_budget()`, `reserve_request_batch()`, `ReservationPool`                                                                                                                                                                                                                                                                                                                          |
| `run_tracking.py` | `prepare_run_record()`, `start_pipeline_run()`, `finish_pipeline_run()`, `prepare_step_record()`, `start_pipeline_step()`, `finish_pipeline_step()`                                                                                                                                                                                                                                                                                                           |
| `pipeline.py`     | `process_issue_details_batch()`                                                                                                                                                                                                                                                                                                                                                                                                                               |

Generic retrieval accepts a key field; change detection accepts the source key (default `id`). Bronze persistence accepts a preparation callback and skips empty changes. Staging loads use explicit destination schemas. MERGE derives columns from matching schemas, excludes the key from updates, and validates affected rows in the resource-specific wrappers. Row-count errors after MERGE do not roll back committed changes. Shared staging assumes a single runner and unique keys.

The paginated extraction supports configurable base URL, endpoint, filters, page size and delay, HTTP timeout, HTTP and API status validation, and unexpected empty-page detection. HTTP mock tests are deferred.

### API Consumption Optimization

The pipeline prioritizes reducing source requests rather than only reducing warehouse writes.

Optimization strategies include:

- Bulk volume discovery.
- Pagination.
- Tracking relevant volumes.
- Cascading change detection.
- Selective downstream extraction.
- Early termination.
- Request monitoring.
- Periodic reconciliation.
- Retry handling for transient failures.

#### Illustrative Example

Assume:

- 25 tracked volumes.
- 750 issues.
- 3 changed volumes.
- 4 issues requiring detailed extraction.

| Extraction stage | Full extraction | Incremental extraction |
| ---------------- | --------------: | ---------------------: |
| Volume discovery |               1 |                      1 |
| Issue discovery  |              25 |                      3 |
| Issue details    |             750 |                      4 |
| Total            |             776 |                      8 |

Under these assumptions, incremental extraction reduces API requests by approximately 99%.

Actual request counts depend on pagination, retries, reconciliation, and source behavior.

### Current API Budget and Rate Limiting Decision

| Resource      | Initial extraction                             | Subsequent extraction                               |
| ------------- | ---------------------------------------------- | --------------------------------------------------- |
| Volumes       | Approximately 2 requests                       | Approximately 2 requests                            |
| Issues        | Approximately 23 requests                      | Selected tracked volumes only                       |
| Issue details | Approximately 162 requests for current catalog | New, changed, pending, or reconciliation candidates |

Estimates assume 100 records per page, one issue-list page per tracked volume, and no retries.

#### Persistent Rate Limiter (Implemented)

| Setting                         | Default                            |
| ------------------------------- | ---------------------------------- |
| Source limit                    | 200 requests per resource per hour |
| Internal request budget         | 180 per resource                   |
| Sliding window                  | 60 minutes                         |
| Reservation batch               | 10 requests                        |
| Reservation send deadline       | 5 minutes                          |
| Pagination / inter-volume delay | 2 seconds                          |

Resources `volumes`, `issues`, and `issue` have independent budgets. The limiter counts distinct active request IDs, using actual request time plus the window for recorded requests and reservation expiry for unknown or unused requests. Unused reservations expire after the send deadline plus the window. The local reservation pool discards expired reservations and checks the deadline before sending. When the budget is exhausted, the limiter waits and rechecks BigQuery.

The shared HTTP wrapper validates HTTP and Comic Vine API status, records request duration and outcome, and buffers results for batched staging/MERGE updates. Final flushing is required even on extraction failure. Component tests covered reservation expiry, independent budgets, partial batches and final flushing after a simulated error without live HTTP requests.

The limiter assumes one sequential runner: budget checks and reservation writes are not atomic across concurrent workers. Retries, crash recovery, live HTTP regression, and production velocity behavior remain unvalidated. The estimated 162 initial detail requests fit an unused internal budget of 180, excluding retries and existing reservations.

### Failure Recovery

The pipeline must support partial failure recovery.

Implemented building blocks include persistent pending flags, hash-guarded confirmation, run/step tracking and API request accounting. Control updates follow Bronze persistence in the basic workflows. Remaining work includes idempotent retries, recovery from a Bronze append followed by Control failure, partial confirmation recovery, abandoned runs, reconciliation and coordinator integration. Shared staging and reservation logic assume a single runner; concurrent execution is not supported. A normal unchanged replay skips Bronze writes, but this does not establish full idempotency.

Volume-level changes may not reflect every issue-level modification. Periodic reconciliation will address this limitation.

## Variant Cover Pipeline

**Status: Proof of concept completed. Production implementation deferred.**

The variant cover pipeline will operate independently from Comic Vine ingestion.

Its purpose is to enrich the comic catalog with variant cover metadata and associated images.

### Proposed Workflow

```text
Get Tracked Comic Vine Volumes
    |
    v
Resolve LoCG Series Mappings
    |
    v
Discover LoCG Issues
    |
    v
Match Comic Vine and LoCG Issue IDs
    |
    v
Identify Issues Requiring Synchronization
    |
    v
Retrieve Issue HTML
    |
    v
Extract Variant Cover Metadata
    |
    v
Detect New and Updated Variants
    |
    v
Persist Variant Metadata in BigQuery
    |
    v
Store New or Updated Images
    |
    v
Update Synchronization State
```

### Extraction Strategy

The preferred extraction approach, subject to permission verification, is:

- `requests` for HTTP requests.
- `BeautifulSoup` for HTML parsing.
- `urllib.parse` for identifier and URL extraction.
- SHA-256 for metadata change detection.

Browser automation is not currently required for the tested issue page.

Potential extraction functions:

| Function                    | Responsibility                       |
| --------------------------- | ------------------------------------ |
| `fetch_html()`              | Retrieve HTML and handle HTTP errors |
| `extract_series_issues()`   | Discover issues from series pages    |
| `extract_variant_covers()`  | Parse variant cover metadata         |
| `detect_variant_changes()`  | Classify new and modified variants   |
| `prepare_variant_records()` | Prepare BigQuery records             |
| `load_variant_records()`    | Persist variant metadata             |

### Source Identifier Mapping

Comic Vine and League of Comic Geeks use different identifiers.

Explicit mapping tables will connect records across both sources.

#### Volume Mapping

Proposed table: `control.volume_source_mapping`

| Column                | Type      |
| --------------------- | --------- |
| `comicvine_volume_id` | INT64     |
| `locg_series_id`      | INT64     |
| `locg_series_url`     | STRING    |
| `created_at`          | TIMESTAMP |
| `updated_at`          | TIMESTAMP |

Initial volume mappings may be maintained manually because the Absolute Universe catalog is relatively small.

#### Issue Mapping

Proposed table: `control.issue_source_mapping`

| Column               | Type      |
| -------------------- | --------- |
| `comicvine_issue_id` | INT64     |
| `locg_issue_id`      | INT64     |
| `locg_series_id`     | INT64     |
| `issue_number`       | STRING    |
| `locg_issue_url`     | STRING    |
| `created_at`         | TIMESTAMP |
| `updated_at`         | TIMESTAMP |

Issue matching may use the mapped series, issue number, title, and release date.

Ambiguous matches will require validation.

### Incremental Synchronization

The variant cover pipeline will maintain its own synchronization state and execution schedule.

It must not depend exclusively on Comic Vine detecting changes because variant covers may be announced or modified independently.

Potential optimization strategies:

- Prioritize newly announced issues.
- Recheck upcoming and recently released issues.
- Reduce synchronization frequency for older issues.
- Extract all available variants from a single issue page.
- Avoid requesting individual variant pages unnecessarily.
- Download only new or modified images.
- Deduplicate metadata and image content.
- Respect source access restrictions and rate limits.
- Stop extraction when access is denied.

### Image Storage

Amazon S3 is the proposed image storage service.

A potential object key structure is:

```text
covers/
    {locg_series_id}/
        {locg_issue_id}/
            {variant_id}.jpg
```

BigQuery will maintain source metadata and image references.

Amazon DynamoDB may provide application-ready metadata for efficient web application queries.

Image storage and redistribution remain subject to applicable permissions.

## Project Structure

Current and planned repository structure:

```text
absolute-pipeline/
├── notebooks/
│   ├── 01_comicvine_exploration.ipynb
│   ├── 02_incremental_ingestion.ipynb
│   ├── 03_locg_exploration.ipynb
│   ├── 04_incremental_volume_pipeline.ipynb
│   ├── 05_incremental_issue_pipeline.ipynb
│   ├── 06_api_usage_and_rate_limiting.ipynb
│   ├── 07_pipeline_run_tracking.ipynb
│   ├── 08_downstream_synchronization.ipynb
│   ├── 09_incremental_issue_details_pipeline.ipynb
│   ├── 10_batch_issue_details_ingestion.ipynb
│   └── 11_pipeline_integration.ipynb  # Planned
├── src/
│   └── absolute_pipeline/
│       ├── __init__.py
│       ├── comicvine.py
│       ├── control.py
│       ├── utils.py
│       ├── ingestion.py
│       ├── api_usage.py
│       ├── rate_limiter.py
│       ├── run_tracking.py
│       └── pipeline.py          # Batch coordinator implemented
├── tests/                       # Planned
├── dbt/                         # Planned
├── infrastructure/              # Planned
├── orchestration/               # Planned
├── .github/
│   └── workflows/               # Planned
├── .env.example
├── .gitignore
├── .python-version
├── pyproject.toml
├── uv.lock
└── README.md
```

The LoCG exploration notebook is intended to preserve the variant cover proof of concept.

Additional modules and directories will be introduced incrementally as implementation progresses.

## Getting Started

### Prerequisites

- Python 3.13
- uv
- Google Cloud CLI
- Google Cloud project with BigQuery enabled
- Comic Vine API key
- Git

### Install Dependencies

From the repository root:

```bash
uv sync
```

BigQuery DataFrame conversion requires pandas support (`db-dtypes`, or the `google-cloud-bigquery[pandas]` extra). Install with `uv add "google-cloud-bigquery[pandas]"` if missing.

### Configure Environment Variables

```bash
cp .env.example .env
```

Add the Comic Vine API key:

```env
API_KEY=your_comicvine_api_key
```

Never commit API keys, credentials, or environment files.

### Configure Google Cloud Authentication

```bash
gcloud auth application-default login
```

Select the Google Cloud project:

```bash
gcloud config set project YOUR_PROJECT_ID
```

Verify that the BigQuery client uses the intended project before creating or loading tables.

### Run Exploration Notebooks

Open the project in Visual Studio Code and select the Python interpreter from the `.venv` environment.

Recommended notebook execution order:

1. `01_comicvine_exploration.ipynb`
2. `02_incremental_ingestion.ipynb`
3. `04_incremental_volume_pipeline.ipynb`
4. `05_incremental_issue_pipeline.ipynb`
5. `06_api_usage_and_rate_limiting.ipynb`
6. `07_pipeline_run_tracking.ipynb`
7. `08_downstream_synchronization.ipynb`

This is the historical development order, not a clean-install execution script. Older notebooks and initialization cells require review against the migrated schemas and new request-wrapper signatures before rerunning. Do not rerun one-time synchronization initialization against an active pipeline.

The notebooks currently contain exploratory and implementation code.

Avoid rerunning append-only ingestion cells unnecessarily, as they may create additional historical records.

The League of Comic Geeks exploration is independent and is not required for the primary ingestion workflow.

## Testing

Volume change detection has been validated using mock records.

Completed validation scenarios:

- New volume detection.
- Updated volume detection.
- Unchanged volume detection.
- Empty incoming records.
- Empty control state.
- All incoming records unchanged.

The real-data volume unchanged scenario and Control preparation were exercised. Phase 3 validated 162 initial issues, Bronze/Control consistency, unique Control IDs, cached unchanged replay and timestamp preparation. HTTP mocks were intentionally skipped for now. Updated issue persistence, second-run Control writes, post-refactor volume regression and automated tests remain pending.

Phase 4 component validations completed (reported from notebook execution):

- API reservation pool, expiry, resource isolation, partial batches and result flushing after a simulated error.
- Run and step lifecycle and metric preparation, including completed, skipped and failed steps.
- Volume synchronization: successful batch, empty input, duplicate IDs, stale hash, untracked volume, already synchronized volume and partial update.
- Issue synchronization: successful batch, empty input, duplicate IDs, stale hash, already synchronized issue and partial update.
- In-memory new, updated and unchanged synchronization transitions, including preservation of pending flags, previous hashes and timestamps. A boolean/timestamp assignment bug in issue preparation was corrected and the validation rerun successfully.

Synchronization DML tests used isolated BigQuery tables with synthetic records; transition tests used in-memory records. No additional Comic Vine calls were needed for these tests. Full integration, live HTTP regression and automated test suites remain pending.

Future automated tests will cover:

- Deterministic record hashing.
- API pagination.
- API error handling.
- BigQuery record preparation.
- Control state initialization.
- Incremental persistence.
- Idempotent execution.
- Partial failure recovery.
- Downstream synchronization.
- HTML parsing using local fixtures.
- Variant cover deduplication.
- dbt model validation.

Tests should avoid unnecessary external API requests by using mock responses and local fixtures whenever possible.

## Roadmap

### Phase 1 — Initial Volume Ingestion

**Status: Completed**

- [x] Initialize Python project using uv.
- [x] Configure environment variables.
- [x] Explore Comic Vine API.
- [x] Implement volume pagination.
- [x] Explore and filter relevant volumes.
- [x] Configure BigQuery authentication.
- [x] Create Bronze and Control datasets.
- [x] Define Bronze volume schema.
- [x] Prepare raw volume records.
- [x] Load volume records into BigQuery.
- [x] Validate initial ingestion.

### Phase 2 — Incremental Volume Ingestion

**Status: Basic implementation completed; regression and recovery validation pending**

- [x] Design volume control schema.
- [x] Create `control.volumes`.
- [x] Implement deterministic record hashing.
- [x] Retrieve latest Bronze records.
- [x] Extract source metadata.
- [x] Determine tracked volume IDs.
- [x] Prepare initial control records.
- [x] Create control staging table.
- [x] Implement staging record loading.
- [x] Initialize control state using BigQuery MERGE.
- [x] Implement control state retrieval.
- [x] Implement volume change detection.
- [x] Validate change detection using mock records.
- [x] Configure Python package structure.
- [x] Extract reusable functions from notebooks.
- [x] Implement incremental Bronze persistence.
- [x] Implement incremental control state updates.
- [x] Update verification timestamps for unchanged records.
- [x] Implement reusable paginated API extraction.
- [x] Validate real-data unchanged classification.
- [x] Retain all discovered volumes in Bronze and Control.
- [ ] Validate real new and updated persistence paths.
- [ ] Implement and validate idempotent execution.
- [ ] Validate failure recovery.
- [ ] Add automated unit tests.
- [ ] Validate complete incremental volume ingestion.

### Phase 3 — Incremental Issue Ingestion

**Status: Basic implementation completed and validated**

- [x] Select the initial 23 tracked volumes.
- [x] Explore issue endpoints and implement paginated extraction.
- [x] Create Bronze, Control and staging issue tables.
- [x] Extract and ingest 162 unique issues.
- [x] Generalize ingestion, change detection and MERGE helpers.
- [x] Implement issue Control preparation and synchronization.
- [x] Validate Bronze and Control consistency in memory and BigQuery.
- [x] Validate unchanged classification using cached payloads.
- [x] Validate unchanged timestamp preparation.
- [ ] Validate updated issue persistence and second-run Control writes.
- [ ] Add automated tests (deferred).

Durable downstream synchronization helpers are implemented in Phase 4; automated cascading selection and periodic reconciliation remain pending.

### Phase 4 — Incremental Issue Details Ingestion

**Status: In progress — initial detail backfill completed; final integrity checks and integration remain**

- [x] API Usage Tracking: persistent request reservations and batched results.
- [x] API Rate Limiter: configurable per-resource budgets, reservation pool and shared HTTP wrapper.
- [x] Pipeline Run Tracking: run and step lifecycle, metrics and error tracking.
- [x] Downstream Synchronization State: schema migration, pending selection, hash-guarded confirmation and component validation.
- [x] Issue Details Ingestion — Pilot: full detail extraction, Bronze and Control persistence, synchronization confirmation.
- [x] Full Issue Details Ingestion: batch utility, reusable batch coordinator and initial backfill of 162 issues.
- [ ] Final BigQuery integrity checks for the full detail backfill.

Idempotency, failure recovery and periodic reconciliation are deferred to Phase 9.

- [ ] Pipeline Integration: coordinator functions, final buffer flushing, run tracking and cascading selection.
- [ ] End-to-End Validation: live HTTP regression, remaining volume/issue persistence scenarios and complete pipeline validation.

Completion refers to component implementation and notebook validation, not production readiness.

### Phase 5 — Data Transformation with dbt

**Status: Planned**

- [ ] Initialize dbt project.
- [ ] Configure BigQuery connection.
- [ ] Define Bronze sources.
- [ ] Implement Silver volume models.
- [ ] Implement Silver issue models.
- [ ] Implement Silver issue detail models.
- [ ] Implement deduplication.
- [ ] Implement incremental transformations.
- [ ] Implement data quality tests.
- [ ] Design Gold catalog models.
- [ ] Implement release calendar models.
- [ ] Generate dbt documentation.
- [ ] Validate data lineage.

### Phase 6 — Infrastructure and Orchestration

**Status: Planned**

- [ ] Finalize cloud execution architecture.
- [ ] Evaluate orchestration alternatives.
- [ ] Define infrastructure using Terraform.
- [ ] Configure cloud service accounts and permissions.
- [ ] Configure secret management.
- [ ] Containerize ingestion pipelines.
- [ ] Deploy ingestion workloads.
- [ ] Implement scheduled execution.
- [ ] Integrate pipeline execution tracking into deployed workloads.
- [ ] Integrate API usage monitoring into deployed workloads.
- [ ] Implement logging and alerting.
- [ ] Configure GitHub Actions.
- [ ] Validate end-to-end deployment.

### Phase 7 — Independent Variant Cover Pipeline

**Status: Deferred — Initial exploration completed**

- [x] Identify League of Comic Geeks as the secondary data source.
- [x] Identify series and issue URL structures.
- [x] Investigate Himon as a potential API client.
- [x] Inspect robots.txt.
- [x] Investigate initial HTTP 403 responses.
- [x] Successfully retrieve issue HTML using requests.
- [x] Parse issue HTML using BeautifulSoup.
- [x] Identify variant cover links.
- [x] Identify issue and variant identifiers.
- [x] Identify variant titles.
- [x] Identify cover image URLs.
- [x] Discover 144 variant links for Absolute Batman #23.
- [ ] Preserve the exploration notebook and local test fixtures.
- [ ] Confirm automated access permissions.
- [ ] Confirm image usage and storage permissions.
- [ ] Validate unique variant identifiers.
- [ ] Validate image URL completeness.
- [ ] Explore series page extraction.
- [ ] Evaluate image resolution availability.
- [ ] Implement reusable HTTP client.
- [ ] Implement request rate limiting.
- [ ] Implement series and issue mapping tables.
- [ ] Implement issue discovery and matching.
- [ ] Implement reusable variant cover parser.
- [ ] Design Bronze variant cover schema.
- [ ] Design variant cover control schema.
- [ ] Implement incremental variant synchronization.
- [ ] Implement metadata deduplication.
- [ ] Implement authorized image downloads.
- [ ] Configure image storage.
- [ ] Implement image change detection.
- [ ] Integrate variant metadata into dbt models.
- [ ] Add automated tests.
- [ ] Deploy and schedule the independent pipeline.

### Phase 8 — Serving Layer and Web Application

**Status: Planned**

- [ ] Finalize serving-layer architecture.
- [ ] Design application-ready data models.
- [ ] Configure DynamoDB or selected serving database.
- [ ] Implement BigQuery-to-serving synchronization.
- [ ] Configure authorized image delivery.
- [ ] Design web application.
- [ ] Implement comic series catalog.
- [ ] Implement issue browsing.
- [ ] Implement variant cover galleries.
- [ ] Implement search and filtering.
- [ ] Deploy web application.
- [ ] Validate end-to-end data synchronization.

### Phase 9 — Production Hardening

**Status: Deferred**

- [ ] Implement idempotent writes and safe retries after partial Bronze/Control failures.
- [ ] Recover interrupted batches, partial confirmations and abandoned runs.
- [ ] Implement periodic reconciliation for changes not propagated by parent records and catalog membership changes.
- [ ] Evaluate concurrency protection, staging isolation and atomic rate-limit reservations.
- [ ] Expand automated tests and operational monitoring.

## Engineering Principles

- Minimize external API requests.
- Preserve raw source records.
- Separate historical data from synchronization state.
- Prefer incremental processing over full refreshes.
- Make pipeline operations idempotent.
- Maintain deterministic change detection.
- Handle partial failures explicitly.
- Keep source-specific ingestion logic independent.
- Separate extraction, transformation, and serving responsibilities.
- Prefer simple solutions before introducing additional infrastructure.
- Respect source rate limits, access restrictions, and content usage rights.
- Validate data before advancing synchronization state.
- Develop and test small, reusable components.
- Keep documentation aligned with implementation.
- Introduce dependencies only when they provide a clear benefit.

## Current Development Focus

The initial issue detail backfill is complete based on successful notebook execution. Next: final BigQuery integrity checks, followed by Pipeline Integration in `11_pipeline_integration.ipynb` (planned).

1. Verify no pending issues, table counts and unique IDs, parent synchronization hashes, and latest Bronze/Control consistency.
2. Integrate volume, issue and detail coordinators into `pipeline.py`.
3. Connect run and step tracking, shared API accounting and independent downstream pending selection.
4. Validate the full pipeline end to end, including unchanged runs and remaining volume/issue regression scenarios.

Production hardening is deferred to Phase 9. Variant cover production remains deferred.

## Project Status

| Component                          | Status                                                              |
| ---------------------------------- | ------------------------------------------------------------------- |
| Comic Vine exploration             | Completed                                                           |
| Initial volume ingestion           | Completed                                                           |
| BigQuery Bronze setup              | Completed                                                           |
| Volume control initialization      | Completed                                                           |
| Volume change detection            | Completed                                                           |
| Python package modularization      | Implemented                                                         |
| Incremental volume persistence     | Implemented; validation pending                                     |
| Volume Control synchronization     | Implemented; validation pending                                     |
| Independent issue Control state    | Implemented                                                         |
| Durable downstream synchronization | Implemented; component-tested                                       |
| API usage tracking                 | Implemented; component-tested                                       |
| API rate limiting                  | Live detail extraction validated; volume/issue regression pending   |
| Pipeline run and step tracking     | Implemented; component-tested                                       |
| Idempotency and failure recovery   | Pending                                                             |
| Periodic reconciliation            | Pending                                                             |
| Pipeline coordinator integration   | Pending                                                             |
| Source usage clarification         | Current ingestion confirmed by owner; publication rights unverified |
| Incremental issue ingestion        | Basic implementation validated                                      |
| Issue detail ingestion             | Initial backfill completed; final integrity checks pending          |
| dbt transformations                | Planned                                                             |
| Infrastructure and orchestration   | Planned                                                             |
| LoCG technical exploration         | Proof of concept completed                                          |
| Variant cover production pipeline  | Deferred                                                            |
| Serving layer                      | Planned                                                             |
| Web application                    | Planned                                                             |

This project is being developed incrementally as a practical exploration of modern data engineering patterns, cloud services, and efficient data ingestion strategies.

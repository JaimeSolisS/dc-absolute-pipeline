# Absolute Pipeline

An end-to-end data engineering project designed to collect, process, store, and serve comic book metadata and variant covers from DC Comics' Absolute Universe.

The project focuses on incremental data ingestion, efficient API consumption, data quality, historical tracking, cloud infrastructure, and automated data pipelines.

**Project status:** In development — Comic Vine ingestion and local orchestration are functionally complete. Silver and Intermediate transformations are implemented; the final full dbt build remains to be confirmed. Phase 6 is in progress: the LoCG pilot, source mappings, scheduling and storage setup are complete; the dedicated LoCG package and incremental persistence utilities are implemented and component-tested. Live variant persistence is pending after a Cloudflare HTTP 403 challenge blocked the latest extraction attempt. Comic Vine remains independent.

**Last updated:** December 28, 2026 (Chihuahua local time; latest documented complete Comic Vine ingestion execution on December 5 UTC).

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
    O[orchestration.py - run_comicvine_pipeline] --> V[run_volume_pipeline]
    V --> I[run_issue_pipeline]
    I --> D[run_issue_details_pipeline]
    D --> BATCH[process_issue_details_batch]
    O --> RT[Run and step tracking]
    RT --> CT[BigQuery Control tracking tables]
    V --> H[Shared HTTP wrapper and per-resource reservation pools]
    I --> H
    BATCH --> H
    H --> API[Comic Vine API]
    H --> AU[Control API usage]
    V --> VB[Bronze volumes]
    V --> VC[Control volumes]
    VC -->|Pending tracked volumes| I
    I --> IB[Bronze issues]
    I --> IC[Control issues]
    I -->|Hash-guarded confirmation| VC
    IC -->|Pending issues| D
    BATCH --> DB[Bronze issue details]
    BATCH --> DC[Control issue details]
    BATCH -->|Hash-guarded confirmation| IC
    VB --> SV[dbt silver.volumes]
    IB --> SI[dbt silver.issues]
    DB --> SD[dbt silver.issue_details]
    SD --> EN[dbt Intermediate - six entity views]
    SD --> BR[dbt Intermediate - six relationship views]
```

The three ingestion coordinators execute sequentially under one run ID. Each resource has an independent rate-limit reservation pool and API result buffer. Bronze stores changed payloads; Control stores current state through staging and MERGE. Pending flags remain durable across executions, and downstream stages are checked independently even when upstream stages find no changes.

The first complete orchestrated run finished in 42.405 seconds, discovered 177 unchanged volumes, skipped both downstream stages, and made two successful HTTP requests with no Bronze writes. The catalog contains 23 tracked volumes, 163 unique issues and 163 unique issue details. Run tracking, step metrics, API consumption and final catalog counts were validated in BigQuery through notebook execution.

The dbt transformation project runs locally and independently of ingestion. Its three base Silver views select the latest Bronze records, extract JSON attributes and preserve extraction lineage. Twelve Intermediate views normalize six credit categories into entity and relationship models. Automated ingestion-to-dbt execution has not yet been integrated.

This is an executable local Python orchestration layer, not a deployed scheduler. The historical notebooks remain development artifacts and are not a clean-install migration procedure.

### Current LoCG Development Architecture

```mermaid
flowchart TD
    SV[silver.volumes and tracked Control volumes] --> VM[Volume source mapping]
    VM --> DISC[LoCG issue discovery - pilot validated]
    SI[silver.issues] --> MATCH[Match by volume and issue number]
    DISC --> MATCH --> IM[Issue source mapping]
    IM --> SYNC[Issue synchronization state]
    SYNC --> PEND[Pending issue selection]
    PEND -.-> EX[Live issue extraction - HTTP 403 challenge]
    FIX[Previously collected HTML or records - recovery option] -.-> PARSE[Variant parsing - pilot validated]
    EX -.-> PARSE
    PARSE --> HASH[Composite-key change detection - component tested]
    HASH --> PREP[Bronze and Control preparation - component tested]
    PREP -.-> B[bronze.variant_covers - live persistence pending]
    PREP -.-> C[control.variant_covers - live MERGE pending]
    B -.-> SIL[Silver variants - planned]
    C -.-> SYNC
```

The pilot previously retrieved and parsed Absolute Batman variant metadata. The dedicated LoCG package now contains the incremental state retrieval, change detection, record preparation, composite-key MERGE and Control update utilities. Their local component validations passed as reported in notebook 15; the actual staging load, MERGE and Bronze writes have not yet been exercised with variant data.

On December 28, the pilot issue request returned HTTP 403 from Cloudflare with the `cf-mitigated: challenge` header. Live extraction is blocked at this checkpoint, not the transformation or persistence design. Dashed edges indicate incomplete integration or a proposed fixture-based validation path. No variant Bronze persistence or complete LoCG orchestration has been validated yet.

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
        SM[Volume and issue URL mappings]
        VE[Variant Cover Extraction]
        VD[Variant Change Detection]

        SM --> IS[Independent issue scheduling] --> VE --> VD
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
    S --> N[dbt Intermediate normalization]
    N --> G[dbt Gold]
    S --> G

    C[BigQuery Control] <--> VC
    C <--> IC
    C <--> VD

    G --> D[Serving database - under evaluation]
    D --> W[Web Application]
    G -.->|External cover URL references| W
```

The target architecture is subject to refinement as the project evolves. The orchestration, deployment, and serving-layer technologies have not been finalized.

## Technology Stack

| Technology            | Purpose                                        | Status                                              |
| --------------------- | ---------------------------------------------- | --------------------------------------------------- |
| Python 3.13           | Data ingestion and processing                  | Implemented                                         |
| uv                    | Dependency and environment management          | Implemented                                         |
| Jupyter               | Data exploration and prototyping               | Implemented                                         |
| requests              | HTTP client                                    | Implemented                                         |
| pandas                | Data exploration and validation                | Implemented                                         |
| python-dotenv         | Environment configuration                      | Implemented                                         |
| Google BigQuery       | Data warehouse                                 | Implemented                                         |
| hashlib / SHA-256     | Record change detection                        | Implemented                                         |
| BeautifulSoup         | Variant cover HTML parsing                     | Pilot validated                                     |
| Hatchling             | Python package management                      | Implemented                                         |
| pytest                | Automated testing                              | Planned                                             |
| Ruff                  | Linting and formatting                         | Planned                                             |
| dbt 2.0.14            | BigQuery data transformation and quality tests | Implemented (Silver and Intermediate); Gold planned |
| Google Cloud Storage  | Optional raw object storage                    | Under evaluation                                    |
| Google Cloud Run Jobs | Pipeline execution                             | Proposed                                            |
| Apache Airflow        | Pipeline orchestration                         | Under evaluation                                    |
| Terraform             | Infrastructure as Code                         | Planned                                             |
| GitHub Actions        | CI/CD                                          | Planned                                             |
| Amazon S3             | Optional future image storage                  | Deferred; outside current metadata scope            |
| Amazon DynamoDB       | Application serving layer                      | Proposed                                            |

## Data Sources

### Comic Vine

Comic Vine is the primary source of comic book metadata.

- Website: https://comicvine.gamespot.com/
- API: https://comicvine.gamespot.com/api/

The pipeline consumes the following resources:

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

Variant covers will be collected independently from Comic Vine and are not part of the implemented Comic Vine ingestion pipeline. Comic Vine supplies issue-level metadata, the primary cover image reference and issue-level creative credits. A `cover` credit does not identify the specific cover or variant illustrated by that person. Associated images are not assumed to be variant covers.

#### API Investigation

The Himon Python library was identified as a potential API client.

- Repository: https://github.com/Buried-In-Code/Himon
- Documentation: https://himon.readthedocs.io/en/stable/

Himon documents support for comic variants and cover metadata. However, official API access, credential availability, and image URL retrieval have not been confirmed.

Himon is not currently a project dependency.

#### HTML Extraction Proof of Concept

An initial HTML extraction experiment was successfully performed using `requests` and `BeautifulSoup`. The results below describe the earlier pilot, not the current availability of automated access.

Initial HTTP requests returned a Cloudflare HTTP 403 response. A subsequent request using an application-identifying User-Agent and standard HTTP headers returned HTTP 200.

The retrieved page contained the expected comic information and variant cover links.

| Validation                   | Result                                                    |
| ---------------------------- | --------------------------------------------------------- |
| Comic                        | Absolute Batman #23                                       |
| LoCG series ID               | 178012                                                    |
| LoCG issue ID                | 1669159                                                   |
| HTTP status                  | 200                                                       |
| Page title                   | Absolute Batman #23 Reviews                               |
| Variant links discovered     | 144                                                       |
| HTML parsing                 | Successful                                                |
| Browser automation required  | Not for the tested request                                |
| Unique variant count         | 144                                                       |
| Image URL field completeness | Validated for pilot; actual image availability unverified |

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

The proposed extraction strategy will respect a minimum 30-second interval between authorized page requests and avoid concurrent requests.

**Latest access incident (December 28, 2026):** the unchanged `fetch_issue_page()` implementation attempted to retrieve Absolute Batman #23 and returned HTTP 403. A diagnostic request returned:

| Response property | Observed value             |
| ----------------- | -------------------------- |
| HTTP status       | 403 Forbidden              |
| Server            | `cloudflare`               |
| Content-Type      | `text/html; charset=UTF-8` |
| `cf-mitigated`    | `challenge`                |
| `Retry-After`     | Not supplied               |
| HTML title        | Just a moment...           |

The response was a challenge page, not comic metadata. The owner reported no change to the extraction logic during package restructuring. The exact reason for the change in access behavior is unknown; prior HTTP 200 results are not a guarantee of future access. The existing `raise_for_status()` correctly stopped the request, and no variant persistence followed. Do not repeatedly retry a challenge or interpret it as an empty variant list. Explicit challenge classification and durable failed-run handling are proposed, not yet validated. A request delay alone does not resolve this challenge. Live requests are paused pending an authorized, sustainable access method; existing permitted fixtures or previously collected records can support offline persistence testing.

Successful HTML retrieval does not establish permission to scrape, download, store, or redistribute content.

Automated access permissions, terms of use, image usage rights, and long-term extraction stability must be verified before production implementation.

Phase 6 is in progress. The pilot uses external medium and derived large image URLs only; image downloads and storage are outside the current scope. Successful parsing and URL completeness do not verify image resolution availability, display rights or automated access permission.

## Data Architecture

The project follows a layered data architecture using BigQuery.

### Bronze Layer

The Bronze layer stores raw source records with minimal transformations.

Records are append-only, allowing historical versions of source data to be preserved.

| Table                   | Description                       | Status                           |
| ----------------------- | --------------------------------- | -------------------------------- |
| `bronze.volumes`        | Raw Comic Vine volume records     | Implemented                      |
| `bronze.issues`         | Raw Comic Vine issue records      | Implemented                      |
| `bronze.issue_details`  | Detailed Comic Vine issue records | Implemented                      |
| `bronze.variant_covers` | Raw LoCG variant cover records    | Table created; ingestion pending |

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

#### Variant Cover Schema

Table: `bronze.variant_covers`. Daily partitioning by `extracted_at`; clustering by `issue_id`, `variant_id`. Append-only history; logical identity is `(issue_id, variant_id)`. The payload contains the extracted variant record, not the entire HTML document.

| Column         | Type      | Mode     |
| -------------- | --------- | -------- |
| `variant_id`   | INT64     | REQUIRED |
| `issue_id`     | INT64     | REQUIRED |
| `volume_id`    | INT64     | REQUIRED |
| `payload`      | JSON      | REQUIRED |
| `extracted_at` | TIMESTAMP | REQUIRED |
| `run_id`       | STRING    | REQUIRED |

No `source_updated_at` is included because a reliable LoCG modification timestamp has not been established.

### Control Layer

The Control layer maintains synchronization state independently from historical Bronze records.

| Table                                   | Purpose                                 | Status                                    |
| --------------------------------------- | --------------------------------------- | ----------------------------------------- |
| `control.volumes`                       | Volume synchronization state            | Implemented                               |
| `control.volumes_staging`               | Temporary volume state loading          | Implemented                               |
| `control.issues`                        | Issue synchronization state             | Implemented                               |
| `control.issues_staging`                | Temporary issue state loading           | Implemented                               |
| `control.issue_details`                 | Issue detail synchronization state      | Implemented                               |
| `control.issue_details_staging`         | Temporary detail state loading          | Implemented                               |
| `control.pipeline_runs`                 | Pipeline execution tracking             | Implemented                               |
| `control.pipeline_run_steps`            | Step execution and record metrics       | Implemented                               |
| `control.api_usage`                     | API reservations and request results    | Implemented                               |
| `control.api_usage_staging`             | Batched request result updates          | Implemented                               |
| `control.volume_source_mapping`         | Comic Vine to LoCG volume mapping       | Initialized: 23 volumes, one pilot active |
| `control.volume_source_mapping_staging` | Volume mapping staging                  | Created                                   |
| `control.issue_source_mapping`          | Comic Vine to LoCG issue mapping        | Initialized: 25 pilot issues              |
| `control.issue_source_mapping_staging`  | Issue mapping staging                   | Created                                   |
| `control.locg_issue_sync`               | Independent issue synchronization state | Initialized: 25 pending pilot issues      |
| `control.locg_issue_sync_staging`       | Issue synchronization staging           | Created                                   |
| `control.variant_covers`                | Variant hash state                      | Table created; persistence pending        |
| `control.variant_covers_staging`        | Variant hash staging                    | Created                                   |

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

`mark_volumes_synced()` and `mark_issues_synced()` use parameterized `ARRAY<STRUCT>` batch updates. Confirmation requires matching identifiers and current hashes, a pending flag, and (for volumes) active tracking. Duplicate input IDs are rejected and empty input returns zero. Confirm only after successful downstream Bronze persistence and Control updates. A row-count mismatch raises an error but does not roll back successful rows. The helpers are component-tested and integrated into the ingestion coordinators. Concurrency safeguards remain pending.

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

Run statuses: `running`, `completed`, `failed`, `cancelled`. Trigger types: `manual`, `scheduled`, `retry`. The generated run ID correlates ingestion, API usage and step records in the integrated pipeline.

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

Silver contains cleaned, standardized and deduplicated source data. The three Comic Vine base models are implemented as BigQuery views, with one row per source identifier. Bronze remains append-only and retains every original payload.

| Model                   | Grain                       | Columns | Latest catalog count | Status                                                                   |
| ----------------------- | --------------------------- | ------: | -------------------: | ------------------------------------------------------------------------ |
| `silver.volumes`        | One row per volume ID       |      22 |                  177 | Implemented and validated                                                |
| `silver.issues`         | One row per issue ID        |      19 |                  163 | Implemented and validated                                                |
| `silver.issue_details`  | One row per issue ID        |      12 |                  163 | Implemented; final full build after scope reduction pending confirmation |
| `silver.variant_covers` | Planned: issue + variant ID |       — |                    — | Planned                                                                  |

The catalog counts are snapshots, not fixed test expectations. All discovered volumes are retained in Silver; tracked-volume filtering for consumption will be introduced later using Control state.

Each model follows the same CTE pattern: `source_data`, `deduplicated`, `transformed`. The latest historical record is selected using `ROW_NUMBER()` partitioned by the resource ID and ordered by `extracted_at DESC, run_id DESC`. The run ID is a deterministic secondary ordering field, not a chronological timestamp. Exact ties with different payloads would require an additional tie-breaker.

Scalar values are extracted with `JSON_VALUE()` and converted using `SAFE_CAST()` where appropriate. Arrays are extracted using `JSON_QUERY_ARRAY()`; normalization into separate rows is performed in Intermediate. Source dates are represented as timezone-naive `DATETIME` values; the normalized `source_updated_at` remains nullable pending source timezone verification. Extraction timestamps and run IDs retain Bronze lineage.

#### Silver Volume Schema

| Column(s)                                                                                             | Type      |
| ----------------------------------------------------------------------------------------------------- | --------- |
| `volume_id`, `start_year`, `publisher_id`, `issue_count`, `first_issue_id`, `last_issue_id`           | INT64     |
| `name`, `aliases`, `deck`, `description`, `publisher_name`, `first_issue_number`, `last_issue_number` | STRING    |
| `api_detail_url`, `site_detail_url`, `image_original_url`, `image_medium_url`                         | STRING    |
| `source_date_added`, `source_date_last_updated`                                                       | DATETIME  |
| `source_updated_at`, `extracted_at`                                                                   | TIMESTAMP |
| `run_id`                                                                                              | STRING    |

Issue numbers remain strings rather than numeric values to preserve source numbering conventions.

#### Silver Issue Schema

| Column(s)                                                                     | Type      |
| ----------------------------------------------------------------------------- | --------- |
| `issue_id`, `volume_id`                                                       | INT64     |
| `issue_number`, `name`, `aliases`, `deck`, `description`                      | STRING    |
| `has_staff_review`                                                            | BOOL      |
| `cover_date`, `store_date`                                                    | DATE      |
| `api_detail_url`, `site_detail_url`, `image_original_url`, `image_medium_url` | STRING    |
| `source_date_added`, `source_date_last_updated`                               | DATETIME  |
| `source_updated_at`, `extracted_at`                                           | TIMESTAMP |
| `run_id`                                                                      | STRING    |

The issue model owns descriptive metadata and the main cover reference. Descriptions retain source HTML. The volume relationship uses `volume_id`.

#### Silver Issue Detail Schema

The detail model extends `silver.issues` without duplicating descriptive attributes or `volume_id`. The latter can be recovered through the issue relationship. Extraction metadata is retained independently because the issue-list and detail endpoints may be fetched in different runs.

| Column                     | Type        |
| -------------------------- | ----------- |
| `issue_id`                 | INT64       |
| `character_credits`        | ARRAY<JSON> |
| `person_credits`           | ARRAY<JSON> |
| `concept_credits`          | ARRAY<JSON> |
| `location_credits`         | ARRAY<JSON> |
| `object_credits`           | ARRAY<JSON> |
| `team_credits`             | ARRAY<JSON> |
| `source_date_added`        | DATETIME    |
| `source_date_last_updated` | DATETIME    |
| `source_updated_at`        | TIMESTAMP   |
| `extracted_at`             | TIMESTAMP   |
| `run_id`                   | STRING      |

The initial 22-column view was compiled and materialized successfully. The projection was reduced to 14 columns after reviewing the exported data, and the simplified model was reported valid. Eight unpopulated fields were excluded: `story_arc_credits`, `team_disbanded_in`, and the six `first_appearance_*` fields (`characters`, `concepts`, `locations`, `objects`, `storyarcs`, `teams`). The project owner subsequently excluded `character_died_in` and `associated_images` from the application scope, reducing the projection to 12 columns. All ten excluded fields remain available in Bronze; no source re-extraction is required to restore them. The full build after the latest reduction has not yet been confirmed.

No arrays are unnested in Silver; each detail row retains its issue-level grain. Person roles are separated in Intermediate rather than assigned to particular variant covers.

#### Silver Relationships and Quality Tests

```mermaid
erDiagram
    VOLUMES ||--o{ ISSUES : contains
    ISSUES ||--o| ISSUE_DETAILS : extends
    VOLUMES {
        INT64 volume_id PK
    }
    ISSUES {
        INT64 issue_id PK
        INT64 volume_id FK
    }
    ISSUE_DETAILS {
        INT64 issue_id PK,FK
    }
```

| Model           | Configured tests                                                          | Count |
| --------------- | ------------------------------------------------------------------------- | ----: |
| `volumes`       | Unique and non-null volume ID                                             |     2 |
| `issues`        | Unique and non-null issue ID; non-null volume ID; relationship to volumes |     4 |
| `issue_details` | Unique and non-null issue ID; relationship to issues                      |     3 |
| Total           |                                                                           |     9 |

A detail-to-issue relationship test detects orphan details but does not require every issue to have a detail record. Completeness should be checked separately because ingestion may have pending downstream synchronization. Arrays may legitimately be empty and are not required to contain elements.

### Intermediate Layer

**Status: Implemented — final full-project build pending confirmation.**

Intermediate contains 12 BigQuery views in the `intermediate` dataset. Six entity models and six relationship models normalize the issue-level credit arrays independently, avoiding Cartesian multiplication.

| Entity model | Entity key     | Relationship model   | Relationship grain    | Tests (entity + bridge) |
| ------------ | -------------- | -------------------- | --------------------- | ----------------------: |
| `characters` | `character_id` | `issue_characters`   | Issue + character     |                   3 + 5 |
| `persons`    | `person_id`    | `issue_person_roles` | Issue + person + role |                   3 + 6 |
| `concepts`   | `concept_id`   | `issue_concepts`     | Issue + concept       |                   3 + 5 |
| `locations`  | `location_id`  | `issue_locations`    | Issue + location      |                   3 + 5 |
| `objects`    | `object_id`    | `issue_objects`      | Issue + object        |                   3 + 5 |
| `teams`      | `team_id`      | `issue_teams`        | Issue + team          |                   3 + 5 |
| Total        |                |                      | 12 models             |                      49 |

#### Entity and relationship schemas

Each entity view contains its source identifier (`INT64`), `name`, `api_detail_url` and `site_detail_url` (all `STRING`). Entity IDs are selected from the nested JSON objects using `SAFE_CAST(JSON_VALUE(...) AS INT64)`. Entity records use `ROW_NUMBER()` partitioned by the entity ID and ordered by `extracted_at DESC, run_id DESC, issue_id DESC`. This selects the latest observed attributes, not necessarily the latest entity update at the source. Exact ordering ties with differing attributes remain a potential limitation. Names are not identity keys.

Each ordinary bridge contains `issue_id` and the corresponding entity ID (`INT64`), deduplicated using `SELECT DISTINCT`. `issue_person_roles` additionally contains `role` (`STRING`), with a three-column logical key. All models reference `silver.issue_details` via `ref('issue_details')`. No source extraction is required.

Person roles are separated using `SPLIT()` and a second `UNNEST()`, normalized using `LOWER()` and `TRIM()`, and missing or empty values become `unknown`. This preserves credited people even when their roles are missing. `other` remains a distinct source-reported role. The observed vocabulary contains ten named roles plus `unknown`; new roles are allowed. Two missing-role credits were identified (Guillem March, issue 1167128; Marguerite Sauvage, issue 1116605). Cover credits remain issue-level and do not establish variant-level attribution.

#### Data quality and schema routing

Entity tests check unique and non-null IDs and non-null names. Bridge tests check non-null keys, relationships to issues and entities, and composite uniqueness. The person-role bridge additionally checks non-null roles. The reusable generic test `dbt/tests/generic/unique_combination_of_columns.sql` groups by the supplied key columns and returns duplicates. An initial discovery error was resolved by placing the file inside `tests/generic/`.

The custom macro `dbt/macros/generate_schema_name.sql` returns the target schema when no custom schema is configured and otherwise returns the trimmed custom schema. `dbt_project.yml` routes Silver to the default `silver` dataset, Intermediate views to `intermediate`, and future Gold tables to `gold`, rather than creating prefixed datasets. This is an intentional single-environment design; revisit the macro if isolated development targets are introduced.

Character deaths, associated images, story arcs, team disbandment and first appearances are outside the current transformation scope. Their raw payloads remain in Bronze.

### Gold Layer

The Gold layer will contain business-ready and application-ready data models.

Potential models:

- `gold.comic_catalog`
- `gold.series_catalog`
- `gold.release_calendar`
- `gold.issue_variants`
- `gold.collection_summary`

Final models will be defined in Phase 7 after variant metadata ingestion and Silver transformations in Phase 6. Gold will consume Silver and Intermediate models, apply tracked-catalog rules where appropriate and expose application-ready metadata. Gold tables are proposed, not implemented. Variant-specific cover attribution depends on the independent LoCG pipeline and verified source mappings.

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

This coordinator flow is implemented. Empty upstream work does not prevent checking existing downstream pending work. Periodic reconciliation remains planned for Phase 10.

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

Volume change detection was initially validated using mock records and 174 unchanged source records. Subsequent live integration exercised three new volumes, two updated volumes and 172 unchanged volumes; the corrected coordinator then processed 177 unchanged volumes successfully.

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

| Metric             | Changed-catalog integration attempt | Successful unchanged replay |
| ------------------ | ----------------------------------: | --------------------------: |
| Discovered volumes |                                 177 |                         177 |
| New volumes        |                                   3 |                           0 |
| Updated volumes    |                                   2 |                           0 |
| Unchanged volumes  |                                 172 |                         177 |
| Bronze writes      |                                   5 |                           0 |
| Control records    |            177 (recovered manually) |                         177 |
| Tracked volumes    |                                  23 |                          23 |
| Untracked volumes  |                                 154 |                         154 |

The changed-catalog attempt encountered an outdated MERGE helper after Bronze and staging persistence. The pending MERGE was recovered manually after validating the five changed payload hashes, IDs and timestamps against staging. No additional HTTP requests or Bronze writes were needed for recovery. The corrected coordinator then completed successfully, preserving pending synchronization for tracked volumes `160511` and `160860` across the unchanged replay.

### Latest Issue Execution

The initial Phase 3 backfill ingested 162 unique issues across 23 tracked volumes. The subsequent incremental coordinator processed two pending volumes, each reporting 26 issues.

| Metric                        | Count |
| ----------------------------- | ----: |
| Pending volumes processed     |     2 |
| Extracted issues              |    52 |
| New issues                    |     1 |
| Updated issues                |     1 |
| Unchanged issues              |    50 |
| Bronze writes                 |     2 |
| Control updates               |    52 |
| Volumes synchronized          |     2 |
| Pending API results           |     0 |
| Current unique catalog issues |   163 |

The coordinator validates unique issue IDs, requested parent volume membership and expected issue counts per volume before persistence. Unknown counts or count mismatches fail before Bronze writes. Volumes are confirmed only after successful issue persistence and Control updates. Empty pending selection returns zero metrics without API calls. A prior invocation passed the Bronze table instead of Control and failed before persistence; the corrected keyword-argument invocation succeeded.

The source count check is conservative and does not prove a stable source snapshot; catalog changes between requests can cause a safe failure. Missing records are not treated as deletions.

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

The final seven batches reported 121 extracted, 121 new, zero updated, zero unchanged, 121 persisted, 121 Control updates and 121 synchronized. The initial backfill was followed by BigQuery synchronization, completeness, latest Bronze/Control and uniqueness checks, and a payload-hash validation procedure. Subsequent incremental execution processed two pending issues in one batch: one new and one updated, two Bronze writes, two Control updates and two successful synchronizations. The early exit returned zero metrics. The current detail catalog contains 163 unique issues and 164 historical Bronze rows, as confirmed by the reported table counts.

The coordinator assumes a single sequential runner. Do not rerun stale batches after success; refresh pending snapshots. A failure between Bronze and Control may produce duplicate historical records on retry. A failed final API flush can occur after synchronization has already been committed. Automatic recovery, periodic reconciliation and full idempotency are deferred to Phase 10.

### Reusable Python Functions

| Module             | Functions                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `comicvine.py`     | `execute_api_request()`, `fetch_paginated_results()`, `fetch_issues()`, `fetch_issue_details()`, `fetch_pending_issue_details()`                                                                                                                                                                                                                                                                                                                              |
| `utils.py`         | `calculate_record_hash()`, `create_batches()`                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `ingestion.py`     | `prepare_volume_records()`, `prepare_issue_records()`, `append_records()`, `persist_record_changes()`                                                                                                                                                                                                                                                                                                                                                         |
| `control.py`       | `get_control_state()`, `detect_record_changes()`, `load_staging_records()`, `merge_control_records()`, `prepare_control_records()`, `prepare_volume_control_updates()`, `prepare_issue_control_updates()`, `update_volume_control_state()`, `update_issue_control_state()`, `get_pending_volumes()`, `get_pending_issues()`, `mark_volumes_synced()`, `mark_issues_synced()`, `prepare_issue_detail_control_updates()`, `update_issue_detail_control_state()` |
| `api_usage.py`     | `persist_api_usage_records()`, `get_recent_api_usage()`, `prepare_reservation_records()`, `prepare_request_result()`, `update_request_results()`, `flush_pending_results()`                                                                                                                                                                                                                                                                                   |
| `rate_limiter.py`  | `calculate_available_budget()`, `calculate_wait_time()`, `wait_for_available_budget()`, `reserve_request_batch()`, `ReservationPool`                                                                                                                                                                                                                                                                                                                          |
| `run_tracking.py`  | `prepare_run_record()`, `start_pipeline_run()`, `finish_pipeline_run()`, `prepare_step_record()`, `start_pipeline_step()`, `finish_pipeline_step()`                                                                                                                                                                                                                                                                                                           |
| `pipeline.py`      | `process_issue_details_batch()`, `run_volume_pipeline()`, `run_issue_pipeline()`, `run_issue_details_pipeline()`                                                                                                                                                                                                                                                                                                                                              |
| `orchestration.py` | `execute_pipeline_step()`, `run_comicvine_pipeline()`                                                                                                                                                                                                                                                                                                                                                                                                         |

Generic retrieval accepts a key field; change detection accepts the source key (default `id`). Bronze persistence accepts a preparation callback and skips empty changes. Staging loads use explicit destination schemas. MERGE derives columns from matching schemas, excludes the key from updates, and validates affected rows in the resource-specific wrappers. Row-count errors after MERGE do not roll back committed changes. Shared staging assumes a single runner and unique keys.

The paginated extraction supports configurable base URL, endpoint, filters, page size and delay, HTTP timeout, HTTP and API status validation, and unexpected empty-page detection. HTTP mock tests are deferred.

### Pipeline Orchestration

`orchestration.py` owns the execution lifecycle; `pipeline.py` owns individual ingestion coordinators. Dependencies flow from orchestration to pipeline, not in reverse.

| Function                        | Responsibility                                                                                                                                                                  |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_volume_pipeline()`         | Discover all matching volumes, determine provisional tracking membership for new records, detect changes, persist Bronze and update Control.                                    |
| `run_issue_pipeline()`          | Select pending tracked volumes, fetch and validate complete issue lists, persist changes, update issue Control and confirm volume synchronization.                              |
| `run_issue_details_pipeline()`  | Select pending issues, split into configurable batches, invoke the batch processor and aggregate metrics.                                                                       |
| `process_issue_details_batch()` | Extract, validate, persist and confirm a batch of issue details, including final API result flushing.                                                                           |
| `execute_pipeline_step()`       | Start step tracking, invoke a supplied callable, determine terminal status, persist metrics and propagate failures.                                                             |
| `run_comicvine_pipeline()`      | Validate inputs, construct 13 table references from the project, start a run, create independent resource pools and buffers, execute three tracked stages and finalize the run. |

`execute_pipeline_step()` receives a `Callable[[], dict]`; a lambda binds the coordinator arguments without executing it before the step is registered. Successful volume extraction is always `completed`. Issues are `skipped` only when no volumes are processed; details are `skipped` only when no batches are processed. Zero Bronze writes alone never imply a skipped step. A `KeyboardInterrupt` maps to `cancelled`; other exceptions map to `failed`. The helper attempts to preserve the original exception if failure tracking also raises an ordinary exception.

The main coordinator stops on a failed step and attempts to finalize the run with the corresponding terminal status. It returns run metadata and separate metrics for `volumes`, `issues` and `issue_details`. Failed steps may have unknown metrics; these remain NULL. Unstarted downstream steps are not recorded as skipped after a failure. Terminal tracking writes can fail or have ambiguous outcomes, and abandoned runs still require manual investigation.

### First Complete Pipeline Execution

| Field          | Observed value                         |
| -------------- | -------------------------------------- |
| Run ID         | `f3c9e39a-63f5-45ae-b74f-72bdd27c1a79` |
| Started (UTC)  | 2026-12-05 05:28:59.580349             |
| Finished (UTC) | 2026-12-05 05:29:41.985544             |
| Duration       | 42,405 ms                              |
| Status         | completed                              |

| Step          | Status    | Extracted | New | Updated | Unchanged | Bronze writes | API requests |
| ------------- | --------- | --------: | --: | ------: | --------: | ------------: | -----------: |
| Volumes       | completed |       177 |   0 |       0 |       177 |             0 |            2 |
| Issues        | skipped   |         0 |   0 |       0 |         0 |             0 |            0 |
| Issue details | skipped   |         0 |   0 |       0 |         0 |             0 |            0 |

The volume coordinator updated 177 Control records. All API buffers were empty at completion. BigQuery run and step tracking validations matched the returned metrics.

| API usage metric    | Observed value |
| ------------------- | -------------: |
| Reservations        |             10 |
| Requests sent       |              2 |
| Successful requests |              2 |
| Failed requests     |              0 |
| Unused reservations |              8 |
| Total HTTP duration |       6,989 ms |
| Other elapsed time  |      35,416 ms |

Unused reservations are not HTTP calls and remain conservatively counted until expiry. Other elapsed time includes warehouse operations, tracking, pacing and local work; no per-operation attribution has been measured.

| Current catalog | Total Control rows | Unique IDs |        Pending |
| --------------- | -----------------: | ---------: | -------------: |
| Volumes         |                177 |        177 |              0 |
| Issues          |                163 |        163 |              0 |
| Issue details   |                163 |        163 | Not applicable |

These counts and the absence of pending flags were validated in BigQuery. This unchanged-catalog run demonstrates integrated early exits and tracking; changed-catalog paths were exercised separately through the individual coordinators.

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

#### Observed unchanged-catalog execution

| Resource      | Estimated full extraction | Measured incremental requests |
| ------------- | ------------------------: | ----------------------------: |
| Volumes       |                         2 |                             2 |
| Issues        |                        23 |                             0 |
| Issue details |                       163 |                             0 |
| Total         |                       188 |                             2 |

The observed run used **98.94% fewer requests** than the estimated full extraction baseline, assuming one issue-list page per tracked volume and no retries. This is not a measured full-refresh benchmark or a guaranteed saving for changed catalogs.

### Current API Budget and Rate Limiting Decision

| Resource      | Initial extraction                | Subsequent extraction                               |
| ------------- | --------------------------------- | --------------------------------------------------- |
| Volumes       | Approximately 2 requests          | Approximately 2 requests                            |
| Issues        | Approximately 23 requests         | Selected tracked volumes only                       |
| Issue details | 162 requests for initial backfill | New, changed, pending, or reconciliation candidates |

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

The limiter assumes one sequential runner: budget checks and reservation writes are not atomic across concurrent workers. Live HTTP extraction has been exercised for all three resources, including integrated API accounting on the unchanged run. Retries, crash recovery and production velocity behavior remain unvalidated. The estimated 162 initial detail requests fit an unused internal budget of 180, excluding retries and existing reservations.

### Failure Recovery

The pipeline must support partial failure recovery.

Implemented building blocks include persistent pending flags, hash-guarded confirmation, run/step tracking and API request accounting. Control updates follow Bronze persistence in the basic workflows. Remaining work includes idempotent retries, automatic recovery from a Bronze append followed by Control failure, partial confirmation recovery, abandoned runs and reconciliation. Shared staging and reservation logic assume a single runner; concurrent execution is not supported. A normal unchanged replay skips Bronze writes, but this does not establish full idempotency.

#### Observed partial-write incident and manual recovery

During the first volume coordinator integration, five changed records were appended to Bronze and 177 Control records were staged. A legacy `merge_volume_control_records()` call rejected `key_field`, preventing the Control MERGE. The API result buffer was successfully flushed.

Recovery was performed without rerunning extraction: validate staging ownership and uniqueness (177 rows for the same run), identify three new and two changed volumes, compare the five Bronze records with staging IDs, timestamps and recalculated payload hashes, then invoke the corrected generic `merge_control_records()` with `key_field="volume_id"`. The MERGE affected 177 rows, and the two changed tracked volumes remained pending. A fresh execution completed with 177 unchanged volumes and zero Bronze writes. This is a documented manual recovery of one specific failure, not a general recovery mechanism. Shared staging must not be overwritten before recovery.

#### Controlled failure tracking validation

A separate run named `comicvine_failure_test` invoked `execute_pipeline_step()` with a callable that intentionally raised `RuntimeError`. The helper registered the failed volume step and propagated the exception; the notebook explicitly finalized the parent test run as failed. BigQuery confirmed both failed statuses, both error types, and NULL extraction and persistence metrics. No Comic Vine calls or catalog writes were required. This validates the helper and manual parent finalization, not the actual main coordinator's exception branch, cancellation behavior or automatic rollback.

Volume-level changes may not reflect every issue-level modification. Periodic reconciliation will address this limitation.

## Variant Cover Pipeline

**Status: Phase 6 in progress — dedicated package and incremental persistence utilities implemented; first live persistence pending after a Cloudflare challenge.**

Comic Vine remains the canonical source of volume and issue identities. LoCG independently enriches existing Silver issues with variant metadata. Only metadata and external image references are in scope.

### Pilot extraction and matching

The original exploration is retained in `03_locg_exploration.ipynb`. The focused pilot in `13_locg_variant_cover_exploration.ipynb` uses Absolute Batman (Comic Vine volume `160294`, LoCG series `178012`) and Absolute Batman #23 (LoCG issue `1669159`).

| Validation                               | Reported result |
| ---------------------------------------- | --------------: |
| Unique LoCG regular issue URLs           |              28 |
| Comic Vine issues matched                |              25 |
| LoCG-only issues ignored                 |               3 |
| Variant records extracted from issue #23 |             144 |
| Unique variant IDs within pilot issue    |             144 |
| Missing required extracted fields        |               0 |

The series page uses dynamic issue loading. The pilot requests the observed `/comic/get_comics` endpoint with `series_id`, `format[]=1`, `title=absolute` and an initial offset of zero, then parses the HTML in the JSON response's `list` field. The reported response count was 30, while 28 unique regular issue URLs were extracted; completeness and pagination are not yet validated. Variant links are excluded from issue discovery. Regular issue numbers are provisionally extracted from URL slugs and joined to Comic Vine using `(volume_id, issue_number)` with one-to-one validation. Special publications and nonstandard numbering require separate matching validation.

### Dedicated LoCG package and reusable extraction functions

The former `src/absolute_pipeline/locg.py` module was reorganized into a dedicated `locg/` subpackage on December 28 (Step 6.8.17). Existing Comic Vine helpers remain unchanged apart from relocating the LoCG-specific pending selector. Package compilation, imports and functional regression checks passed as reported by the project owner.

| Module               | Function                    | Responsibility                            |
| -------------------- | --------------------------- | ----------------------------------------- |
| `locg/extraction.py` | `extract_series_id()`       | Resolve series ID from URL                |
| `locg/extraction.py` | `extract_issue_number()`    | Extract regular issue number              |
| `locg/extraction.py` | `fetch_series_issues()`     | Retrieve series issue listing             |
| `locg/extraction.py` | `extract_issue_urls()`      | Extract unique non-variant issue URLs     |
| `locg/extraction.py` | `fetch_issue_page()`        | Retrieve issue HTML                       |
| `locg/extraction.py` | `extract_variant_covers()`  | Parse variant cover records               |
| `locg/mapping.py`    | `prepare_issue_records()`   | Prepare issue URL mapping candidates      |
| `locg/scheduling.py` | `calculate_next_check_at()` | Determine next inspection date            |
| `locg/scheduling.py` | `get_pending_locg_issues()` | Select eligible pending or overdue issues |

The package's `__init__.py` re-exports the previous public extraction, mapping and scheduling-date functions for notebook compatibility. New notebooks should import from the relevant submodule; older imports of `get_pending_locg_issues` from `absolute_pipeline.control` must be updated to `absolute_pipeline.locg.scheduling`.

The extraction output contains `volume_id`, `issue_id` (both canonical Comic Vine IDs), `variant_id` (LoCG), `variant_name`, `image_medium_url`, `image_large_url`, and `variant_url`. The medium URL comes from the lazy-loaded `data-src` attribute; the large URL is derived by replacing `/medium-` with `/large-`, preserving the query string. Large image availability is not verified. The earlier proof-of-concept example uses LoCG issue IDs and is historical, not the current payload contract.

### Persistent source mappings

`control.volume_source_mapping` has one row per Comic Vine volume. Its staging table has the same schema.

| Column             | Type      | Mode     |
| ------------------ | --------- | -------- |
| `volume_id`        | INT64     | REQUIRED |
| `publication_type` | STRING    | REQUIRED |
| `locg_url`         | STRING    | NULLABLE |
| `is_active`        | BOOL      | REQUIRED |
| `notes`            | STRING    | NULLABLE |
| `created_at`       | TIMESTAMP | REQUIRED |
| `updated_at`       | TIMESTAMP | REQUIRED |

| Publication type      | Initial volumes |
| --------------------- | --------------: |
| `regular_series`      |               8 |
| `collected_edition`   |               6 |
| `special`             |               5 |
| `alternative_edition` |               4 |
| Total                 |              23 |

Only Absolute Batman is currently mapped and active. The other 22 mappings remain unconfigured. URL assignment is explicit, independent of classification; publication names are joined for display rather than stored. Multiple volumes may reference the same LoCG series when justified. Insert-only initialization preserves manual configuration; explicit updates assign URLs and activate mappings.

`control.issue_source_mapping` has one row per resolved Comic Vine issue, with an identical staging schema.

| Column           | Type      | Mode     |
| ---------------- | --------- | -------- |
| `issue_id`       | INT64     | REQUIRED |
| `volume_id`      | INT64     | REQUIRED |
| `locg_issue_url` | STRING    | REQUIRED |
| `mapping_method` | STRING    | REQUIRED |
| `created_at`     | TIMESTAMP | REQUIRED |
| `updated_at`     | TIMESTAMP | REQUIRED |

`mapping_method` is `automatic` or `manual`. The 25 pilot matches were initialized through an insert-only MERGE. Existing mappings are preserved, including manual overrides. Unmatched or ambiguous issues are not inserted as resolved mappings. Durable discovery of newly added issues, retry of unresolved matches and special-edition handling remain to be implemented.

### Independent issue synchronization

`control.locg_issue_sync` and its staging table use the following schema, with one logical row per Comic Vine issue.

| Column            | Type      | Mode     |
| ----------------- | --------- | -------- |
| `issue_id`        | INT64     | REQUIRED |
| `volume_id`       | INT64     | REQUIRED |
| `variant_count`   | INT64     | NULLABLE |
| `last_checked_at` | TIMESTAMP | NULLABLE |
| `last_synced_at`  | TIMESTAMP | NULLABLE |
| `next_check_at`   | TIMESTAMP | REQUIRED |
| `sync_pending`    | BOOL      | REQUIRED |
| `run_id`          | STRING    | NULLABLE |

New mappings initialize with pending status, an immediately eligible check time and NULL counts, timestamps and run ID (except `next_check_at`). A NULL variant count means never synchronized; zero means a successful inspection found no variants. Distinguishing a legitimate empty page from a parsing failure remains necessary before advancing state.

The pending selector joins issue mapping, active volume mapping, tracked volume state and Silver issues; it selects `sync_pending = TRUE OR next_check_at <= CURRENT_TIMESTAMP()` and prioritizes pending work, then oldest due dates and issue IDs.

| Age based on `store_date` | Interval |
| ------------------------- | -------: |
| Upcoming or 0–30 days     |    1 day |
| 31–90 days                |   7 days |
| 91–365 days               |  30 days |
| More than 365 days        |  90 days |
| Unknown date              |   7 days |

All nine fixed-date scheduling cases passed, as reported in notebook validation. This provisional policy calculates the next date from the successful check timestamp in UTC. The synchronization state update logic is not implemented yet. The intended workflow marks due issues pending before fetching, confirms state only after successful Bronze and Control persistence, and preserves the last successful state on failure.

### Variant Control schema and incremental persistence

`control.variant_covers` and `control.variant_covers_staging` have the following schema.

| Column            | Type      | Mode     |
| ----------------- | --------- | -------- |
| `variant_id`      | INT64     | REQUIRED |
| `issue_id`        | INT64     | REQUIRED |
| `volume_id`       | INT64     | REQUIRED |
| `record_hash`     | STRING    | REQUIRED |
| `last_checked_at` | TIMESTAMP | REQUIRED |
| `last_fetched_at` | TIMESTAMP | REQUIRED |
| `run_id`          | STRING    | REQUIRED |

The logical key is `(issue_id, variant_id)` because global uniqueness of LoCG variant IDs is not yet established. Mapping and Control tables are unpartitioned and not clustered; staging uses explicit schemas and WRITE_TRUNCATE under the single-runner assumption. SHA-256 hashing was exercised with the 144 pilot records. New and updated variants will append Bronze history; all observed variants will update Control after successful persistence. Missing records must not automatically imply deletion.

Instead of extending the existing single-key helpers, the project now uses dedicated variant functions. This preserves the working Comic Vine behavior and avoids introducing a generic composite-key abstraction prematurely. The shared `calculate_record_hash()` and `load_staging_records()` utilities are reused; the existing `persist_record_changes()` callback is intended for Bronze writes, but live reuse with variants is not yet validated.

| Module               | Function                                       | Implementation status                                                     |
| -------------------- | ---------------------------------------------- | ------------------------------------------------------------------------- |
| `locg/control.py`    | `get_variant_control_state()`                  | Implemented; initial empty-state validation passed; duplicate key guard   |
| `locg/control.py`    | `detect_variant_changes()`                     | Implemented; new, updated and unchanged tests passed using composite keys |
| `locg/ingestion.py`  | `prepare_variant_records()`                    | Implemented; Bronze record preparation passed                             |
| `locg/control.py`    | `prepare_variant_control_records()`            | Implemented; timestamp, hash and uniqueness checks passed                 |
| `locg/control.py`    | `merge_variant_control_records()`              | Implemented; schema validation reported; live MERGE pending               |
| `locg/control.py`    | `update_variant_control_state()`               | Implemented; empty input and duplicate key rejection passed before writes |
| `locg/scheduling.py` | `mark_locg_issue_synced()` (proposed location) | Not implemented                                                           |

The MERGE matches on both `issue_id` and `variant_id`; those key columns are not changed by UPDATE. The Control coordinator prepares records, rejects duplicate composite keys, loads staging, checks loaded counts, runs MERGE and validates affected-row counts. Unchanged records preserve their prior hash and `last_fetched_at`; all observed records refresh `last_checked_at` and `run_id`. New and updated variants receive the current fetch timestamp.

Component tests in `15_locg_incremental_ingestion.ipynb` used synthetic records, including identical variant IDs under different issue IDs. No synthetic test records were written to the production-named tables. Actual Bronze append and staging/MERGE behavior, a populated-state retrieval and unchanged replay with real variant records remain to be validated. A successful unchanged replay is not sufficient to prove recovery after a partial Bronze/Control write failure; that hardening remains deferred.

### Intended execution flow

```text
Read active tracked volume mappings
  -> Discover and persist newly resolved issue URLs when needed
  -> Initialize missing issue synchronization state
  -> Select pending / overdue issues
  -> Mark pending and fetch issue page
  -> Extract and validate variant metadata
  -> Compare composite-key hashes
  -> Append changed Bronze records
  -> Upsert observed Control records
  -> Confirm issue synchronization and schedule next check
```

The preparation and Control coordination components are implemented, but the integrated flow, request pacing, pagination, retry handling, run tracking and Silver variant model are not implemented or validated end to end. A denied request must not advance synchronization state or be counted as zero variants. The provisional minimum 30-second request spacing and sequential access must be enforced before automated execution; stop on access denial or rate limiting. Production automated access and image use permissions remain unverified.

### Image references and serving

Store external medium and derived large URLs only. No image download, S3 upload, image-content hashing or image storage infrastructure is required for Phase 6. Future authorized caching or image hosting may be evaluated separately. The serving database is not finalized; DynamoDB remains a candidate, not a committed architecture.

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
│   ├── 11_pipeline_integration.ipynb
│   ├── 12_comicvine_pipeline.ipynb
│   ├── 13_locg_variant_cover_exploration.ipynb
│   ├── 14_locg_ingestion_setup.ipynb
│   ├── 15_locg_incremental_ingestion.ipynb  # Utilities validated; live persistence pending
│   └── 16_locg_pipeline.ipynb               # Planned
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
│       ├── pipeline.py          # Individual ingestion coordinators
│       ├── orchestration.py     # Complete Comic Vine pipeline
│       └── locg/
│           ├── __init__.py
│           ├── extraction.py
│           ├── mapping.py
│           ├── scheduling.py
│           ├── control.py
│           ├── ingestion.py
│           ├── pipeline.py      # Created; implementation planned
│           └── orchestration.py # Created; implementation planned
├── tests/                       # Planned
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── sources.yml
│   │   ├── silver/
│   │   │   ├── volumes.sql
│   │   │   ├── volumes.yml
│   │   │   ├── issues.sql
│   │   │   ├── issues.yml
│   │   │   ├── issue_details.sql
│   │   │   └── issue_details.yml
│   │   ├── intermediate/
│   │   │   ├── characters.sql
│   │   │   ├── characters.yml
│   │   │   ├── issue_characters.sql
│   │   │   ├── issue_characters.yml
│   │   │   ├── persons.sql
│   │   │   ├── persons.yml
│   │   │   ├── issue_person_roles.sql
│   │   │   ├── issue_person_roles.yml
│   │   │   ├── concepts.sql
│   │   │   ├── concepts.yml
│   │   │   ├── issue_concepts.sql
│   │   │   ├── issue_concepts.yml
│   │   │   ├── locations.sql
│   │   │   ├── locations.yml
│   │   │   ├── issue_locations.sql
│   │   │   ├── issue_locations.yml
│   │   │   ├── objects.sql
│   │   │   ├── objects.yml
│   │   │   ├── issue_objects.sql
│   │   │   ├── issue_objects.yml
│   │   │   ├── teams.sql
│   │   │   ├── teams.yml
│   │   │   ├── issue_teams.sql
│   │   │   └── issue_teams.yml
│   │   └── gold/                # Consumption models planned
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── tests/
│   │   └── generic/
│   │       └── unique_combination_of_columns.sql
│   ├── analyses/
│   ├── seeds/
│   └── snapshots/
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

Notebook 03 preserves the original proof of concept; notebook 13 contains the focused pilot and notebook 14 contains mapping, scheduling, storage setup and hash validation through cell 92. Notebook 15 is now in progress with the package-specific persistence utilities and local validations complete through Step 6.9.8; Step 6.9.9 stopped at the HTTP 403 response before persistence. Notebook 16 remains planned.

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
8. `09_incremental_issue_details_pipeline.ipynb`
9. `10_batch_issue_details_ingestion.ipynb`
10. `11_pipeline_integration.ipynb`
11. `12_comicvine_pipeline.ipynb`

This is the historical development order, not a clean-install execution script. Older notebooks and initialization cells require review against the migrated schemas and new request-wrapper signatures before rerunning. Do not rerun one-time synchronization initialization against an active pipeline.

The notebooks currently contain exploratory and implementation code.

Avoid rerunning append-only ingestion cells unnecessarily, as they may create additional historical records.

The League of Comic Geeks exploration is independent and is not required for the primary ingestion workflow. For LoCG development, notebooks 13 and 14 document the completed pilot and setup. Resume notebook 15 at Step 6.9.9 using previously collected data if available; notebook 16 remains planned. Historical setup cells are not production migrations.

### Run the Complete Comic Vine Pipeline

After the existing Bronze and Control tables have been provisioned and migrated, open `12_comicvine_pipeline.ipynb` with the project environment selected:

```python
import os
from dotenv import load_dotenv
from google.cloud import bigquery
from absolute_pipeline.orchestration import run_comicvine_pipeline

load_dotenv()
client = bigquery.Client()

pipeline_metrics = run_comicvine_pipeline(
    client=client,
    api_key=os.getenv("API_KEY"),
    base_url="https://comicvine.gamespot.com/api/",
    trigger_type="manual",
    batch_size=20,
)
```

The coordinator creates the run ID, derives table references from `client.project`, and initializes resource-specific reservation pools. It returns per-stage metrics and run metadata. The `batch_size` argument controls issue detail processing, not the rate-limit reservation batch size. Only one runner should be active. Inspect the returned run ID in `control.pipeline_runs`, `control.pipeline_run_steps` and `control.api_usage`. Do not blindly retry after partial writes or tracking errors. Automated provisioning, scheduling and a production CLI remain future work.

### Configure and Run dbt

The project uses dbt 2.0.14 through the existing uv environment. No separate development and production targets have been introduced. The local profile belongs in `~/.dbt/profiles.yml`, outside the repository:

```yaml
absolute_pipeline:
    target: default
    outputs:
        default:
            type: bigquery
            method: oauth
            database: dc-absolute
            schema: silver
            location: US
            threads: 4
```

Use the appropriate project ID for your own environment and ensure BigQuery permissions and application default credentials are configured. The current project defines the Bronze sources `volumes`, `issues` and `issue_details` in `dbt/models/sources.yml`. Silver models use the default target dataset. Intermediate views and planned Gold tables use custom schema routing through `generate_schema_name.sql`. The Gold configuration may emit an unused-resource warning until the first Gold model exists. Do not commit credentials, local profiles or generated dbt artifacts (`target/`, `logs/`, `dbt_packages/`).

From the repository root:

```bash
uv sync
uv run dbt debug --project-dir dbt
uv run dbt parse --project-dir dbt
uv run dbt build --project-dir dbt
```

For a focused model iteration:

```bash
uv run dbt compile --project-dir dbt --select issue_details
uv run dbt run --project-dir dbt --select issue_details
uv run dbt test --project-dir dbt --select issue_details
# Or materialize and test in one command:
uv run dbt build --project-dir dbt --select issue_details
```

The existing Bronze tables must be available before running transformations. dbt operates against BigQuery and does not require new Comic Vine API requests. No automated scheduling or incremental dbt table materialization has been implemented; the current views read the latest available Bronze records at query time.

## Testing

Volume change detection has been validated using mock records.

Completed validation scenarios:

- New volume detection.
- Updated volume detection.
- Unchanged volume detection.
- Empty incoming records.
- Empty control state.
- All incoming records unchanged.

The real-data volume unchanged scenario and Control preparation were exercised. Phase 3 validated 162 initial issues, Bronze/Control consistency, unique Control IDs, cached unchanged replay and timestamp preparation. HTTP mocks were intentionally skipped for now. Live incremental issue updates and post-refactor volume execution were subsequently exercised in notebook 11. Automated tests remain pending.

Phase 4 component validations completed (reported from notebook execution):

- API reservation pool, expiry, resource isolation, partial batches and result flushing after a simulated error.
- Run and step lifecycle and metric preparation, including completed, skipped and failed steps.
- Volume synchronization: successful batch, empty input, duplicate IDs, stale hash, untracked volume, already synchronized volume and partial update.
- Issue synchronization: successful batch, empty input, duplicate IDs, stale hash, already synchronized issue and partial update.
- In-memory new, updated and unchanged synchronization transitions, including preservation of pending flags, previous hashes and timestamps. A boolean/timestamp assignment bug in issue preparation was corrected and the validation rerun successfully.

Synchronization DML tests used isolated BigQuery tables with synthetic records; transition tests used in-memory records. No additional Comic Vine calls were needed for these tests. The live integration and full unchanged-catalog execution have since been exercised. Automated test suites remain pending.

Phase 4 integration validations (notebooks 10–12, based on reported execution results):

- Initial detail backfill synchronization, completeness, latest Bronze/Control consistency and unique Control IDs; payload hash comparison procedure.
- Changed volume Bronze persistence, manual staging recovery and corrected unchanged replay with persistent pending flags.
- Live incremental issue extraction: one new, one updated and 50 unchanged records; empty-pending early exit.
- Live incremental detail extraction: one new and one updated record; verified historical/current counts and zero-metric early exit.
- Successful main orchestration run with shared run ID; persisted run and step metrics; two actual API calls and eight unused reservations.
- Final catalog counts, Control uniqueness and no pending synchronization flags.
- Controlled failing step and explicit parent failure finalization; unknown metrics remained NULL.

The complete changed-catalog flow has been exercised through separate coordinators, not yet in one main orchestration run. Direct integrated failure/cancellation testing, automatic recovery, concurrency and automated regression tests are deferred.

Phase 5 dbt validation:

- BigQuery connectivity, project parsing and Bronze source discovery were exercised successfully.
- Silver volume and issue models were compiled, materialized and checked for latest-record selection, counts and relationships. Volume tests passed; issue validation was reported successful.
- The original 22-column issue detail model compiled in 1.5 seconds and ran successfully in 3.8 seconds (view creation: 2.35 seconds). The 14-column revision was reported valid; the final 12-column revision is implemented with a full build still to be confirmed.
- Character and person normalization were implemented and individually validated. The character bridge generic-test discovery issue was resolved. Person-role compilation and view creation succeeded; manual role and relationship checks were reported complete.
- The concepts, locations, objects and teams entity/bridge models and YAML tests were prepared and the project proceeded to final scope cleanup. Individual build logs for this group were not supplied.
- The project defines 58 data tests: nine Silver and 49 Intermediate, across 15 models. A full `dbt build` is expected to process 73 model/test nodes. This is an expected total, not a measured final pass count.
- Manual validation includes source-to-target coverage, composite uniqueness, entity counts, foreign keys, and normalized roles. Further automated coverage and end-to-end lineage validation remain planned.

Phase 6 pilot validations (reported notebook results):

- 28 unique regular LoCG issue URLs, 25 canonical matches and three ignored LoCG-only issues.
- 144 unique variant IDs within Absolute Batman #23 and populated extracted metadata fields.
- Volume and issue mapping initialization, insert-only replay and synchronization-state setup.
- 25 pending pilot issues and nine successful scheduling boundary cases.
- Bronze, Control and staging table setup; pilot hash generation.

Phase 6 incremental utility validations (December 28, reported from notebook 15):

- Dedicated package compilation, import compatibility and functional regression checks without additional HTTP calls.
- Initial Control retrieval against an empty state; duplicate composite key protection is implemented, with a populated warehouse-state test still pending.
- Synthetic new, updated and unchanged classification (one each), including the same variant ID in two different issues.
- Bronze preparation: two changed records with correct composite keys and run ID.
- Control preparation: three records, unique keys, correct hashes, refreshed check timestamps and preserved prior fetch timestamp for unchanged variants.
- MERGE schema and key-field checks.
- Control update early exit and duplicate-key rejection; neither test performed a staging load or a MERGE.

The first live attempt in Step 6.9.9 was interrupted by HTTP 403 before variant persistence. The diagnostic response identified a Cloudflare challenge. Earlier extraction results remain historical; the latest attempt did not produce new variant metadata. Real staging and MERGE, actual variant persistence, populated Control retrieval, unchanged replay, successful and failed synchronization confirmation, pagination completeness and automated pacing remain pending. These are notebook-level reported results, not a new independent warehouse inspection.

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

**Status: Functionally completed — live regression and manual recovery exercised in Phase 4; automated hardening deferred**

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
- [x] Validate real new and updated Bronze persistence and manual Control recovery.
- [x] Validate corrected incremental volume coordinator and unchanged replay.
- [ ] Implement and validate idempotent execution (Phase 10).
- [ ] Validate automatic failure recovery (Phase 10).
- [ ] Add automated unit tests (Phase 10).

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
- [x] Validate updated issue persistence and subsequent Control writes through the incremental coordinator.
- [ ] Add automated tests (deferred).

Durable downstream synchronization and automated cascading selection are implemented in Phase 4. Periodic reconciliation remains deferred to Phase 10.

### Phase 4 — Incremental Issue Details Ingestion

**Status: Functionally completed — notebook integration and end-to-end unchanged-run validation completed**

- [x] API Usage Tracking: persistent request reservations and batched results.
- [x] API Rate Limiter: configurable per-resource budgets, reservation pool and shared HTTP wrapper.
- [x] Pipeline Run Tracking: run and step lifecycle, metrics and error tracking.
- [x] Downstream Synchronization State: schema migration, pending selection, hash-guarded confirmation and component validation.
- [x] Issue Details Ingestion — Pilot: full detail extraction, Bronze and Control persistence, synchronization confirmation.
- [x] Full Issue Details Ingestion: batch utility, reusable batch coordinator and initial backfill of 162 issues.
- [x] Final BigQuery backfill synchronization, completeness and latest-record integrity checks.
- [x] Pipeline Integration: volume, issue and detail coordinators, early exits and final buffer flushing.
- [x] Separate orchestration module with shared run ID and reusable callable-based step tracking.
- [x] Live changed-record coordinator validation and manual recovery of the volume MERGE incident.
- [x] End-to-end unchanged-catalog execution, tracking metrics, API accounting and catalog consistency validation.
- [x] Controlled failure tracking test with intentional exception and manual parent run finalization.

Completion means functional local execution and reported notebook validation, not production readiness. Full changed-catalog orchestration, direct main-coordinator failure/cancellation tests, idempotency, automatic failure recovery and periodic reconciliation remain deferred to Phase 10.

### Phase 5 — Comic Vine Silver and Intermediate Transformations

**Status: Implemented — final full-project build pending confirmation**

- [x] Initialize dbt 2.0.14 and configure BigQuery OAuth with a single target.
- [x] Define Bronze sources and implement three Silver views.
- [x] Implement latest-record deduplication and type normalization.
- [x] Reduce issue details from 22 to 14 and finally 12 columns; preserve full Bronze payloads.
- [x] Configure custom dataset naming and layer materializations.
- [x] Implement six normalized entity views and six bridge views.
- [x] Normalize multiple person roles and preserve missing roles as `unknown`.
- [x] Define a reusable composite-key generic test and model YAML documentation.
- [x] Exclude character deaths and associated images from current scope.
- [ ] Confirm full build of 15 models and 58 tests after final scope cleanup.

### Phase 6 — Independent Variant Cover Pipeline

**Status: In progress — package restructuring and incremental persistence utilities complete at component level; first live persistence paused at HTTP 403.**

- [x] Identify LoCG and investigate Himon, URL structures, robots.txt and HTTP access.
- [x] Preserve original exploration and perform focused series/issue pilot.
- [x] Implement reusable series and issue extraction and variant parsing functions.
- [x] Validate 25 Comic Vine issue matches and 144 unique pilot variants.
- [x] Initialize 23 classified volume mappings and activate Absolute Batman.
- [x] Persist 25 issue mappings using insert-only MERGE.
- [x] Create and initialize independent issue synchronization state.
- [x] Implement pending issue selection and validate scheduling policy.
- [x] Create variant Bronze, Control and staging tables.
- [x] Generate pilot variant hashes and inspect reusable helper signatures.
- [x] Reorganize LoCG into a dedicated subpackage and validate existing functions and imports.
- [x] Implement dedicated composite-key Control retrieval and change detection without modifying Comic Vine helpers.
- [x] Implement variant Bronze and Control record preparation and synthetic validations.
- [x] Implement composite-key MERGE and Control state update coordinator; validate schema, early exit and duplicate-key handling.
- [x] Diagnose latest HTTP 403 response as a Cloudflare challenge.
- [ ] Recover an existing permitted fixture or obtain authorized source access; validate actual variant extraction and attribution.
- [ ] Validate first Bronze append, staging load, live MERGE, populated Control retrieval and unchanged replay.
- [ ] Implement issue synchronization confirmation and failure handling.
- [ ] Implement incremental issue discovery, pagination and special-publication matching.
- [ ] Configure remaining 22 volume mappings as validated.
- [ ] Enforce sequential request pacing and verify automated access permissions.
- [ ] Implement LoCG orchestration and run tracking.
- [ ] Define dbt Bronze variant source, Silver variant model and quality tests.
- [ ] Validate cross-source relationships and complete metadata integration before Gold.
- [ ] Verify image usage rights before public serving; image downloads/storage are outside current scope.
- [ ] Add automated regression tests and deploy in Phase 8.

### Phase 7 — Gold Layer and Data Integration

**Status: Planned — after Phase 6 variant metadata Bronze/Silver work**

- [ ] Define Control sources and tracked-catalog filtering.
- [ ] Confirm application access patterns and consumption model grains.
- [ ] Design and implement unified series, issue and variant catalog models.
- [ ] Implement release calendar and other justified consumption models.
- [ ] Validate cross-source mappings and prevent unverified cover attribution.
- [ ] Evaluate incremental materialization where warranted; retain views where suitable.
- [ ] Validate data quality and lineage and generate dbt documentation.
- [ ] Integrate dbt execution with ingestion workflows (deployment in Phase 8).

### Phase 8 — Infrastructure and Orchestration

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

### Phase 9 — Serving Layer and Web Application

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

### Phase 10 — Production Hardening

**Status: Deferred**

- [ ] Implement idempotent writes and safe retries after partial Bronze/Control failures.
- [ ] Recover interrupted batches, partial confirmations and abandoned runs.
- [ ] Implement periodic reconciliation for changes not propagated by parent records and catalog membership changes.
- [ ] Evaluate concurrency protection, staging isolation and atomic rate-limit reservations.
- [ ] Expand automated tests and operational monitoring.
- [ ] Validate full changed-catalog execution through the main coordinator.
- [ ] Exercise the actual main coordinator failure and cancellation paths, including tracking-write failures and ambiguous terminal updates.
- [ ] Turn the observed partial-write incident into a reproducible recovery regression test.
- [ ] Review historical notebook compatibility and clean-install bootstrap procedures.
- [ ] Validate API timestamp semantics and improve credential-safe error reporting.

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

Comic Vine ingestion remains functionally complete. The latest documented snapshot contains 177 volumes (23 tracked), 163 issues and 163 issue details. Phase 5 defines 15 dbt models and 58 data tests; the final full build remains unconfirmed.

**Resume at Step 6.9.9 — Initial Variant Cover Persistence.**

Notebook 14 (`14_locg_ingestion_setup.ipynb`) finished the source mapping, scheduling and storage setup. Step 6.8.17 reorganized the LoCG code into its own package. Notebook 15 (`15_locg_incremental_ingestion.ipynb`) now contains the dedicated composite-key utilities and component validations through Step 6.9.8. The latest attempt at Step 6.9.9 stopped in `fetch_issue_page()` on HTTP 403; the diagnostic response identified a Cloudflare challenge. No variants were persisted by this attempt.

| Development step                                     | Status                                                       |
| ---------------------------------------------------- | ------------------------------------------------------------ |
| 6.8.17 — LoCG package restructuring                  | Completed; compilation, imports and regression checks passed |
| 6.9.1 — Initialize notebook                          | Completed                                                    |
| 6.9.2 — Retrieve variant Control state               | Implemented; initial validation passed                       |
| 6.9.3 — Detect variant changes                       | Implemented; synthetic tests passed                          |
| 6.9.4 — Prepare Bronze records                       | Implemented; tests passed                                    |
| 6.9.5–6.9.6 — Prepare Control records and validate   | Implemented; tests passed                                    |
| 6.9.7 — Composite-key MERGE                          | Implemented; schema checks passed, live DML pending          |
| 6.9.8 — Update variant Control state                 | Implemented; early exit and duplicate key validation passed  |
| 6.9.9 — Initial variant cover persistence            | Paused at source access; no live variant writes              |
| Subsequent — Issue synchronization confirmation      | Pending                                                      |
| Subsequent — Complete LoCG pipeline and Silver model | Pending                                                      |

Recommended next session:

1. Recover previously collected pilot HTML or variant records, if available and permitted for testing. Confirm that all variants refer to the mapped Absolute Batman #23 issue, including matching URL paths and variant IDs. Do not assume the historical count of 144 is a live count.
2. Resolve automated access separately through an authorized, sustainable method. Do not retry challenge pages repeatedly or treat challenge responses as successful empty results. Consider authorized alternative sources only after verifying access and metadata contracts.
3. With validated source data, read current Control state, validate composite key uniqueness, persist only new/updated records in Bronze, and run the Control coordinator. Check the current warehouse state before retrying a partially completed write.
4. Verify Bronze and Control counts, payload hashes, populated-state retrieval and an unchanged replay with zero additional Bronze rows.
5. Implement `mark_locg_issue_synced()` and scheduling confirmation only after successful persistence; preserve the pending/due state on failed extraction. A fixture-based persistence test does not establish a successful live source check.
6. Complete issue discovery, pagination, remaining mappings, authorized pacing and integrated orchestration in notebook 16.
7. Implement and validate the Silver variant model before Gold integration, or explicitly defer variant integration if source access remains unresolved.

At the last documented checkpoint, 23 volume mappings are initialized, one is active, 25 issue mappings are persisted and 25 issues are pending initial synchronization. No variant Bronze or Control rows have yet been persisted by the reported workflow. These counts are historical, not a new warehouse query. Existing Comic Vine ingestion and dbt models remain independent of this source incident.

Suggested commit for the latest implementation checkpoint: `feat: implement incremental LoCG variant cover persistence utilities`. The commit execution itself has not been independently verified.

Gold, deployment, serving and production hardening remain future phases. If an alternative variant source is adopted, its source identity must be included in the mapping and variant key design before integrating it; the current composite key is LoCG-specific.

## Project Status

| Component                                   | Status                                                                           |
| ------------------------------------------- | -------------------------------------------------------------------------------- |
| Comic Vine exploration                      | Completed                                                                        |
| Initial volume ingestion                    | Completed                                                                        |
| BigQuery Bronze setup                       | Completed                                                                        |
| Volume control initialization               | Completed                                                                        |
| Volume change detection                     | Completed                                                                        |
| Python package modularization               | Implemented                                                                      |
| Incremental volume persistence              | Live new/updated/unchanged paths exercised                                       |
| Volume Control synchronization              | Manual recovery and corrected replay validated                                   |
| Independent issue Control state             | Implemented                                                                      |
| Durable downstream synchronization          | Integrated and validated                                                         |
| API usage tracking                          | Integrated; actual requests verified                                             |
| API rate limiting                           | Implemented; live extraction exercised                                           |
| Pipeline run and step tracking              | Integrated; successful run and controlled failure validated                      |
| Incremental issue ingestion                 | Live coordinator and early exit validated                                        |
| Issue detail ingestion                      | Initial backfill and live incremental coordinator validated                      |
| Pipeline coordinator integration            | Implemented in `pipeline.py` and `orchestration.py`                              |
| End-to-end Comic Vine execution             | Successful unchanged-catalog run validated                                       |
| Idempotency and automatic failure recovery  | Deferred to Phase 10                                                             |
| Periodic reconciliation                     | Deferred to Phase 10                                                             |
| Source usage clarification                  | Current ingestion confirmed by owner; publication rights unverified              |
| dbt project and BigQuery connection         | Implemented and connectivity validated                                           |
| Silver volumes and issues                   | Implemented and validated                                                        |
| Silver issue details                        | 12-column projection implemented; final full build pending                       |
| dbt data quality tests                      | 58 defined; final full build result not recorded                                 |
| Intermediate entity normalization           | 12 views implemented; final full build pending                                   |
| Gold catalog transformations                | Planned for Phase 7 after variant metadata                                       |
| Infrastructure and orchestration deployment | Planned                                                                          |
| LoCG technical exploration                  | Pilot extraction and matching validated                                          |
| LoCG volume source mapping                  | 23 initialized; one active pilot                                                 |
| LoCG issue source mapping                   | 25 pilot mappings persisted                                                      |
| LoCG issue scheduling                       | 25 pending; selector and nine scheduling cases validated                         |
| LoCG variant storage                        | Bronze, Control and staging tables created                                       |
| Composite-key utilities                     | Dedicated LoCG utilities implemented; component tests passed                     |
| LoCG package restructuring                  | Completed; extraction, mapping, scheduling, Control and ingestion separated      |
| LoCG live source access                     | HTTP 403 Cloudflare challenge; authorized access unresolved                      |
| Variant cover persistence                   | Preparers and Control coordinator implemented; actual Bronze/MERGE pending       |
| Variant cover pipeline                      | Phase 6 in progress; live persistence, synchronization and orchestration pending |
| Silver variant transformations              | Planned before Gold                                                              |
| Serving layer                               | Planned                                                                          |
| Web application                             | Planned                                                                          |

This project is being developed incrementally as a practical exploration of modern data engineering patterns, cloud services, and efficient data ingestion strategies.

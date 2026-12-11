# Weather Data Pipeline (GCP, Terraform & Apache Airflow 3)

An end-to-end, production-style Medallion Architecture weather data pipeline on Google Cloud Platform. Real-time weather snapshots are ingested every 10 minutes from the Tomorrow.io API into Cloud Storage via an authenticated Cloud Function, validated and transformed into immutable Silver CSVs by containerized Apache Airflow 3, and idempotently loaded into a partitioned, clustered BigQuery Gold table. All cloud infrastructure and least-privilege IAM boundaries are managed as code with Terraform.

## Architecture Overview

```mermaid
flowchart LR
    API["Tomorrow.io API"] --> CS["Cloud Scheduler<br/>(Every 10 min, OIDC)"]
    CS --> CF["Cloud Function<br/>(weather-ingest)"]
    SM["Secret Manager<br/>(API Key)"] -.-> CF
    CF -->|"objectCreator<br/>(bronze/ only)"| B["GCS: bronze/<br/>Raw JSON"]
    B --> AF["Apache Airflow 3<br/>(Docker Compose +<br/>Keyless SA Impersonation)"]
    AF -->|"Valid rows"| S["GCS: silver/<br/>Immutable CSVs"]
    AF -->|"Malformed JSON"| R["GCS: rejected/<br/>Quarantine Evidence"]
    S -->|"Delete prefix +<br/>WRITE_APPEND Load"| BQ["BigQuery Gold<br/>weather_gold.weather_realtime<br/>(Partitioned & Clustered)"]
    SCH["schemas/weather_gold.json<br/>(Single Schema Contract)"] -.-> AF
    SCH -.-> BQ
```

## End-to-End Data Flow

1. **Automated Ingestion (`function/main.py` & Cloud Scheduler)**
   - Cloud Scheduler triggers the private `weather-ingest` Cloud Function every 10 minutes using an authenticated OIDC token (unauthenticated HTTP requests are rejected with `403 Forbidden`).
   - The function retrieves the Tomorrow.io API key from Secret Manager at runtime and writes each raw JSON snapshot into `gs://<bucket>/bronze/weather/realtime/<location>/YYYY/MM/DD/HH/<utc_ts>.json`.
2. **Bronze Layer (`GCS: bronze/`)**
   - Append-only, untouched raw JSON payloads organized by location and UTC hour prefix.
   - Protected by IAM Conditions so the ingestion function can only create objects under `bronze/`, and the Airflow service account can read—never modify or delete—raw source files.
3. **Validation & Silver Layer (`airflow/dags/weather_lib/transform.py` & `GCS: silver/`, `rejected/`)**
   - Pure-Python transformation and validation logic lives outside the DAG so every edge case is unit-tested locally with `pytest` (`32` passing tests) before touching Docker or GCP.
   - Each run compacts all JSON snapshots for a target hour prefix into a single schema-validated, deduplicated CSV under `silver/.../HH/<run_ts>.csv`, mirroring the exact `bronze/` layout for visual traceability.
   - Malformed or invalid payloads are quarantined into `rejected/.../HH/<run_ts>.json` with explicit failure reasons instead of silently vanishing into logs.
   - **Validate before write:** if zero valid rows survive validation, the task fails immediately (`AirflowFailException`) before creating any Silver CSV or touching BigQuery.
4. **Gold Serving Layer (`BigQuery: weather_gold.weather_realtime`)**
   - Partitioned by `DAY` on `event_time` to prune scans on time-range queries, and clustered by `location_name` to co-locate city lookups within each partition.
   - Loaded via free batch BigQuery load jobs (`GCSToBigQueryOperator` with `WRITE_APPEND`, `CREATE_NEVER`, `autodetect=False`, `max_bad_records=0`) referencing the exact `schemas/weather_gold.json` file Terraform uses.
5. **Orchestration (`airflow/dags/weather_silver_processing.py`)**
   - Runs locally in Docker Compose on Apache Airflow 3 using keyless short-lived service account impersonation (zero downloaded `.json` key files).
   - Supports manual hour-prefix targeting (`source_path`) for testing/backfills or automatic previous-UTC-hour resolution.

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Data Source** | Tomorrow.io Realtime API | Live weather readings polled every 10 minutes |
| **Ingestion** | Cloud Scheduler, Cloud Functions (Python), Secret Manager | Private, scheduled serverless ingestion with managed secrets |
| **Data Lake (Bronze / Silver / Rejected)** | Google Cloud Storage (`europe-west1`) | Raw JSON landing zone, immutable Silver CSV audit trail, and Rejected quarantine |
| **Transformation & Testing** | Python 3, `pytest` | Pure-Python validator/transformer decoupled from Airflow for fast local unit tests |
| **Orchestration** | Apache Airflow 3 (Docker Compose, TaskFlow SDK) | 5-task Bronze $\rightarrow$ Silver $\rightarrow$ Gold workflow with fail-fast data guards |
| **Analytics Warehouse (Gold)** | Google BigQuery | Partitioned, clustered analytics table loaded via strict schema batch jobs |
| **Infrastructure & Security** | Terraform, GCP IAM Conditions | Reproducible IaC, shared schema contract, and least-privilege prefix access |

## Repository Structure

```text
weather-pipeline/
├── airflow/
│   ├── dags/
│   │   ├── weather_silver_processing.py   # Main 5-task Airflow 3 DAG
│   │   └── weather_lib/
│   │       ├── __init__.py
│   │       └── transform.py               # Pure-Python validation, dedup, CSV & prefix helpers
│   ├── docker-compose.yaml                # Containerized Airflow 3 stack (mounts dags/ & schemas/)
│   └── .env.example                       # Environment template (real .env is gitignored)
├── docs/
│   └── evidence/                          # Execution screenshots, BigQuery checks & IAM 403 proof
├── function/
│   └── main.py                            # Cloud Function for Tomorrow.io -> GCS bronze/ ingestion
├── schemas/
│   └── weather_gold.json                  # Single-source-of-truth schema for Terraform & Airflow
├── terraform/                             # GCP IaC (GCS, BigQuery, Function, Scheduler, IAM, Secrets)
│   └── terraform.tfvars.example           # Variable template (real terraform.tfvars is gitignored)
├── tests/
│   ├── sample_response.json               # Tracked sample bronze fixture
│   └── test_transform.py                  # 32 unit tests for validation, dedup & path helpers
└── README.md
```

## Airflow DAG Workflow (`weather_silver_processing`)

```text
resolve_source ──► list_inputs ──► transform_validate_write ──► delete_prior_rows_for_prefix ──► load_to_bigquery
```

1. **`resolve_source`**: Validates `source_path` (supporting both `gs://...` URIs and relative `bronze/...` prefixes), blocks wrong buckets or non-`bronze/` layers immediately, or defaults to the previous UTC hour.
2. **`list_inputs`**: Lists `.json` objects under the resolved prefix and fails fast (`AirflowFailException`, zero retries) if no input files exist.
3. **`transform_validate_write`**: Downloads all raw JSONs for the hour, validates and deduplicates them via `weather_lib.transform`, logs summary counts (`files`, `valid_rows`, `rejected`, `duplicates_removed`), aborts if zero valid rows remain, writes `silver/.../<utc_stamp>.csv` (and `rejected/.../<utc_stamp>.json` if needed), and pushes the Silver path via XCom.
4. **`delete_prior_rows_for_prefix`**: Executes a parameterized BigQuery `DELETE` (`WHERE STARTS_WITH(source_object, @prefix)`) to clear any previously loaded rows for this exact hour prefix before appending.
5. **`load_to_bigquery`**: Loads the XCom-referenced Silver CSV into `weather_gold.weather_realtime` via `GCSToBigQueryOperator` (`WRITE_APPEND`, `CREATE_NEVER`, `autodetect=False`, `max_bad_records=0`).

## Failure Modes & Data Quality Matrix

All five failure paths were intentionally triggered and verified against live GCP storage and BigQuery:

| Scenario | Trigger Input | Expected & Observed Behavior |
| :--- | :--- | :--- |
| **No input files** | `source_path` pointing to an empty hour (`.../2026/01/01/00/`) | `list_inputs` fails immediately (`AirflowFailException`, 0 retries); nothing written to GCS or BigQuery. |
| **Everything invalid** | Prefix containing only malformed JSON (`{"data": 1}`) | `transform_validate_write` fails immediately; no Silver CSV created; BigQuery row count unchanged. |
| **Wrong layer** | `source_path = silver/...` | `resolve_source` fails immediately on the `bronze/` prefix guard. |
| **Wrong bucket** | `source_path = gs://some-other-bucket/bronze/...` | `resolve_source` fails immediately on the bucket check. |
| **Partial garbage** | Prefix with 1 valid JSON + 1 malformed JSON | DAG succeeds; valid row loaded to Gold; malformed record quarantined to `rejected/.../<stamp>.json` with warning logged; re-run stays idempotent. |

## Key Design Decisions, Assumptions & Trade-Offs

### Security & Infrastructure Guardrails
- **Single Source of Truth Schema:** Both Terraform and Airflow read `schemas/weather_gold.json`, preventing schema drift. `CREATE_NEVER` ensures Airflow can never silently recreate a table outside Terraform.
- **Keyless Local Authentication:** Local Airflow authenticates via short-lived service account impersonation (`roles/iam.serviceAccountTokenCreator`) instead of static exported `.json` keys.
- **Least-Privilege IAM with Prefix Conditions:**
  - Cloud Function SA: `roles/storage.objectCreator` restricted strictly to `bronze/` (no overwrite/delete).
  - Airflow SA: `roles/storage.objectViewer` on the bucket, `roles/storage.objectCreator` restricted strictly to `silver/` and `rejected/` (no writes to `bronze/`, no deletes anywhere), `roles/bigquery.dataEditor` scoped strictly to `weather_gold`, and `roles/bigquery.jobUser` to run jobs.
- **Fail Fast vs. Retry:** Transient cloud/network failures use Airflow retries (`retries=2`, `retry_delay=2m`), while bad input paths, empty prefixes, and 100%-invalid batches raise `AirflowFailException` to fail immediately without burning retry minutes.
- **Accidental-Deletion Guardrails:** BigQuery `deletion_protection`, non-empty dataset protection, GCS Soft Delete, and explicit `force_destroy` override on teardown.

### Data Validation Assumptions
- **Timestamps:** Naive timestamps without timezone offsets are treated as UTC; all output timestamps and filenames use sortable UTC formats (`YYYYMMDDTHHMMSSZ` / `YYYY-MM-DD HH:MM:SS UTC`).
- **Strict Numeric Types:** Numeric weather metrics encoded as strings are rejected rather than implicitly coerced.
- **Location Fallback:** Missing or partial location metadata follows deterministic fallback rules validated in `tests/test_transform.py`.

### Known Trade-Offs (Production Roadmap)
- **Non-Atomic Idempotency (`DELETE` + `WRITE_APPEND`):** Re-running the same hour prefix deletes prior rows for that prefix and appends the fresh Silver CSV (verified with identical before/after counts of `6 -> 6`, while `silver/` preserves both timestamped CSVs as an immutable audit trail). Because delete and append are two separate jobs, a failure mid-load leaves that hour temporarily missing until the retry succeeds. **In production**, this would be made atomic by loading into a staging table and executing a single `MERGE` statement.
- **Retry Orphan CSV (Accepted Wart):** If `transform_validate_write` fails after uploading to GCS and retries, an extra timestamped CSV may remain in `silver/`. This is harmless because `load_to_bigquery` loads only the single file path passed by XCom from the winning attempt.

## Pipeline Execution Evidence

### 1. Bronze Layer — Scheduled Raw JSON Ingestion
![Bronze files accumulating in GCS](docs/evidence/01-bronze-growing.png)

### 2. Cloud Function (`weather-ingest`) — Authenticated 10-Minute Runs
![Cloud Function execution logs](docs/evidence/02-function-logs.png)

### 3. Apache Airflow 3 — End-to-End DAG Run
![Airflow 3 DAG graph all tasks green](docs/evidence/03-airflow-graph.png)

### 4. Validation & Transformation Stats Log
![Transform task stats log line](docs/evidence/04-stats-log.png)

### 5. Silver Layer — Immutable Timestamped CSVs & Clean Schema Output
![Silver CSV listing and contents](docs/evidence/05-silver-csv.png)

### 6. BigQuery Gold — Partitioned Schema, Row Counts & Zero-Duplicate Verification
![BigQuery partitioned table schema](docs/evidence/06b-bigquery-schema.png)
![BigQuery row count and time range](docs/evidence/06-bigquery-results.png)
![BigQuery duplicate acceptance query returning 0 rows](docs/evidence/06c-bigquery-dedup.png)

### 7. Least-Privilege Security Proof — Airflow SA Blocked from Deleting `bronze/` (`403`)
![IAM 403 Permission Denied proof](docs/evidence/07-iam-denied.png)

## Getting Started & Local Setup

### Prerequisites
- Google Cloud SDK (`gcloud`) authenticated via `gcloud auth application-default login`
- Terraform $\ge$ 1.5
- Docker Desktop (WSL 2 enabled on Windows)
- Python 3.11+

### 1. Provision GCP Infrastructure (Two-Stage Secret Bootstrap)
A clean deployment cannot succeed in a single blind `terraform apply` because the Cloud Function depends on an enabled Tomorrow.io API key version in Secret Manager.

1. Copy `terraform/terraform.tfvars.example` to `terraform/terraform.tfvars` and fill in your GCP project ID and region.
2. Enable required GCP APIs and provision the empty Secret Manager container first, then add your Tomorrow.io API key as an enabled secret version.
3. Run the full `terraform apply` to deploy GCS, BigQuery, Cloud Function, Cloud Scheduler, and least-privilege IAM bindings. *(Allow 1–2 minutes for GCP IAM eventual consistency after initial creation.)*

### 2. Run Local Unit Tests (No Cloud or Docker Required)
```powershell
.\.venv\Scripts\Activate.ps1
pytest -q
# Expected: 32 passed
```

### 3. Launch Apache Airflow 3 Locally
1. Copy `airflow/.env.example` to `airflow/.env` and populate `WEATHER_BUCKET`, `AIRFLOW_SA_EMAIL`, `GCP_PROJECT_ID`, `BQ_DATASET`, `BQ_TABLE`, and `BQ_LOCATION` from `terraform output`.
2. Start the stack and verify zero DAG import errors:
```powershell
cd airflow
docker compose up -d
docker compose run --rm airflow-cli airflow dags list-import-errors
docker compose exec airflow-scheduler ls /opt/airflow/schemas
cd ..
```
3. Open the Airflow UI at `http://localhost:8080`, unpause `weather_silver_processing`, and trigger with a real `bronze/` hour prefix in `source_path` (e.g., `gs://<bucket>/bronze/weather/realtime/london/2026/12/10/15/`).

### 4. Safe Teardown
Because deletion guardrails are active by default, unlock them before destroying the environment:
```powershell
terraform -chdir=terraform apply -var="force_destroy=true"
terraform -chdir=terraform destroy -var="force_destroy=true"
```
# Weather Data Pipeline (GCP)

An end-to-end, medallion-architecture weather data pipeline on Google Cloud Platform. Real-time weather data is ingested from the Tomorrow.io API into Cloud Storage, validated and transformed via local Airflow (next phase), and loaded into a partitioned, clustered BigQuery analytics table. All cloud infrastructure is managed as code with Terraform.

## Architecture

```text
Tomorrow.io API
      │
      ▼
Cloud Scheduler (every 10 min, authenticated)
      │
      ▼
Cloud Function (Python)
      │
      ▼
GCS Bucket: bronze/          [Raw JSON payloads]
      │
      ▼
Airflow (Local — In Progress)
      ├──► GCS Bucket: silver/    [Cleaned CSVs]
      └──► GCS Bucket: rejected/  [Malformed / invalid records]
      │
      ▼
BigQuery: weather_gold.weather_realtime  [Analytics-ready table]
```

**Current Status:**
- **Complete:** Bronze ingestion pipeline (Cloud Function, Secret Manager, Cloud Scheduler), BigQuery Gold dataset/table, least-privilege IAM with prefix conditions, and clean-state Terraform teardown/rebuild verification.
- **Upcoming:** Local Airflow DAG for Bronze $\rightarrow$ Silver $\rightarrow$ Gold processing and data quality routing.

## Repository Layout

- `function/` — Cloud Function source (`main.py`) and Python dependencies for Tomorrow.io ingestion.
- `schemas/` — Shared `weather_gold.json` schema contract consumed by both Terraform and Airflow.
- `terraform/` — Infrastructure as Code (GCS bucket, BigQuery, Cloud Function, Scheduler, Secret Manager, and IAM).
- `tests/` — Local test fixtures (a small set of sample bronze payloads is tracked; full bronze dumps are gitignored).
- `airflow/` — Local orchestration workspace for Bronze-to-Gold processing.
- `docs/` — Supporting project documentation and notes.

## Key Design & Security Decisions

- **Single Source of Truth Schema:** Both Terraform (table provisioning) and Airflow (transformation/load jobs) reference `schemas/weather_gold.json` as a strict data contract to prevent schema drift between ingestion and storage.
- **BigQuery Cost & Query Optimization:** `weather_realtime` is partitioned by `DAY` on `event_time` to prune scans on time-range queries, and clustered by `location_name` to co-locate city-level lookups within each daily partition.
- **Keyless Local Authentication:** Rather than downloading long-lived service account `.json` keys, local development uses short-lived service account impersonation (`roles/iam.serviceAccountTokenCreator` via `iamcredentials.googleapis.com`) to step down from personal admin privileges to the restricted Airflow identity.
- **Least-Privilege IAM with Prefix Conditions:**
  - The Cloud Function holds `roles/storage.objectCreator` restricted via IAM Conditions strictly to `bronze/` and cannot overwrite or delete existing data.
  - The Airflow service account holds bucket read access (`objectViewer`), `objectCreator` scoped via IAM Conditions strictly to `silver/` and `rejected/` (no write access to `bronze/`, no delete access anywhere), `roles/bigquery.dataEditor` scoped only to the `weather_gold` dataset, and project-level `roles/bigquery.jobUser` to execute load jobs.
- **Private Ingestion Endpoint:** The Cloud Function rejects unauthenticated HTTP traffic (`403 Forbidden`) and accepts invocations only from the dedicated Cloud Scheduler identity.
- **Accidental-Deletion Guardrails:** The BigQuery table enforces `deletion_protection`, the dataset blocks deleting non-empty contents by default, and the GCS bucket requires an explicit `force_destroy` override before teardown.

## Important Notes & Alerts for New Contributors

- **No Secrets or Local State in Git:** `terraform/terraform.tfvars`, `*.tfstate`, function archives (`*.zip`), service account keys, and bulk `tests/fixtures/bronze/` dumps are intentionally gitignored. Use `terraform/terraform.tfvars.example` as a template to create your local `terraform.tfvars`.
- **Two-Stage Bootstrap (Secret Dependency):** A fresh deployment cannot succeed in a single blind `terraform apply`. The GCP APIs and empty Secret Manager container must be provisioned first, and the Tomorrow.io API key must be added as an enabled secret version before deploying the rest of the stack.
- **IAM Eventual Consistency:** Immediately after creating new service accounts or IAM bindings on a clean project, GCP permission propagation can take 1–2 minutes. Wait briefly before testing impersonation or retrying an apply if GCP temporarily reports a missing identity.
- **Safe Teardown Requires Unlocking First:** Because deletion guardrails are active by default, destroying the environment requires applying with `force_destroy=true` first to disable protection flags before running `terraform destroy`.
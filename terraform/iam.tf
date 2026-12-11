
### function SA is the identity that runs the ingestion function (and is the runtime identity of the function)

resource "google_service_account" "function" {
  account_id   = "weather-function-sa"
  display_name = "Weather ingestion function (runtime identity)"
  depends_on   = [google_project_service.apis]
}

resource "google_service_account" "scheduler" {
  account_id   = "weather-scheduler-sa"
  display_name = "Cloud Scheduler caller for the weather function"
  depends_on   = [google_project_service.apis]
}

# The function may read ONLY this one secret
resource "google_secret_manager_secret_iam_member" "function_reads_key" {
  secret_id = google_secret_manager_secret.api_key.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.function.email}"
}

# The function may only CREATE objects in the data bucket
resource "google_storage_bucket_iam_member" "function_writes_bronze" {
  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.function.email}"

  condition {
    title      = "bronze-prefix-only"
    expression = "resource.name.startsWith(\"projects/_/buckets/${google_storage_bucket.data.name}/objects/bronze/\")"
  }
}


# The scheduler may only INVOKE this one function
resource "google_cloud_run_service_iam_member" "scheduler_invokes" {
  project  = var.project_id
  location = google_cloudfunctions2_function.weather_ingest.location
  service  = google_cloudfunctions2_function.weather_ingest.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}


### The Airflow SA is the identity that runs the DAGs locally (or in Composer)

resource "google_service_account" "airflow" {
  account_id   = "weather-airflow-sa"
  display_name = "Airflow (local) processing identity"
  depends_on   = [google_project_service.apis]
}

# Read bronze, and read the CSV that BigQuery loads from silver
resource "google_storage_bucket_iam_member" "airflow_reads" {
  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.airflow.email}"
}

# Write silver (and rejected records)
resource "google_storage_bucket_iam_member" "airflow_writes" {
  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.airflow.email}"

  condition {
    title      = "silver-and-rejected-only"
    expression = "resource.name.startsWith(\"projects/_/buckets/${google_storage_bucket.data.name}/objects/silver/\") || resource.name.startsWith(\"projects/_/buckets/${google_storage_bucket.data.name}/objects/rejected/\")"
  }
}


# Edit tables in the gold dataset only
resource "google_bigquery_dataset_iam_member" "airflow_edits_gold" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow.email}"
}

# Permission to *run* load jobs (jobs live at project level)
resource "google_project_iam_member" "airflow_runs_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.airflow.email}"
}

# YOU may act as the Airflow SA (so no key file is ever needed)
resource "google_service_account_iam_member" "operator_impersonates_airflow" {
  service_account_id = google_service_account.airflow.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.operator_email}"
}
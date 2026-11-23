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
}

# The scheduler may only INVOKE this one function
resource "google_cloud_run_service_iam_member" "scheduler_invokes" {
  project  = var.project_id
  location = google_cloudfunctions2_function.weather_ingest.location
  service  = google_cloudfunctions2_function.weather_ingest.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}
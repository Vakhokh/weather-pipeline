resource "google_cloud_scheduler_job" "weather_ingest" {
  name             = "weather-ingest-job"
  region           = var.region
  description      = "Triggers the weather ingestion function"
  schedule         = var.ingest_schedule
  time_zone        = "Etc/UTC"
  attempt_deadline = "60s"

  retry_config {
    retry_count = 1
  }

  http_target {
    http_method = "POST"
    uri         = google_cloudfunctions2_function.weather_ingest.service_config[0].uri
    oidc_token {
      service_account_email = google_service_account.scheduler.email
      audience              = google_cloudfunctions2_function.weather_ingest.service_config[0].uri
    }
  }

  depends_on = [google_cloud_run_service_iam_member.scheduler_invokes]
}
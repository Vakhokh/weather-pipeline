output "bucket_name" {
  value = google_storage_bucket.data.name
}

output "function_url" {
  value = google_cloudfunctions2_function.weather_ingest.service_config[0].uri
}

output "function_service_account" {
  value = google_service_account.function.email
}


output "bigquery_table" {
  value = "${var.project_id}.${google_bigquery_dataset.gold.dataset_id}.${google_bigquery_table.weather_realtime.table_id}"
}

output "airflow_service_account" {
  value = google_service_account.airflow.email
}

output "scheduler_job" {
  value = google_cloud_scheduler_job.weather_ingest.name
}
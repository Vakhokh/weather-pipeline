output "bucket_name" {
  value = google_storage_bucket.data.name
}

output "function_url" {
  value = google_cloudfunctions2_function.weather_ingest.service_config[0].uri
}

output "function_service_account" {
  value = google_service_account.function.email
}
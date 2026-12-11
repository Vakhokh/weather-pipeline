# Separate bucket for code, so the data bucket stays clean
resource "google_storage_bucket" "function_source" {
  name                        = "${var.project_id}-${var.env}-function-src"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true # build artifacts only, safe to delete
  labels                      = local.labels
  depends_on                  = [google_project_service.apis]
}

data "archive_file" "function" {
  type        = "zip"
  source_dir  = "${path.module}/../function"
  output_path = "${path.module}/function.zip"
  excludes    = ["__pycache__", ".venv"]
}

resource "google_storage_bucket_object" "function_zip" {
  name   = "weather-ingest-${data.archive_file.function.output_md5}.zip"
  bucket = google_storage_bucket.function_source.name
  source = data.archive_file.function.output_path
}

resource "google_cloudfunctions2_function" "weather_ingest" {
  name     = "weather-ingest"
  location = var.region
  labels   = local.labels

  build_config {
    runtime     = "python312"
    entry_point = "ingest"
    source {
      storage_source {
        bucket = google_storage_bucket.function_source.name
        object = google_storage_bucket_object.function_zip.name
      }
    }
  }

  service_config {
    available_memory      = "256M"
    timeout_seconds       = 60
    max_instance_count    = 1
    service_account_email = google_service_account.function.email
    ingress_settings      = "ALLOW_ALL"
    environment_variables = {
      BUCKET_NAME      = google_storage_bucket.data.name
      WEATHER_LOCATION = var.weather_location
    }
    secret_environment_variables {
      key        = "TOMORROW_API_KEY"
      project_id = var.project_id
      secret     = google_secret_manager_secret.api_key.secret_id
      version    = "latest"
    }
  }

  depends_on = [
    google_project_service.apis,
    google_secret_manager_secret_iam_member.function_reads_key,
    google_storage_bucket_iam_member.function_writes_bronze,
  ]
}
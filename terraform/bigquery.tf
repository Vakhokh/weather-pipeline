resource "google_bigquery_dataset" "gold" {
  dataset_id                 = var.bq_dataset_id
  location                   = var.region
  labels                     = local.labels
  delete_contents_on_destroy = var.force_destroy
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_table" "weather_realtime" {
  dataset_id          = google_bigquery_dataset.gold.dataset_id
  table_id            = "weather_realtime"
  labels              = local.labels
  deletion_protection = !var.force_destroy

  # Single source of truth: the same JSON you used on Day 1
  schema = file("${path.module}/../schemas/weather_gold.json")

  time_partitioning {
    type  = "DAY"
    field = "event_time"
  }

  clustering = ["location_name"]
}
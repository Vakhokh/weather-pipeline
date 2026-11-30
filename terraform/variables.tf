variable "project_id" {
  type        = string
  description = "GCP project ID"
}

variable "region" {
  type    = string
  default = "europe-west1"
}

variable "env" {
  type    = string
  default = "dev"
  validation {
    condition     = contains(["dev", "staging", "prod"], var.env)
    error_message = "env must be dev, staging, or prod."
  }
}

variable "owner" {
  type        = string
  description = "Owner label"
  validation {
    condition     = can(regex("^[a-z0-9_-]{1,63}$", var.owner))
    error_message = "Use lowercase letters, digits, or (GCP label rules)."
  }
}

variable "force_destroy" {
  type        = bool
  default     = false
  description = "Allow deleting the bucket with files in it. Keep false except at cleanup."
}


variable "weather_location" {
  type        = string
  default     = "london"
  description = "Place name passed to the weather API"

  validation {
    condition     = length(trimspace(var.weather_location)) > 0
    error_message = "weather_location must not be empty."
  }
}

variable "ingest_schedule" {
  type        = string
  default     = "*/10 * * * *"
  description = "Cron schedule (UTC) for the ingestion job"
}




variable "bq_dataset_id" {
  type        = string
  default     = "weather_gold"
  description = "BigQuery dataset for the gold layer"
  validation {
    condition     = can(regex("^[A-Za-z0-9_]+$", var.bq_dataset_id)) && length(var.bq_dataset_id) <= 1024
    error_message = "Dataset IDs must be 1–1024 characters and contain only letters, digits, and underscores."
  }
}


variable "operator_email" {
  type        = string
  description = "Your Google account email (allowed to impersonate the Airflow service account)"
  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.operator_email))
    error_message = "operator_email must look like an email address."
  }
}
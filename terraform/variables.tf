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
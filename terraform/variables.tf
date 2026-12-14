variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "Default region"
  type        = string
  default     = "asia-south1" # Mumbai
}

variable "bq_location" {
  description = "Location for BigQuery datasets"
  type        = string
  default     = "asia-south1"
}

variable "project_id" {
  type        = string
  description = "GCP project ID"
}

variable "region" {
  type        = string
  description = "Region for all resources (EU, close to the source data in Frankfurt)"
  default     = "europe-west3"
}

variable "zone" {
  type        = string
  description = "Zone for the Airflow VM"
  default     = "europe-west3-a"
}

variable "github_repository" {
  type        = string
  description = "GitHub repo allowed to deploy via OIDC, as owner/name (e.g. prantonia/cdebite-data-platform)"
}

variable "airflow_machine_type" {
  type        = string
  description = "VM size for Airflow (Docker Compose). e2-medium = 2 vCPU, 4 GB RAM"
  default     = "e2-medium"
}

variable "create_airflow_vm" {
  type        = bool
  description = "Create the Airflow VM and its Cloud NAT. Keep false while developing on the laptop; set true for the backfill and demo."
  default     = false
}

variable "developer_email" {
  type        = string
  description = "Your Google account. Allowed to impersonate sa-pipeline so local runs use the pipeline's real permissions."
}

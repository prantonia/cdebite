output "lake_bucket" {
  value = google_storage_bucket.lake.name
}

output "bigquery_datasets" {
  value = [for d in google_bigquery_dataset.layer : d.dataset_id]
}

output "pipeline_service_account" {
  description = "Share the 4 Google Sheets with this email (Viewer)"
  value       = google_service_account.pipeline.email
}

output "dbt_service_account" {
  description = "dbt impersonates this account (impersonate_service_account in profiles.yml)"
  value       = google_service_account.dbt.email
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

output "github_workload_identity_provider" {
  description = "Use in GitHub Actions google-github-actions/auth (workload_identity_provider)"
  value       = google_iam_workload_identity_pool_provider.github.name
}

output "ci_service_account" {
  description = "Use in GitHub Actions google-github-actions/auth (service_account)"
  value       = google_service_account.ci.email
}

output "airflow_vm" {
  value = try(google_compute_instance.airflow[0].name, "not created (create_airflow_vm = false)")
}

output "airflow_ui_tunnel" {
  description = "Opens an SSH tunnel over IAP; then browse to http://localhost:8080"
  value       = var.create_airflow_vm ? "gcloud compute ssh cdebite-airflow --zone ${var.zone} --tunnel-through-iap -- -L 8080:localhost:8080" : "VM not created; run Airflow locally with docker compose"
}

output "local_impersonation_login" {
  description = "Run on your laptop so local pipeline runs use sa-pipeline's permissions (incl. Google Sheets)"
  value       = "gcloud auth application-default login --impersonate-service-account=${google_service_account.pipeline.email} --scopes=https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/spreadsheets.readonly,https://www.googleapis.com/auth/drive.readonly"
}

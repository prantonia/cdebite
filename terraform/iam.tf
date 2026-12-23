# One identity per job, least privilege.

# --- Pipeline: runs on the Airflow VM; extracts, writes the lake, loads raw, writes ops tables.
resource "google_service_account" "pipeline" {
  account_id   = "sa-pipeline"
  display_name = "CDEBite pipeline (Airflow VM)"
}

# --- dbt: transforms raw -> staging/intermediate/snapshots/marts. The pipeline impersonates it.
resource "google_service_account" "dbt" {
  account_id   = "sa-dbt"
  display_name = "CDEBite dbt transformations"
}

# --- CI/CD: GitHub Actions pushes images. No key: authenticates through Workload Identity Federation.
resource "google_service_account" "ci" {
  account_id   = "sa-github-ci"
  display_name = "CDEBite GitHub Actions CI/CD"
}

# Project-level roles (no dataset-level equivalent)
resource "google_project_iam_member" "pipeline_project" {
  for_each = toset([
    "roles/bigquery.jobUser",
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "dbt_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.dbt.email}"
}

# Lake: pipeline reads/writes objects in this bucket only
resource "google_storage_bucket_iam_member" "pipeline_lake" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

# BigQuery: pipeline writes raw + ops; dbt reads raw + ops and writes the modelled layers
resource "google_bigquery_dataset_iam_member" "pipeline_write" {
  for_each   = toset(["raw", "ops"])
  dataset_id = google_bigquery_dataset.layer[each.value].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_read" {
  for_each   = toset(["raw", "ops"])
  dataset_id = google_bigquery_dataset.layer[each.value].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_write" {
  for_each   = toset(["staging", "intermediate", "snapshots", "marts"])
  dataset_id = google_bigquery_dataset.layer[each.value].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_write_dev" {
  for_each   = google_bigquery_dataset.dev
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dbt.email}"
}

# The pipeline (on the VM) runs dbt as sa-dbt via impersonation, so no dbt key file exists.
resource "google_service_account_iam_member" "pipeline_impersonates_dbt" {
  service_account_id = google_service_account.dbt.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.pipeline.email}"
}

# Container registry: CI pushes, the VM pulls
resource "google_artifact_registry_repository_iam_member" "ci_push" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.ci.email}"
}

resource "google_artifact_registry_repository_iam_member" "pipeline_pull" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

# Secrets: pipeline can read only the secrets it needs
resource "google_secret_manager_secret_iam_member" "pipeline_secrets" {
  for_each  = google_secret_manager_secret.pipeline
  secret_id = each.value.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.pipeline.email}"
}

# Local development: you may impersonate sa-pipeline (and sa-dbt) so laptop runs have exactly the
# pipeline's permissions instead of your Owner rights. Project Owner alone does not grant this.
resource "google_service_account_iam_member" "developer_impersonates" {
  for_each = {
    pipeline = google_service_account.pipeline.name
    dbt      = google_service_account.dbt.name
  }
  service_account_id = each.value
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.developer_email}"
}

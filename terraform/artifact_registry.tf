# Container registry for the pipeline image (Airflow + extractors + dbt).
resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = "cdebite"
  description   = "CDEBite pipeline images, pushed by GitHub Actions"
  format        = "DOCKER"
  labels        = local.labels

  # Keep the 10 most recent images; delete older ones to stay within free storage.
  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 10
    }
  }
  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "2592000s" # 30 days
    }
  }

  depends_on = [google_project_service.enabled]
}

# Data lake: raw Parquet from all sources, partitioned by source/table/date.
resource "google_storage_bucket" "lake" {
  name                        = "${var.project_id}-lake"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true # capstone: allows `terraform destroy`; remove for production

  versioning {
    enabled = false # loads are idempotent overwrites; the source systems are the system of record
  }

  # Governance / cost: older raw files move to cheaper storage after 30 days.
  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  labels = local.labels

  depends_on = [google_project_service.enabled]
}

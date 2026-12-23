locals {
  labels = {
    project    = "cdebite"
    managed_by = "terraform"
  }

  datasets = {
    raw          = "Raw tables loaded from the GCS lake (append-only, with load metadata). Restricted: contains PII."
    ops          = "Pipeline control tables: ingestion_watermarks, ingestion_audit and lake_files."
    staging      = "dbt staging models: cleaned 1:1 views of raw. Restricted: contains PII."
    intermediate = "dbt intermediate models: joins and business logic."
    snapshots    = "dbt snapshots: SCD2 history of users and restaurants."
    marts        = "dbt marts: star schema and business marts for reporting."
  }
}

# dbt "dev" target: the same layers with a dev_ prefix, so local experiments never touch the real marts.
locals {
  dev_datasets = { for layer in ["staging", "intermediate", "snapshots", "marts"] : "dev_${layer}" => "dbt dev target: ${layer}" }
}

resource "google_bigquery_dataset" "dev" {
  for_each = local.dev_datasets

  dataset_id                  = each.key
  description                 = each.value
  location                    = var.region
  delete_contents_on_destroy  = true
  default_table_expiration_ms = 1209600000 # dev tables expire after 14 days
  labels                      = local.labels

  depends_on = [google_project_service.enabled]
}

resource "google_bigquery_dataset" "layer" {
  for_each = local.datasets

  dataset_id                 = each.key
  friendly_name              = each.key
  description                = each.value
  location                   = var.region
  delete_contents_on_destroy = true # capstone: allows `terraform destroy`
  labels                     = local.labels

  depends_on = [google_project_service.enabled]
}


# Secret containers only. Values are added by hand (gcloud secrets versions add ...) so they
# never pass through Terraform state or Git.
locals {
  pipeline_secrets = {
    "aws-access-key-id"      = "Client AWS access key ID: read S3 source data and the Supabase SSM parameter"
    "aws-secret-access-key"  = "Client AWS secret access key"
    "alert-webhook-url"      = "Optional: Slack/Discord webhook for Airflow failure alerts"
    "airflow-admin-password" = "Airflow web UI admin password (never the default)"
  }
}

resource "google_secret_manager_secret" "pipeline" {
  for_each  = local.pipeline_secrets
  secret_id = each.key
  labels    = local.labels

  annotations = {
    purpose = each.value
  }

  replication {
    user_managed {
      replicas {
        location = var.region # keep secrets in the EU
      }
    }
  }

  depends_on = [google_project_service.enabled]
}

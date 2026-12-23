# Airflow VM: runs the pipeline image with Docker Compose. Private (no public IP).
# Stop it when not in use; it is the main cost.
data "google_compute_image" "debian" {
  family  = "debian-12"
  project = "debian-cloud"
}

resource "google_compute_instance" "airflow" {
  count        = var.create_airflow_vm ? 1 : 0
  name         = "cdebite-airflow"
  machine_type = var.airflow_machine_type
  zone         = var.zone
  tags         = ["airflow"]
  labels       = local.labels

  boot_disk {
    initialize_params {
      image = data.google_compute_image.debian.self_link
      size  = 30
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.main.id
    # No access_config block = no public IP. Outbound goes through Cloud NAT (nat.tf);
    # Google APIs via Private Google Access; SSH via IAP.
  }

  service_account {
    email = google_service_account.pipeline.email
    # Sheets/Drive scopes let the VM's identity read the Google Sheets shared with sa-pipeline (no key file).
    scopes = [
      "https://www.googleapis.com/auth/cloud-platform",
      "https://www.googleapis.com/auth/spreadsheets.readonly",
      "https://www.googleapis.com/auth/drive.readonly",
    ]
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  metadata = {
    enable-oslogin = "TRUE"
  }

  metadata_startup_script = templatefile("${path.module}/startup.sh.tftpl", {
    registry_host = "${var.region}-docker.pkg.dev"
  })

  allow_stopping_for_update = true

  depends_on = [google_project_service.enabled]
}

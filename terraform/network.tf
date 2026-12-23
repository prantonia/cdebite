# Private network for the Airflow VM. BigQuery and GCS are reached over Google's APIs, not this network.
resource "google_compute_network" "vpc" {
  name                    = "cdebite-vpc"
  auto_create_subnetworks = false

  depends_on = [google_project_service.enabled]
}

resource "google_compute_subnetwork" "main" {
  name                     = "cdebite-subnet-${var.region}"
  network                  = google_compute_network.vpc.id
  region                   = var.region
  ip_cidr_range            = "10.10.0.0/24"
  private_ip_google_access = true # reach GCS/BigQuery/Secret Manager over Google's network
}

# SSH only, and only from Identity-Aware Proxy (Google's fixed IAP range).
# The Airflow UI is bound to 127.0.0.1 on the VM and reached through an SSH tunnel over IAP,
# so port 8080 is never opened in the firewall.
resource "google_compute_firewall" "allow_iap_ssh" {
  name      = "cdebite-allow-iap-ssh"
  network   = google_compute_network.vpc.name
  direction = "INGRESS"

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["airflow"]
}

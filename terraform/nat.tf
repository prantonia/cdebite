# Outbound internet for the VM without a public IP (client S3, Supabase, Sheets API, apt/pip).
resource "google_compute_router" "router" {
  count   = var.create_airflow_vm ? 1 : 0
  name    = "cdebite-router"
  region  = var.region
  network = google_compute_network.vpc.id
}

resource "google_compute_router_nat" "nat" {
  count                              = var.create_airflow_vm ? 1 : 0
  name                               = "cdebite-nat"
  router                             = google_compute_router.router[0].name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY" # switch to MANUAL_ONLY + a static IP if Supabase needs an allowlist
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
  # NAT logging left off: it is a separately billed "vended" log
}

terraform {
  backend "gcs" {
    bucket = "cdebite-capstone-prantonia-tfstate" # created manually (bootstrap step in README)
    prefix = "terraform/state"
  }
}

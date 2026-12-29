provider "google" {
  project = var.project_id
  region  = var.region
  default_labels = {
    project     = "cdebite-capstone-jo"
    environment = "dev"
    managed_by  = "terraform"
  }
}
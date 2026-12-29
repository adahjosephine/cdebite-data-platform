terraform {
  required_version = ">= 1.10.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "project_id" {
  type    = string
  default = "josephine2468"
}

variable "region" {
  type    = string
  default = "europe-west3"
}

provider "google" {
  project = var.project_id
  region  = var.region
  default_labels = {
    project     = "cdebite-capstone-jo"
    environment = "dev"
    managed_by  = "terraform"
  }
}

resource "google_storage_bucket" "tf_state" {
  name                        = "cdebite-tfstate-${var.project_id}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }

  lifecycle {
    prevent_destroy = true
  }
}

output "state_bucket_name" {
  value = google_storage_bucket.tf_state.name
}
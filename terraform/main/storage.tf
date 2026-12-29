resource "google_storage_bucket" "lake_raw" {
  name                        = "cdebite-lake-raw-${var.project_id}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      days_since_noncurrent_time = 30
    }
    action {
      type = "Delete"
    }
  }
}

output "lake_raw_bucket_name" {
  value = google_storage_bucket.lake_raw.name
}

output "lake_raw_bucket_url" {
  value = google_storage_bucket.lake_raw.url
}
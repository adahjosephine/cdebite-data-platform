# Writes raw data to the lake bucket. Uses an HMAC key, the only
# authentication Airbyte's GCS destination supports.
resource "google_service_account" "airbyte_lake_writer" {
  account_id   = "airbyte-lake-writer"
  display_name = "Airbyte lake writer"
  description  = "Airbyte GCS destination: writes raw Parquet to the lake bucket only."
  depends_on   = [google_project_service.iam]
}

# Storage Object User on the lake bucket only: create, read, list and
# delete objects (Airbyte's connection check writes and deletes a probe file).
resource "google_storage_bucket_iam_member" "airbyte_lake_writer" {
  bucket = google_storage_bucket.lake_raw.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.airbyte_lake_writer.email}"
}

# Reads Google Sheets. Has no roles in the project: its only access is the
# sheets shared with its email address.
resource "google_service_account" "airbyte_sheets_reader" {
  account_id   = "airbyte-sheets-reader"
  display_name = "Airbyte sheets reader"
  description  = "Airbyte Google Sheets source: reads only the sheets shared with it."
  depends_on   = [google_project_service.iam]
}

output "airbyte_lake_writer_email" {
  description = "Service account Airbyte uses to write to the lake bucket."
  value       = google_service_account.airbyte_lake_writer.email
}

output "airbyte_sheets_reader_email" {
  description = "Service account to share Google Sheets with."
  value       = google_service_account.airbyte_sheets_reader.email
}
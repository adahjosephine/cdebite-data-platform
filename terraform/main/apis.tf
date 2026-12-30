# Needed to create service accounts (iam.tf).
resource "google_project_service" "iam" {
  service            = "iam.googleapis.com"
  disable_on_destroy = false
}

# Needed by Airbyte's Google Sheets source. Calls made with the
# airbyte-sheets-reader service account count against this project.
resource "google_project_service" "sheets" {
  service            = "sheets.googleapis.com"
  disable_on_destroy = false
}
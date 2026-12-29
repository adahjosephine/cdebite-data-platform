variable "project_id" {
  type        = string
  description = "Google Cloud project that holds all CDEBite resources."
  default     = "josephine2468"
}

variable "region" {
  type        = string
  description = "Region for all resources; close to the bootcamp S3 source in Frankfurt."
  default     = "europe-west3"
}
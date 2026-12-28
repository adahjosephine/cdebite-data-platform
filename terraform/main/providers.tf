provider "aws" {
  region  = "eu-central-1"
  profile = "capstone"

  default_tags {
    tags = {
      Project   = "cdebite-capstone"
      ManagedBy = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

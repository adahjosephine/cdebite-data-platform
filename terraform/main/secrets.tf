locals {
  secure_parameters = toset([
    "/cdebite/bootcamp/aws_access_key_id",
    "/cdebite/bootcamp/aws_secret_access_key",
    "/cdebite/supabase/credentials",
    "/cdebite/google/service_account_json",
    "/cdebite/airbyte/client_id",
    "/cdebite/airbyte/client_secret",
  ])
}

resource "aws_ssm_parameter" "secure" {
  for_each = local.secure_parameters

  name  = each.value
  type  = "SecureString"
  tier  = "Standard"
  value = "PLACEHOLDER-set-with-aws-cli"

  lifecycle {
    ignore_changes = [value]
  }
}



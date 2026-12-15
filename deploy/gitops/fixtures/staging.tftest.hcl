mock_provider "aws" {
  override_during = plan

  override_resource {
    target = aws_kms_key.stage
    values = { arn = "arn:aws:kms:us-east-2:111111111111:key/11111111-1111-1111-1111-111111111111" }
  }
  override_resource {
    target = aws_kms_key.tenant
    values = { arn = "arn:aws:kms:us-east-2:111111111111:key/11111111-1111-1111-1111-999999999999" }
  }
  override_resource {
    target = aws_iam_role.runtime["alpha"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-staging-alpha" }
  }
  override_resource {
    target = aws_iam_role.secrets["alpha"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-eso-stage-alpha" }
  }
  override_resource {
    target = aws_iam_role.runtime["beta"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-staging-beta" }
  }
  override_resource {
    target = aws_iam_role.secrets["beta"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-eso-stage-beta" }
  }
  override_resource {
    target = aws_iam_role.runtime["walshadow-north"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-staging-walshadow-north" }
  }
  override_resource {
    target = aws_iam_role.secrets["walshadow-north"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-eso-stage-walshadow-north" }
  }
}

mock_provider "snowflake" {
  override_during = plan

  mock_resource "snowflake_storage_integration_aws" {
    defaults = {
      describe_output = [{
        iam_user_arn = "arn:aws:iam::333333333333:user/mock-snowflake"
        external_id  = "example_SFCRole=2_mock/fixture="
      }]
    }
  }
}

variables {
  environment = "staging"
  accounts = {
    staging    = { aws_account_id = "111111111111", snowflake_organization = "EXAMPLE", snowflake_account = "STAGING" }
    production = { aws_account_id = "222222222222", snowflake_organization = "EXAMPLE", snowflake_account = "PRODUCTION" }
  }
  region             = "us-east-2"
  access_log_bucket  = "example-staging-access-logs"
  root_prefix        = "staged/parquet"
  s3_vpc_endpoint_id = "vpce-0123456789abcdef0"
  eks_oidc_id        = "0123456789ABCDEF0123456789ABCDEF"
  tenant_api = {
    role_arn                = "arn:aws:iam::111111111111:role/services/walshadow-staging-tenant-api"
    provisioner_secret_name = "walshadow/staging/provisioner"
  }
  tiers = {
    standard = { warehouse_size = "XSMALL", monthly_credits = 100 }
    large    = { warehouse_size = "MEDIUM", monthly_credits = 500 }
  }
  monitor_users = ["TEST_OPERATOR"]
  egress_ipv4   = ["192.0.2.4", "192.0.2.5"]
}

run "staging" {
  command = plan
}

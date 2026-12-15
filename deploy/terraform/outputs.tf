output "shared" {
  description = "After each apply, store only terraform output -json shared in the WALSHADOW_SHARED_<ENVIRONMENT> repository variable and pipe the same JSON to ./values.sh <environment> ../values. Commit the generated overlays."
  value = {
    environment = var.environment
    helm_values = {
      for release, cluster in local.releases : release => {
        serviceAccount = {
          create = true
          name   = cluster.service_account
          annotations = {
            "eks.amazonaws.com/role-arn" = aws_iam_role.runtime[release].arn
          }
        }
        automountServiceAccountToken = false
        secrets = {
          external = {
            enabled     = true
            region      = var.region
            environment = var.environment
            roleArn     = aws_iam_role.secrets[release].arn
          }
        }
      }
    }
    tenant_api = {
      environment    = var.environment
      tenant_key_arn = aws_kms_key.tenant.arn
      stage = {
        bucket      = aws_s3_bucket.stage.bucket
        root_prefix = var.root_prefix
        region      = var.region
        kms_key_arn = aws_kms_key.stage.arn
      }
      clusters = {
        for id, cluster in var.clusters : id => {
          release   = cluster.release
          namespace = cluster.namespace
          prefix    = "${var.root_prefix}/${cluster.release}"
        }
      }
      snowflake = {
        organization            = local.account.snowflake_organization
        account                 = local.account.snowflake_account
        provisioner_role        = snowflake_account_role.provisioner.name
        provisioner_secret_name = var.tenant_api.provisioner_secret_name
        storage_integration     = snowflake_storage_integration_aws.stage.name
        network_policy          = snowflake_network_policy.service_users.name
        warehouses              = { for tier, warehouse in snowflake_warehouse.tier : tier => warehouse.name }
      }
    }
  }
}

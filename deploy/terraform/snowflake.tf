locals {
  read_role_name = "${local.name}-snowflake-read"
}

resource "snowflake_storage_integration_aws" "stage" {
  name                      = "${local.snowflake_prefix}_S3"
  enabled                   = true
  storage_provider          = "S3"
  storage_allowed_locations = ["s3://${aws_s3_bucket.stage.bucket}/${var.root_prefix}/"]
  storage_aws_role_arn      = "${local.role_arn_prefix}${local.read_role_name}"

  lifecycle {
    prevent_destroy = true
  }
}

resource "snowflake_resource_monitor" "tier" {
  for_each = var.tiers

  name            = "${local.snowflake_prefix}_${upper(each.key)}_MONITOR"
  credit_quota    = each.value.monthly_credits
  frequency       = "MONTHLY"
  start_timestamp = "IMMEDIATELY"
  notify_triggers = [80, 100]
  notify_users    = var.monitor_users
}

resource "snowflake_warehouse" "tier" {
  for_each = var.tiers

  name                = "${local.snowflake_prefix}_${upper(each.key)}_WH"
  warehouse_type      = "STANDARD"
  warehouse_size      = each.value.warehouse_size
  initially_suspended = true
  auto_resume         = "true"
  auto_suspend        = 60
  resource_monitor    = snowflake_resource_monitor.tier[each.key].fully_qualified_name
}

resource "snowflake_network_policy" "service_users" {
  name            = "${local.snowflake_prefix}_SERVICE_USERS"
  allowed_ip_list = var.egress_ipv4
}

resource "snowflake_account_role" "provisioner" {
  name = "${local.snowflake_prefix}_PROVISIONER"

  lifecycle {
    prevent_destroy = true
  }
}

resource "snowflake_grant_privileges_to_account_role" "create" {
  account_role_name           = snowflake_account_role.provisioner.fully_qualified_name
  on_account                  = true
  privileges                  = ["CREATE DATABASE", "CREATE ROLE", "CREATE USER"]
  strict_privilege_management = true
  with_grant_option           = false
}

resource "snowflake_grant_privileges_to_account_role" "warehouse" {
  for_each = snowflake_warehouse.tier

  account_role_name           = snowflake_account_role.provisioner.fully_qualified_name
  privileges                  = ["USAGE"]
  strict_privilege_management = true
  with_grant_option           = true

  on_account_object {
    object_type = "WAREHOUSE"
    object_name = each.value.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "usage" {
  for_each = {
    "INTEGRATION"    = snowflake_storage_integration_aws.stage.fully_qualified_name
    "NETWORK POLICY" = snowflake_network_policy.service_users.fully_qualified_name
  }

  account_role_name           = snowflake_account_role.provisioner.fully_qualified_name
  privileges                  = ["USAGE"]
  strict_privilege_management = true
  with_grant_option           = false

  on_account_object {
    object_type = each.key
    object_name = each.value
  }
}

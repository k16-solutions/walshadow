variable "environment" {
  description = "Use a separate encrypted S3 backend and lock for each environment."
  type        = string
  nullable    = false

  validation {
    condition     = contains(["staging", "production"], var.environment)
    error_message = "Select staging or production explicitly."
  }
}

variable "accounts" {
  description = "Reviewed deployment targets. Keep AWS and Snowflake credentials outside Terraform inputs."
  type = map(object({
    aws_account_id         = string
    snowflake_organization = string
    snowflake_account      = string
  }))
  nullable = false

  validation {
    condition = keys(var.accounts) == tolist(["production", "staging"]) && alltrue([
      for account in var.accounts :
      can(regex("^[0-9]{12}$", account.aws_account_id)) &&
      can(regex("^[A-Za-z][A-Za-z0-9_]*$", account.snowflake_organization)) &&
      can(regex("^[A-Za-z][A-Za-z0-9_]*$", account.snowflake_account))
    ])
    error_message = "Supply both staging and production targets using 12-digit AWS account IDs and Snowflake names."
  }

  validation {
    condition = (
      length(distinct([for target in var.accounts : target.aws_account_id])) == 2 &&
      length(distinct([for target in var.accounts : upper("${target.snowflake_organization}-${target.snowflake_account}")])) == 2
    )
    error_message = "Keep staging and production in separate AWS accounts and separate Snowflake accounts."
  }
}

variable "region" {
  type     = string
  nullable = false

  validation {
    condition     = can(regex("^[a-z]{2}-[a-z]+-[1-9][0-9]*$", var.region)) && !startswith(var.region, "cn-")
    error_message = "Use a commercial AWS region for the S3 bucket and EKS issuer."
  }
}

variable "root_prefix" {
  description = "Stage keys follow <root>/<release>/<tenant>/. Use no leading or trailing slash."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$", var.root_prefix))
    error_message = "Use nonempty stage path segments of letters, digits, underscores or hyphens."
  }
}

variable "access_log_bucket" {
  description = "Existing same-account, same-region S3 access log destination with log delivery enabled."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.access_log_bucket)) && var.access_log_bucket != local.bucket_name
    error_message = "Supply a separate log bucket name."
  }
}

variable "s3_vpc_endpoint_id" {
  type     = string
  nullable = false

  validation {
    condition     = can(regex("^vpce-([0-9a-f]{8}|[0-9a-f]{17})$", var.s3_vpc_endpoint_id))
    error_message = "Supply the S3 VPC endpoint ID for this environment."
  }
}

variable "eks_oidc_id" {
  description = "Issuer ID of the EKS cluster whose IAM OIDC provider is already registered in this account."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[0-9A-F]{32}$", var.eks_oidc_id))
    error_message = "Use the 32-character EKS OIDC issuer ID."
  }
}

variable "clusters" {
  description = "Inventory for this environment keyed by source cluster ID. Each release has its own Kubernetes identity."
  type = map(object({
    environment     = string
    release         = string
    namespace       = string
    service_account = string
  }))
  nullable = false

  validation {
    condition = length(var.clusters) > 0 && alltrue([
      for id, cluster in var.clusters :
      cluster.environment == var.environment &&
      cluster.service_account != "default" &&
      can(regex("^[a-z0-9][a-z0-9_-]{0,62}$", id)) &&
      length(cluster.release) <= 50 &&
      alltrue([for label in [cluster.release, cluster.namespace, cluster.service_account] :
        can(regex("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$", label))
      ])
    ])
    error_message = "Use this environment's inventory, dedicated service accounts, DNS labels and release names of at most 50 characters."
  }

  validation {
    condition = (
      length(distinct([for cluster in var.clusters : cluster.release])) == length(var.clusters) &&
      length(distinct([
        for cluster in var.clusters :
        "${cluster.namespace}:${trimsuffix(substr(strcontains(cluster.release, "walshadow") ? cluster.release : "${cluster.release}-walshadow", 0, 52), "-")}"
      ])) == length(var.clusters) &&
      length(distinct([for cluster in var.clusters : "${cluster.namespace}:${cluster.service_account}"])) == length(var.clusters)
    )
    error_message = "Give each cluster a unique release, with distinct rendered Helm names and service accounts in each namespace."
  }
}

variable "tenant_api" {
  description = "Existing tenant API role and Secrets Manager name for its Snowflake provisioner credentials."
  type = object({
    role_arn                = string
    provisioner_secret_name = string
  })
  nullable = false

  validation {
    condition = (
      can(regex("^arn:aws:iam::${local.account.aws_account_id}:role/([a-zA-Z0-9_-]+/)*walshadow-${var.environment}-tenant-api$", var.tenant_api.role_arn)) &&
      can(regex("^walshadow/${var.environment}/[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$", var.tenant_api.provisioner_secret_name))
    )
    error_message = "Use this account's walshadow-<environment>-tenant-api role and a walshadow/<environment>/ secret name."
  }
}

variable "tiers" {
  description = "Shared warehouse sizes and monthly credit quotas keyed by the tenant API's tier names."
  type = map(object({
    warehouse_size  = string
    monthly_credits = number
  }))
  nullable = false

  validation {
    condition = length(var.tiers) > 0 && alltrue([
      for name, tier in var.tiers :
      can(regex("^[a-z][a-z0-9_]{0,31}$", name)) &&
      contains(["XSMALL", "SMALL", "MEDIUM", "LARGE", "XLARGE", "XXLARGE", "XXXLARGE", "X4LARGE", "X5LARGE", "X6LARGE"], tier.warehouse_size) &&
      tier.monthly_credits > 0 && floor(tier.monthly_credits) == tier.monthly_credits
    ])
    error_message = "Define at least one lowercase tier with a standard warehouse size and a positive integer credit quota."
  }
}

variable "monitor_users" {
  description = "Existing Snowflake users with verified email addresses and resource monitor notifications enabled."
  type        = set(string)
  nullable    = false

  validation {
    condition     = length(var.monitor_users) > 0 && alltrue([for user in var.monitor_users : can(regex("^[A-Z][A-Z0-9_]*$", user))])
    error_message = "Specify at least one unquoted uppercase Snowflake user name for notifications."
  }
}

variable "egress_ipv4" {
  description = "Exact public IPv4 egress addresses of this environment's walshadow pods."
  type        = set(string)
  nullable    = false

  validation {
    condition = length(var.egress_ipv4) > 0 && alltrue([
      for ip in var.egress_ipv4 : can(cidrnetmask("${ip}/32")) && ip != "0.0.0.0"
    ])
    error_message = "Specify individual IPv4 egress addresses, without CIDR ranges."
  }
}

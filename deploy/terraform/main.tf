terraform {
  required_version = ">= 1.11.0, < 2.0.0"

  backend "s3" {
    encrypt      = true
    use_lockfile = true
  }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.25"
    }
  }
}

locals {
  account          = var.accounts[var.environment]
  name             = "walshadow-${var.environment}"
  snowflake_prefix = upper(replace(local.name, "-", "_"))
  role_arn_prefix  = "arn:aws:iam::${local.account.aws_account_id}:role/"
  bucket_name      = "${local.name}-${local.account.aws_account_id}-${var.region}"
  oidc_issuer      = "oidc.eks.${var.region}.amazonaws.com/id/${var.eks_oidc_id}"
  helm_names = {
    for id, c in var.clusters : id => trimsuffix(substr(
      strcontains(c.release, "walshadow") ? c.release : "${c.release}-walshadow", 0, 52
    ), "-")
  }
  releases = { for id, c in var.clusters : c.release => merge(c, { fullname = local.helm_names[id] }) }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [local.account.aws_account_id]

  default_tags {
    tags = {
      Project     = "walshadow"
      Environment = var.environment
    }
  }
}

provider "snowflake" {
  organization_name = local.account.snowflake_organization
  account_name      = local.account.snowflake_account
}

resource "terraform_data" "environment" {
  triggers_replace = [var.environment, local.account, var.region, var.root_prefix]

  lifecycle {
    prevent_destroy = true
    precondition {
      condition = length(distinct(concat(
        [for c in local.releases : "${c.namespace}:${c.fullname}-secrets"],
        [for c in local.releases : "${c.namespace}:${c.service_account}"]
      ))) == 2 * length(local.releases)
      error_message = "Each namespace needs distinct Helm names and separate runtime and secret reader service accounts."
    }
  }
}

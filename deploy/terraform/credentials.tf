locals {
  secrets_root = "arn:aws:secretsmanager:${var.region}:${local.account.aws_account_id}:secret:walshadow/${var.environment}"
  tenant_keys  = { for name in keys(local.releases) : name => "${local.secrets_root}/${name}/tenant/*/snowflake-key-??????" }
  via_secrets  = { "kms:ViaService" = "secretsmanager.${var.region}.amazonaws.com" }
}

resource "aws_iam_role" "secrets" {
  for_each = local.releases

  name = "ws-eso-${var.environment == "production" ? "prod" : "stage"}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRoleWithWebIdentity"
      Principal = { Federated = "arn:aws:iam::${local.account.aws_account_id}:oidc-provider/${local.oidc_issuer}" }
      Condition = {
        StringEquals = {
          "${local.oidc_issuer}:aud" = "sts.amazonaws.com"
          "${local.oidc_issuer}:sub" = "system:serviceaccount:${each.value.namespace}:${each.value.fullname}-secrets"
        }
      }
    }]
  })
}

resource "aws_kms_key" "tenant" {
  description             = "Walshadow tenant credentials in ${var.environment}"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      local.kms_admin,
      {
        Sid       = "DelegateKeyGenerationToTenantAPI"
        Effect    = "Allow"
        Principal = local.kms_admin.Principal
        Action    = "kms:GenerateDataKey"
        Resource  = "*"
        Condition = {
          ArnEquals    = { "aws:PrincipalArn" = var.tenant_api.role_arn }
          StringEquals = local.via_secrets
          StringLike   = { "kms:EncryptionContext:SecretARN" = values(local.tenant_keys) }
        }
      },
      {
        Sid       = "DelegateTenantKeyDecryptionThroughSecretsManager"
        Effect    = "Allow"
        Principal = local.kms_admin.Principal
        Action    = "kms:Decrypt"
        Resource  = "*"
        Condition = {
          ArnEquals    = { "aws:PrincipalArn" = concat([var.tenant_api.role_arn], [for role in aws_iam_role.secrets : role.arn]) }
          StringEquals = local.via_secrets
          StringLike   = { "kms:EncryptionContext:SecretARN" = values(local.tenant_keys) }
        }
      }
    ]
  })

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_iam_role_policy" "secrets" {
  for_each = aws_iam_role.secrets

  name = "sync-credentials"
  role = each.value.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = ["secretsmanager:ListSecrets", "secretsmanager:BatchGetSecretValue"]
        Resource  = "*"
        Condition = { StringEquals = { "aws:RequestedRegion" = var.region } }
      },
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
        Resource = ["${local.secrets_root}/${each.key}/source/postgres-??????", local.tenant_keys[each.key]]
      },
      {
        Effect   = "Allow"
        Action   = "kms:Decrypt"
        Resource = aws_kms_key.tenant.arn
        Condition = {
          StringEquals = local.via_secrets
          StringLike   = { "kms:EncryptionContext:SecretARN" = local.tenant_keys[each.key] }
        }
      }
    ]
  })
}

locals {
  tenant_key_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "secretsmanager:DescribeSecret"
        Resource = values(local.tenant_keys)
      },
      {
        Effect   = "Allow"
        Action   = "secretsmanager:CreateSecret"
        Resource = values(local.tenant_keys)
        Condition = {
          StringEquals = {
            "secretsmanager:KmsKeyArn"   = aws_kms_key.tenant.arn
            "aws:RequestTag/environment" = var.environment
          }
          Null = { "aws:RequestTag/walshadow-owner" = "false" }
        }
      },
      {
        Effect   = "Allow"
        Action   = "secretsmanager:TagResource"
        Resource = values(local.tenant_keys)
        Condition = {
          StringEquals = { "aws:RequestTag/environment" = var.environment }
          Null         = { "aws:RequestTag/walshadow-owner" = "false", "aws:ResourceTag/walshadow-owner" = "true" }
        }
      },
      {
        Effect   = "Allow"
        Action   = "secretsmanager:DeleteSecret"
        Resource = values(local.tenant_keys)
        Condition = {
          StringEquals  = { "aws:ResourceTag/environment" = var.environment }
          Null          = { "aws:ResourceTag/walshadow-owner" = "false" }
          NumericEquals = { "secretsmanager:RecoveryWindowInDays" = 7 }
          BoolIfExists  = { "secretsmanager:ForceDeleteWithoutRecovery" = "false" }
        }
      },
      {
        Effect   = "Allow"
        Action   = ["kms:GenerateDataKey", "kms:Decrypt"]
        Resource = aws_kms_key.tenant.arn
        Condition = {
          StringEquals = local.via_secrets
          StringLike   = { "kms:EncryptionContext:SecretARN" = values(local.tenant_keys) }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "tenant_keys" {
  name   = "${local.name}-tenant-keys"
  role   = basename(var.tenant_api.role_arn)
  policy = local.tenant_key_policy

  lifecycle {
    precondition {
      condition     = length(local.tenant_key_policy) + length(aws_iam_role_policy.offboard.policy) <= 10240
      error_message = "Generated inline policies for the tenant API exceed the IAM role limit of 10240 characters. Split the release inventory or use managed policies."
    }
  }
}

locals {
  integration = snowflake_storage_integration_aws.stage.describe_output[0]
  stage_arn   = "${aws_s3_bucket.stage.arn}/${var.root_prefix}"
  stage_list = {
    Effect    = "Allow"
    Action    = "s3:ListBucket"
    Resource  = aws_s3_bucket.stage.arn
    Condition = { StringLike = { "s3:prefix" = "${var.root_prefix}/*" } }
  }
  via_s3 = { "kms:ViaService" = "s3.${var.region}.amazonaws.com" }
}

resource "aws_iam_role" "runtime" {
  for_each = local.releases

  name = "ws-${var.environment}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRoleWithWebIdentity"
      Principal = { Federated = "arn:aws:iam::${local.account.aws_account_id}:oidc-provider/${local.oidc_issuer}" }
      Condition = {
        StringEquals = {
          "${local.oidc_issuer}:aud" = "sts.amazonaws.com"
          "${local.oidc_issuer}:sub" = "system:serviceaccount:${each.value.namespace}:${each.value.service_account}"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy" "runtime" {
  for_each = aws_iam_role.runtime

  name = "stage"
  role = each.value.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = ["s3:GetObject", "s3:PutObject"]
        Resource  = "${local.stage_arn}/${each.key}/*"
        Condition = { StringEquals = { "aws:SourceVpce" = var.s3_vpc_endpoint_id } }
      },
      {
        Effect   = "Allow"
        Action   = ["kms:GenerateDataKey", "kms:Decrypt"]
        Resource = aws_kms_key.stage.arn
        Condition = {
          StringEquals = local.via_s3
          StringLike   = { "kms:EncryptionContext:aws:s3:arn" = "${local.stage_arn}/${each.key}/*" }
        }
      }
    ]
  })

  depends_on = [
    aws_s3_bucket_policy.stage,
    aws_s3_bucket_server_side_encryption_configuration.stage,
    aws_s3_bucket_logging.stage,
  ]
}

resource "aws_iam_role" "snowflake" {
  name = local.read_role_name
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { AWS = local.integration.iam_user_arn }
      Condition = { StringEquals = { "sts:ExternalId" = local.integration.external_id } }
    }]
  })

  lifecycle {
    precondition {
      condition = (
        can(regex("^arn:aws:iam::[0-9]{12}:user/[A-Za-z0-9+=,.@_/-]+$", local.integration.iam_user_arn)) &&
        can(regex("^[A-Za-z0-9+=,.@_:/-]{2,}$", local.integration.external_id))
      )
      error_message = "Snowflake must return an IAM user ARN and a nonempty external ID before AWS can trust the integration."
    }
  }
}

resource "aws_iam_role_policy" "snowflake" {
  name = "read-stage"
  role = aws_iam_role.snowflake.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      local.stage_list,
      {
        Effect   = "Allow"
        Action   = "s3:GetBucketLocation"
        Resource = aws_s3_bucket.stage.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "${local.stage_arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = "kms:Decrypt"
        Resource = aws_kms_key.stage.arn
        Condition = {
          StringEquals = local.via_s3
          StringLike   = { "kms:EncryptionContext:aws:s3:arn" = "${local.stage_arn}/*" }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "offboard" {
  name = "${local.name}-offboard"
  role = basename(var.tenant_api.role_arn)
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      merge(local.stage_list, { Action = ["s3:ListBucket", "s3:ListBucketVersions"] }),
      {
        Effect   = "Allow"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = "${local.stage_arn}/*"
      }
    ]
  })
}

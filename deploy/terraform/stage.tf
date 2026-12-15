locals {
  runtime_arns = [for role in aws_iam_role.runtime : role.arn]
  readers      = concat(local.runtime_arns, [aws_iam_role.snowflake.arn])
  kms_admin = {
    Sid       = "DelegateAdministrationToAccountIAM"
    Effect    = "Allow"
    Principal = { AWS = "arn:aws:iam::${local.account.aws_account_id}:root" }
    Action = [
      "kms:DescribeKey", "kms:GetKeyPolicy", "kms:PutKeyPolicy", "kms:UpdateKeyDescription",
      "kms:GetKeyRotationStatus", "kms:EnableKeyRotation", "kms:ListResourceTags",
      "kms:TagResource", "kms:UntagResource"
    ]
    Resource = "*"
  }
}

resource "aws_s3_bucket" "stage" {
  bucket        = local.bucket_name
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "stage" {
  bucket                  = aws_s3_bucket.stage.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "stage" {
  bucket = aws_s3_bucket.stage.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_logging" "stage" {
  bucket        = aws_s3_bucket.stage.id
  target_bucket = var.access_log_bucket
  target_prefix = "walshadow/${var.environment}/${local.bucket_name}/"
}

resource "aws_kms_key" "stage" {
  description             = "Walshadow Parquet objects in ${var.environment}"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      local.kms_admin,
      {
        Sid       = "DelegateStageWritesToRuntimePolicies"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${local.account.aws_account_id}:root" }
        Action    = "kms:GenerateDataKey"
        Resource  = "*"
        Condition = {
          ArnEquals    = { "aws:PrincipalArn" = local.runtime_arns }
          StringEquals = local.via_s3
          StringLike   = { "kms:EncryptionContext:aws:s3:arn" = "${local.stage_arn}/*" }
        }
      },
      {
        Sid       = "DelegateStageReadsToRolePolicies"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${local.account.aws_account_id}:root" }
        Action    = "kms:Decrypt"
        Resource  = "*"
        Condition = {
          ArnEquals    = { "aws:PrincipalArn" = local.readers }
          StringEquals = local.via_s3
          StringLike   = { "kms:EncryptionContext:aws:s3:arn" = "${local.stage_arn}/*" }
        }
      }
    ]
  })

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "stage" {
  bucket = aws_s3_bucket.stage.id

  rule {
    bucket_key_enabled       = false
    blocked_encryption_types = ["SSE-C"]

    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.stage.arn
    }
  }
}

resource "aws_s3_bucket_policy" "stage" {
  bucket = aws_s3_bucket.stage.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "RequireTLS"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [aws_s3_bucket.stage.arn, "${aws_s3_bucket.stage.arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        Sid       = "RequireRuntimeEndpoint"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [aws_s3_bucket.stage.arn, "${aws_s3_bucket.stage.arn}/*"]
        Condition = {
          ArnEquals       = { "aws:PrincipalArn" = local.runtime_arns }
          StringNotEquals = { "aws:SourceVpce" = var.s3_vpc_endpoint_id }
        }
      },
      {
        Sid         = "DenyOutsideRoot"
        Effect      = "Deny"
        Principal   = "*"
        Action      = ["s3:GetObject*", "s3:PutObject*", "s3:DeleteObject*"]
        NotResource = "${local.stage_arn}/*"
      },
      {
        Sid       = "DenyOtherReaders"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:GetObject*"
        Resource  = "${local.stage_arn}/*"
        Condition = { ArnNotEquals = { "aws:PrincipalArn" = local.readers } }
      },
      {
        Sid       = "DenyOtherWriters"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject*"
        Resource  = "${local.stage_arn}/*"
        Condition = { ArnNotEquals = { "aws:PrincipalArn" = local.runtime_arns } }
      },
      {
        Sid       = "OnlyOffboarderCanDelete"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:DeleteObject*"
        Resource  = "${local.stage_arn}/*"
        Condition = { ArnNotEquals = { "aws:PrincipalArn" = var.tenant_api.role_arn } }
      },
      {
        Sid       = "RequireBucketEncryptionDefaults"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${local.stage_arn}/*"
        Condition = { Null = { "s3:x-amz-server-side-encryption" = "false" } }
      },
      {
        Sid       = "DenyKeyOverride"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${local.stage_arn}/*"
        Condition = { Null = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = "false" } }
      },
      {
        Sid       = "RequireConditionalCreate"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${local.stage_arn}/*"
        Condition = {
          Null = { "s3:if-none-match" = "true" }
          Bool = { "s3:ObjectCreationOperation" = "true" }
        }
      }
    ]
  })

  depends_on = [aws_s3_bucket_public_access_block.stage, aws_s3_bucket_ownership_controls.stage]
}

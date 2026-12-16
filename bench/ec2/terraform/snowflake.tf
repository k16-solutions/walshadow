variable "snowflake" {
  type    = bool
  default = false

  validation {
    condition     = !var.snowflake || var.streamer == "walshadow"
    error_message = "Only the walshadow streamer supports Snowflake."
  }
}

variable "snowflake_reader_role_arn" {
  type    = string
  default = ""

  validation {
    condition     = !var.snowflake || can(regex("^arn:aws:iam::${var.account_id}:role/[a-zA-Z0-9+=,.@_/-]+$", var.snowflake_reader_role_arn))
    error_message = "Set snowflake_reader_role_arn to the storage integration role in the benchmark account."
  }
}

output "snowflake_stage_url" {
  value = var.snowflake ? "s3://${aws_s3_bucket.stage[0].id}/${local.stage_prefix}/" : null
}

locals {
  stage_prefix       = "walshadow/bench"
  snowflake_ingress  = var.snowflake && var.clickhouse ? [{ port = 9485, scopes = ["my", "vpc"] }] : []
  snowflake_profiles = var.snowflake ? { walshadow = aws_iam_instance_profile.writer[0].name } : {}
  snowflake_nodes    = var.snowflake ? toset(["bench", "walshadow"]) : toset([])
  snowflake_env = { for node in local.snowflake_nodes : node => [
    "BENCH_STAGE_BUCKET=${aws_s3_bucket.stage[0].id}",
    "BENCH_STAGE_PREFIX=${local.stage_prefix}",
    "BENCH_MATCHED=${var.clickhouse}",
  ] }
}

resource "aws_s3_bucket" "stage" {
  count         = var.snowflake ? 1 : 0
  bucket_prefix = "walshadow-bench-"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "stage" {
  count                   = var.snowflake ? 1 : 0
  bucket                  = aws_s3_bucket.stage[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "stage" {
  count  = var.snowflake ? 1 : 0
  bucket = aws_s3_bucket.stage[0].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "stage" {
  count      = var.snowflake ? 1 : 0
  bucket     = aws_s3_bucket.stage[0].id
  depends_on = [aws_s3_bucket_public_access_block.stage]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [aws_s3_bucket.stage[0].arn, "${aws_s3_bucket.stage[0].arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        Effect    = "Allow"
        Principal = { AWS = var.snowflake_reader_role_arn }
        Action    = "s3:GetBucketLocation"
        Resource  = aws_s3_bucket.stage[0].arn
      },
      {
        Effect    = "Allow"
        Principal = { AWS = var.snowflake_reader_role_arn }
        Action    = "s3:ListBucket"
        Resource  = aws_s3_bucket.stage[0].arn
        Condition = { StringLike = { "s3:prefix" = "${local.stage_prefix}/*" } }
      },
      {
        Effect    = "Allow"
        Principal = { AWS = var.snowflake_reader_role_arn }
        Action    = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource  = "${aws_s3_bucket.stage[0].arn}/${local.stage_prefix}/*"
      }
    ]
  })
}

resource "aws_iam_role" "writer" {
  count       = var.snowflake ? 1 : 0
  name_prefix = "walshadow-bench-"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "writer" {
  count = var.snowflake ? 1 : 0
  role  = aws_iam_role.writer[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject"]
      Resource = "${aws_s3_bucket.stage[0].arn}/${local.stage_prefix}/*"
    }]
  })
}

resource "aws_iam_instance_profile" "writer" {
  count       = var.snowflake ? 1 : 0
  name_prefix = "walshadow-bench-"
  role        = aws_iam_role.writer[0].name
  depends_on  = [aws_iam_role_policy.writer]
}

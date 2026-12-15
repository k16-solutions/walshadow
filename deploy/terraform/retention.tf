variable "retention_review" {
  description = "Optional sizing evidence for a disabled rule. Use worst-case state.max_bytes and measured net drain for the slowest release. Bytes alone never bound batch age."
  type = object({
    state_max_bytes                 = number
    minimum_drain_bytes_per_second  = number
    maximum_outage_seconds          = number
    replay_and_verification_seconds = number
    safety_margin_days              = number
  })
  default = null

  validation {
    condition     = var.retention_review == null ? true : alltrue([for n in var.retention_review : n > 0 && floor(n) == n])
    error_message = "Provide positive whole numbers for the outbox budget, recovery rate, outage, replay window and safety margin."
  }
}

locals {
  expiration_days = var.retention_review == null ? null : ceil((
    var.retention_review.maximum_outage_seconds +
    var.retention_review.state_max_bytes / var.retention_review.minimum_drain_bytes_per_second +
    var.retention_review.replay_and_verification_seconds
  ) / 86400) + var.retention_review.safety_margin_days
}

resource "aws_s3_bucket_lifecycle_configuration" "candidate" {
  count  = var.retention_review == null ? 0 : 1
  bucket = aws_s3_bucket.stage.id

  rule {
    id     = "stage-retention-review"
    status = "Disabled"

    filter {
      prefix = "${var.root_prefix}/"
    }

    expiration {
      days = local.expiration_days
    }
  }
}

output "retention_review" {
  description = "Install and verify the oldest-unapplied alert, review measured recovery and document the outage budget before considering expiration."
  value = var.retention_review == null ? null : {
    expiration_days = local.expiration_days
    alert = {
      alert = "WalshadowUnappliedBatchNearExpiration"
      expr  = "walshadow_snowflake_oldest_unapplied_seconds >= ${(local.expiration_days - var.retention_review.safety_margin_days) * 86400}"
    }
  }
}

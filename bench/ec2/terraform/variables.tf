variable "region" {
  type    = string
  default = "ap-south-1"
}

# Restrict provider to expected account
variable "account_id" {
  type = string
}

# "none" keeps just the base up
variable "streamer" {
  type    = string
  default = "none"

  validation {
    condition     = contains(["walshadow", "peerdb", "pg", "none"], var.streamer)
    error_message = "streamer must be walshadow, peerdb, pg or none."
  }
}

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

variable "clickhouse" {
  type    = bool
  default = true

  validation {
    condition     = var.clickhouse || (var.streamer != "peerdb" && (var.streamer != "walshadow" || var.snowflake))
    error_message = "PeerDB needs ClickHouse. Walshadow needs ClickHouse, Snowflake or both."
  }
}

# The bench driver runs here, beside the stack, so its round trip stays in-VPC
variable "bench_runner" {
  type    = bool
  default = true
}

variable "instance_type" {
  type    = string
  default = "c8i.2xlarge"
}

# empty picks the lowest-sorted AZ offering instance_type
variable "az" {
  type    = string
  default = ""
}

# operator /32 for SG ingress; empty auto-detects via checkip.amazonaws.com
variable "my_ip" {
  type    = string
  default = ""
}

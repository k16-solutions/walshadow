mock_provider "aws" {
  override_during = plan
  mock_data "aws_ami" {
    defaults = { id = "ami-0123456789abcdef0" }
  }
  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::walshadow-bench-example"
      id  = "walshadow-bench-example"
    }
  }
  mock_resource "aws_security_group" {
    defaults = { id = "sg-0123456789abcdef0" }
  }
  mock_resource "aws_instance" {
    defaults = {
      id                   = "i-0123456789abcdef0"
      iam_instance_profile = ""
      public_ip            = "192.0.2.20"
      private_ip           = "10.0.0.20"
    }
  }
  mock_resource "aws_iam_instance_profile" {
    defaults = { name = "walshadow-bench-example" }
  }
}
mock_provider "http" {}
mock_provider "local" {}
mock_provider "tls" {}

variables {
  account_id                = "111111111111"
  region                    = "us-west-2"
  my_ip                     = "192.0.2.10/32"
  az                        = "us-west-2a"
  streamer                  = "walshadow"
  snowflake_reader_role_arn = "arn:aws:iam::111111111111:role/bench-reader"
}

run "snowflake_only" {
  command = plan
  variables {
    clickhouse = false
    snowflake  = true
  }
  assert {
    condition     = sort(keys(aws_instance.node)) == tolist(["bench", "source-pg", "walshadow"]) && output.snowflake_stage_url == "s3://walshadow-bench-example/walshadow/bench/"
    error_message = "Create only the source, daemon and runner with a dedicated benchmark stage."
  }
  assert {
    condition = alltrue([for k, n in aws_instance.node : k == "walshadow" ? (
      n.iam_instance_profile == "walshadow-bench-example" && n.metadata_options[0].http_tokens == "required" && n.metadata_options[0].http_put_response_hop_limit == 2
    ) : n.iam_instance_profile == ""])
    error_message = "Only the daemon should get the container-compatible instance profile."
  }
  assert {
    condition = alltrue([for key in ["bench", "walshadow"] :
      aws_instance.node[key].root_block_device[0].encrypted &&
      local_file.state_env[key].file_permission == "0600" &&
      strcontains(local_file.state_env[key].content, "BENCH_STAGE_BUCKET=walshadow-bench-example\nBENCH_STAGE_PREFIX=walshadow/bench\nBENCH_MATCHED=false\n")
    ]) && !strcontains(local_file.state_env["source-pg"].content, "BENCH_STAGE")
    error_message = "Provision encrypted volumes and send the stage only to the daemon and observer."
  }
  assert {
    condition = jsondecode(aws_iam_role_policy.writer[0].policy).Statement == [{
      Action   = ["s3:GetObject", "s3:PutObject"]
      Effect   = "Allow"
      Resource = "arn:aws:s3:::walshadow-bench-example/walshadow/bench/*"
    }]
    error_message = "Scope the daemon's S3 access to reads and writes under the benchmark prefix."
  }
  assert {
    condition = aws_s3_bucket.stage[0].force_destroy && aws_s3_bucket_public_access_block.stage[0].restrict_public_buckets && (
      one(aws_s3_bucket_server_side_encryption_configuration.stage[0].rule).apply_server_side_encryption_by_default[0].sse_algorithm == "AES256" &&
      length(jsondecode(aws_s3_bucket_policy.stage[0].policy).Statement) == 4 &&
      jsondecode(aws_s3_bucket_policy.stage[0].policy).Statement[2].Condition.StringLike["s3:prefix"] == "walshadow/bench/*" &&
      jsondecode(aws_s3_bucket_policy.stage[0].policy).Statement[3].Resource == "arn:aws:s3:::walshadow-bench-example/walshadow/bench/*"
      ) && alltrue([
        for s in jsondecode(aws_s3_bucket_policy.stage[0].policy).Statement : s.Effect == "Deny" ? s.Condition.Bool["aws:SecureTransport"] == "false" : (
          s.Principal.AWS == var.snowflake_reader_role_arn && !strcontains(jsonencode(s.Action), "Put")
        )
    ])
    error_message = "Keep the disposable stage private, TLS-only and read-only for the storage integration."
  }
}

run "matched" {
  command = plan
  variables {
    snowflake = true
  }
  assert {
    condition     = contains(keys(aws_instance.node), "clickhouse") && length(aws_s3_bucket.stage) == 1 && contains(keys(local.ingress_rules), "walshadow-9485-vpc") && strcontains(local_file.state_env["walshadow"].content, "BENCH_MATCHED=true")
    error_message = "Matched runs need both destinations and both daemon metrics ports."
  }
}

run "clickhouse_only" {
  command = plan
  assert {
    condition     = contains(keys(aws_instance.node), "clickhouse") && length(aws_s3_bucket.stage) == 0 && length(aws_iam_role.writer) == 0 && !contains(keys(local.ingress_rules), "walshadow-9485-vpc")
    error_message = "Do not provision Snowflake resources by default."
  }
}

run "standby" {
  command = plan
  variables {
    streamer   = "pg"
    clickhouse = false
  }
  assert {
    condition     = contains(keys(aws_instance.node), "pg-standby") && length(aws_s3_bucket.stage) == 0
    error_message = "Keep physical standby mode independent of both destinations."
  }
}

run "missing_destination" {
  command = plan
  variables {
    clickhouse = false
  }
  expect_failures = [var.clickhouse]
}

run "peerdb_needs_clickhouse" {
  command = plan
  variables {
    streamer   = "peerdb"
    clickhouse = false
  }
  expect_failures = [var.clickhouse]
}

run "missing_reader" {
  command = plan
  variables {
    snowflake                 = true
    snowflake_reader_role_arn = ""
  }
  expect_failures = [var.snowflake_reader_role_arn]
}

run "foreign_reader" {
  command = plan
  variables {
    snowflake                 = true
    snowflake_reader_role_arn = "arn:aws:iam::222222222222:role/other"
  }
  expect_failures = [var.snowflake_reader_role_arn]
}

run "snowflake_needs_walshadow" {
  command = plan
  variables {
    streamer  = "peerdb"
    snowflake = true
  }
  expect_failures = [var.snowflake]
}

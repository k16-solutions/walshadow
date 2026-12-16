mock_provider "aws" {
  override_during = plan

  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::walshadow-staging-111111111111-us-east-2"
      id  = "walshadow-staging-111111111111-us-east-2"
    }
  }

  mock_resource "aws_kms_key" {
    defaults = {
      arn = "arn:aws:kms:us-east-2:111111111111:key/11111111-1111-1111-1111-111111111111"
    }
  }
  override_resource {
    target = aws_kms_key.tenant
    values = { arn = "arn:aws:kms:us-east-2:111111111111:key/11111111-1111-1111-1111-999999999999" }
  }
  override_resource {
    target = aws_iam_role.secrets["alpha"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-eso-stage-alpha" }
  }
  override_resource {
    target = aws_iam_role.secrets["beta"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-eso-stage-beta" }
  }

  override_resource {
    target = aws_iam_role.runtime["alpha"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-staging-alpha" }
  }
  override_resource {
    target = aws_iam_role.runtime["beta"]
    values = { arn = "arn:aws:iam::111111111111:role/ws-staging-beta" }
  }
  override_resource {
    target = aws_iam_role.snowflake
    values = { arn = "arn:aws:iam::111111111111:role/walshadow-staging-snowflake-read" }
  }
}

mock_provider "snowflake" {
  override_during = plan

  mock_resource "snowflake_account_role" {
    defaults = { fully_qualified_name = "\"WALSHADOW_STAGING_PROVISIONER\"" }
  }
  mock_resource "snowflake_network_policy" {
    defaults = { fully_qualified_name = "\"WALSHADOW_STAGING_SERVICE_USERS\"" }
  }
  override_resource {
    target = snowflake_resource_monitor.tier["standard"]
    values = { fully_qualified_name = "\"WALSHADOW_STAGING_STANDARD_MONITOR\"" }
  }
  override_resource {
    target = snowflake_resource_monitor.tier["large"]
    values = { fully_qualified_name = "\"WALSHADOW_STAGING_LARGE_MONITOR\"" }
  }
  override_resource {
    target = snowflake_warehouse.tier["standard"]
    values = { fully_qualified_name = "\"WALSHADOW_STAGING_STANDARD_WH\"" }
  }
  override_resource {
    target = snowflake_warehouse.tier["large"]
    values = { fully_qualified_name = "\"WALSHADOW_STAGING_LARGE_WH\"" }
  }

  mock_resource "snowflake_storage_integration_aws" {
    defaults = {
      fully_qualified_name = "\"WALSHADOW_STAGING_S3\""
      describe_output = [{
        iam_user_arn = "arn:aws:iam::333333333333:user/mock-snowflake"
        external_id  = "example_SFCRole=2_mock/fixture="
      }]
    }
  }
}

variables {
  environment = "staging"
  accounts = {
    staging    = { aws_account_id = "111111111111", snowflake_organization = "EXAMPLE", snowflake_account = "STAGING" }
    production = { aws_account_id = "222222222222", snowflake_organization = "EXAMPLE", snowflake_account = "PRODUCTION" }
  }
  region             = "us-east-2"
  access_log_bucket  = "example-staging-access-logs"
  root_prefix        = "staged/parquet"
  s3_vpc_endpoint_id = "vpce-0123456789abcdef0"
  eks_oidc_id        = "0123456789ABCDEF0123456789ABCDEF"
  clusters = {
    east = { environment = "staging", release = "alpha", namespace = "walshadow", service_account = "alpha-daemon" }
    west = { environment = "staging", release = "beta", namespace = "walshadow", service_account = "beta-daemon" }
  }
  tenant_api = {
    role_arn                = "arn:aws:iam::111111111111:role/services/walshadow-staging-tenant-api"
    provisioner_secret_name = "walshadow/staging/provisioner"
  }
  tiers = {
    standard = { warehouse_size = "XSMALL", monthly_credits = 100 }
    large    = { warehouse_size = "MEDIUM", monthly_credits = 500 }
  }
  monitor_users = ["TEST_OPERATOR"]
  egress_ipv4   = ["192.0.2.4", "192.0.2.5"]
}

run "staging" {
  command = plan

  assert {
    condition = (
      aws_s3_bucket.stage.bucket == "walshadow-staging-111111111111-us-east-2" &&
      !aws_s3_bucket.stage.force_destroy &&
      aws_s3_bucket_public_access_block.stage.block_public_acls &&
      aws_s3_bucket_public_access_block.stage.block_public_policy &&
      aws_s3_bucket_public_access_block.stage.ignore_public_acls &&
      aws_s3_bucket_public_access_block.stage.restrict_public_buckets &&
      aws_s3_bucket_ownership_controls.stage.rule[0].object_ownership == "BucketOwnerEnforced" &&
      aws_s3_bucket_logging.stage.target_bucket == var.access_log_bucket &&
      aws_s3_bucket_logging.stage.target_prefix == "walshadow/staging/walshadow-staging-111111111111-us-east-2/"
    )
    error_message = "The private stage needs owner enforcement, access logs and non-destructive defaults."
  }

  assert {
    condition = (
      aws_kms_key.stage.enable_key_rotation &&
      one(aws_s3_bucket_server_side_encryption_configuration.stage.rule).apply_server_side_encryption_by_default[0].sse_algorithm == "aws:kms" &&
      one(aws_s3_bucket_server_side_encryption_configuration.stage.rule).apply_server_side_encryption_by_default[0].kms_master_key_id == aws_kms_key.stage.arn &&
      one(aws_s3_bucket_server_side_encryption_configuration.stage.rule).blocked_encryption_types == tolist(["SSE-C"]) &&
      !one(aws_s3_bucket_server_side_encryption_configuration.stage.rule).bucket_key_enabled &&
      length(aws_s3_bucket_lifecycle_configuration.candidate) == 0
    )
    error_message = "Use the rotating environment key with object-level context, no SSE-C and no default expiration."
  }

  assert {
    condition = (
      { for rule in jsondecode(aws_kms_key.stage.policy).Statement : rule.Action => rule.Condition.ArnEquals["aws:PrincipalArn"] if can(rule.Condition) } == {
        "kms:Decrypt"         = [aws_iam_role.runtime["alpha"].arn, aws_iam_role.runtime["beta"].arn, aws_iam_role.snowflake.arn]
        "kms:GenerateDataKey" = [aws_iam_role.runtime["alpha"].arn, aws_iam_role.runtime["beta"].arn]
      } &&
      alltrue([for rule in jsondecode(aws_kms_key.stage.policy).Statement :
        rule.Condition.StringEquals["kms:ViaService"] == "s3.us-east-2.amazonaws.com" &&
        rule.Condition.StringLike["kms:EncryptionContext:aws:s3:arn"] == "${aws_s3_bucket.stage.arn}/staged/parquet/*"
        if can(rule.Condition)
      ])
    )
    error_message = "Authorize KMS data operations through S3 for this root only. Only writers may generate data keys."
  }

  assert {
    condition = (
      aws_kms_key.tenant.enable_key_rotation &&
      aws_kms_key.tenant.arn != aws_kms_key.stage.arn &&
      { for rule in jsondecode(aws_kms_key.tenant.policy).Statement : rule.Action => rule.Condition.ArnEquals["aws:PrincipalArn"] if can(rule.Condition) } == {
        "kms:GenerateDataKey" = var.tenant_api.role_arn
        "kms:Decrypt"         = [var.tenant_api.role_arn, aws_iam_role.secrets["alpha"].arn, aws_iam_role.secrets["beta"].arn]
      } &&
      alltrue([for rule in jsondecode(aws_kms_key.tenant.policy).Statement :
        rule.Condition.StringEquals["kms:ViaService"] == "secretsmanager.us-east-2.amazonaws.com" &&
        rule.Condition.StringLike["kms:EncryptionContext:SecretARN"] == [
          "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/alpha/tenant/*/snowflake-key-??????",
          "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/beta/tenant/*/snowflake-key-??????"
        ] if can(rule.Condition)
      ])
    )
    error_message = "Use a separate rotating key for Secrets Manager and only let the API generate data keys."
  }

  assert {
    condition = length(aws_iam_role.secrets) == 2 && alltrue([
      for release, role in aws_iam_role.secrets :
      role.name == "ws-eso-stage-${release}" &&
      jsondecode(role.assume_role_policy).Statement == [{
        Action    = "sts:AssumeRoleWithWebIdentity"
        Effect    = "Allow"
        Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/oidc.eks.us-east-2.amazonaws.com/id/${var.eks_oidc_id}" }
        Condition = {
          StringEquals = {
            "oidc.eks.us-east-2.amazonaws.com/id/${var.eks_oidc_id}:aud" = "sts.amazonaws.com"
            "oidc.eks.us-east-2.amazonaws.com/id/${var.eks_oidc_id}:sub" = "system:serviceaccount:walshadow:${release}-walshadow-secrets"
          }
        }
      }] &&
      aws_iam_role_policy.secrets[release].role == role.name &&
      jsondecode(aws_iam_role_policy.secrets[release].policy).Statement == [
        {
          Effect    = "Allow"
          Action    = ["secretsmanager:ListSecrets", "secretsmanager:BatchGetSecretValue"]
          Resource  = "*"
          Condition = { StringEquals = { "aws:RequestedRegion" = "us-east-2" } }
        },
        {
          Effect = "Allow"
          Action = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
          Resource = [
            "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/${release}/source/postgres-??????",
            "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/${release}/tenant/*/snowflake-key-??????"
          ]
        },
        {
          Effect   = "Allow"
          Action   = "kms:Decrypt"
          Resource = aws_kms_key.tenant.arn
          Condition = {
            StringEquals = { "kms:ViaService" = "secretsmanager.us-east-2.amazonaws.com" }
            StringLike   = { "kms:EncryptionContext:SecretARN" = "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/${release}/tenant/*/snowflake-key-??????" }
          }
        }
      ]
    ])
    error_message = "Only the release's external secret service account can fetch its source credential and tenant keys."
  }

  assert {
    condition = (
      aws_iam_role_policy.tenant_keys.role == "walshadow-staging-tenant-api" &&
      [for rule in jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement : rule.Action] == [
        "secretsmanager:DescribeSecret", "secretsmanager:CreateSecret", "secretsmanager:TagResource", "secretsmanager:DeleteSecret", ["kms:GenerateDataKey", "kms:Decrypt"]
      ] &&
      alltrue([for rule in slice(jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement, 0, 4) :
        rule.Effect == "Allow" && rule.Resource == [
          "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/alpha/tenant/*/snowflake-key-??????",
          "arn:aws:secretsmanager:us-east-2:111111111111:secret:walshadow/staging/beta/tenant/*/snowflake-key-??????"
        ]
      ]) &&
      jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement[1].Condition == {
        StringEquals = { "secretsmanager:KmsKeyArn" = aws_kms_key.tenant.arn, "aws:RequestTag/environment" = "staging" }
        Null         = { "aws:RequestTag/walshadow-owner" = "false" }
      } &&
      jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement[2].Condition == {
        StringEquals = { "aws:RequestTag/environment" = "staging" }
        Null         = { "aws:RequestTag/walshadow-owner" = "false", "aws:ResourceTag/walshadow-owner" = "true" }
      } &&
      jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement[3].Condition == {
        StringEquals  = { "aws:ResourceTag/environment" = "staging" }
        Null          = { "aws:ResourceTag/walshadow-owner" = "false" }
        NumericEquals = { "secretsmanager:RecoveryWindowInDays" = 7 }
        BoolIfExists  = { "secretsmanager:ForceDeleteWithoutRecovery" = "false" }
      } &&
      jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement[4].Resource == aws_kms_key.tenant.arn &&
      jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement[4].Condition == {
        StringEquals = { "kms:ViaService" = "secretsmanager.us-east-2.amazonaws.com" }
        StringLike   = { "kms:EncryptionContext:SecretARN" = jsondecode(aws_iam_role_policy.tenant_keys.policy).Statement[0].Resource }
      }
    )
    error_message = "The API needs tagged creation and recoverable deletion for tenant keys without reading, overwriting or retagging existing credentials."
  }

  assert {
    condition = (
      snowflake_storage_integration_aws.stage.storage_allowed_locations == toset(["s3://walshadow-staging-111111111111-us-east-2/staged/parquet/"]) &&
      snowflake_storage_integration_aws.stage.storage_provider == "S3" &&
      snowflake_storage_integration_aws.stage.enabled &&
      snowflake_storage_integration_aws.stage.storage_aws_role_arn == aws_iam_role.snowflake.arn &&
      jsondecode(aws_iam_role.snowflake.assume_role_policy).Statement == [{
        Effect    = "Allow"
        Action    = "sts:AssumeRole"
        Principal = { AWS = "arn:aws:iam::333333333333:user/mock-snowflake" }
        Condition = { StringEquals = { "sts:ExternalId" = "example_SFCRole=2_mock/fixture=" } }
      }]
    )
    error_message = "Trust only Snowflake's generated user with this integration's external ID and root location."
  }

  assert {
    condition = length(aws_iam_role.runtime) == 2 && alltrue([
      for release, role in aws_iam_role.runtime :
      role.name == "ws-staging-${release}" &&
      jsondecode(role.assume_role_policy).Statement == [{
        Action = "sts:AssumeRoleWithWebIdentity"
        Effect = "Allow"
        Principal = {
          Federated = "arn:aws:iam::111111111111:oidc-provider/oidc.eks.us-east-2.amazonaws.com/id/${var.eks_oidc_id}"
        }
        Condition = {
          StringEquals = {
            "oidc.eks.us-east-2.amazonaws.com/id/${var.eks_oidc_id}:aud" = "sts.amazonaws.com"
            "oidc.eks.us-east-2.amazonaws.com/id/${var.eks_oidc_id}:sub" = "system:serviceaccount:walshadow:${release}-daemon"
          }
        }
      }] &&
      aws_iam_role_policy.runtime[release].role == role.name &&
      jsondecode(aws_iam_role_policy.runtime[release].policy).Statement == [
        {
          Effect    = "Allow"
          Action    = ["s3:GetObject", "s3:PutObject"]
          Resource  = "${aws_s3_bucket.stage.arn}/staged/parquet/${release}/*"
          Condition = { StringEquals = { "aws:SourceVpce" = var.s3_vpc_endpoint_id } }
        },
        {
          Effect   = "Allow"
          Action   = ["kms:GenerateDataKey", "kms:Decrypt"]
          Resource = aws_kms_key.stage.arn
          Condition = {
            StringEquals = { "kms:ViaService" = "s3.us-east-2.amazonaws.com" }
            StringLike   = { "kms:EncryptionContext:aws:s3:arn" = "${aws_s3_bucket.stage.arn}/staged/parquet/${release}/*" }
          }
        }
      ]
    ])
    error_message = "Each pod must assume exactly its own role and access only its release through the endpoint."
  }

  assert {
    condition = (
      aws_iam_role_policy.snowflake.role == aws_iam_role.snowflake.name &&
      jsondecode(aws_iam_role_policy.snowflake.policy).Statement == [
        {
          Effect    = "Allow"
          Action    = "s3:ListBucket"
          Resource  = aws_s3_bucket.stage.arn
          Condition = { StringLike = { "s3:prefix" = "staged/parquet/*" } }
        },
        { Effect = "Allow", Action = "s3:GetBucketLocation", Resource = aws_s3_bucket.stage.arn },
        { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion"], Resource = "${aws_s3_bucket.stage.arn}/staged/parquet/*" },
        {
          Effect   = "Allow"
          Action   = "kms:Decrypt"
          Resource = aws_kms_key.stage.arn
          Condition = {
            StringEquals = { "kms:ViaService" = "s3.us-east-2.amazonaws.com" }
            StringLike   = { "kms:EncryptionContext:aws:s3:arn" = "${aws_s3_bucket.stage.arn}/staged/parquet/*" }
          }
        }
      ] &&
      aws_iam_role_policy.offboard.role == "walshadow-staging-tenant-api" &&
      jsondecode(aws_iam_role_policy.offboard.policy).Statement == [
        {
          Effect    = "Allow"
          Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
          Resource  = aws_s3_bucket.stage.arn
          Condition = { StringLike = { "s3:prefix" = "staged/parquet/*" } }
        },
        { Effect = "Allow", Action = ["s3:DeleteObject", "s3:DeleteObjectVersion"], Resource = "${aws_s3_bucket.stage.arn}/staged/parquet/*" }
      ]
    )
    error_message = "Snowflake may only list, read and decrypt under the root. Offboarding may only list and delete."
  }

  assert {
    condition = (
      alltrue([for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.Effect == "Deny" && rule.Principal == "*"]) &&
      one([for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.Condition if rule.Sid == "RequireRuntimeEndpoint"]) == {
        ArnEquals       = { "aws:PrincipalArn" = [aws_iam_role.runtime["alpha"].arn, aws_iam_role.runtime["beta"].arn] }
        StringNotEquals = { "aws:SourceVpce" = var.s3_vpc_endpoint_id }
      } &&
      one([for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.Condition.Bool if rule.Sid == "RequireTLS"]) == { "aws:SecureTransport" = "false" } &&
      one([for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.NotResource if rule.Sid == "DenyOutsideRoot"]) == "${aws_s3_bucket.stage.arn}/staged/parquet/*" &&
      { for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.Action => rule.Condition.ArnNotEquals["aws:PrincipalArn"] if can(rule.Condition.ArnNotEquals) } == {
        "s3:GetObject*"    = [aws_iam_role.runtime["alpha"].arn, aws_iam_role.runtime["beta"].arn, aws_iam_role.snowflake.arn]
        "s3:PutObject*"    = [aws_iam_role.runtime["alpha"].arn, aws_iam_role.runtime["beta"].arn]
        "s3:DeleteObject*" = var.tenant_api.role_arn
      } &&
      { for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.Sid => rule.Condition.Null if can(rule.Condition.Null) } == {
        RequireBucketEncryptionDefaults = { "s3:x-amz-server-side-encryption" = "false" }
        DenyKeyOverride                 = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = "false" }
        RequireConditionalCreate        = { "s3:if-none-match" = "true" }
      } &&
      one([for rule in jsondecode(aws_s3_bucket_policy.stage.policy).Statement : rule.Condition.Bool if rule.Sid == "RequireConditionalCreate"]) == { "s3:ObjectCreationOperation" = "true" }
    )
    error_message = "The bucket must refuse writes outside the endpoint, default encryption, conditional create or stage root."
  }

  assert {
    condition = length(snowflake_warehouse.tier) == 2 && alltrue([
      for tier, monitor in snowflake_resource_monitor.tier :
      monitor.notify_triggers == toset([80, 100]) &&
      monitor.notify_users == var.monitor_users &&
      monitor.frequency == "MONTHLY" && monitor.credit_quota == var.tiers[tier].monthly_credits &&
      monitor.suspend_trigger == null && monitor.suspend_immediate_trigger == null &&
      snowflake_warehouse.tier[tier].resource_monitor == monitor.fully_qualified_name &&
      snowflake_warehouse.tier[tier].warehouse_size == var.tiers[tier].warehouse_size &&
      snowflake_warehouse.tier[tier].auto_resume == "true" &&
      snowflake_grant_privileges_to_account_role.warehouse[tier].account_role_name == snowflake_account_role.provisioner.fully_qualified_name &&
      snowflake_grant_privileges_to_account_role.warehouse[tier].privileges == toset(["USAGE"]) &&
      snowflake_grant_privileges_to_account_role.warehouse[tier].with_grant_option &&
      snowflake_grant_privileges_to_account_role.warehouse[tier].on_account_object[0].object_name == snowflake_warehouse.tier[tier].fully_qualified_name
    ])
    error_message = "Each warehouse must have a notify-only monitor and delegable USAGE."
  }

  assert {
    condition = (
      snowflake_network_policy.service_users.allowed_ip_list == var.egress_ipv4 &&
      snowflake_grant_privileges_to_account_role.create.account_role_name == snowflake_account_role.provisioner.fully_qualified_name &&
      snowflake_grant_privileges_to_account_role.create.on_account &&
      snowflake_grant_privileges_to_account_role.create.privileges == toset(["CREATE DATABASE", "CREATE ROLE", "CREATE USER"]) &&
      !snowflake_grant_privileges_to_account_role.create.with_grant_option &&
      toset(keys(snowflake_grant_privileges_to_account_role.usage)) == toset(["INTEGRATION", "NETWORK POLICY"]) &&
      alltrue([for kind, grant in snowflake_grant_privileges_to_account_role.usage :
        grant.privileges == toset(["USAGE"]) && !grant.with_grant_option &&
        grant.account_role_name == snowflake_account_role.provisioner.fully_qualified_name &&
        grant.on_account_object[0].object_type == kind &&
        grant.on_account_object[0].object_name == (kind == "INTEGRATION" ? snowflake_storage_integration_aws.stage.fully_qualified_name : snowflake_network_policy.service_users.fully_qualified_name)
      ])
    )
    error_message = "Only the provisioner gets the three create privileges and nondelegable integration and policy usage."
  }

  assert {
    condition = (
      toset(keys(output.shared.helm_values)) == toset(["alpha", "beta"]) &&
      alltrue([for release, values in output.shared.helm_values :
        values.serviceAccount.annotations["eks.amazonaws.com/role-arn"] == aws_iam_role.runtime[release].arn &&
        values.serviceAccount.name == "${release}-daemon" && !values.automountServiceAccountToken &&
        values.secrets.external == {
          enabled     = true
          roleArn     = aws_iam_role.secrets[release].arn
          region      = var.region
          environment = var.environment
        }
      ]) &&
      output.shared.tenant_api.clusters.east.prefix == "staged/parquet/alpha" &&
      output.shared.tenant_api.clusters.west.prefix == "staged/parquet/beta" &&
      output.shared.tenant_api.stage.kms_key_arn == aws_kms_key.stage.arn &&
      output.shared.tenant_api.tenant_key_arn == aws_kms_key.tenant.arn &&
      output.shared.tenant_api.snowflake.provisioner_secret_name == "walshadow/staging/provisioner" &&
      output.shared.tenant_api.snowflake.warehouses.standard == "WALSHADOW_STAGING_STANDARD_WH"
    )
    error_message = "Helm overlays and the API must agree with release identities, prefixes and shared object names."
  }
}

run "retention_candidate_never_expires_data" {
  command = plan
  variables {
    retention_review = {
      state_max_bytes                 = 86400001
      minimum_drain_bytes_per_second  = 1000
      maximum_outage_seconds          = 172800
      replay_and_verification_seconds = 86400
      safety_margin_days              = 2
    }
  }
  assert {
    condition = (
      aws_s3_bucket_lifecycle_configuration.candidate[0].rule[0].status == "Disabled" &&
      aws_s3_bucket_lifecycle_configuration.candidate[0].rule[0].filter[0].prefix == "staged/parquet/" &&
      aws_s3_bucket_lifecycle_configuration.candidate[0].rule[0].expiration[0].days == 7 &&
      output.retention_review.expiration_days == 7 &&
      !can(output.retention_review.alert)
    )
    error_message = "Round up the recovery window and leave expiration disabled without an unverified alert."
  }
}

run "production" {
  command = plan
  variables {
    environment        = "production"
    access_log_bucket  = "example-production-access-logs"
    s3_vpc_endpoint_id = "vpce-9876543210abcdef0"
    eks_oidc_id        = "9876543210ABCDEF9876543210ABCDEF"
    clusters = {
      east = { environment = "production", release = "prod-east", namespace = "replication", service_account = "prod-daemon" }
    }
    tenant_api = {
      role_arn                = "arn:aws:iam::222222222222:role/walshadow-production-tenant-api"
      provisioner_secret_name = "walshadow/production/provisioner"
    }
    egress_ipv4 = ["198.51.100.8"]
    tiers       = { standard = { warehouse_size = "SMALL", monthly_credits = 200 } }
  }
  override_resource {
    target          = aws_s3_bucket.stage
    override_during = plan
    values = {
      arn = "arn:aws:s3:::walshadow-production-222222222222-us-east-2"
      id  = "walshadow-production-222222222222-us-east-2"
    }
  }
  override_resource {
    target          = aws_iam_role.runtime["prod-east"]
    override_during = plan
    values          = { arn = "arn:aws:iam::222222222222:role/ws-production-prod-east" }
  }
  override_resource {
    target          = aws_iam_role.snowflake
    override_during = plan
    values          = { arn = "arn:aws:iam::222222222222:role/walshadow-production-snowflake-read" }
  }
  override_resource {
    target          = aws_kms_key.stage
    override_during = plan
    values          = { arn = "arn:aws:kms:us-east-2:222222222222:key/22222222-2222-2222-2222-222222222222" }
  }
  override_resource {
    target          = aws_kms_key.tenant
    override_during = plan
    values          = { arn = "arn:aws:kms:us-east-2:222222222222:key/22222222-2222-2222-2222-999999999999" }
  }
  override_resource {
    target          = aws_iam_role.secrets["prod-east"]
    override_during = plan
    values          = { arn = "arn:aws:iam::222222222222:role/ws-eso-prod-prod-east" }
  }
  override_resource {
    target          = snowflake_account_role.provisioner
    override_during = plan
    values          = { fully_qualified_name = "\"WALSHADOW_PRODUCTION_PROVISIONER\"" }
  }
  override_resource {
    target          = snowflake_storage_integration_aws.stage
    override_during = plan
    values = {
      fully_qualified_name = "\"WALSHADOW_PRODUCTION_S3\""
      describe_output = [{
        iam_user_arn = "arn:aws:iam::444444444444:user/mock-snowflake"
        external_id  = "production-example"
      }]
    }
  }
  override_resource {
    target          = snowflake_network_policy.service_users
    override_during = plan
    values          = { fully_qualified_name = "\"WALSHADOW_PRODUCTION_SERVICE_USERS\"" }
  }
  override_resource {
    target          = snowflake_resource_monitor.tier["standard"]
    override_during = plan
    values          = { fully_qualified_name = "\"WALSHADOW_PRODUCTION_STANDARD_MONITOR\"" }
  }
  override_resource {
    target          = snowflake_warehouse.tier["standard"]
    override_during = plan
    values          = { fully_qualified_name = "\"WALSHADOW_PRODUCTION_STANDARD_WH\"" }
  }
  assert {
    condition = (
      output.shared.environment == "production" &&
      output.shared.tenant_api.stage.bucket == "walshadow-production-222222222222-us-east-2" &&
      output.shared.tenant_api.snowflake.account == "PRODUCTION" &&
      output.shared.tenant_api.snowflake.network_policy == "WALSHADOW_PRODUCTION_SERVICE_USERS" &&
      output.shared.tenant_api.snowflake.provisioner_role == "WALSHADOW_PRODUCTION_PROVISIONER" &&
      output.shared.tenant_api.snowflake.storage_integration == "WALSHADOW_PRODUCTION_S3" &&
      snowflake_storage_integration_aws.stage.storage_aws_role_arn == "arn:aws:iam::222222222222:role/walshadow-production-snowflake-read" &&
      snowflake_storage_integration_aws.stage.storage_allowed_locations == toset(["s3://walshadow-production-222222222222-us-east-2/staged/parquet/"]) &&
      !strcontains(lower(jsonencode(output.shared)), "staging") &&
      snowflake_grant_privileges_to_account_role.create.account_role_name == "\"WALSHADOW_PRODUCTION_PROVISIONER\"" &&
      snowflake_grant_privileges_to_account_role.usage["INTEGRATION"].on_account_object[0].object_name == "\"WALSHADOW_PRODUCTION_S3\"" &&
      jsondecode(aws_iam_role.snowflake.assume_role_policy).Statement[0].Condition.StringEquals["sts:ExternalId"] == "production-example" &&
      !strcontains(aws_s3_bucket_policy.stage.policy, "111111111111") &&
      length(aws_s3_bucket_lifecycle_configuration.candidate) == 0
    )
    error_message = "Production must select its own accounts, roles, bucket and integration with expiration off."
  }
}

run "reject_unknown_environment" {
  command = plan
  variables {
    environment = "qa"
  }
  expect_failures = [var.environment]
}

run "reject_shared_aws_account" {
  command = plan
  variables {
    accounts = merge(var.accounts, { production = merge(var.accounts.production, { aws_account_id = "111111111111" }) })
  }
  expect_failures = [var.accounts]
}

run "reject_shared_snowflake_account" {
  command = plan
  variables {
    accounts = merge(var.accounts, { production = merge(var.accounts.production, { snowflake_account = "staging" }) })
  }
  expect_failures = [var.accounts]
}

run "reject_cross_environment_inventory" {
  command = plan
  variables {
    clusters = { east = merge(var.clusters.east, { environment = "production" }) }
  }
  expect_failures = [var.clusters]
}

run "reject_shared_service_account" {
  command = plan
  variables {
    clusters = merge(var.clusters, { west = merge(var.clusters.west, { service_account = "alpha-daemon" }) })
  }
  expect_failures = [terraform_data.environment]
}

run "reject_namespace_default_service_account" {
  command = plan
  variables {
    clusters = { east = merge(var.clusters.east, { service_account = "default" }) }
  }
  expect_failures = [var.clusters]
}

run "reject_shared_release" {
  command = plan
  variables {
    clusters = merge(var.clusters, { west = merge(var.clusters.west, { release = "alpha" }) })
  }
  expect_failures = [var.clusters]
}

run "reject_oversized_api_policies" {
  command = plan
  variables {
    clusters = {
      for n in range(24) : "db-${n}" => merge(var.clusters.east, {
        release         = "db-${n}"
        service_account = "daemon-${n}"
      })
    }
  }
  expect_failures = [aws_iam_role_policy.tenant_keys]
}

run "reject_shared_helm_fullname" {
  command = plan
  variables {
    clusters = merge(var.clusters, { west = merge(var.clusters.west, { release = "alpha-walshadow" }) })
  }
  expect_failures = [terraform_data.environment]
}

run "reject_runtime_using_another_release_reader" {
  command = plan
  variables {
    clusters = merge(var.clusters, { west = merge(var.clusters.west, { service_account = "alpha-walshadow-secrets" }) })
  }
  expect_failures = [terraform_data.environment]
}

run "allow_distinct_namespaces" {
  command = plan
  variables {
    clusters = merge(var.clusters, { west = merge(var.clusters.west, { release = "alpha-walshadow", namespace = "west" }) })
  }
}

run "reject_wrong_offboarder" {
  command = plan
  variables {
    tenant_api = merge(var.tenant_api, { role_arn = "arn:aws:iam::222222222222:role/walshadow-production-tenant-api" })
  }
  expect_failures = [var.tenant_api]
}

run "reject_cross_environment_secret" {
  command = plan
  variables {
    tenant_api = merge(var.tenant_api, { provisioner_secret_name = "walshadow/production/provisioner" })
  }
  expect_failures = [var.tenant_api]
}

run "reject_provisioner_in_tenant_keys" {
  command = plan
  variables {
    tenant_api = merge(var.tenant_api, { provisioner_secret_name = "walshadow/staging/alpha/tenant/provisioner" })
  }
  expect_failures = [var.tenant_api]
}

run "reject_provisioner_as_source_credential" {
  command = plan
  variables {
    tenant_api = merge(var.tenant_api, { provisioner_secret_name = "walshadow/staging/beta/source" })
  }
  expect_failures = [var.tenant_api]
}

run "reject_expansive_access" {
  command = plan
  variables {
    root_prefix        = "staged/*"
    egress_ipv4        = ["0.0.0.0/0"]
    s3_vpc_endpoint_id = "*"
    eks_oidc_id        = "*"
  }
  expect_failures = [var.root_prefix, var.egress_ipv4, var.s3_vpc_endpoint_id, var.eks_oidc_id]
}

run "reject_empty_controls" {
  command = plan
  variables {
    egress_ipv4   = []
    monitor_users = []
    tiers         = {}
    clusters      = {}
  }
  expect_failures = [var.egress_ipv4, var.monitor_users, var.tiers, var.clusters]
}

run "reject_wildcard_snowflake_principal" {
  command = plan
  override_resource {
    target          = snowflake_storage_integration_aws.stage
    override_during = plan
    values = {
      describe_output = [{ iam_user_arn = "*", external_id = "mock-123" }]
    }
  }
  expect_failures = [aws_iam_role.snowflake]
}

run "reject_missing_snowflake_external_id" {
  command = plan
  override_resource {
    target          = snowflake_storage_integration_aws.stage
    override_during = plan
    values = {
      describe_output = [{ iam_user_arn = "arn:aws:iam::333333333333:user/mock-snowflake", external_id = "" }]
    }
  }
  expect_failures = [aws_iam_role.snowflake]
}

run "reject_unmeasured_drain" {
  command = plan
  variables {
    retention_review = {
      state_max_bytes                 = 10000
      minimum_drain_bytes_per_second  = 0
      maximum_outage_seconds          = 3600
      replay_and_verification_seconds = 1800
      safety_margin_days              = 1
    }
  }
  expect_failures = [var.retention_review]
}

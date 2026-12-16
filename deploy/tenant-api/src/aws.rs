use anyhow::{Context, Result, ensure};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use aws_sdk_secretsmanager::operation::describe_secret::DescribeSecretOutput;
use aws_sdk_secretsmanager::types::Tag;
use uuid::Uuid;

use crate::config::Placement;
use crate::key::{key_pair, validate_public_key};
use crate::model::Failure;

pub struct Aws {
    pub secrets: aws_sdk_secretsmanager::Client,
    pub s3: aws_sdk_s3::Client,
}

fn tags<'a>(p: &'a Placement<'_>, owner: &'a str) -> [(&'static str, &'a str); 4] {
    [
        ("environment", &p.cfg.shared.environment),
        ("release", &p.release.release),
        ("tenant", p.id),
        ("walshadow-owner", owner),
    ]
}

fn owns_secret(secret: &DescribeSecretOutput, p: &Placement<'_>, owner: &str) -> bool {
    let stage = &p.cfg.shared.stage;
    let arn = format!(
        "arn:aws:secretsmanager:{}:{}:secret:{}-",
        stage.region,
        stage.account(),
        p.key_name()
    );
    secret.name() == Some(p.key_name().as_str())
        && secret
            .arn()
            .and_then(|s| s.strip_prefix(&arn))
            .is_some_and(|s| s.len() == 6 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
        && secret.kms_key_id() == Some(&p.cfg.shared.tenant_key_arn)
        && tags(p, owner).iter().all(|(k, v)| {
            secret
                .tags()
                .iter()
                .any(|t| t.key() == Some(k) && t.value() == Some(v))
        })
}

const SECRET_ERROR: Failure = Failure::Retry("secret_unavailable");
const CONFLICT: Failure = Failure::Stop("secret_conflict");
const STAGE_ERROR: Failure = Failure::Retry("stage_unavailable");

fn request_failure(
    p: &Placement<'_>,
    operation: &str,
    code: Option<&str>,
    failure: Failure,
) -> Failure {
    let code = code.filter(|value| {
        [
            "AccessDenied",
            "AccessDeniedException",
            "InvalidRequestException",
            "InvalidParameterException",
            "ResourceExistsException",
            "ThrottlingException",
            "DecryptionFailure",
            "EncryptionFailure",
            "LimitExceededException",
            "SlowDown",
            "NoSuchBucket",
            "ServiceUnavailable",
            "ExpiredToken",
            "InvalidToken",
        ]
        .contains(value)
    });
    eprintln!(
        "{}",
        serde_json::json!({"event":"tenant_aws_failed", "tenant":p.id,
        "operation":operation, "code":code})
    );
    failure
}

impl Aws {
    pub async fn metadata(
        &self,
        p: &Placement<'_>,
        owner: &str,
    ) -> Result<Option<DescribeSecretOutput>, Failure> {
        let request = self.secrets.describe_secret().secret_id(p.key_name());
        match request.send().await {
            Ok(secret) if owns_secret(&secret, p, owner) => Ok(Some(secret)),
            Ok(_) => Err(CONFLICT),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|err| err.is_resource_not_found_exception()) =>
            {
                Ok(None)
            }
            Err(e) => Err(request_failure(p, "DescribeSecret", e.code(), SECRET_ERROR)),
        }
    }

    pub async fn create_key(&self, p: &Placement<'_>, owner: Uuid) -> Result<String, Failure> {
        let id = owner.to_string();
        let current = |secret: DescribeSecretOutput| {
            let public = secret.description().ok_or(CONFLICT)?;
            validate_public_key(public).map_err(|_| CONFLICT)?;
            if secret.deleted_date().is_some()
                || !secret
                    .version_ids_to_stages()
                    .and_then(|m| m.get(&id))
                    .is_some_and(|v| v.iter().any(|stage| stage == "AWSCURRENT"))
            {
                return Err(CONFLICT);
            }
            Ok(public.to_owned())
        };
        if let Some(secret) = self.metadata(p, &id).await? {
            return current(secret);
        }
        let (public, private) = tokio::task::spawn_blocking(key_pair)
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or(SECRET_ERROR)?;
        let tags = tags(p, &id)
            .into_iter()
            .map(|(key, value)| Tag::builder().key(key).value(value).build())
            .collect();
        let response = self
            .secrets
            .create_secret()
            .name(p.key_name())
            .description(&public)
            .kms_key_id(&p.cfg.shared.tenant_key_arn)
            .set_tags(Some(tags))
            .client_request_token(&id)
            .secret_string(private)
            .send()
            .await
            .map_err(|e| request_failure(p, "CreateSecret", e.code(), SECRET_ERROR))?;
        if response.version_id() != Some(&id) || response.name() != Some(p.key_name().as_str()) {
            return Err(CONFLICT);
        }
        let confirmed = self.metadata(p, &id).await?.ok_or(SECRET_ERROR)?;
        if confirmed.arn() != response.arn() || confirmed.description() != Some(public.as_str()) {
            return Err(CONFLICT);
        }
        current(confirmed)
    }

    pub async fn delete_key(&self, p: &Placement<'_>, owner: Uuid) -> Result<bool, Failure> {
        let Some(secret) = self.metadata(p, &owner.to_string()).await? else {
            return Ok(true);
        };
        if secret.deleted_date().is_none() {
            self.secrets
                .delete_secret()
                .secret_id(secret.arn().ok_or(CONFLICT)?)
                .recovery_window_in_days(7)
                .send()
                .await
                .map_err(|e| request_failure(p, "DeleteSecret", e.code(), SECRET_ERROR))?;
        }
        Ok(false)
    }

    pub async fn stage_empty(&self, p: &Placement<'_>, clear: bool) -> Result<bool, Failure> {
        let stage = &p.cfg.shared.stage;
        let prefix = format!("{}/", p.prefix());
        let account = stage.account();
        let page = self
            .s3
            .list_object_versions()
            .bucket(&stage.bucket)
            .prefix(&prefix)
            .expected_bucket_owner(account)
            .max_keys(1000)
            .send()
            .await
            .map_err(|e| request_failure(p, "ListObjectVersions", e.code(), STAGE_ERROR))?;
        if page.name() != Some(stage.bucket.as_str())
            || page.prefix() != Some(prefix.as_str())
            || page.is_truncated().is_none()
        {
            return Err(STAGE_ERROR);
        }
        let objects = page
            .versions()
            .iter()
            .map(|v| (v.key(), v.version_id()))
            .chain(
                page.delete_markers()
                    .iter()
                    .map(|m| (m.key(), m.version_id())),
            )
            .map(|(key, version)| scoped_object(&prefix, key, version))
            .collect::<Result<Vec<_>>>()
            .map_err(|_| Failure::Stop("unsafe_stage_object"))?;
        if objects.is_empty() {
            if page.is_truncated() == Some(true) {
                return Err(STAGE_ERROR);
            }
            return Ok(true);
        }
        if !clear {
            return Err(Failure::Stop("stage_not_empty"));
        }
        let batch = Delete::builder()
            .set_objects(Some(objects))
            .build()
            .or(Err(STAGE_ERROR))?;
        let response = self
            .s3
            .delete_objects()
            .bucket(&stage.bucket)
            .expected_bucket_owner(account)
            .delete(batch)
            .send()
            .await
            .map_err(|e| request_failure(p, "DeleteObjects", e.code(), STAGE_ERROR))?;
        if let Some(error) = response.errors().first() {
            return Err(request_failure(
                p,
                "DeleteObjects",
                error.code(),
                STAGE_ERROR,
            ));
        }
        Ok(false)
    }
}

fn scoped_object(
    prefix: &str,
    key: Option<&str>,
    version: Option<&str>,
) -> Result<ObjectIdentifier> {
    let key = key.context("key missing")?;
    let version = version
        .filter(|s| !s.is_empty())
        .context("version missing")?;
    ensure!(
        key.starts_with(prefix)
            && !key.contains('\\')
            && !key.split('/').any(|s| s == ".." || s == "."),
        "out of scope"
    );
    Ok(ObjectIdentifier::builder()
        .key(key)
        .version_id(version)
        .build()?)
}

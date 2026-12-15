//! Where tenant declarations live on disk: the config registry's per-tenant
//! fragments and the SQL registry's mirror

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use toml::Table;

use crate::control::ReloadTx;
use crate::tenant::{decls_from_rows, registry_ddl};

/// Fragment the config registry keeps for tenant `id`
pub fn tenant_fragment_path(config: &Path, id: &str) -> PathBuf {
    config
        .with_extension("d")
        .join(format!("60-tenant-{id}.toml"))
}

/// Mirror of the SQL registry
pub fn registry_mirror_path(config: &Path) -> PathBuf {
    config.with_extension("d").join("70-registry.toml")
}

/// Rewrite the registry mirror from the rows; returns whether it changed.
/// The daemon polls this, so rows edited straight in SQL also take effect.
/// `_tx` proves the reload lock is held: every mirror writer serializes on it
pub async fn mirror_registry(
    _tx: &ReloadTx<'_>,
    config: &Path,
    cli_base: &Table,
    schema: &str,
) -> Result<bool> {
    let root = crate::emitter_config::load_effective(config, cli_base.clone()).await?;
    let client = crate::control::pg_connect(&root, None).await?;
    client.batch_execute(&registry_ddl(schema)).await?;
    let s = crate::pg::quote_ident(schema);
    let rows = client
        .query(
            &format!("SELECT id, dbname, spec, state FROM {s}.tenant ORDER BY id"),
            &[],
        )
        .await
        .context("read tenant registry")?;
    let rows: Vec<(String, String, String, String)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    write_registry_mirror(config, cli_base, schema, &rows).await
}

async fn write_registry_mirror(
    config: &Path,
    cli_base: &Table,
    schema: &str,
    rows: &[(String, String, String, String)],
) -> Result<bool> {
    let decls = decls_from_rows(rows)?;
    let mut mirror = Table::new();
    for decl in &decls {
        crate::emitter_config::merge_tables(&mut mirror, decl.to_fragment());
    }
    let path = registry_mirror_path(config);
    let mut preview = cli_base.clone();
    let on_disk = crate::emitter_config::load_merged_with(config, Some((&path, &mirror))).await?;
    crate::emitter_config::merge_tables(&mut preview, on_disk);
    crate::tenant::check::validate(&preview)?;
    let text = format!(
        "# Mirror of {schema}.tenant, rewritten by walshadow; edit the table, not this file\n{}",
        toml::to_string(&mirror)?
    );
    if tokio::fs::read_to_string(&path).await.ok().as_deref() == Some(text.as_str()) {
        return Ok(false);
    }
    if let Some(dir) = path.parent() {
        tokio::fs::create_dir_all(dir).await?;
    }
    let tmp = path.with_extension("tmp");
    tokio::fs::write(&tmp, text).await?;
    tokio::fs::rename(&tmp, &path).await?;
    Ok(true)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn sf_spec(account_url: &str, token_file: &str, extra: &str) -> String {
        format!(
            r#"
[destination]
kind = "snowflake"
[snowflake]
account_url = "{account_url}"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "ACME_DB"
[snowflake.auth]
method = "oauth"
token_file = "{token_file}"
[snowflake.state]
directory = "/var/lib/walshadow/snowflake/acme"
max_bytes = 10737418240
[snowflake.stage]
bucket = "replication"
prefix = "acme/"
region = "us-east-1"
name = "ACME_DB.INTERNAL.LOAD_STAGE"
{extra}
"#
        )
    }

    #[tokio::test]
    async fn registry_mirror_rejects_foreign_host_and_keeps_last_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("walshadow.toml");
        let base = "[source]\nhost = 'pg'\ndbname = 'postgres'\n[tenants]\nregistry = 'sql'\n";
        tokio::fs::write(&cfg_path, base).await.unwrap();
        let cli_base = Table::new();

        let bad_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec("https://evil.example.com", "/run/secrets/snowflake", ""),
            "active".into(),
        )];
        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &bad_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
        assert!(!registry_mirror_path(&cfg_path).exists());

        let good_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acme-test.snowflakecomputing.com",
                "/run/secrets/snowflake",
                "",
            ),
            "active".into(),
        )];
        assert!(
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &good_rows)
                .await
                .unwrap()
        );
        assert!(
            !write_registry_mirror(&cfg_path, &cli_base, "walshadow", &good_rows)
                .await
                .unwrap()
        );
        let saved = tokio::fs::read_to_string(registry_mirror_path(&cfg_path))
            .await
            .unwrap();

        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &bad_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
        assert_eq!(
            tokio::fs::read_to_string(registry_mirror_path(&cfg_path))
                .await
                .unwrap(),
            saved
        );

        let policy_smuggle = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acct.snowflake-proxy.example.internal",
                "/run/secrets/snowflake",
                "[snowflake_policy]\nallowed_host_suffixes = ['snowflake-proxy.example.internal']\n",
            ),
            "active".into(),
        )];
        assert!(
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &policy_smuggle)
                .await
                .is_err()
        );
        assert_eq!(
            tokio::fs::read_to_string(registry_mirror_path(&cfg_path))
                .await
                .unwrap(),
            saved
        );
    }

    #[tokio::test]
    async fn registry_mirror_reads_fresh_policy_and_enforces_credential_dir() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = dir.path().join("secrets");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&secrets).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let good_tok = secrets.join("acme.tok");
        let bad_tok = outside.join("other.tok");
        let traversal = secrets.join("..").join("outside").join("other.tok");
        std::fs::write(&good_tok, "tok\n").unwrap();
        std::fs::write(&bad_tok, "SECRET_DO_NOT_LEAK\n").unwrap();

        let cfg_path = dir.path().join("walshadow.toml");
        let cli_base: Table =
            toml::from_str("[source]\nhost = 'pg'\ndbname = 'postgres'\n").unwrap();
        let with_suffix = format!(
            "[tenants]\nregistry = 'sql'\n\
             [snowflake_policy]\n\
             allowed_host_suffixes = ['snowflake-proxy.example.internal']\n\
             credential_dir = {:?}\n",
            secrets.to_str().unwrap()
        );
        tokio::fs::write(&cfg_path, &with_suffix).await.unwrap();

        let escaped_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acct.snowflake-proxy.example.internal",
                traversal.to_str().unwrap(),
                "",
            ),
            "active".into(),
        )];
        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &escaped_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains(&traversal.display().to_string()), "{err}");
        assert!(!err.contains("SECRET_DO_NOT_LEAK"), "{err}");
        assert!(!registry_mirror_path(&cfg_path).exists());

        let valid_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acct.snowflake-proxy.example.internal",
                good_tok.to_str().unwrap(),
                "",
            ),
            "active".into(),
        )];
        assert!(
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &valid_rows)
                .await
                .unwrap()
        );

        let without_suffix = format!(
            "[tenants]\nregistry = 'sql'\n\
             [snowflake_policy]\n\
             credential_dir = {:?}\n",
            secrets.to_str().unwrap()
        );
        tokio::fs::write(&cfg_path, &without_suffix).await.unwrap();
        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &valid_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(
            err.contains("acct.snowflake-proxy.example.internal"),
            "{err}"
        );
    }
}

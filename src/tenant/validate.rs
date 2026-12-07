use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use clap::Parser;
use toml::Table;

#[derive(Debug, Parser)]
#[command(
    name = "walshadow-stream validate",
    version = crate::VERSION,
    about = "Validate merged config, fragments and tenant declarations without connecting"
)]
pub struct Cli {
    #[arg(
        long = "config",
        visible_alias = "ch-config",
        env = "WALSHADOW_CH_CONFIG",
        value_name = "PATH"
    )]
    pub config: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationError {
    pub file: PathBuf,
    pub key: Option<String>,
    pub message: String,
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.key {
            Some(key) => write!(f, "{}: {key}: {}", self.file.display(), self.message),
            None => write!(f, "{}: {}", self.file.display(), self.message),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValidationReport {
    pub errors: Vec<ValidationError>,
    pub notes: Vec<String>,
}

impl ValidationReport {
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

struct KeySources {
    root: PathBuf,
    files: BTreeMap<Vec<String>, PathBuf>,
}

impl KeySources {
    fn record(&mut self, table: &Table, prefix: &mut Vec<String>, file: &Path) {
        for (k, v) in table {
            prefix.push(k.clone());
            self.files.insert(prefix.clone(), file.to_path_buf());
            if let toml::Value::Table(sub) = v {
                self.record(sub, prefix, file);
            }
            prefix.pop();
        }
    }

    fn file_for(&self, key: &str) -> PathBuf {
        let parts: Vec<String> = key.split('.').map(str::to_owned).collect();
        for len in (1..=parts.len()).rev() {
            if let Some(file) = self.files.get(&parts[..len]) {
                return file.clone();
            }
        }
        self.root.clone()
    }

    fn error(&self, key: Option<String>, message: String) -> ValidationError {
        let file = key
            .as_deref()
            .map_or_else(|| self.root.clone(), |k| self.file_for(k));
        ValidationError { file, key, message }
    }
}

fn load_error(fallback: &Path, raw: &str) -> ValidationError {
    let rest = raw.strip_prefix("config: ").unwrap_or(raw);
    if let Some((verb, after)) = rest
        .strip_prefix("parse ")
        .map(|s| ("parse", s))
        .or_else(|| rest.strip_prefix("read ").map(|s| ("read", s)))
        && let Some((file, msg)) = after.split_once(": ")
    {
        return ValidationError {
            file: PathBuf::from(file),
            key: None,
            message: format!("{verb}: {msg}"),
        };
    }
    ValidationError {
        file: fallback.to_path_buf(),
        key: None,
        message: rest.to_owned(),
    }
}

async fn collect_sources(path: &Path) -> (KeySources, Vec<PathBuf>) {
    let mut files = vec![path.to_path_buf()];
    let dir = path.with_extension("d");
    if let Ok(mut rd) = tokio::fs::read_dir(&dir).await {
        let mut frags = Vec::new();
        while let Ok(Some(ent)) = rd.next_entry().await {
            let p = ent.path();
            if p.extension().and_then(|e| e.to_str()) == Some("toml") {
                frags.push(p);
            }
        }
        frags.sort();
        files.extend(frags);
    }
    let mut sources = KeySources {
        root: path.to_path_buf(),
        files: BTreeMap::new(),
    };
    let mut prefix = Vec::new();
    for file in &files {
        if let Ok(text) = tokio::fs::read_to_string(file).await
            && let Ok(table) = toml::from_str::<Table>(&text)
        {
            sources.record(&table, &mut prefix, file);
        }
    }
    (sources, files)
}

pub async fn validate_config(path: &Path) -> ValidationReport {
    if let Err(e) = tokio::fs::metadata(path).await {
        return ValidationReport {
            errors: vec![ValidationError {
                file: path.to_path_buf(),
                key: None,
                message: format!("read: {e}"),
            }],
            notes: Vec::new(),
        };
    }
    let merged = match crate::emitter_config::load_merged(path).await {
        Ok(merged) => merged,
        Err(e) => {
            return ValidationReport {
                errors: vec![load_error(path, &e.to_string())],
                notes: Vec::new(),
            };
        }
    };
    let (sources, loaded_files) = collect_sources(path).await;
    validate_merged(&merged, &sources, &loaded_files, path)
}

fn validate_merged(
    merged: &Table,
    sources: &KeySources,
    loaded_files: &[PathBuf],
    config_path: &Path,
) -> ValidationReport {
    let mut errors = Vec::new();
    let mut notes = Vec::new();

    if let Err(e) = crate::tenant::reject_database_sections(merged) {
        errors.push(sources.error(Some("database".into()), e.to_string()));
    }

    if !merged.contains_key("tenants") && !merged.contains_key("tenant") {
        for (key, msg) in crate::tenant::check::destination_errors(merged, false) {
            errors.push(sources.error(key, msg));
        }
        return ValidationReport { errors, notes };
    }

    for section in crate::tenant::TENANT_SECTIONS {
        if merged.contains_key(*section) {
            errors.push(sources.error(
                Some((*section).into()),
                format!(
                    "[{section}] belongs inside a [tenant.<id>] table once tenants are configured"
                ),
            ));
        }
    }

    let header = match crate::tenant::parse_tenants_header(merged) {
        Ok(h) => {
            if let crate::tenant::Registry::Sql { schema, .. } = &h.registry {
                let mirror = crate::tenant::ctl::registry_mirror_path(config_path);
                let note = if loaded_files.iter().any(|f| f == &mirror) {
                    format!(
                        "tenants.registry = \"sql\": validated mirrored {}; live rows in \
                         {schema}.tenant were not checked without a database connection",
                        mirror.display()
                    )
                } else {
                    format!(
                        "tenants.registry = \"sql\": no mirrored {} present; live rows in \
                         {schema}.tenant were not checked without a database connection",
                        mirror.display()
                    )
                };
                notes.push(note);
            }
            Some(h)
        }
        Err((key, e)) => {
            errors.push(sources.error(Some(key), format!("{e:#}")));
            None
        }
    };

    let mut cluster = merged.clone();
    cluster.remove("tenant");
    cluster.remove("tenants");
    cluster.remove("database");
    for section in crate::tenant::TENANT_SECTIONS {
        cluster.remove(*section);
    }
    let cluster_ok = match crate::emitter_config::EmitterConfig::from_table(&cluster) {
        Ok(_) => true,
        Err(e) => {
            let msg = e.to_string();
            let key = crate::tenant::check::emitter_error_key(&msg);
            errors.push(sources.error(key, msg));
            false
        }
    };

    let base_for_tenants = if cluster_ok { cluster } else { Table::new() };
    let mut valid_decls = Vec::new();
    let mut declared_count = 0usize;
    if let Some(tenants_val) = merged.get("tenant") {
        if let Some(tenants) = tenants_val.as_table() {
            declared_count = tenants.len();
            for (id, val) in tenants {
                let Some(body) = val.as_table() else {
                    errors.push(sources.error(
                        Some(format!("tenant.{id}")),
                        format!("[tenant.{id}] must be a table"),
                    ));
                    continue;
                };
                match crate::tenant::TenantDecl::parse_keyed(id, body) {
                    Ok(decl) => {
                        let eff = decl.effective_table(&base_for_tenants);
                        for (subkey, msg) in crate::tenant::check::destination_errors(&eff, true) {
                            let key = subkey.map_or_else(
                                || format!("tenant.{id}"),
                                |k| format!("tenant.{id}.{k}"),
                            );
                            errors.push(sources.error(Some(key), msg));
                        }
                        valid_decls.push(decl);
                    }
                    Err((key, e)) => {
                        errors.push(sources.error(Some(key), format!("{e:#}")));
                    }
                }
            }
        } else {
            errors.push(sources.error(
                Some("tenant".into()),
                "[tenant] must hold [tenant.<id>] tables".into(),
            ));
        }
    }

    let capacity = header.as_ref().map_or(usize::MAX, |h| h.capacity);
    for (key, msg) in crate::tenant::check_decls(&valid_decls, declared_count, capacity) {
        errors.push(sources.error(Some(key), msg));
    }
    for (key, msg) in
        crate::tenant::check::distinct_destination_errors(&base_for_tenants, &valid_decls)
    {
        errors.push(sources.error(Some(key), msg));
    }

    ValidationReport { errors, notes }
}

pub async fn run(path: &Path, out: &mut dyn Write, err: &mut dyn Write) -> bool {
    let report = validate_config(path).await;
    for note in &report.notes {
        let _ = writeln!(out, "note: {note}");
    }
    for error in &report.errors {
        let _ = writeln!(err, "{error}");
    }
    report.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snowflake_body(database: &str, state_dir: &str, prefix: &str, extra: &str) -> String {
        format!(
            r#"
[destination]
kind = "snowflake"
[snowflake]
account_url = "https://acme-test.snowflakecomputing.com/"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "{database}"
[snowflake.auth]
method = "oauth"
token_file = "/run/secrets/snowflake"
[snowflake.state]
directory = "{state_dir}"
max_bytes = 10737418240
[snowflake.stage]
bucket = "replication"
prefix = "{prefix}"
region = "us-east-1"
name = "{database}.WALSHADOW_INTERNAL.LOAD_STAGE"
{extra}
"#
        )
    }

    fn snowflake_tenant(id: &str, database: &str, extra: &str) -> String {
        format!(
            r#"
[tenant.{id}]
dbname = "{id}_db"
[tenant.{id}.destination]
kind = "snowflake"
[tenant.{id}.snowflake]
account_url = "https://acme-test.snowflakecomputing.com/"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "{database}"
[tenant.{id}.snowflake.auth]
method = "jwt"
account = "ORG-ACCT"
private_key_file = "/run/secrets/{id}.p8"
public_key_fingerprint = "SHA256:AAAA"
[tenant.{id}.snowflake.state]
directory = "/var/lib/walshadow/snowflake/{id}"
max_bytes = 10737418240
[tenant.{id}.snowflake.stage]
bucket = "replication"
prefix = "{id}"
region = "us-east-1"
name = "{database}.WALSHADOW_INTERNAL.LOAD_STAGE"
{extra}
"#
        )
    }

    #[test]
    fn cli_accepts_config_and_ch_config_alias() {
        let a =
            Cli::try_parse_from(["walshadow-stream validate", "--config", "/etc/ws.toml"]).unwrap();
        assert_eq!(a.config, PathBuf::from("/etc/ws.toml"));
        let b = Cli::try_parse_from(["walshadow-stream validate", "--ch-config", "/etc/ch.toml"])
            .unwrap();
        assert_eq!(b.config, PathBuf::from("/etc/ch.toml"));
    }

    #[tokio::test]
    async fn every_example_config_under_config_dir_validates() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("config");
        let mut entries = tokio::fs::read_dir(&dir).await.unwrap();
        let mut checked = 0usize;
        while let Some(ent) = entries.next_entry().await.unwrap() {
            let path = ent.path();
            if path.extension().and_then(|e| e.to_str()) != Some("toml") {
                continue;
            }
            let report = validate_config(&path).await;
            assert!(
                report.is_ok(),
                "{} failed validation: {:?}",
                path.display(),
                report.errors
            );
            checked += 1;
        }
        assert!(checked > 0, "expected at least one config/*.toml example");
    }

    #[tokio::test]
    async fn missing_unreadable_and_malformed_files_report_file_path() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.toml");
        let report = validate_config(&missing).await;
        assert!(!report.is_ok());
        assert_eq!(report.errors[0].file, missing);
        assert!(report.errors[0].key.is_none());
        assert!(report.errors[0].to_string().contains("missing.toml"));

        let base = dir.path().join("walshadow.toml");
        tokio::fs::create_dir(&base).await.unwrap();
        let report = validate_config(&base).await;
        assert_eq!(report.errors[0].file, base);
        assert!(report.errors[0].message.starts_with("read: "));
        tokio::fs::remove_dir(&base).await.unwrap();

        tokio::fs::write(&base, "[source]\nhost = \"pg\"\n")
            .await
            .unwrap();
        let confd = dir.path().join("walshadow.d");
        tokio::fs::create_dir(&confd).await.unwrap();
        tokio::fs::write(confd.join("README"), "ignored non-toml")
            .await
            .unwrap();
        let bad_frag = confd.join("10-broken.toml");
        tokio::fs::write(&bad_frag, "[source\n").await.unwrap();
        let report = validate_config(&base).await;
        assert_eq!(report.errors.len(), 1);
        assert_eq!(report.errors[0].file, bad_frag);
        assert!(report.errors[0].message.starts_with("parse: "));

        let fallback = load_error(&base, "unexpected error");
        assert_eq!(fallback.file, base);
        assert_eq!(fallback.message, "unexpected error");
    }

    #[tokio::test]
    async fn broken_fragment_names_file_and_key_in_single_database_layout() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("walshadow.toml");
        let confd = dir.path().join("walshadow.d");
        tokio::fs::create_dir(&confd).await.unwrap();
        tokio::fs::write(
            &base,
            format!(
                "[source]\nhost = \"pg\"\ndbname = \"app\"\n{}",
                snowflake_body("REPLICA", "/var/lib/ws/sf", "app", "")
            ),
        )
        .await
        .unwrap();
        tokio::fs::write(confd.join("README.txt"), "not toml")
            .await
            .unwrap();
        assert!(validate_config(&base).await.is_ok());

        let bad_source = confd.join("10-source.toml");
        tokio::fs::write(&bad_source, "[source]\nsslmode = \"bogus\"\n")
            .await
            .unwrap();
        let bad_sf = confd.join("20-sf.toml");
        tokio::fs::write(&bad_sf, "[snowflake]\naccount_url = \"http://insecure\"\n")
            .await
            .unwrap();
        let bad_db = confd.join("30-db.toml");
        tokio::fs::write(
            &bad_db,
            "[database.other.table.public.t]\nreplicate = true\n",
        )
        .await
        .unwrap();

        let report = validate_config(&base).await;
        assert_eq!(report.errors.len(), 3, "{:?}", report.errors);
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == bad_db && e.key.as_deref() == Some("database") })
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == bad_sf && e.key.as_deref() == Some("snowflake.account_url") })
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == bad_source && e.key.as_deref() == Some("source.sslmode") })
        );
    }

    #[tokio::test]
    async fn multi_tenant_validates_every_bad_tenant_independently_with_file_and_key() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("walshadow.toml");
        let confd = dir.path().join("walshadow.d");
        tokio::fs::create_dir(&confd).await.unwrap();
        tokio::fs::write(
            &base,
            "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\ncapacity = 2\n",
        )
        .await
        .unwrap();

        let frag_a = confd.join("60-tenant-a.toml");
        tokio::fs::write(
            &frag_a,
            snowflake_tenant("a", "A_DB", "")
                .replace("https://acme-test.snowflakecomputing.com/", "not-a-url"),
        )
        .await
        .unwrap();
        let frag_b = confd.join("60-tenant-b.toml");
        tokio::fs::write(&frag_b, "[tenant.b]\n").await.unwrap();
        let frag_c = confd.join("60-tenant-c.toml");
        tokio::fs::write(
            &frag_c,
            "[tenant.c]\ndbname = \"c_db\"\n[tenant.c.ch]\nhost = \"ch\"\nport = \"bad\"\n",
        )
        .await
        .unwrap();
        let frag_d = confd.join("60-tenant-d.toml");
        tokio::fs::write(&frag_d, "tenant.d = 123\n").await.unwrap();

        let report = validate_config(&base).await;
        assert!(
            report.errors.iter().any(|e| {
                e.file == frag_a && e.key.as_deref() == Some("tenant.a.snowflake.account_url")
            }),
            "{:?}",
            report.errors
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == frag_b && e.key.as_deref() == Some("tenant.b.dbname") }),
            "{:?}",
            report.errors
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == frag_c && e.key.as_deref() == Some("tenant.c.ch.port") }),
            "{:?}",
            report.errors
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == frag_d && e.key.as_deref() == Some("tenant.d") }),
            "{:?}",
            report.errors
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == base && e.key.as_deref() == Some("tenants.capacity") }),
            "{:?}",
            report.errors
        );
    }

    #[tokio::test]
    async fn tenant_override_fragment_cross_tenant_collisions_and_cluster_errors() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("walshadow.toml");
        let confd = dir.path().join("walshadow.d");
        tokio::fs::create_dir(&confd).await.unwrap();
        tokio::fs::write(
            &base,
            "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\ncapacity = 10\n",
        )
        .await
        .unwrap();

        let frag_a = confd.join("60-tenant-a.toml");
        tokio::fs::write(&frag_a, snowflake_tenant("a", "SHARED", ""))
            .await
            .unwrap();
        let frag_b = confd.join("60-tenant-b.toml");
        tokio::fs::write(
            &frag_b,
            snowflake_tenant("b", "SHARED", "")
                .replace("dbname = \"b_db\"", "dbname = \"a_db\"")
                .replace(
                    "directory = \"/var/lib/walshadow/snowflake/b\"",
                    "directory = \"/var/lib/walshadow/snowflake/a\"",
                ),
        )
        .await
        .unwrap();
        let frag_c = confd.join("60-tenant-c.toml");
        tokio::fs::write(
            &frag_c,
            "[tenant.c]\ndbname = \"c_db\"\n[tenant.c.ch]\nhost = \"ch\"\ndatabase = \"shared\"\n",
        )
        .await
        .unwrap();
        let frag_d = confd.join("60-tenant-d.toml");
        tokio::fs::write(
            &frag_d,
            "[tenant.d]\ndbname = \"d_db\"\n[tenant.d.ch]\nhost = \"ch\"\ndatabase = \"shared\"\n",
        )
        .await
        .unwrap();

        let report = validate_config(&base).await;
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == frag_b && e.key.as_deref() == Some("tenant.b.dbname") })
        );
        assert!(report.errors.iter().any(|e| {
            e.file == frag_b && e.key.as_deref() == Some("tenant.b.snowflake.database")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file == frag_b && e.key.as_deref() == Some("tenant.b.snowflake.state.directory")
        }));
        assert!(
            report
                .errors
                .iter()
                .any(|e| { e.file == frag_d && e.key.as_deref() == Some("tenant.d.ch") })
        );

        let base2 = dir.path().join("bad-cluster.toml");
        tokio::fs::write(
            &base2,
            "tenant = 42\n[source]\nsslmode = \"bogus\"\n[ch]\nhost = \"h\"\n\
             [tenants]\nregistry = \"etcd\"\n",
        )
        .await
        .unwrap();
        let report2 = validate_config(&base2).await;
        assert!(
            report2
                .errors
                .iter()
                .any(|e| e.key.as_deref() == Some("ch"))
        );
        assert!(
            report2
                .errors
                .iter()
                .any(|e| e.key.as_deref() == Some("tenants.registry"))
        );
        assert!(
            report2
                .errors
                .iter()
                .any(|e| e.key.as_deref() == Some("source.sslmode"))
        );
        assert!(
            report2
                .errors
                .iter()
                .any(|e| e.key.as_deref() == Some("tenant"))
        );

        let base3 = dir.path().join("bad-cluster-with-tenant.toml");
        tokio::fs::write(
            &base3,
            format!(
                "[source]\nsslmode = \"bogus\"\n[tenants]\n{}",
                snowflake_tenant("a", "A_DB", "")
            ),
        )
        .await
        .unwrap();
        let report3 = validate_config(&base3).await;
        assert_eq!(report3.errors.len(), 1, "{:?}", report3.errors);
        assert_eq!(report3.errors[0].key.as_deref(), Some("source.sslmode"));

        let base4 = dir.path().join("override-tenant.toml");
        let confd4 = dir.path().join("override-tenant.d");
        tokio::fs::create_dir(&confd4).await.unwrap();
        tokio::fs::write(
            &base4,
            "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\n",
        )
        .await
        .unwrap();
        tokio::fs::write(
            confd4.join("60-tenant-acme.toml"),
            snowflake_tenant("acme", "ACME_DB", ""),
        )
        .await
        .unwrap();
        let override_frag = confd4.join("70-override.toml");
        tokio::fs::write(
            &override_frag,
            "[tenant.acme.snowflake]\naccount_url = \"http://bad.example.com\"\n",
        )
        .await
        .unwrap();
        let report4 = validate_config(&base4).await;
        assert_eq!(report4.errors.len(), 1, "{:?}", report4.errors);
        assert_eq!(report4.errors[0].file, override_frag);
        assert_eq!(
            report4.errors[0].key.as_deref(),
            Some("tenant.acme.snowflake.account_url")
        );
    }

    #[tokio::test]
    async fn sql_registry_notes_mirror_presence_and_validates_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("walshadow.toml");
        tokio::fs::write(
            &base,
            "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n\
             [tenants]\nregistry = \"sql\"\nregistry_schema = \"ws\"\n",
        )
        .await
        .unwrap();

        let mut out = Vec::new();
        let mut err = Vec::new();
        assert!(run(&base, &mut out, &mut err).await);
        let stdout = String::from_utf8(out).unwrap();
        assert!(stdout.contains("no mirrored"), "{stdout}");
        assert!(stdout.contains("ws.tenant"), "{stdout}");
        assert!(err.is_empty());

        let mirror = crate::tenant::ctl::registry_mirror_path(&base);
        tokio::fs::create_dir_all(mirror.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&mirror, snowflake_tenant("acme", "ACME_DB", ""))
            .await
            .unwrap();
        let mut out = Vec::new();
        let mut err = Vec::new();
        assert!(run(&base, &mut out, &mut err).await);
        let stdout = String::from_utf8(out).unwrap();
        assert!(stdout.contains("validated mirrored"), "{stdout}");
        assert!(stdout.contains("70-registry.toml"), "{stdout}");
        assert!(err.is_empty());

        tokio::fs::write(
            &mirror,
            snowflake_tenant("acme", "ACME_DB", "")
                .replace("database = \"ACME_DB\"", "database = \"ACME-BAD\""),
        )
        .await
        .unwrap();
        let mut out = Vec::new();
        let mut err = Vec::new();
        assert!(!run(&base, &mut out, &mut err).await);
        let stderr = String::from_utf8(err).unwrap();
        assert!(stderr.contains("70-registry.toml"), "{stderr}");
        assert!(
            stderr.contains("tenant.acme.snowflake.database"),
            "{stderr}"
        );
    }

    #[tokio::test]
    async fn keyed_validation_covers_snowflake_tenant_and_emitter_error_keys() {
        let dir = tempfile::tempdir().unwrap();
        let check_one = |name: &str, body: String| {
            let p = dir.path().join(name);
            async move {
                tokio::fs::write(&p, body).await.unwrap();
                validate_config(&p).await
            }
        };

        let cases: Vec<(&str, String, Option<&str>)> = vec![
            (
                "dest-bad.toml",
                "[destination]\nkind = \"s3\"\n".into(),
                Some("destination.kind"),
            ),
            (
                "dest-nontable.toml",
                "destination = 1\n".into(),
                Some("destination"),
            ),
            (
                "sf-without-dest.toml",
                "[snowflake]\naccount_url = \"https://a.snowflakecomputing.com\"\n".into(),
                Some("snowflake"),
            ),
            (
                "sf-and-ch.toml",
                "[destination]\nkind = \"snowflake\"\n[ch]\nhost = \"h\"\n".into(),
                Some("ch"),
            ),
            (
                "sf-missing-section.toml",
                "[destination]\nkind = \"snowflake\"\n".into(),
                Some("destination.kind"),
            ),
            (
                "sf-missing-field.toml",
                "[destination]\nkind = \"snowflake\"\n[snowflake]\naccount_url = \"https://a\"\n"
                    .into(),
                Some("snowflake.user"),
            ),
            (
                "sf-unknown-nested.toml",
                snowflake_body("DB", "/s", "p", "")
                    .replace("token_file = \"/run/secrets/snowflake\"", "token_file = \"/run/secrets/snowflake\"\nbogus = 1"),
                Some("snowflake.auth.bogus"),
            ),
            (
                "sf-nontable.toml",
                "snowflake = 1\n[destination]\nkind = \"snowflake\"\n".into(),
                Some("snowflake"),
            ),
            (
                "sf-empty-user.toml",
                snowflake_body("DB", "/s", "p", "").replace("user = \"REPLICATOR\"", "user = \"\""),
                Some("snowflake.user"),
            ),
            (
                "sf-empty-state-dir.toml",
                snowflake_body("DB", "", "p", ""),
                Some("snowflake.state.directory"),
            ),
            (
                "sf-zero-state-max.toml",
                snowflake_body("DB", "/s", "p", "").replace("max_bytes = 10737418240", "max_bytes = 0"),
                Some("snowflake.state.max_bytes"),
            ),
            (
                "sf-channels.toml",
                snowflake_body("DB", "/s", "p", "").replace("database = \"DB\"", "database = \"DB\"\nchannels_per_table = 0"),
                Some("snowflake.channels_per_table"),
            ),
            (
                "sf-meta-conc.toml",
                snowflake_body("DB", "/s", "p", "").replace("database = \"DB\"", "database = \"DB\"\nmetadata_concurrency = 0"),
                Some("snowflake.metadata_concurrency"),
            ),
            (
                "sf-merge-conc.toml",
                snowflake_body("DB", "/s", "p", "").replace("database = \"DB\"", "database = \"DB\"\nmerge_concurrency = 0"),
                Some("snowflake.merge_concurrency"),
            ),
            (
                "sf-timeout.toml",
                snowflake_body("DB", "/s", "p", "").replace("database = \"DB\"", "database = \"DB\"\nstatement_timeout_secs = 10"),
                Some("snowflake.statement_timeout_secs"),
            ),
            (
                "sf-zero-budget.toml",
                snowflake_body("DB", "/s", "p", "").replace("database = \"DB\"", "database = \"DB\"\nbatch_rows = 0"),
                Some("snowflake.batch_rows"),
            ),
            (
                "sf-empty-bucket.toml",
                snowflake_body("DB", "/s", "p", "").replace("bucket = \"replication\"", "bucket = \"\""),
                Some("snowflake.stage.bucket"),
            ),
            (
                "sf-bad-stage-ident.toml",
                snowflake_body("DB", "/s", "p", "").replace("DB.WALSHADOW_INTERNAL.LOAD_STAGE", "ONLY_ONE"),
                Some("snowflake.stage.name"),
            ),
            (
                "sf-bad-prefix.toml",
                snowflake_body("DB", "/s", "/bad", ""),
                Some("snowflake.stage.prefix"),
            ),
            (
                "sf-empty-prefix.toml",
                snowflake_body("DB", "/s", "", ""),
                Some("snowflake.stage.prefix"),
            ),
            (
                "sf-bad-schema-map.toml",
                snowflake_body("DB", "/s", "p", "[snowflake.schema_mapping]\npublic = \"WALSHADOW_INTERNAL\"\n"),
                Some("snowflake.schema_mapping"),
            ),
            (
                "sf-bad-oauth.toml",
                snowflake_body("DB", "/s", "p", "").replace("token_file = \"/run/secrets/snowflake\"", "token_file = \"\""),
                Some("snowflake.auth.token_file"),
            ),
            (
                "sf-bad-jwt.toml",
                snowflake_body("DB", "/s", "p", "")
                    .replace("method = \"oauth\"\ntoken_file = \"/run/secrets/snowflake\"", "method = \"jwt\"\naccount = \"A\"\nprivate_key_file = \"/k\"\npublic_key_fingerprint = \"bad\""),
                Some("snowflake.auth"),
            ),
            (
                "sf-routing-cols.toml",
                snowflake_body(
                    "DB",
                    "/s",
                    "p",
                    "[table.public.t]\ncolumns = [{ attnum = 1, target = \"id\", type = \"Int32\" }]\n",
                ),
                Some("table"),
            ),
            (
                "sf-routing-route.toml",
                snowflake_body("DB", "/s", "p", "[table.public.t]\nroute = \"self\"\n"),
                Some("table.public.t.route"),
            ),
            (
                "sf-routing-tee.toml",
                snowflake_body("DB", "/s", "p", "[table.public.t]\ntee = [{ table = \"t2\" }]\n"),
                Some("table.public.t.tee"),
            ),
            (
                "sf-routing-toast.toml",
                snowflake_body("DB", "/s", "p", "[toast]\nmode = \"local\"\n"),
                Some("toast.mode"),
            ),
            (
                "emitter-backtick.toml",
                "[toast]\nmode = \"disabled\"\nnew_mode = \"local\"\n".into(),
                Some("toast.new_mode"),
            ),
            (
                "emitter-bracket.toml",
                "[backup]\nregion = \"us-east-1\"\n".into(),
                Some("backup"),
            ),
            (
                "emitter-colon.toml",
                "[system_columns]\nlsn = \"\"\n".into(),
                Some("system_columns.lsn"),
            ),
            (
                "emitter-none.toml",
                "[ch]\nhost = \"h\"\n[table.public.t]\ntarget_instance = \"missing\"\n".into(),
                None,
            ),
            (
                "tenants-unknown-field.toml",
                "[tenants]\ncapcity = 1\n".into(),
                Some("tenants.capcity"),
            ),
            (
                "tenants-nontable.toml",
                "tenants = 1\n".into(),
                Some("tenants"),
            ),
            (
                "tenant-decl-bad-id.toml",
                "[tenant.BAD]\ndbname = \"x\"\n".into(),
                Some("tenant.BAD"),
            ),
            (
                "tenant-decl-default.toml",
                "[tenant.default]\ndbname = \"x\"\n".into(),
                Some("tenant.default"),
            ),
            (
                "tenant-decl-long-db.toml",
                format!("[tenant.a]\ndbname = \"{}\"\n", "x".repeat(64)),
                Some("tenant.a.dbname"),
            ),
            (
                "tenant-decl-state.toml",
                "[tenant.a]\ndbname = \"x\"\nstate = \"paused\"\n".into(),
                Some("tenant.a.state"),
            ),
            (
                "tenant-decl-lag.toml",
                "[tenant.a]\ndbname = \"x\"\nmax_lag_bytes = 0\n".into(),
                Some("tenant.a.max_lag_bytes"),
            ),
            (
                "tenant-decl-load-val.toml",
                "[tenant.a]\ndbname = \"x\"\ninitial_load = \"bad\"\n".into(),
                Some("tenant.a.initial_load"),
            ),
            (
                "tenant-decl-load-type.toml",
                "[tenant.a]\ndbname = \"x\"\ninitial_load = 5\n".into(),
                Some("tenant.a.initial_load"),
            ),
            (
                "tenant-decl-unknown.toml",
                "[tenant.a]\ndbname = \"x\"\nfoo = 1\n".into(),
                Some("tenant.a.foo"),
            ),
            (
                "tenant-local-toast.toml",
                "[tenants]\n[tenant.a]\ndbname = \"a\"\n[tenant.a.ch]\nhost = \"h\"\n\
                 [tenant.a.toast]\nmode = \"local\"\n"
                    .into(),
                Some("tenant.a.toast.mode"),
            ),
            (
                "tenant-emitter-none-key.toml",
                "[tenants]\n[tenant.a]\ndbname = \"a\"\n[tenant.a.ch]\nhost = \"h\"\n\
                 [tenant.a.table.public.t]\ntarget_instance = \"missing\"\n"
                    .into(),
                Some("tenant.a"),
            ),
        ];

        for (name, body, expected_key) in cases {
            let report = check_one(name, body).await;
            assert!(!report.is_ok(), "{name} should fail");
            assert_eq!(
                report.errors[0].key.as_deref(),
                expected_key,
                "{name}: {:?}",
                report.errors
            );
        }

        let mut cfg = crate::emitter_config::EmitterConfig::default();
        cfg.instances.insert(
            "alt".into(),
            crate::emitter_config::InstanceConfig::default(),
        );
        let (k, _) = crate::snowflake::config::check_snowflake_routing_keyed(&cfg).unwrap_err();
        assert_eq!(k, "ch.instances");
        cfg.instances.clear();
        cfg.table_entries.push((
            crate::schema::RelName::new("public", "orders"),
            crate::runtime_config::MatchKind::Exact,
            crate::table_rules::TableRule {
                target_instance: Some("alt".into()),
                ..Default::default()
            },
        ));
        let (k, _) = crate::snowflake::config::check_snowflake_routing_keyed(&cfg).unwrap_err();
        assert_eq!(k, "table.public.orders.target_instance");

        let over_default_cap = (0..65)
            .map(|i| format!("[tenant.t{i}]\ndbname = \"db_{i}\"\n"))
            .collect::<String>();
        let cap_report = check_one("over-default-cap.toml", over_default_cap).await;
        assert_eq!(cap_report.errors.len(), 1);
        assert_eq!(
            cap_report.errors[0].key.as_deref(),
            Some("tenants.capacity")
        );
        assert_eq!(
            cap_report.errors[0].file,
            dir.path().join("over-default-cap.toml")
        );
    }
}

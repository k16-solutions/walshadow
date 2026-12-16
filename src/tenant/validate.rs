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
    pub file: Option<PathBuf>,
    pub key: Option<String>,
    pub message: String,
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (&self.file, &self.key) {
            (Some(file), Some(key)) => write!(f, "{}: {key}: {}", file.display(), self.message),
            (Some(file), None) => write!(f, "{}: {}", file.display(), self.message),
            (None, Some(key)) => write!(f, "{key}: {}", self.message),
            (None, None) => f.write_str(&self.message),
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

struct SourceEntry {
    file: PathBuf,
    is_table: bool,
}

fn strip_indices(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut rest = key;
    while let Some(open) = rest.find('[') {
        let Some(close) = rest[open..].find(']') else {
            break;
        };
        out.push_str(&rest[..open]);
        rest = &rest[open + close + 1..];
    }
    out.push_str(rest);
    out
}

#[derive(Default)]
struct KeySources {
    files: BTreeMap<Vec<String>, SourceEntry>,
}

impl KeySources {
    fn record(&mut self, table: &Table, prefix: &mut Vec<String>, file: &Path) {
        for (k, v) in table {
            prefix.push(k.clone());
            if let toml::Value::Table(sub) = v {
                if !self.files.get(prefix).is_some_and(|e| e.is_table) {
                    self.files.insert(
                        prefix.clone(),
                        SourceEntry {
                            file: file.to_path_buf(),
                            is_table: true,
                        },
                    );
                }
                self.record(sub, prefix, file);
            } else {
                self.files
                    .retain(|key, _| !(key.len() > prefix.len() && key.starts_with(prefix)));
                self.files.insert(
                    prefix.clone(),
                    SourceEntry {
                        file: file.to_path_buf(),
                        is_table: false,
                    },
                );
            }
            prefix.pop();
        }
    }

    fn file_for(&self, key: &str) -> Option<PathBuf> {
        let key = strip_indices(key);
        self.files
            .iter()
            .map(|(path, entry)| (path.join("."), entry))
            .filter(|(joined, _)| {
                key.strip_prefix(joined.as_str())
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
            })
            .max_by_key(|(joined, _)| joined.len())
            .map(|(_, entry)| entry.file.clone())
    }

    fn error_from(&self, err: &anyhow::Error) -> ValidationError {
        let key = crate::tenant::check::extract_error_key(err);
        let file = key.as_deref().and_then(|k| self.file_for(k));
        ValidationError {
            file,
            key,
            message: format!("{err:#}"),
        }
    }
}

fn line_col(text: &str, offset: usize) -> (usize, usize) {
    let clamped = text.floor_char_boundary(offset.min(text.len()));
    let prefix = &text[..clamped];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = prefix
        .rsplit_once('\n')
        .map_or(prefix, |(_, tail)| tail)
        .chars()
        .count()
        + 1;
    (line, col)
}

fn format_parse_error(text: &str, err: &toml::de::Error) -> String {
    let msg = err.message().trim().replace('\n', " ");
    let Some(span) = err.span() else {
        return format!("parse: {msg}");
    };
    let (line, col) = line_col(text, span.start);
    format!("parse (line {line}, column {col}): {msg}")
}

pub async fn validate_config(path: &Path) -> ValidationReport {
    let mut files = vec![(path.to_path_buf(), true)];
    let dir = path.with_extension("d");
    let mut frags = Vec::new();
    if let Ok(mut rd) = tokio::fs::read_dir(&dir).await {
        while let Ok(Some(ent)) = rd.next_entry().await {
            let p = ent.path();
            if p.extension().and_then(|e| e.to_str()) == Some("toml") {
                frags.push(p);
            }
        }
    }
    frags.sort();
    files.extend(frags.into_iter().map(|p| (p, false)));

    let mut root = Table::new();
    let mut sources = KeySources::default();
    let mut loaded_files = Vec::new();
    let mut errors = Vec::new();
    let mut prefix = Vec::new();

    for (file_path, allow_missing) in files {
        match tokio::fs::read_to_string(&file_path).await {
            Ok(text) => match toml::from_str::<Table>(&text) {
                Ok(table) => {
                    sources.record(&table, &mut prefix, &file_path);
                    crate::emitter_config::merge_tables(&mut root, table);
                    loaded_files.push(file_path);
                }
                Err(e) => errors.push(ValidationError {
                    file: Some(file_path),
                    key: None,
                    message: format_parse_error(&text, &e),
                }),
            },
            Err(e) if allow_missing && e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => errors.push(ValidationError {
                file: Some(file_path),
                key: None,
                message: format!("read: {e}"),
            }),
        }
    }

    if errors.is_empty() && loaded_files.is_empty() {
        errors.push(ValidationError {
            file: Some(path.to_path_buf()),
            key: None,
            message: format!(
                "not found and no {}/*.toml fragments found; nothing to validate",
                dir.display()
            ),
        });
    }
    if !errors.is_empty() {
        return ValidationReport {
            errors,
            notes: Vec::new(),
        };
    }

    let config_path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        validate_merged(&root, &sources, &loaded_files, &config_path)
    })
    .await
    .expect("config validation task failed")
}

fn validate_merged(
    merged: &Table,
    sources: &KeySources,
    loaded_files: &[PathBuf],
    config_path: &Path,
) -> ValidationReport {
    let (registry, check_errors) =
        crate::tenant::check::validate_all(merged, crate::xact_buffer::DEFAULT_XACT_BUFFER_MAX);
    let errors: Vec<ValidationError> = check_errors.iter().map(|e| sources.error_from(e)).collect();
    let mut notes = Vec::new();

    if let Some(crate::tenant::Registry::Sql { schema, .. }) = registry.as_ref() {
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

    if merged
        .get("bootstrap")
        .cloned()
        .and_then(|v| {
            v.try_into::<crate::emitter_config::BootstrapSettings>()
                .ok()
        })
        .and_then(|b| b.mode)
        == Some(crate::emitter_config::BootstrapMode::ObjectStore)
    {
        if registry.is_some() {
            notes.push(
                "bootstrap.mode = \"object_store\": object_store bootstrap is unavailable \
                 in the tenant layout (session passes no emitter config to bootstrap)"
                    .into(),
            );
        } else if !merged.contains_key("backup") {
            notes.push(
                "bootstrap.mode = \"object_store\": a fresh object_store bootstrap needs \
                 [backup] unless the CLI overrides the mode"
                    .into(),
            );
        }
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

    fn check_layers(layers: &[(&str, &str)]) -> ValidationReport {
        let mut merged = Table::new();
        let mut sources = KeySources::default();
        let mut loaded = Vec::new();
        let mut prefix = Vec::new();
        for (name, body) in layers {
            let path = PathBuf::from(name);
            let table: Table = toml::from_str(body).unwrap_or_else(|e| panic!("{name}: {e}"));
            sources.record(&table, &mut prefix, &path);
            crate::emitter_config::merge_tables(&mut merged, table);
            loaded.push(path);
        }
        let config_path = loaded
            .first()
            .cloned()
            .unwrap_or_else(|| PathBuf::from("walshadow.toml"));
        validate_merged(&merged, &sources, &loaded, &config_path)
    }

    fn check_toml(body: &str) -> ValidationReport {
        check_layers(&[("walshadow.toml", body)])
    }

    async fn check_file_parity(path: &Path) -> ValidationReport {
        let report = validate_config(path).await;
        match crate::emitter_config::load_merged(path).await {
            Ok(merged) => {
                let expected: Vec<String> = crate::tenant::check::validate_all(
                    &merged,
                    crate::xact_buffer::DEFAULT_XACT_BUFFER_MAX,
                )
                .1
                .iter()
                .map(|e| format!("{e:#}"))
                .collect();
                let actual: Vec<String> = report.errors.iter().map(|e| e.message.clone()).collect();
                assert_eq!(
                    actual,
                    expected,
                    "load_merged parity mismatch for {}",
                    path.display()
                );
            }
            Err(_) => assert!(
                !report.is_ok(),
                "load_merged failed but validate_config succeeded for {}",
                path.display()
            ),
        }
        report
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

    #[test]
    fn validation_error_display_handles_all_file_and_key_combinations() {
        assert_eq!(
            ValidationError {
                file: Some(PathBuf::from("/a.toml")),
                key: Some("k".into()),
                message: "m".into(),
            }
            .to_string(),
            "/a.toml: k: m"
        );
        assert_eq!(
            ValidationError {
                file: Some(PathBuf::from("/a.toml")),
                key: None,
                message: "m".into(),
            }
            .to_string(),
            "/a.toml: m"
        );
        assert_eq!(
            ValidationError {
                file: None,
                key: Some("k".into()),
                message: "m".into(),
            }
            .to_string(),
            "k: m"
        );
        assert_eq!(
            ValidationError {
                file: None,
                key: None,
                message: "m".into(),
            }
            .to_string(),
            "m"
        );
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
            let report = check_file_parity(&path).await;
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
    async fn missing_base_unreadable_and_malformed_files_match_boot_and_omit_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("walshadow.toml");
        // Boot starts on an empty config here; a gate with a mistyped path must fail
        let empty_report = validate_config(&missing).await;
        assert_eq!(empty_report.errors.len(), 1, "{:?}", empty_report.errors);
        assert_eq!(
            empty_report.errors[0].file.as_deref(),
            Some(missing.as_path())
        );
        assert!(
            empty_report.errors[0]
                .message
                .contains("nothing to validate"),
            "{}",
            empty_report.errors[0]
        );
        let mut out = Vec::new();
        let mut err = Vec::new();
        assert!(!run(&missing, &mut out, &mut err).await);
        assert!(out.is_empty());
        assert!(
            String::from_utf8(err)
                .unwrap()
                .contains("nothing to validate")
        );

        let confd = dir.path().join("walshadow.d");
        tokio::fs::create_dir(&confd).await.unwrap();
        tokio::fs::write(confd.join("README"), "ignored non-toml")
            .await
            .unwrap();
        tokio::fs::write(
            confd.join("10-ch.toml"),
            "[source]\nhost = \"pg\"\ndbname = \"app\"\n[ch]\nhost = \"ch\"\n",
        )
        .await
        .unwrap();
        let frag_only = check_file_parity(&missing).await;
        assert!(frag_only.is_ok());
        assert!(frag_only.notes.is_empty(), "{:?}", frag_only.notes);

        let bad_base = dir.path().join("bad-base.toml");
        tokio::fs::create_dir(&bad_base).await.unwrap();
        let bad_confd = dir.path().join("bad-base.d");
        tokio::fs::create_dir(&bad_confd).await.unwrap();
        let unreadable_frag = bad_confd.join("10-dir.toml");
        tokio::fs::create_dir(&unreadable_frag).await.unwrap();
        let secret = "SUPER_SECRET_SENTINEL_9942";
        let bad_frag_a = bad_confd.join("20-secret.toml");
        tokio::fs::write(
            &bad_frag_a,
            format!("[source]\nhost = \"pg\"\npassword = \"{secret}\n"),
        )
        .await
        .unwrap();
        let bad_frag_b = bad_confd.join("30-unquoted.toml");
        tokio::fs::write(&bad_frag_b, format!("[source]\npassword = {secret}\n"))
            .await
            .unwrap();

        let report = check_file_parity(&bad_base).await;
        assert_eq!(report.errors.len(), 4, "{:?}", report.errors);
        assert_eq!(report.errors[0].file.as_deref(), Some(bad_base.as_path()));
        assert!(report.errors[0].message.starts_with("read: "));
        assert_eq!(
            report.errors[1].file.as_deref(),
            Some(unreadable_frag.as_path())
        );
        assert!(report.errors[1].message.starts_with("read: "));
        for (idx, path, line) in [(2, &bad_frag_a, 3), (3, &bad_frag_b, 2)] {
            let err = &report.errors[idx];
            assert_eq!(err.file.as_deref(), Some(path.as_path()));
            assert!(err.key.is_none());
            assert!(
                err.message
                    .contains(&format!("parse (line {line}, column ")),
                "{}",
                err.message
            );
            let rendered = err.to_string();
            assert!(!rendered.contains(secret), "secret leaked: {rendered}");
        }

        let bad_base_parse = dir.path().join("parse-base.toml");
        tokio::fs::write(&bad_base_parse, format!("[source]\npassword = {secret}\n"))
            .await
            .unwrap();
        let report = check_file_parity(&bad_base_parse).await;
        assert_eq!(report.errors.len(), 1);
        assert_eq!(
            report.errors[0].file.as_deref(),
            Some(bad_base_parse.as_path())
        );
        assert!(!report.errors[0].to_string().contains(secret));

        let spanless = toml::Value::Integer(1).try_into::<Table>().unwrap_err();
        assert!(spanless.span().is_none());
        assert!(format_parse_error("", &spanless).starts_with("parse: "));
    }

    #[tokio::test]
    async fn broken_fragments_name_file_and_key_in_filesystem_merge() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("walshadow.toml");
        let confd = dir.path().join("walshadow.d");
        tokio::fs::create_dir(&confd).await.unwrap();
        tokio::fs::write(
            &base,
            format!(
                "[source]\nhost = \"pg\"\n{}",
                snowflake_body("REPLICA", "/var/lib/ws/sf", "app", "")
            ),
        )
        .await
        .unwrap();
        tokio::fs::write(confd.join("README.txt"), "not toml")
            .await
            .unwrap();
        assert!(check_file_parity(&base).await.is_ok());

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

        let report = check_file_parity(&base).await;
        assert_eq!(report.errors.len(), 3, "{:?}", report.errors);
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(bad_db.as_path()) && e.key.as_deref() == Some("database")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(bad_sf.as_path())
                && e.key.as_deref() == Some("snowflake.account_url")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(bad_source.as_path())
                && e.key.as_deref() == Some("source.sslmode")
        }));
    }

    #[test]
    fn key_sources_preserves_first_table_owner_prunes_descendants_and_omits_unmatched_file() {
        let base_sf = "[destination]\nkind = \"snowflake\"\n[snowflake]\naccount_url = \"https://acme.snowflakecomputing.com\"\n";
        let sibling_override = "[snowflake]\nbatch_rows = 100\n";
        let report = check_layers(&[("base.toml", base_sf), ("20-tune.toml", sibling_override)]);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert_eq!(
            report.errors[0].file.as_deref(),
            Some(Path::new("base.toml"))
        );
        assert_eq!(report.errors[0].key.as_deref(), Some("snowflake.user"));

        let mut sources = KeySources::default();
        let mut prefix = Vec::new();
        let t1: Table =
            toml::from_str("[tenant.a]\ndbname = \"a\"\n[tenant.a.ch]\nhost = \"ch\"\n").unwrap();
        sources.record(&t1, &mut prefix, Path::new("60-a.toml"));
        let t2: Table = toml::from_str("tenant.a = 123\n").unwrap();
        sources.record(&t2, &mut prefix, Path::new("70-break.toml"));
        assert_eq!(
            sources.file_for("tenant.a"),
            Some(PathBuf::from("70-break.toml"))
        );
        assert_eq!(
            sources.file_for("tenant.a.ch.host"),
            Some(PathBuf::from("70-break.toml"))
        );
        let t3: Table = toml::from_str("[tenant.a]\ndbname = \"restored\"\n").unwrap();
        sources.record(&t3, &mut prefix, Path::new("80-restore.toml"));
        assert_eq!(
            sources.file_for("tenant.a"),
            Some(PathBuf::from("80-restore.toml"))
        );
        assert_eq!(sources.file_for("nonexistent.key"), None);

        let mut col_sources = KeySources::default();
        let base_tbl: Table = toml::from_str("[table.public.orders]\nreplicate = true\n").unwrap();
        col_sources.record(&base_tbl, &mut prefix, Path::new("base.toml"));
        let cols_tbl: Table = toml::from_str(
            "[table.public.orders]\ncolumns = [{ name = \"id\", target = \"id2\" }]\n",
        )
        .unwrap();
        col_sources.record(&cols_tbl, &mut prefix, Path::new("20-columns.toml"));
        assert_eq!(
            col_sources.file_for("table.public.orders.columns[0]"),
            Some(PathBuf::from("20-columns.toml"))
        );
        assert_eq!(
            col_sources.file_for("table.public.orders.columns[0].target"),
            Some(PathBuf::from("20-columns.toml"))
        );
        assert_eq!(
            col_sources.file_for("table.public.orders.replicate"),
            Some(PathBuf::from("base.toml"))
        );

        let dotted: Table =
            toml::from_str("[table.public.\"orders.2026\"]\nroute = \"self\"\n").unwrap();
        col_sources.record(&dotted, &mut prefix, Path::new("30-dotted.toml"));
        assert_eq!(
            col_sources.file_for("table.public.orders.2026.route"),
            Some(PathBuf::from("30-dotted.toml"))
        );
        assert_eq!(
            col_sources.file_for("table.public.orders.columns[0"),
            Some(PathBuf::from("base.toml"))
        );

        let over_default_cap = (0..65)
            .map(|i| format!("[tenant.t{i}]\ndbname = \"db_{i}\"\n"))
            .collect::<String>();
        let cap_report = check_toml(&over_default_cap);
        assert_eq!(cap_report.errors.len(), 1, "{:?}", cap_report.errors);
        assert_eq!(
            cap_report.errors[0].key.as_deref(),
            Some("tenants.capacity")
        );
        assert_eq!(cap_report.errors[0].file, None);
        assert!(
            cap_report.errors[0]
                .to_string()
                .starts_with("tenants.capacity: ")
        );
    }

    #[test]
    fn object_store_bootstrap_emits_notes_without_failing() {
        let single_missing = "[source]\nhost = \"pg\"\n[bootstrap]\nmode = \"object_store\"\n";
        let report = check_layers(&[
            ("base.toml", "[source]\nhost = \"pg\"\n"),
            ("10-boot.toml", "[bootstrap]\nmode = \"object_store\"\n"),
        ]);
        assert!(report.is_ok(), "{:?}", report.errors);
        assert_eq!(report.notes.len(), 1, "{:?}", report.notes);
        assert!(report.notes[0].contains("[backup]"), "{}", report.notes[0]);
        assert!(report.notes[0].contains("CLI"), "{}", report.notes[0]);

        let single_ok = check_toml(&format!("{single_missing}[backup]\narchive = \"s3://b\"\n"));
        assert!(single_ok.is_ok());
        assert!(single_ok.notes.is_empty(), "{:?}", single_ok.notes);

        let multi_missing =
            "[source]\nhost = \"pg\"\n[tenants]\n[bootstrap]\nmode = \"object_store\"\n";
        for cfg in [
            multi_missing.to_owned(),
            format!("{multi_missing}[backup]\narchive = \"s3://b\"\n"),
        ] {
            let multi_report = check_toml(&cfg);
            assert!(multi_report.is_ok(), "{:?}", multi_report.errors);
            assert_eq!(multi_report.notes.len(), 1, "{:?}", multi_report.notes);
            assert!(
                multi_report.notes[0].contains("tenant layout"),
                "{}",
                multi_report.notes[0]
            );
        }
    }

    #[test]
    fn local_toast_migration_attributes_to_new_mode_layer() {
        let sf_report = check_layers(&[
            (
                "base.toml",
                &snowflake_body("DB", "/s", "p", "[toast]\nmode = \"clickhouse\"\n"),
            ),
            ("10-toast.toml", "[toast]\nnew_mode = \"local\"\n"),
        ]);
        assert_eq!(sf_report.errors.len(), 1, "{:?}", sf_report.errors);
        assert_eq!(
            sf_report.errors[0].file.as_deref(),
            Some(Path::new("10-toast.toml"))
        );
        assert_eq!(sf_report.errors[0].key.as_deref(), Some("toast.new_mode"));

        let tenant_report = check_layers(&[
            (
                "walshadow.toml",
                "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\n",
            ),
            (
                "60-tenant-a.toml",
                "[tenant.a]\ndbname = \"a\"\n[tenant.a.ch]\nhost = \"h\"\n\
                 [tenant.a.toast]\nmode = \"clickhouse\"\n",
            ),
            ("70-toast.toml", "[tenant.a.toast]\nnew_mode = \"local\"\n"),
        ]);
        assert_eq!(tenant_report.errors.len(), 1, "{:?}", tenant_report.errors);
        assert_eq!(
            tenant_report.errors[0].file.as_deref(),
            Some(Path::new("70-toast.toml"))
        );
        assert_eq!(
            tenant_report.errors[0].key.as_deref(),
            Some("tenant.a.toast.new_mode")
        );
    }

    #[test]
    fn multi_tenant_validates_independently_and_checks_collisions_and_overrides() {
        let frag_a = snowflake_tenant("a", "A_DB", "")
            .replace("https://acme-test.snowflakecomputing.com/", "not-a-url");
        let report = check_layers(&[
            (
                "walshadow.toml",
                "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\ncapacity = 2\n",
            ),
            ("60-tenant-a.toml", &frag_a),
            ("60-tenant-b.toml", "[tenant.b]\n"),
            (
                "60-tenant-c.toml",
                "[tenant.c]\ndbname = \"c_db\"\n[tenant.c.ch]\nhost = \"ch\"\nport = \"bad\"\n",
            ),
            ("60-tenant-d.toml", "tenant.d = 123\n"),
        ]);
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(Path::new("60-tenant-a.toml"))
                && e.key.as_deref() == Some("tenant.a.snowflake.account_url")
                && !e.message.contains("account_url: ")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(Path::new("60-tenant-b.toml"))
                && e.key.as_deref() == Some("tenant.b.dbname")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(Path::new("60-tenant-c.toml"))
                && e.key.as_deref() == Some("tenant.c.ch.port")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(Path::new("60-tenant-d.toml"))
                && e.key.as_deref() == Some("tenant.d")
        }));
        assert!(report.errors.iter().any(|e| {
            e.file.as_deref() == Some(Path::new("walshadow.toml"))
                && e.key.as_deref() == Some("tenants.capacity")
        }));

        let sf_a = snowflake_tenant("a", "SHARED", "");
        let sf_b = snowflake_tenant("b", "SHARED", "")
            .replace("dbname = \"b_db\"", "dbname = \"a_db\"")
            .replace(
                "directory = \"/var/lib/walshadow/snowflake/b\"",
                "directory = \"/var/lib/walshadow/snowflake/a\"",
            );
        let coll = check_layers(&[
            (
                "walshadow.toml",
                "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\ncapacity = 10\n",
            ),
            ("60-tenant-a.toml", &sf_a),
            ("60-tenant-b.toml", &sf_b),
            (
                "60-tenant-c.toml",
                "[tenant.c]\ndbname = \"c_db\"\n[tenant.c.ch]\nhost = \"ch\"\ndatabase = \"shared\"\n",
            ),
            (
                "60-tenant-d.toml",
                "[tenant.d]\ndbname = \"d_db\"\n[tenant.d.ch]\nhost = \"ch\"\ndatabase = \"shared\"\n",
            ),
        ]);
        for (file, key) in [
            ("60-tenant-b.toml", "tenant.b.dbname"),
            ("60-tenant-b.toml", "tenant.b.snowflake.database"),
            ("60-tenant-b.toml", "tenant.b.snowflake.state.directory"),
            ("60-tenant-d.toml", "tenant.d.ch.database"),
        ] {
            assert!(
                coll.errors.iter().any(|e| {
                    e.file.as_deref() == Some(Path::new(file)) && e.key.as_deref() == Some(key)
                }),
                "missing ({file}, {key}) in {:?}",
                coll.errors
            );
        }

        let bad_cluster = check_toml(
            "tenant = 42\n[source]\nsslmode = \"bogus\"\n[ch]\nhost = \"h\"\n\
             [tenants]\nregistry = \"etcd\"\n",
        );
        for key in ["ch", "tenants.registry", "source.sslmode", "tenant"] {
            assert!(
                bad_cluster
                    .errors
                    .iter()
                    .any(|e| e.key.as_deref() == Some(key)),
                "missing {key} in {:?}",
                bad_cluster.errors
            );
        }

        let bad_cluster_with_tenant = check_toml(&format!(
            "[source]\nsslmode = \"bogus\"\n[tenants]\n{}",
            snowflake_tenant("a", "A_DB", "")
        ));
        assert_eq!(bad_cluster_with_tenant.errors.len(), 1);
        assert_eq!(
            bad_cluster_with_tenant.errors[0].key.as_deref(),
            Some("source.sslmode")
        );

        let acme = snowflake_tenant("acme", "ACME_DB", "");
        let override_rep = check_layers(&[
            (
                "walshadow.toml",
                "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\n",
            ),
            ("60-tenant-acme.toml", &acme),
            (
                "70-override.toml",
                "[tenant.acme.snowflake]\naccount_url = \"http://bad.example.com\"\n",
            ),
        ]);
        assert_eq!(override_rep.errors.len(), 1);
        assert_eq!(
            override_rep.errors[0].file.as_deref(),
            Some(Path::new("70-override.toml"))
        );
        assert_eq!(
            override_rep.errors[0].key.as_deref(),
            Some("tenant.acme.snowflake.account_url")
        );
    }

    #[test]
    fn clickhouse_collisions_name_the_section_declaring_the_database() {
        let base = "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\n";
        let tenant_c =
            "[tenant.c]\ndbname = \"c_db\"\n[tenant.c.ch]\nhost = \"ch\"\ndatabase = \"shared\"\n";
        let tenant_d =
            "[tenant.d]\ndbname = \"d_db\"\n[tenant.d.ch]\nhost = \"ch\"\ndatabase = \"d\"\n";
        for (override_toml, key) in [
            (
                "[tenant.d.ch.instances.archive]\nhost = \"ch\"\ndatabase = \"shared\"\n",
                "tenant.d.ch.instances.archive.database",
            ),
            (
                "[tenant.d.namespace.audit]\ntarget_database = \"shared\"\n",
                "tenant.d.namespace.audit.target_database",
            ),
            (
                "[tenant.d.table.public.t]\nreplicate = true\ntarget_database = \"shared\"\n",
                "tenant.d.table.public.t.target_database",
            ),
            (
                "[tenant.d.table.public.t]\nreplicate = true\n\
                 tee = [{ database = \"shared\", table = \"t_copy\" }]\n",
                "tenant.d.table.public.t.tee",
            ),
        ] {
            let report = check_layers(&[
                ("walshadow.toml", base),
                ("60-tenant-c.toml", tenant_c),
                ("60-tenant-d.toml", tenant_d),
                ("75-override.toml", override_toml),
            ]);
            assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
            assert_eq!(report.errors[0].key.as_deref(), Some(key));
            assert_eq!(
                report.errors[0].file.as_deref(),
                Some(Path::new("75-override.toml"))
            );
        }
    }

    #[test]
    fn snowflake_policy_errors_are_keyed_reported_once_and_kept_when_cluster_fails() {
        let tenants = ["a", "b", "c"]
            .map(|id| snowflake_tenant(id, &format!("{}_DB", id.to_uppercase()), ""))
            .concat();
        let bad_suffix = check_toml(&format!(
            "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n\
             [snowflake_policy]\nallowed_host_suffixes = [\"bad\"]\n[tenants]\n{tenants}"
        ));
        assert_eq!(bad_suffix.errors.len(), 1, "{:?}", bad_suffix.errors);
        assert_eq!(
            bad_suffix.errors[0].key.as_deref(),
            Some("snowflake_policy.allowed_host_suffixes")
        );
        assert_eq!(
            bad_suffix.errors[0].file.as_deref(),
            Some(Path::new("walshadow.toml"))
        );

        let typo = check_toml(&format!(
            "[snowflake_policy]\nallowed_host_sufixes = [\"example.internal\"]\n{}",
            snowflake_body("DB", "/s", "p", "")
        ));
        assert_eq!(typo.errors.len(), 1, "{:?}", typo.errors);
        assert_eq!(
            typo.errors[0].key.as_deref(),
            Some("snowflake_policy.allowed_host_sufixes")
        );
        assert_eq!(
            typo.errors[0].file.as_deref(),
            Some(Path::new("walshadow.toml"))
        );

        let relative_dir = check_toml(&format!(
            "[snowflake_policy]\ncredential_dir = \"secrets\"\n{}",
            snowflake_body("DB", "/s", "p", "")
        ));
        assert_eq!(relative_dir.errors.len(), 1, "{:?}", relative_dir.errors);
        assert_eq!(
            relative_dir.errors[0].key.as_deref(),
            Some("snowflake_policy.credential_dir")
        );

        let outside_dir = check_toml(&format!(
            "[snowflake_policy]\ncredential_dir = \"/etc/walshadow\"\n{}",
            snowflake_body("DB", "/s", "p", "")
        ));
        assert_eq!(outside_dir.errors.len(), 1, "{:?}", outside_dir.errors);
        assert_eq!(
            outside_dir.errors[0].key.as_deref(),
            Some("snowflake.auth.token_file")
        );

        let internal = snowflake_tenant("a", "A_DB", "").replace(
            "https://acme-test.snowflakecomputing.com/",
            "https://acme.example.internal/",
        );
        let unlisted_host = check_layers(&[
            (
                "walshadow.toml",
                "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\n",
            ),
            ("60-tenant-a.toml", &internal),
        ]);
        assert_eq!(unlisted_host.errors.len(), 1, "{:?}", unlisted_host.errors);
        assert_eq!(
            unlisted_host.errors[0].key.as_deref(),
            Some("tenant.a.snowflake.account_url")
        );
        assert_eq!(
            unlisted_host.errors[0].file.as_deref(),
            Some(Path::new("60-tenant-a.toml"))
        );

        let key_outside = snowflake_tenant("a", "A_DB", "");
        let cred = check_layers(&[
            (
                "walshadow.toml",
                "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n\
                 [snowflake_policy]\ncredential_dir = \"/etc/walshadow\"\n[tenants]\n",
            ),
            ("60-tenant-a.toml", &key_outside),
        ]);
        assert_eq!(cred.errors.len(), 1, "{:?}", cred.errors);
        assert_eq!(
            cred.errors[0].key.as_deref(),
            Some("tenant.a.snowflake.auth.private_key_file")
        );

        // A broken cluster section leaves tenants unchecked rather than
        // checked without [snowflake_policy]
        let bad_cluster = check_toml(&format!(
            "[source]\nsslmode = \"bogus\"\n\
             [snowflake_policy]\nallowed_host_suffixes = [\"example.internal\"]\n[tenants]\n{internal}"
        ));
        assert_eq!(bad_cluster.errors.len(), 1, "{:?}", bad_cluster.errors);
        assert_eq!(bad_cluster.errors[0].key.as_deref(), Some("source.sslmode"));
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

    #[test]
    fn in_memory_cases_cover_all_error_keys() {
        let jwt = |account: &str, key_file: &str, fp: &str| {
            snowflake_body("DB", "/s", "p", "").replace(
                "method = \"oauth\"\ntoken_file = \"/run/secrets/snowflake\"",
                &format!(
                    "method = \"jwt\"\naccount = \"{account}\"\n\
                     private_key_file = \"{key_file}\"\npublic_key_fingerprint = \"{fp}\""
                ),
            )
        };

        let cases: Vec<(&str, String, Option<&str>)> = vec![
            (
                "single-db-database-section",
                "[source]\nhost = \"pg\"\n[database.other.table.public.t]\nreplicate = true\n"
                    .into(),
                Some("database"),
            ),
            (
                "dest-bad",
                "[destination]\nkind = \"s3\"\n".into(),
                Some("destination.kind"),
            ),
            (
                "dest-nontable",
                "destination = 1\n".into(),
                Some("destination"),
            ),
            (
                "sf-without-dest",
                "[snowflake]\naccount_url = \"https://a.snowflakecomputing.com\"\n".into(),
                Some("snowflake"),
            ),
            (
                "sf-and-ch",
                "[destination]\nkind = \"snowflake\"\n[ch]\nhost = \"h\"\n".into(),
                Some("ch"),
            ),
            (
                "sf-missing-section",
                "[destination]\nkind = \"snowflake\"\n".into(),
                Some("destination.kind"),
            ),
            (
                "sf-missing-field",
                "[destination]\nkind = \"snowflake\"\n[snowflake]\naccount_url = \"https://a\"\n"
                    .into(),
                Some("snowflake.user"),
            ),
            (
                "sf-unknown-nested",
                snowflake_body("DB", "/s", "p", "").replace(
                    "token_file = \"/run/secrets/snowflake\"",
                    "token_file = \"/run/secrets/snowflake\"\nbogus = 1",
                ),
                Some("snowflake.auth.bogus"),
            ),
            (
                "sf-nontable",
                "snowflake = 1\n[destination]\nkind = \"snowflake\"\n".into(),
                Some("snowflake"),
            ),
            (
                "sf-empty-user",
                snowflake_body("DB", "/s", "p", "").replace("user = \"REPLICATOR\"", "user = \"\""),
                Some("snowflake.user"),
            ),
            (
                "sf-empty-state-dir",
                snowflake_body("DB", "", "p", ""),
                Some("snowflake.state.directory"),
            ),
            (
                "sf-zero-state-max",
                snowflake_body("DB", "/s", "p", "")
                    .replace("max_bytes = 10737418240", "max_bytes = 0"),
                Some("snowflake.state.max_bytes"),
            ),
            (
                "sf-channels",
                snowflake_body("DB", "/s", "p", "").replace(
                    "database = \"DB\"",
                    "database = \"DB\"\nchannels_per_table = 0",
                ),
                Some("snowflake.channels_per_table"),
            ),
            (
                "sf-meta-conc",
                snowflake_body("DB", "/s", "p", "").replace(
                    "database = \"DB\"",
                    "database = \"DB\"\nmetadata_concurrency = 0",
                ),
                Some("snowflake.metadata_concurrency"),
            ),
            (
                "sf-merge-conc",
                snowflake_body("DB", "/s", "p", "").replace(
                    "database = \"DB\"",
                    "database = \"DB\"\nmerge_concurrency = 0",
                ),
                Some("snowflake.merge_concurrency"),
            ),
            (
                "sf-timeout",
                snowflake_body("DB", "/s", "p", "").replace(
                    "database = \"DB\"",
                    "database = \"DB\"\nstatement_timeout_secs = 10",
                ),
                Some("snowflake.statement_timeout_secs"),
            ),
            (
                "sf-zero-budget",
                snowflake_body("DB", "/s", "p", "")
                    .replace("database = \"DB\"", "database = \"DB\"\nbatch_rows = 0"),
                Some("snowflake.batch_rows"),
            ),
            (
                "sf-empty-bucket",
                snowflake_body("DB", "/s", "p", "")
                    .replace("bucket = \"replication\"", "bucket = \"\""),
                Some("snowflake.stage.bucket"),
            ),
            (
                "sf-bad-stage-ident",
                snowflake_body("DB", "/s", "p", "")
                    .replace("DB.WALSHADOW_INTERNAL.LOAD_STAGE", "ONLY_ONE"),
                Some("snowflake.stage.name"),
            ),
            (
                "sf-bad-prefix",
                snowflake_body("DB", "/s", "/bad", ""),
                Some("snowflake.stage.prefix"),
            ),
            (
                "sf-empty-prefix",
                snowflake_body("DB", "/s", "", ""),
                Some("snowflake.stage.prefix"),
            ),
            (
                "sf-bad-schema-map",
                snowflake_body(
                    "DB",
                    "/s",
                    "p",
                    "[snowflake.schema_mapping]\npublic = \"WALSHADOW_INTERNAL\"\n",
                ),
                Some("snowflake.schema_mapping.public"),
            ),
            (
                "sf-empty-schema-map-key",
                snowflake_body(
                    "DB",
                    "/s",
                    "p",
                    "[snowflake.schema_mapping]\n\"\" = \"APP\"\n",
                ),
                Some("snowflake.schema_mapping"),
            ),
            (
                "sf-bad-oauth",
                snowflake_body("DB", "/s", "p", "").replace(
                    "token_file = \"/run/secrets/snowflake\"",
                    "token_file = \"\"",
                ),
                Some("snowflake.auth.token_file"),
            ),
            (
                "sf-bad-jwt-account",
                jwt("", "/k", "SHA256:AAAA"),
                Some("snowflake.auth.account"),
            ),
            (
                "sf-bad-jwt-key",
                jwt("A", "", "SHA256:AAAA"),
                Some("snowflake.auth.private_key_file"),
            ),
            (
                "sf-bad-jwt-fp",
                jwt("A", "/k", "bad"),
                Some("snowflake.auth.public_key_fingerprint"),
            ),
            (
                "sf-routing-pinned-cols",
                snowflake_body(
                    "DB",
                    "/s",
                    "p",
                    "[table.public.t]\ncolumns = [{ attnum = 1, target = \"id\", type = \"Int32\" }]\n",
                ),
                Some("table.public.t.columns"),
            ),
            (
                "sf-routing-named-cols",
                snowflake_body(
                    "DB",
                    "/s",
                    "p",
                    "[table.public.t]\ncolumns = [{ name = \"id\", target = \"id2\" }]\n",
                ),
                Some("table.public.t.columns"),
            ),
            (
                "sf-routing-route",
                snowflake_body("DB", "/s", "p", "[table.public.t]\nroute = \"self\"\n"),
                Some("table.public.t.route"),
            ),
            (
                "sf-routing-tee",
                snowflake_body(
                    "DB",
                    "/s",
                    "p",
                    "[table.public.t]\ntee = [{ table = \"t2\" }]\n",
                ),
                Some("table.public.t.tee"),
            ),
            (
                "sf-routing-toast",
                snowflake_body("DB", "/s", "p", "[toast]\nmode = \"local\"\n"),
                Some("toast.mode"),
            ),
            (
                "emitter-backtick",
                "[toast]\nmode = \"disabled\"\nnew_mode = \"local\"\n".into(),
                Some("toast.new_mode"),
            ),
            (
                "emitter-bracket",
                "[backup]\nregion = \"us-east-1\"\n".into(),
                None,
            ),
            (
                "emitter-colon",
                "[system_columns]\nlsn = \"\"\n".into(),
                None,
            ),
            (
                "emitter-none",
                "[ch]\nhost = \"h\"\n[table.public.t]\ntarget_instance = \"missing\"\n".into(),
                None,
            ),
            (
                "tenants-unknown-field",
                "[tenants]\ncapcity = 1\n".into(),
                Some("tenants.capcity"),
            ),
            ("tenants-nontable", "tenants = 1\n".into(), Some("tenants")),
            (
                "tenant-decl-bad-id",
                "[tenant.BAD]\ndbname = \"x\"\n".into(),
                Some("tenant.BAD"),
            ),
            (
                "tenant-decl-default",
                "[tenant.default]\ndbname = \"x\"\n".into(),
                Some("tenant.default"),
            ),
            (
                "tenant-decl-long-db",
                format!("[tenant.a]\ndbname = \"{}\"\n", "x".repeat(64)),
                Some("tenant.a.dbname"),
            ),
            (
                "tenant-decl-state",
                "[tenant.a]\ndbname = \"x\"\nstate = \"paused\"\n".into(),
                Some("tenant.a.state"),
            ),
            (
                "tenant-decl-lag",
                "[tenant.a]\ndbname = \"x\"\nmax_lag_bytes = 0\n".into(),
                Some("tenant.a.max_lag_bytes"),
            ),
            (
                "tenant-decl-load-val",
                "[tenant.a]\ndbname = \"x\"\ninitial_load = \"bad\"\n".into(),
                Some("tenant.a.initial_load"),
            ),
            (
                "tenant-decl-load-type",
                "[tenant.a]\ndbname = \"x\"\ninitial_load = 5\n".into(),
                Some("tenant.a.initial_load"),
            ),
            (
                "tenant-decl-unknown",
                "[tenant.a]\ndbname = \"x\"\nfoo = 1\n".into(),
                Some("tenant.a.foo"),
            ),
            (
                "tenant-local-toast",
                "[tenants]\n[tenant.a]\ndbname = \"a\"\n[tenant.a.ch]\nhost = \"h\"\n\
                 [tenant.a.toast]\nmode = \"local\"\n"
                    .into(),
                Some("tenant.a.toast.mode"),
            ),
            (
                "tenant-emitter-none-key",
                "[tenants]\n[tenant.a]\ndbname = \"a\"\n[tenant.a.ch]\nhost = \"h\"\n\
                 [tenant.a.table.public.t]\ntarget_instance = \"missing\"\n"
                    .into(),
                Some("tenant.a"),
            ),
        ];

        for (name, body, expected_key) in cases {
            let report = check_toml(&body);
            assert!(!report.is_ok(), "{name} should fail");
            assert!(
                !report.errors[0].message.contains('\n'),
                "{name} contains newline: {:?}",
                report.errors[0].message
            );
            assert_eq!(
                report.errors[0].key.as_deref(),
                expected_key,
                "{name}: {:?}",
                report.errors
            );
            if name == "single-db-database-section" {
                assert_eq!(
                    report.errors.len(),
                    1,
                    "spurious extra error: {:?}",
                    report.errors
                );
            }
            if expected_key.is_none() {
                assert_eq!(report.errors[0].file, None, "{name}: {:?}", report.errors);
            }
        }

        let mut cfg = crate::emitter_config::EmitterConfig::default();
        cfg.instances.insert(
            "alt".into(),
            crate::emitter_config::InstanceConfig::default(),
        );
        let err = crate::snowflake::config::check_snowflake_routing(&cfg).unwrap_err();
        assert_eq!(
            crate::tenant::check::extract_error_key(&err).as_deref(),
            Some("ch.instances")
        );
        cfg.instances.clear();
        cfg.table_entries.push((
            crate::schema::RelName::new("public", "orders"),
            crate::runtime_config::MatchKind::Exact,
            crate::table_rules::TableRule {
                target_instance: Some("alt".into()),
                ..Default::default()
            },
        ));
        let err = crate::snowflake::config::check_snowflake_routing(&cfg).unwrap_err();
        assert_eq!(
            crate::tenant::check::extract_error_key(&err).as_deref(),
            Some("table.public.orders.target_instance")
        );
    }
}

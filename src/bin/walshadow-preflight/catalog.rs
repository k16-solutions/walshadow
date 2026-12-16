use std::collections::{BTreeSet, HashSet};

use tokio_postgres::Row;
use walshadow::emitter_config::EmitterConfig;
use walshadow::pg::snapshot_wal_lsn;
use walshadow::preflight::{self, SourceInputs};
use walshadow::runtime_config::MatchKind;
use walshadow::schema::{FIRST_NORMAL_OBJECT_ID, RelName};
use walshadow::snowflake::config::SnowflakeConfig;
use walshadow::snowflake::types::{column_name_key, supported_key_type};
use walshadow::table_rules::TableRulesBuilder;

use super::Severity::{Blocker, Warning};
use super::{Args, Check, Report, connect, sample};

pub async fn inspect(
    args: &Args,
    cfg: &EmitterConfig,
    snowflake: Option<&SnowflakeConfig>,
    initial_load: &str,
    report: &mut Report,
) -> Check<()> {
    let mut builder = TableRulesBuilder::new();
    let mut missing = BTreeSet::new();
    for (rel, kind, rule) in &cfg.table_entries {
        builder.add(rel, *kind, rule.clone());
        if *kind == MatchKind::Exact && rule.replicate == Some(true) {
            missing.insert(rel.clone());
        }
    }
    let (rules, rejected) = builder.finish();
    if rejected > 0 {
        return Err("Correct rejected table patterns before checking scope");
    }
    if cfg.runtime_config_schema.is_some() {
        return Err("Export active runtime table overrides to TOML before checking scope");
    }
    let (mut db, standby) = connect(&cfg.source, args.require_standby).await?;
    report.standby = Some(standby);
    let version: i32 = db
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .map_err(|_| "Cannot read PostgreSQL version")?
        .get(0);
    report.server_version_num = Some(version);
    let source = preflight::source(SourceInputs {
        source_version_num: version,
        source_sql: &db,
        slot: None,
        ch_config: None,
    })
    .await
    .map_err(|_| "Check access to PostgreSQL settings")?;
    for error in source.errors {
        report.finding(Blocker, "source", None, None, error.to_string());
    }
    let mut rows = db
        .query(
            include_str!("catalog.sql"),
            &[&FIRST_NORMAL_OBJECT_ID, &args.example_key_hashes],
        )
        .await
        .map_err(|_| "Check access to PostgreSQL catalogs and statement duration")?;
    rows.sort_by_cached_key(|r| (r.get::<_, u32>(0), r.get::<_, Option<i16>>(1)));
    let mut targets = BTreeSet::new();
    let mut samples = Vec::new();
    let replica_configured = cfg.source.replica_host.is_some() || cfg.source.replica_user.is_some();
    for group in rows.chunk_by(|a, b| a.get::<_, u32>("oid") == b.get::<_, u32>("oid")) {
        let table = &group[0];
        let name = RelName::new(table.get("nspname"), table.get("relname"));
        let rule = rules.settings(&name);
        let on_attach = rule.replicate.unwrap_or(cfg.replicate_all);
        let auto_create = rule.replicate.is_none()
            && cfg
                .namespaces
                .get(name.namespace.as_ref())
                .is_some_and(|ns| ns.auto_create);
        if !on_attach && !auto_create {
            continue;
        }
        missing.remove(&name);
        report.selected_tables += 1;
        if table.get("materialized_view") {
            report.finding(
                Blocker,
                "materialized_view",
                Some(&name),
                None,
                "Exclude the materialized view and replicate its source tables",
            );
            continue;
        }
        let load = rule.initial_load.as_deref().unwrap_or(initial_load);
        let standby_backup = load == "base_backup" && replica_configured;
        if table.get("partitioned") {
            report.finding(
                Warning,
                "partition_root",
                Some(&name),
                None,
                "Select each leaf partition for a separate destination",
            );
        } else if on_attach && standby_backup && !cfg.bootstrap.copy_fallback.unwrap_or(true) {
            report.finding(
                Blocker,
                "standby_base_backup",
                Some(&name),
                None,
                "Use COPY for standby reads or enable bootstrap.copy_fallback",
            );
        } else if on_attach && (load == "copy" || standby_backup) {
            report.copy_tables += 1;
            if !table.get::<_, bool>("can_copy") {
                report.finding(
                    Blocker,
                    "copy_access",
                    Some(&name),
                    None,
                    "Check schema USAGE, table SELECT and row security for the COPY role",
                );
            }
            if cfg.toast.mode.mirrors_chunks()
                && let Some(allowed) = table.get::<_, Option<bool>>("can_copy_toast")
            {
                report.toast_copy_tables += 1;
                report.toast_copy_denied += usize::from(!allowed);
            }
        }
        let schema = snowflake
            .and_then(|sf| sf.schema_mapping.get(name.namespace.as_ref()))
            .map_or(name.namespace.as_ref(), String::as_str);
        let internal = snowflake.map_or("WALSHADOW_INTERNAL", |sf| sf.internal_schema.as_str());
        if schema == internal || !targets.insert((schema.to_owned(), name.name.clone())) {
            report.finding(
                Blocker,
                "destination_collision",
                Some(&name),
                None,
                "Map the source schema to a distinct public schema",
            );
        }
        if rule
            .target_database
            .as_deref()
            .is_some_and(|db| db != schema)
            || rule
                .target_table
                .as_deref()
                .is_some_and(|t| t != name.name.as_ref())
        {
            report.finding(
                Blocker,
                "target_override",
                Some(&name),
                None,
                "Use schema_mapping and preserve the source table name",
            );
        }
        let (checks, key) = inspect_table(&name, group, args, report);
        if !checks.is_empty() {
            samples.push((name, checks, key));
        }
    }
    if report.copy_tables > 0 && snapshot_wal_lsn(&db).await.is_err() {
        report.finding(
            Blocker,
            "copy_lsn_access",
            None,
            None,
            "Check COPY role access to pg_last_wal_replay_lsn() and pg_current_wal_lsn()",
        );
    }
    if report.toast_copy_denied > 0 {
        report.finding(
            Blocker,
            "toast_access",
            None,
            None,
            "The COPY role needs USAGE on pg_toast and SELECT on each selected TOAST heap",
        );
    }
    for rel in &missing {
        report.finding(
            Blocker,
            "missing_table",
            Some(rel),
            None,
            "Check schema, table and database, or remove the explicit opt-in",
        );
    }
    if report.selected_tables == 0 {
        return Err("Select at least one existing table");
    }
    if args
        .max_tables
        .is_some_and(|max| report.selected_tables > max)
    {
        return Err("Reduce selected tables to the configured limit");
    }
    for (name, checks, key) in samples {
        if let Err(fix) =
            sample::inspect(&mut db, &name, &checks, &key, args.sample_rows, report).await
        {
            report.finding(Blocker, "sample_failed", Some(&name), None, fix);
            break;
        }
    }
    Ok(())
}

fn inspect_table<'a>(
    name: &RelName,
    group: &'a [Row],
    args: &Args,
    report: &mut Report,
) -> (Vec<sample::Column<'a>>, Vec<&'a str>) {
    let table = &group[0];
    let mut issue = |severity, code, column, fix: &str| {
        report.finding(severity, code, Some(name), column, fix);
    };
    if table.get("relispartition") {
        issue(
            Warning,
            "partition",
            None,
            "Review the separate destination table for this partition",
        );
    }
    let unlogged = table.get("unlogged");
    if unlogged {
        issue(
            Blocker,
            "unlogged",
            None,
            "Use logged storage or exclude this table",
        );
    }
    if !table.get::<_, bool>("has_key") {
        issue(
            Blocker,
            "missing_key",
            None,
            "Use a primary key with default or full identity, or REPLICA IDENTITY USING INDEX",
        );
    } else if table.get("covering") {
        issue(
            Blocker,
            "included_columns",
            None,
            "Choose a replica identity index without INCLUDE columns",
        );
    }
    let mut names = HashSet::new();
    let mut samples = Vec::new();
    let mut key_columns = (args.example_key_hashes
        && table.get::<_, bool>("has_key")
        && !table.get::<_, bool>("covering"))
    .then(Vec::new);
    for row in group {
        let Some(column) = row.get::<_, Option<&str>>("attname") else {
            continue;
        };
        let key = column_name_key(column);
        if let Some(key) = key {
            if !names.insert(key) {
                issue(
                    Blocker,
                    "duplicate_column",
                    Some(column),
                    "Rename columns to be unique ignoring ASCII case",
                );
            }
        } else {
            issue(
                Blocker,
                "reserved_column",
                Some(column),
                "Rename the column without the reserved _WS_ prefix",
            );
        }
        let oid = row.get("base_oid");
        let key_uses: i32 = row.get("key_uses");
        if key_uses > 0 {
            if key_uses > 1 {
                key_columns = None;
                issue(
                    Blocker,
                    "duplicate_key_column",
                    Some(column),
                    "Choose a replica identity index that lists each key column once",
                );
            } else if row.get::<_, Option<bool>>("can_read_key") != Some(true) {
                key_columns = None;
            } else if let Some(columns) = &mut key_columns {
                columns.push(column);
            }
            if row.get("nonbinary") {
                key_columns = None;
                issue(
                    Blocker,
                    "key_collation",
                    Some(column),
                    "Use a key with deterministic equality or a surrogate key",
                );
            }
            if !supported_key_type(oid) {
                key_columns = None;
                issue(
                    Blocker,
                    "key_type",
                    Some(column),
                    "Use a key with a supported built-in type such as bigint or UUID",
                );
            }
            if !row.get::<_, bool>("attnotnull") {
                key_columns = None;
                issue(
                    Blocker,
                    "nullable_key",
                    Some(column),
                    "Use a NOT NULL key column",
                );
            }
        }
        for ext in row
            .get::<_, Option<Vec<&str>>>("extensions")
            .unwrap_or_default()
        {
            if args.shadow_extension.iter().any(|e| e == ext) {
                continue;
            }
            issue(
                Blocker,
                "extension",
                Some(column),
                &format!("Install {ext} in the shadow image and list it with --shadow-extension"),
            );
        }
        if row.get("virtual") {
            issue(
                Blocker,
                "virtual_column",
                Some(column),
                "Use a stored column so WAL contains its values",
            );
        } else if args.sample_rows > 0
            && !table.get::<_, bool>("partitioned")
            && !unlogged
            && let Some(check) = sample::Column::new(column, oid, row.get("typmod"))
        {
            samples.push(check);
        }
    }
    (samples, key_columns.unwrap_or_default())
}

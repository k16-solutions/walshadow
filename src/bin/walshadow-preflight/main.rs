mod catalog;
mod sample;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use serde::Serialize;
use serde_json::json;
use tokio::time::timeout;
use tokio_postgres::Client;
use walrus::pg::replication::tls::SslMode;
use walshadow::emitter_config::{self, EmitterConfig, SourceConn};
use walshadow::pg::quote_ident;
use walshadow::schema::RelName;
use walshadow::snowflake::config::{DestinationConfig, check_snowflake_routing};
use walshadow::source_feed::open_sql_client;
use walshadow::tenant::{self, LEGACY_TENANT, Registry, TenantsConfig};

#[derive(Parser)]
#[command(version = walshadow::VERSION, about = "Check PostgreSQL sources for Snowflake onboarding. Prints JSON and exits nonzero on blockers. No replication connection or slot needed.")]
struct Args {
    #[arg(
        long,
        help = "Daemon TOML and sibling .d fragments, or source and table rules alone"
    )]
    config: PathBuf,
    #[arg(
        long,
        help = "Check just this tenant. By default check each database in turn"
    )]
    tenant: Option<String>,
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u32).range(0..=10000), help = "Check up to N visible rows in each table's first 128 heap blocks. Zero reads only metadata. A sample cannot prove every row is valid")]
    sample_rows: u32,
    #[arg(long, help = "Refuse a primary even when no replica is configured")]
    require_standby: bool,
    #[arg(long, help = "Reject a database over this table limit before sampling")]
    max_tables: Option<usize>,
    #[arg(
        long,
        value_delimiter = ',',
        help = "Extension installed in the shadow image. Repeat or separate with commas"
    )]
    shadow_extension: Vec<String>,
}

#[derive(Serialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Severity {
    Blocker,
    Warning,
}

#[derive(Serialize)]
struct Finding {
    severity: Severity,
    code: &'static str,
    schema: Option<String>,
    table: Option<String>,
    column: Option<String>,
    fix: String,
}

#[derive(Serialize, Default)]
struct Report {
    tenant: String,
    database: String,
    server_version_num: Option<i32>,
    standby: Option<bool>,
    selected_tables: usize,
    copy_tables: usize,
    toast_copy_tables: usize,
    toast_copy_denied: usize,
    sampled_tables: usize,
    sampled_rows: i64,
    findings: Vec<Finding>,
}

impl Report {
    fn finding(
        &mut self,
        severity: Severity,
        code: &'static str,
        rel: Option<&RelName>,
        column: Option<&str>,
        fix: impl Into<String>,
    ) {
        self.findings.push(Finding {
            severity,
            code,
            schema: rel.map(|r| r.namespace.to_string()),
            table: rel.map(|r| r.name.to_string()),
            column: column.map(str::to_owned),
            fix: fix.into(),
        });
    }
}

type Check<T> = Result<T, &'static str>;

async fn connect(source: &SourceConn, require_standby: bool) -> Check<(Client, bool)> {
    let replica = source.replica_pg_config();
    let standby = replica.is_some() || require_standby;
    let mut cfg = replica.unwrap_or_else(|| source.to_pg_config());
    if cfg.host.is_empty() || cfg.database.is_empty() {
        return Err("Set source host and database");
    }
    if !cfg.host.starts_with('/') && cfg.sslmode != SslMode::VerifyFull {
        return Err("Set source.sslmode = 'verify-full' for TCP");
    }
    cfg.application_name = "walshadow-preflight".into();
    let client = timeout(Duration::from_secs(5), open_sql_client(&cfg))
        .await
        .map_err(|_| "Source connection timed out")?
        .map_err(|_| "Check PostgreSQL endpoint, TLS and credentials")?;
    client
        .batch_execute(
            "SET default_transaction_read_only = on;
         SET search_path = pg_catalog;
         SET statement_timeout = '3s';
         SET lock_timeout = '100ms';
         SET max_parallel_workers_per_gather = 0;
         SET timezone = 'UTC';
         SET row_security = off",
        )
        .await
        .map_err(|_| "Cannot establish a read-only source session")?;
    let row = client.query_one(
        "SELECT current_database(), pg_is_in_recovery(), current_setting('transaction_read_only')::bool",
        &[],
    ).await.map_err(|_| "Cannot verify source session")?;
    if row.get::<_, &str>(0) != cfg.database || !row.get::<_, bool>(2) {
        return Err("Expected a read-only session in the configured database");
    }
    let in_recovery: bool = row.get(1);
    if standby && !in_recovery {
        return Err("The requested standby is a primary, check replica routing");
    }
    Ok((client, in_recovery))
}

async fn run(args: &Args) -> Check<Vec<Report>> {
    let path = &args.config;
    if !path.is_file() {
        return Err("Provide an existing config file");
    }
    let invalid = "Check config, tenant capacity, unique destinations and table rules";
    let mut root = emitter_config::load_merged(path)
        .await
        .map_err(|_| invalid)?;
    if let Some(tenants) = TenantsConfig::from_table(&root).map_err(|_| invalid)?
        && let Registry::Sql { schema, .. } = tenants.registry
    {
        let source = SourceConn::from_table(&root).map_err(|_| invalid)?;
        let (db, _) = connect(&source, args.require_standby).await?;
        let registry = quote_ident(&schema);
        let rows = db
            .query(
                &format!(
                    "SELECT id, dbname, spec, state FROM {registry}.tenant ORDER BY id LIMIT $1"
                ),
                &[&(tenants.capacity.saturating_add(1) as i64)],
            )
            .await
            .map_err(|_| "Check read access to the SQL registry")?;
        if rows.len() > tenants.capacity {
            return Err("Registry exceeds tenants.capacity");
        }
        let rows = rows
            .iter()
            .map(|r| Ok((r.try_get(0)?, r.try_get(1)?, r.try_get(2)?, r.try_get(3)?)))
            .collect::<Result<Vec<_>, tokio_postgres::Error>>()
            .map_err(|_| "Check SQL registry column types and nulls")?;
        let mut mirror = toml::Table::new();
        for decl in tenant::decls_from_rows(&rows).map_err(|_| invalid)? {
            emitter_config::merge_tables(&mut mirror, decl.to_fragment());
        }
        let file = tenant::ctl::registry_mirror_path(path);
        root = emitter_config::load_merged_with(path, Some((&file, &mirror)))
            .await
            .map_err(|_| invalid)?;
    }
    tenant::check::validate(&root).map_err(|_| invalid)?;
    let tenants = TenantsConfig::from_table(&root).map_err(|_| invalid)?;
    let candidates = tenants.as_ref().map_or_else(
        || vec![(LEGACY_TENANT, None)],
        |t| t.decls.iter().map(|d| (d.id.as_str(), Some(d))).collect(),
    );
    let mut reports = Vec::new();
    for (id, decl) in candidates {
        if args.tenant.as_deref().is_some_and(|name| name != id) {
            continue;
        }
        let effective = decl.map(|d| d.effective_table(&root));
        let config = effective.as_ref().unwrap_or(&root);
        let emitter = EmitterConfig::from_table(config).map_err(|_| invalid)?;
        if decl.is_some() && emitter.toast.mode.is_shadow() {
            return Err("Shadow TOAST mode requires a single-database configuration");
        }
        let destination = DestinationConfig::from_table(config).map_err(|_| invalid)?;
        if destination.snowflake.is_none()
            && (config.contains_key("ch") || config.contains_key("destination"))
        {
            return Err("Choose Snowflake or supply only the source and table rules");
        }
        check_snowflake_routing(&emitter).map_err(|_| invalid)?;
        let mut report = Report {
            tenant: id.into(),
            database: emitter.source.dbname.clone(),
            ..Report::default()
        };
        let check = catalog::inspect(
            args,
            &emitter,
            destination.snowflake.as_ref(),
            decl.map_or("none", |d| d.initial_load.as_str()),
            &mut report,
        );
        if let Err(fix) = timeout(Duration::from_secs(60), check).await.unwrap_or(Err(
            "Database check exceeded 60 seconds, narrow the selected tables",
        )) {
            report.finding(Severity::Blocker, "incomplete", None, None, fix);
        }
        reports.push(report);
    }
    if reports.is_empty() {
        return Err("No matching tenant configured");
    }
    Ok(reports)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = Args::parse();
    let reports = match run(&args).await {
        Ok(reports) => reports,
        Err(error) => {
            println!("{}", json!({"ok": false, "error": error}));
            return ExitCode::from(2);
        }
    };
    let blocked = reports
        .iter()
        .flat_map(|r| &r.findings)
        .any(|f| f.severity == Severity::Blocker);
    println!(
        "{}",
        json!({"ok": !blocked, "sample_rows_per_table": args.sample_rows, "tenants": reports})
    );
    ExitCode::from(u8::from(blocked))
}

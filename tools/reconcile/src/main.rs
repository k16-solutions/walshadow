mod compare;
mod config;
mod metrics;
mod postgres;
mod schema;
mod snowflake;

use clap::Parser;
use compare::{Comparison, Scan};
use config::{Args, Table};
use serde::Serialize;
use serde_json::json;
use snowflake::Session;
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout};

type Result<T> = std::result::Result<T, &'static str>;

#[derive(Serialize)]
struct Report<'a> {
    tenant: &'a str,
    schema: &'a str,
    table: &'a str,
    #[serde(flatten)]
    comparison: Comparison,
    walshadow_reconcile_mismatched_rows: usize,
    walshadow_reconcile_last_success_timestamp: u64,
    walshadow_reconcile_duration_seconds: f64,
}

impl Report<'_> {
    fn metrics(&self) {
        let labels = format!(
            r#"tenant="{}",schema="{}",table="{}""#,
            self.tenant, self.schema, self.table
        );
        println!(
            "walshadow_reconcile_mismatched_rows{{{labels}}} {}",
            self.walshadow_reconcile_mismatched_rows
        );
        println!(
            "walshadow_reconcile_unsettled_rows{{{labels}}} {}",
            self.comparison.unsettled_rows
        );
        println!(
            "walshadow_reconcile_last_success_timestamp{{{labels}}} {}",
            self.walshadow_reconcile_last_success_timestamp
        );
        println!(
            "walshadow_reconcile_duration_seconds{{{labels}}} {}",
            self.walshadow_reconcile_duration_seconds
        );
    }
}

async fn scan(
    args: &Args,
    client: &mut tokio_postgres::Client,
    session: &mut Session<'_>,
    table: &Table,
) -> Result<(schema::Schema, Scan)> {
    let (schema, source) = postgres::scan(client, args, table).await?;
    let view = session.scan(table, &schema).await?;
    Ok((schema, Scan::compare(source, view, args.oracle)))
}

async fn run(args: &Args) -> Result<Vec<Report<'_>>> {
    let config = args.load()?;
    let mut session = Session::new(args, &config)?;
    let before = session.check(None).await?;
    let mut client = postgres::connect(&config.postgres, args).await?;
    postgres::standby(&client, &config.postgres, args, before).await?;
    let mut reports = Vec::new();
    for table in &args.table {
        let started = Instant::now();
        let (schema, first) = scan(args, &mut client, &mut session, table).await?;
        let comparison = if args.oracle || first.equal() {
            first.report(None)
        } else {
            sleep(Duration::from_secs(args.settle_secs)).await;
            let (current, second) = scan(args, &mut client, &mut session, table).await?;
            if current != schema {
                return Err("PostgreSQL schema changed during settle window");
            }
            second.report(Some(&first))
        };
        reports.push(Report {
            tenant: &args.tenant,
            schema: &table.namespace,
            table: &table.name,
            walshadow_reconcile_mismatched_rows: comparison.confirmed(),
            walshadow_reconcile_last_success_timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| "invalid system clock")?
                .as_secs(),
            walshadow_reconcile_duration_seconds: started.elapsed().as_secs_f64(),
            comparison,
        });
    }
    let after = session.check(Some(before)).await?;
    postgres::standby(&client, &config.postgres, args, after).await?;
    Ok(reports)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) if !error.use_stderr() => error.exit(),
        Err(_) => {
            eprintln!(r#"{{"status":"error","error":"invalid arguments, see --help"}}"#);
            return ExitCode::from(2);
        }
    };
    let result = timeout(Duration::from_secs(args.timeout_secs), run(&args))
        .await
        .unwrap_or(Err("run timeout"));
    let reports = match result {
        Ok(reports) => reports,
        Err(error) => {
            let message = json!({"status": "error", "error": error});
            if args.prometheus {
                eprintln!("{message}");
            } else {
                println!("{message}");
            }
            return ExitCode::from(2);
        }
    };
    let (status, code) = if reports
        .iter()
        .any(|r| r.walshadow_reconcile_mismatched_rows > 0)
    {
        ("mismatch", 1)
    } else if reports.iter().any(|r| r.comparison.unsettled_rows > 0) {
        ("unsettled", 3)
    } else {
        ("equal", 0)
    };
    if args.prometheus {
        for report in reports {
            report.metrics();
        }
    } else {
        println!(
            "{}",
            json!({"status": status, "oracle": args.oracle, "tables": reports})
        );
    }
    ExitCode::from(code)
}

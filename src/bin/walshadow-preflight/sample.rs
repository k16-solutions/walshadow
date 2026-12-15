use tokio_postgres::Client;
use walshadow::pg::quote_ident;
use walshadow::schema::{NUMERICOID, RelName, TIMETZOID};
use walshadow::snowflake::types::{SnowflakeType, type_for};

use super::Severity::{self, Blocker, Warning};
use super::{Check, Report};

pub struct Column<'a> {
    name: &'a str,
    condition: String,
    severity: Severity,
    code: &'static str,
    fix: String,
}

impl<'a> Column<'a> {
    pub fn new(name: &'a str, oid: u32, typmod: i32) -> Option<Self> {
        let field = quote_ident(name);
        let mapped = type_for(oid, typmod);
        let mut severity = Blocker;
        let (condition, code, fix) = match mapped {
            SnowflakeType::Float => (
                format!("{field} IN ('NaN', '-Infinity', 'Infinity')"),
                "nonfinite_float",
                "Replace non-finite values before loading FLOAT".into(),
            ),
            SnowflakeType::Number { precision, scale } if oid == NUMERICOID => (
                format!(
                    "abs({field}) >= 1e{}::numeric OR scale({field}) > {scale}",
                    precision - scale
                ),
                "number_range",
                format!(
                    "Replace non-finite or out-of-range values before loading {}",
                    mapped.sql()
                ),
            ),
            SnowflakeType::Text if oid == NUMERICOID => {
                severity = Warning;
                (
                    format!("{field} IN ('NaN', '-Infinity', 'Infinity')"),
                    "nonfinite_numeric_text",
                    "Review non-finite numeric values preserved as text".into(),
                )
            }
            SnowflakeType::Date | SnowflakeType::TimestampNtz | SnowflakeType::TimestampTz => (
                format!("{field} < '0001-01-01' OR {field} >= '10000-01-01'"),
                "date_range",
                "Use finite dates and timestamps in years 0001 through 9999 UTC".into(),
            ),
            SnowflakeType::Time => (
                format!("{field} >= TIME '24:00:00'"),
                "time_range",
                "Use a time before 24:00:00".into(),
            ),
            SnowflakeType::Text if oid == TIMETZOID => (
                format!("{field}::time >= TIME '24:00:00'"),
                "time_range",
                "Use a time before 24:00:00".into(),
            ),
            _ => return None,
        };
        Some(Self {
            name,
            condition,
            severity,
            code,
            fix,
        })
    }
}

pub async fn inspect(
    db: &Client,
    name: &RelName,
    checks: &[Column<'_>],
    limit: u32,
    report: &mut Report,
) -> Check<()> {
    let columns = checks
        .iter()
        .map(|c| quote_ident(c.name))
        .collect::<Vec<_>>()
        .join(",");
    let counts = checks
        .iter()
        .map(|c| format!("count(*) FILTER (WHERE {})", c.condition))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT count(*), ARRAY[{counts}] FROM
         (SELECT {columns} FROM ONLY {}.{} WHERE ctid <= '(127,65534)'::tid LIMIT $1) AS sample",
        quote_ident(&name.namespace),
        quote_ident(&name.name),
    );
    let row = db.query_one(&sql, &[&i64::from(limit)]).await.map_err(|_| {
        "Sampling stopped for this database. Check SELECT privilege, row security, locks and timeout"
    })?;
    report.sampled_tables += 1;
    report.sampled_rows += row.get::<_, i64>(0);
    for (check, count) in checks.iter().zip(row.get::<_, Vec<i64>>(1)) {
        if count > 0 {
            report.finding(
                check.severity,
                check.code,
                Some(name),
                Some(check.name),
                &check.fix,
            );
        }
    }
    Ok(())
}

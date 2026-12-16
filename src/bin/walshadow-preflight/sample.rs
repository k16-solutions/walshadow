use serde_json::Value;
use tokio_postgres::{Client, SimpleQueryMessage};
use walshadow::pg::quote_ident;
use walshadow::schema::{NUMERICOID, RelName, TIMETZOID};
use walshadow::snowflake::types::{SnowflakeType, type_for};

use super::Severity::{self, Blocker, Warning};
use super::{Check, KeyExample, Report};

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

fn sample_query(name: &RelName, checks: &[Column<'_>], key: &[&str], limit: u32) -> String {
    let columns = checks
        .iter()
        .map(|c| c.name)
        .chain(key.iter().copied())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(quote_ident)
        .collect::<Vec<_>>()
        .join(",");
    let aggregate = if key.is_empty() {
        "count(*)".to_owned()
    } else {
        let names = key
            .iter()
            .map(|name| quote_ident(name))
            .collect::<Vec<_>>()
            .join(",");
        format!(r#"min(encode(sha256(record_send(ROW({names}))), 'hex') COLLATE "C")"#)
    };
    let findings = checks
        .iter()
        .map(|c| format!("{aggregate} FILTER (WHERE {})", c.condition))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "SET LOCAL enable_seqscan = off;
         PREPARE ws_sample AS SELECT count(*), ARRAY[{findings}] FROM
         (SELECT {columns} FROM ONLY {}.{} WHERE ctid <= '(127,65534)'::tid LIMIT {limit}) AS sample;
         EXPLAIN (FORMAT JSON, COSTS OFF) EXECUTE ws_sample",
        quote_ident(&name.namespace),
        quote_ident(&name.name),
    )
}

pub async fn inspect(
    db: &mut Client,
    name: &RelName,
    checks: &[Column<'_>],
    key: &[&str],
    limit: u32,
    report: &mut Report,
) -> Check<()> {
    let sql = sample_query(name, checks, key, limit);
    let failed = "Sampling stopped for this database. Check SELECT privilege, row security, locks and timeout";
    let unbounded =
        "Sampling requires a Tid Range Scan. Check enable_tidscan and the table access method";
    let tx = db.transaction().await.map_err(|_| failed)?;
    let plan = tx
        .simple_query(&sql)
        .await
        .map_err(|_| failed)?
        .into_iter()
        .find_map(|msg| {
            let SimpleQueryMessage::Row(row) = msg else {
                return None;
            };
            serde_json::from_str::<Value>(row.get(0)?).ok()
        })
        .ok_or(unbounded)?;
    let mut node = &plan[0]["Plan"];
    while let Some(children) = node["Plans"].as_array() {
        let [child] = children.as_slice() else {
            return Err(unbounded);
        };
        node = child;
    }
    if node["Node Type"] != "Tid Range Scan" {
        return Err(unbounded);
    }
    let row = tx
        .query_one("EXECUTE ws_sample", &[])
        .await
        .map_err(|_| failed)?;
    tx.batch_execute("DEALLOCATE ws_sample")
        .await
        .map_err(|_| failed)?;
    tx.commit().await.map_err(|_| failed)?;
    report.sampled_tables += 1;
    report.sampled_rows += row.get::<_, i64>(0);
    if key.is_empty() {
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
    } else {
        for (check, digest) in checks.iter().zip(row.get::<_, Vec<Option<String>>>(1)) {
            if let Some(sha256) = digest {
                report
                    .finding(
                        check.severity,
                        check.code,
                        Some(name),
                        Some(check.name),
                        &check.fix,
                    )
                    .example_key = Some(KeyExample {
                    columns: key.iter().map(|name| (*name).to_owned()).collect(),
                    sha256,
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use walshadow::schema::FLOAT8OID;

    #[test]
    fn sampling_quotes_keys_once_and_stays_bounded() {
        let name = RelName::new("s\"chema", "items");
        let checks = [Column::new("a\"b", FLOAT8OID, -1).unwrap()];
        let simple = sample_query(&name, &checks, &[], 1);
        assert!(simple.contains("count(*) FILTER"));
        assert!(simple.contains(r#"SELECT "a""b" FROM ONLY "s""chema"."items""#));
        assert!(!simple.contains("record_send"));
        let keyed = sample_query(&name, &checks, &["shard", "a\"b"], 10000);
        assert!(keyed.contains(r#"sha256(record_send(ROW("shard","a""b")))"#));
        assert!(keyed.contains(r#"SELECT "a""b","shard" FROM ONLY "s""chema"."items""#));
        for (sql, limit) in [(simple, 1), (keyed, 10000)] {
            assert!(sql.contains(&format!("WHERE ctid <= '(127,65534)'::tid LIMIT {limit})")));
            assert!(sql.ends_with("EXPLAIN (FORMAT JSON, COSTS OFF) EXECUTE ws_sample"));
        }
    }
}

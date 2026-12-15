use crate::Result;
use crate::config::Config;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub replay: u64,
    ack: u64,
    rows: u64,
    backfill: u64,
    merges: u64,
    view_changes: [u64; 5],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quiet {
    pub uptime: u64,
    pub progress: Progress,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub system_id: u64,
    pub timeline: u32,
    pub quiet: Option<Quiet>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reading {
    Behind,
    Ready(Snapshot),
}

const INVALID: &str = "missing or invalid Walshadow metrics";
const AMBIGUOUS: &str = "ambiguous Walshadow metrics";
const IDENTITY: &str = "expected the active Snowflake tenant and configured PostgreSQL database";
const BUSY: &str = "Snowflake apply or source quiescence unconfirmed";

fn integer(text: &str) -> Result<u64> {
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    text.parse().map_err(|_| INVALID)
}

pub fn read(text: &str, config: &Config, target: Option<u64>) -> Result<Reading> {
    let text = text.strip_suffix("\n# EOF\n").ok_or(INVALID)?;
    let tenant = format!(r#"tenant="{}""#, config.tenant);
    let database = format!(r#"database="{}","#, config.postgres.database);
    let snowflake = format!(
        r#"dbname="{}",phase="active",destination="snowflake""#,
        config.postgres.database
    );
    let mut samples = BTreeMap::new();
    let mut system_id = None;
    for line in text.lines() {
        if line == "# EOF" {
            return Err(INVALID);
        }
        let Some(line) = line.strip_prefix("walshadow_") else {
            continue;
        };
        let (key, value) = line.rsplit_once(' ').ok_or(INVALID)?;
        let (name, labels) = if let Some((name, labels)) = key.split_once('{') {
            (name, labels.strip_suffix('}').ok_or(INVALID)?)
        } else {
            (key, "")
        };
        let labels = match name {
            "source_info" => {
                let id = labels
                    .strip_prefix("system_id=\"")
                    .and_then(|s| s.strip_suffix('"'))
                    .ok_or(INVALID)?;
                if value != "1" || system_id.replace(integer(id)?).is_some() {
                    return Err(INVALID);
                }
                continue;
            }
            "source_mode"
                if target.is_some() && labels != r#"mode="streaming""# && value != "0" =>
            {
                return Err(BUSY);
            }
            "source_timeline"
            | "uptime_seconds_total"
            | "position_lsn"
            | "source_mode"
            | "pending_outstanding_xids"
            | "pending_undecidable_xids" => labels,
            "config_backfills_pending" => {
                let Some(mode) = labels.strip_prefix(&database) else {
                    continue;
                };
                mode
            }
            "tenant_info"
            | "tenant_ack_lsn"
            | "tenant_resume_safe_lsn"
            | "tenant_lag_bytes"
            | "tenant_decoder_commit_lsn"
            | "tenant_queue_depth"
            | "tenant_xacts_active"
            | "tenant_rows_emitted_total"
            | "tenant_backfill_copy_rows"
            | "snowflake_batches"
            | "snowflake_oldest_unapplied_seconds"
            | "snowflake_merges_in_flight"
            | "snowflake_open_snapshots"
            | "snowflake_schema_barrier_blocked"
            | "snowflake_apply_failed"
            | "snowflake_backoff_seconds"
            | "snowflake_merge_seconds_count"
            | "snowflake_generation_ops_total" => {
                let (id, rest) = labels.split_once(',').unwrap_or((labels, ""));
                if id != tenant {
                    if labels.split(',').any(|l| l == tenant) {
                        return Err(INVALID);
                    }
                    continue;
                }
                match name {
                    "tenant_info" => {
                        if rest != snowflake {
                            return Err(IDENTITY);
                        }
                        ""
                    }
                    "snowflake_batches" => match rest {
                        r#"phase="queued""# | r#"phase="verified""# | r#"phase="applied""# => rest,
                        _ => return Err(INVALID),
                    },
                    "snowflake_generation_ops_total" => rest,
                    _ if rest.is_empty() => "",
                    _ => return Err(INVALID),
                }
            }
            _ => continue,
        };
        if samples.insert((name, labels), value).is_some() {
            return Err(AMBIGUOUS);
        }
    }
    let get = |name, labels| samples.get(&(name, labels)).copied().ok_or(INVALID);
    let number = |name| integer(get(name, "")?);
    if number("tenant_info")? != 1 {
        return Err(IDENTITY);
    }
    let snapshot = Snapshot {
        system_id: system_id.ok_or(INVALID)?,
        timeline: number("source_timeline")?.try_into().map_err(|_| INVALID)?,
        quiet: None,
    };
    let Some(target) = target else {
        return Ok(Reading::Ready(snapshot));
    };
    let ack = number("tenant_ack_lsn")?;
    if ack < target {
        return Ok(Reading::Behind);
    }
    let replay = integer(get("position_lsn", r#"at="source_head""#)?)?;
    let resume = number("tenant_resume_safe_lsn")?;
    let lag = number("tenant_lag_bytes")?;
    let generation = |labels| integer(get("snowflake_generation_ops_total", labels)?);
    // The idle ack is a record start. Tenant lag runs to the router's record end.
    if get("source_mode", r#"mode="streaming""#)? != "1"
        || ack != number("tenant_decoder_commit_lsn")?
        || ack != resume
        || lag == 0
        || resume.checked_add(lag) != Some(replay)
        || number("tenant_queue_depth")? != 0
        || number("tenant_xacts_active")? != 0
        || number("pending_outstanding_xids")? != 0
        || number("pending_undecidable_xids")? != 0
        || get("config_backfills_pending", r#"mode="copy""#)? != "0"
        || get("config_backfills_pending", r#"mode="base_backup""#)? != "0"
        || get("config_backfills_pending", r#"mode="object_store""#)? != "0"
        || get("snowflake_batches", r#"phase="queued""#)? != "0"
        || get("snowflake_batches", r#"phase="verified""#)? != "0"
        || number("snowflake_merges_in_flight")? != 0
        || number("snowflake_open_snapshots")? != 0
        || number("snowflake_schema_barrier_blocked")? != 0
        || number("snowflake_apply_failed")? != 0
        || !matches!(get("snowflake_oldest_unapplied_seconds", "")?, "0" | "0.0")
        || !matches!(get("snowflake_backoff_seconds", "")?, "0" | "0.0")
    {
        return Err(BUSY);
    }
    Ok(Reading::Ready(Snapshot {
        quiet: Some(Quiet {
            uptime: number("uptime_seconds_total")?,
            progress: Progress {
                replay,
                ack,
                rows: number("tenant_rows_emitted_total")?,
                backfill: number("tenant_backfill_copy_rows")?,
                merges: number("snowflake_merge_seconds_count")?,
                view_changes: [
                    generation(r#"op="snapshot",phase="published""#)?,
                    generation(r#"op="truncate",phase="published""#)?,
                    generation(r#"op="schema",phase="published""#)?,
                    generation(r#"op="rename",phase="published""#)?,
                    generation(r#"op="drop",phase="retired""#)?,
                ],
            },
        }),
        ..snapshot
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    include!("../tests/common/scrape.rs");

    const INFO: &str = r#"walshadow_tenant_info{tenant="test",dbname="trial",phase="active",destination="snowflake"} 1"#;

    #[test]
    fn require_complete_evidence_at_the_exact_wal_position() {
        let mut config: Config = toml::from_str(include_str!("../example.toml")).unwrap();
        config.tenant = "fixture".into();
        config.postgres.database = "postgres".into();
        let ack = (1 << 53) + 8;
        let system = u64::MAX - 2;
        let text = quiet_scrape(system, ack, ack + 64, 23);
        let check = |text: &str| read(text, &config, Some(ack));
        assert_eq!(
            check(&text),
            Ok(Reading::Ready(Snapshot {
                system_id: system,
                timeline: 1,
                quiet: Some(Quiet {
                    uptime: 23,
                    progress: Progress {
                        replay: ack + 64,
                        ack,
                        rows: 4,
                        backfill: 3,
                        merges: 2,
                        view_changes: [1, 0, 0, 0, 0],
                    },
                })
            }))
        );
        assert_eq!(read(&text, &config, Some(ack + 1)), Ok(Reading::Behind));
        let paused = text.replace(r#"mode="archive"} 0"#, r#"mode="archive"} 1"#);
        assert_eq!(check(&paused), Err(BUSY));
        assert_eq!(
            read(&paused, &config, None),
            Ok(Reading::Ready(Snapshot {
                system_id: system,
                timeline: 1,
                quiet: None,
            }))
        );
        assert_eq!(
            check(&text.replace(r#"phase="applied""#, r#"phase="unknown""#)),
            Err(INVALID)
        );
        assert_eq!(
            check(&text.replace("outstanding_xids 0", "outstanding_xids 1")),
            Err(BUSY)
        );
        for line in text.lines().filter(|line| line.starts_with("walshadow_")) {
            if line.contains(r#"tenant="another""#)
                || line.contains(r#"database="other""#)
                || line.contains(r#"mode="archive""#)
                || line.contains(r#"phase="applied""#)
                || line.contains("outbox_bytes")
            {
                continue;
            }
            let missing = text.replace(&format!("{line}\n"), "");
            assert!(check(&missing).is_err(), "missing {line}");
            let duplicate = text.replace(line, &format!("{line}\n{line}"));
            assert!(check(&duplicate).is_err(), "duplicate {line}");
        }
    }

    #[test]
    fn never_round_an_ack_to_meet_the_target() {
        let config = toml::from_str(include_str!("../example.toml")).unwrap();
        let target = (1 << 53) + 1;
        let sample = |ack| {
            format!(
                "{INFO}\nwalshadow_source_info{{system_id=\"1\"}} 1\nwalshadow_source_timeline 1\nwalshadow_tenant_ack_lsn{{tenant=\"test\"}} {ack}\n# EOF\n"
            )
        };
        assert_eq!(
            read(&sample("9007199254740992"), &config, Some(target)),
            Ok(Reading::Behind)
        );
        assert_eq!(integer("9007199254740993"), Ok(target));
        assert_eq!(integer("18446744073709551615"), Ok(u64::MAX));
        for bad in [
            "9007199254740992.0",
            "9e15",
            "NaN",
            "18446744073709551616",
            "+42",
            "1 2",
        ] {
            assert!(read(&sample(bad), &config, Some(target)).is_err());
        }
    }

    #[test]
    fn require_one_complete_unambiguous_scrape() {
        let config = toml::from_str(include_str!("../example.toml")).unwrap();
        let legacy = format!(
            "{}\n# EOF\n",
            INFO.replace(r#",destination="snowflake""#, "")
        );
        assert_eq!(read(&legacy, &config, None), Err(IDENTITY));
        assert_eq!(read(&legacy, &config, Some(1)), Err(IDENTITY));
        assert_eq!(
            read(&legacy.replace("} 1", "} 0"), &config, None),
            Err(IDENTITY)
        );
        for invalid in [
            format!("{INFO}\n"),
            format!("{INFO}# EOF\n"),
            format!("{INFO}\n# EOF\n# EOF\n"),
            format!("{INFO}\n{INFO}\n# EOF\n"),
            format!("{}\n# EOF\n", INFO.replace("} 1", " 1")),
            format!("{INFO}\nwalshadow_source_info{{system_id=\"1.0\"}} 1\n# EOF\n"),
            format!(
                "{INFO}\nwalshadow_source_info{{system_id=\"1\"}} 1\nwalshadow_source_info{{system_id=\"2\"}} 1\n# EOF\n"
            ),
            format!("{INFO}\nwalshadow_tenant_ack_lsn{{tenant=\"test\",extra=\"x\"}} 2\n# EOF\n"),
            format!(
                "{INFO}\nwalshadow_tenant_info{{dbname=\"other\",tenant=\"test\",phase=\"detached\"}} 1\n# EOF\n"
            ),
        ] {
            assert!(read(&invalid, &config, None).is_err());
        }
    }
}

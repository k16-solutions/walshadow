use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::snowflake::Keyed;

pub const DEFAULT_MAX_BACKOFF_SECS: u64 = 3600;

crate::label_class! {
    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum DetachReason {
        Stall => "stall",
        Lag => "lag",
        Error => "error",
        Open => "open",
        Attach => "attach",
        Operator => "operator",
    }
}

pub fn sanitized_detail(detail: &str) -> String {
    use regex_automata::meta::Regex;
    use std::sync::LazyLock;

    static FIELDS: LazyLock<Option<Regex>> = LazyLock::new(|| {
        Regex::new_many(&[
            r"://\S*",
            r#"(?is)(?:password|passwd|token|secret|api[_-]?key|private[_-]?key)["']?\s*[:=]\s*(?:'(?:''|\\.|[^'\\])*'|"(?:""|\\.|[^"\\])*"|.*)"#,
            r#"(?is)(?:authorization["']?\s*[:=]|-----begin |bearer\s+|password\s+['"]).*"#,
        ]).ok()
    });
    let Some(fields) = &*FIELDS else {
        return "sensitive diagnostic withheld".to_owned();
    };
    let mut rest = detail;
    let mut out = String::new();
    while out.len() < 512 {
        let Some(field) = fields.find(rest) else {
            out.push_str(rest);
            break;
        };
        let (prefix, tail) = rest.split_at(field.start());
        let (sensitive, suffix) = tail.split_at(field.len());
        out.push_str(prefix);
        match field.pattern().as_usize() {
            0 => {
                out.push_str("://");
                let address = sensitive.trim_start_matches("://");
                let (location, query) = address
                    .split_once(['?', '#'])
                    .map_or((address, None), |(l, q)| (l, Some(q)));
                let host = location.rsplit_once('@').map_or(location, |(_, h)| h);
                if query.is_some_and(|q| q.contains('@')) || fields.is_match(host) {
                    out.push_str("***");
                } else {
                    if location != host {
                        out.push_str("***@");
                    }
                    out.push_str(host);
                    if query.is_some() {
                        out.push_str("?***");
                    }
                }
            }
            1 => {
                if let Some((key, _)) = sensitive.split_once(['=', ':']) {
                    out.push_str(key.trim_end());
                }
                out.push_str("='***'");
            }
            _ => out.push_str("***"),
        }
        rest = suffix;
    }
    let mut text = out.replace(char::is_control, " ");
    text.truncate(text.floor_char_boundary(512));
    text
}

impl DetachReason {
    pub fn is_eviction(self) -> bool {
        !matches!(self, Self::Operator)
    }

    pub fn eviction_index(self) -> Option<usize> {
        self.is_eviction().then(|| self.index())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvictionBackoff {
    pub initial: Duration,
    pub max: Duration,
}

impl EvictionBackoff {
    pub fn from_secs(initial_secs: Option<u64>, max_secs: Option<u64>) -> Result<Option<Self>> {
        match (initial_secs, max_secs) {
            (None, None) => Ok(None),
            (None, Some(_)) => bail!(Keyed::new(
                "tenants.retry_max_backoff_secs",
                "[tenants] retry_max_backoff_secs requires retry_initial_backoff_secs",
            )),
            (Some(0), _) => bail!(Keyed::new(
                "tenants.retry_initial_backoff_secs",
                "[tenants] retry_initial_backoff_secs must be greater than 0",
            )),
            (Some(initial), max) => {
                let max = max.unwrap_or_else(|| initial.max(DEFAULT_MAX_BACKOFF_SECS));
                ensure!(
                    max >= initial,
                    Keyed::new(
                        "tenants.retry_max_backoff_secs",
                        "[tenants] retry_max_backoff_secs must be >= retry_initial_backoff_secs",
                    )
                );
                Ok(Some(Self {
                    initial: Duration::from_secs(initial),
                    max: Duration::from_secs(max),
                }))
            }
        }
    }

    pub fn delay(&self, eviction_count: u32) -> Duration {
        let shift = eviction_count.saturating_sub(1).min(63);
        let factor = 1u64 << shift;
        let secs = self
            .initial
            .as_secs()
            .saturating_mul(factor)
            .min(self.max.as_secs());
        Duration::from_secs(secs)
    }
}

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn format_utc_secs(unix_secs: u64) -> String {
    const DAY_SECS: u64 = 86_400;
    let days = (unix_secs / DAY_SECS) as i64;
    let rem = unix_secs % DAY_SECS;
    let (year, month, day) = walrus::time::civil_from_days(days);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_keep_login_errors_and_mask_only_credential_material() {
        for (detail, expected) in [
            (
                r#"password authentication failed for user "loader""#,
                r#"password authentication failed for user "loader""#,
            ),
            (
                "HTTP 403 from https://tenant.example/api/v2/statements",
                "HTTP 403 from https://tenant.example/api/v2/statements",
            ),
            (
                "failed postgres://loader:canary@host/db?sslmode=require&password=canary retry",
                "failed postgres://***@host/db?*** retry",
            ),
            (
                "HTTP 503 https://warehouse.example/service?sig=canary#canary refused",
                "HTTP 503 https://warehouse.example/service?*** refused",
            ),
            (
                "login postgres://user:canary?x@host/db rejected",
                "login postgres://*** rejected",
            ),
            (
                "login postgres://user:canary#fragment@host/db",
                "login postgres://***",
            ),
            (
                "refused https://db/path/password=canary",
                "refused https://***",
            ),
            (
                "bad https://db/?key=opaque@canary blocked",
                "bad https://*** blocked",
            ),
            (
                "read https://name:canary@[::1]:443/db",
                "read https://***@[::1]:443/db",
            ),
            ("denied passwd=canary with spaces", "denied passwd='***'"),
            (
                "failed PASSWORD = 'two words canary' host=db",
                "failed PASSWORD='***' host=db",
            ),
            (
                r#"bad password="escaped \" canary" port=5432"#,
                "bad password='***' port=5432",
            ),
            (
                "db password='can''ary' rejected",
                "db password='***' rejected",
            ),
            ("db password='unterminated canary", "db password='***'"),
            ("invalid access_token=canary", "invalid access_token='***'"),
            (
                "login error client_secret: canary",
                "login error client_secret='***'",
            ),
            ("http 401 Authorization: Bearer canary", "http 401 ***"),
            (
                "invalid -----BEGIN PRIVATE KEY-----\ncanary\n-----END PRIVATE KEY-----",
                "invalid ***",
            ),
            ("source\nunreachable\u{001b}", "source unreachable "),
        ] {
            let result = sanitized_detail(detail);
            assert_eq!(result, expected);
            assert_eq!(sanitized_detail(&result), result);
        }
        let long_url = format!("no route postgres://canary:{}@db/app", "a".repeat(600));
        assert_eq!(
            sanitized_detail(&long_url),
            "no route postgres://***@db/app"
        );
    }

    #[test]
    fn detach_reason_labels_and_eviction_indices_match() {
        assert_eq!(
            DetachReason::LABELS,
            ["stall", "lag", "error", "open", "attach", "operator"]
        );
        for reason in DetachReason::ALL {
            if reason.is_eviction() {
                assert_eq!(reason.eviction_index(), Some(reason.index()));
            } else {
                assert_eq!(reason.eviction_index(), None);
            }
        }
        assert!(!DetachReason::Operator.is_eviction());

        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct Wrap {
            reason: DetachReason,
        }
        for reason in DetachReason::ALL {
            let encoded = toml::to_string(&Wrap { reason }).unwrap();
            assert_eq!(encoded.trim(), format!("reason = \"{}\"", reason.label()));
            let decoded: Wrap = toml::from_str(&encoded).unwrap();
            assert_eq!(decoded.reason, reason);
        }
    }

    #[test]
    fn eviction_backoff_validates_and_caps_exponential_delays() {
        assert_eq!(EvictionBackoff::from_secs(None, None).unwrap(), None);
        assert!(EvictionBackoff::from_secs(None, Some(60)).is_err());
        assert!(EvictionBackoff::from_secs(Some(0), None).is_err());
        assert!(EvictionBackoff::from_secs(Some(60), Some(30)).is_err());

        let default_cap = EvictionBackoff::from_secs(Some(30), None).unwrap().unwrap();
        assert_eq!(default_cap.initial, Duration::from_secs(30));
        assert_eq!(
            default_cap.max,
            Duration::from_secs(DEFAULT_MAX_BACKOFF_SECS)
        );

        let large_initial = EvictionBackoff::from_secs(Some(7200), None)
            .unwrap()
            .unwrap();
        assert_eq!(large_initial.max, Duration::from_secs(7200));

        let b = EvictionBackoff::from_secs(Some(10), Some(50))
            .unwrap()
            .unwrap();
        assert_eq!(b.delay(0), Duration::from_secs(10));
        assert_eq!(b.delay(1), Duration::from_secs(10));
        assert_eq!(b.delay(2), Duration::from_secs(20));
        assert_eq!(b.delay(3), Duration::from_secs(40));
        assert_eq!(b.delay(4), Duration::from_secs(50));
        assert_eq!(b.delay(100), Duration::from_secs(50));
    }

    #[test]
    fn utc_timestamps_format_as_rfc3339() {
        assert_eq!(format_utc_secs(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_utc_secs(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(format_utc_secs(1_709_251_199), "2024-02-29T23:59:59Z");
        assert!(now_unix_secs() > 1_700_000_000);
    }
}

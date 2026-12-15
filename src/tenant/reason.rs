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
    let detail = &detail[..detail.floor_char_boundary(512)];
    let lower = detail.to_ascii_lowercase();
    if [
        "://",
        "password",
        "passwd",
        "authorization:",
        "token=",
        "secret=",
        "-----begin ",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
    {
        return "sensitive diagnostic withheld".to_owned();
    }
    detail.replace(char::is_control, " ")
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

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};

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

impl DetachReason {
    pub const EVICTION_COUNT: usize = 5;
    pub const EVICTIONS: [Self; Self::EVICTION_COUNT] = [
        Self::Stall,
        Self::Lag,
        Self::Error,
        Self::Open,
        Self::Attach,
    ];

    pub fn is_eviction(self) -> bool {
        !matches!(self, Self::Operator)
    }

    pub fn eviction_index(self) -> Option<usize> {
        match self {
            Self::Stall => Some(0),
            Self::Lag => Some(1),
            Self::Error => Some(2),
            Self::Open => Some(3),
            Self::Attach => Some(4),
            Self::Operator => None,
        }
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
            (None, Some(_)) => {
                bail!("[tenants] retry_max_backoff_secs requires retry_initial_backoff_secs")
            }
            (Some(0), _) => bail!("[tenants] retry_initial_backoff_secs must be greater than 0"),
            (Some(initial), max) => {
                let max = max.unwrap_or_else(|| initial.max(DEFAULT_MAX_BACKOFF_SECS));
                ensure!(
                    max >= initial,
                    "[tenants] retry_max_backoff_secs ({max}) must be >= retry_initial_backoff_secs ({initial})"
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
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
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
        for (i, reason) in DetachReason::EVICTIONS.into_iter().enumerate() {
            assert!(reason.is_eviction());
            assert_eq!(reason.eviction_index(), Some(i));
            assert_eq!(reason.index(), i);
        }
        assert!(!DetachReason::Operator.is_eviction());
        assert_eq!(DetachReason::Operator.eviction_index(), None);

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

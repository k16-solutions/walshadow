use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};

const CADENCE: Duration = Duration::from_secs(15);

struct Sample {
    observed_ms: u64,
    heartbeat_ms: u64,
}

impl Sample {
    fn age_ms(&self) -> Result<u64> {
        ensure!(
            self.heartbeat_ms.saturating_sub(self.observed_ms) <= 1_000,
            "source heartbeat is more than one second in the future"
        );
        Ok(self.observed_ms.saturating_sub(self.heartbeat_ms))
    }
}

fn measurements(samples: &[Sample]) -> Result<Value> {
    ensure!(!samples.is_empty(), "no post-warmup heartbeat observations");
    let mut ages = Vec::with_capacity(samples.len());
    let mut series = Vec::with_capacity(samples.len());
    for sample in samples {
        let age = sample.age_ms()?;
        ages.push(age);
        series.push(json!({
            "observed_at_ms": sample.observed_ms,
            "heartbeat_at_ms": sample.heartbeat_ms,
            "heartbeat_freshness_seconds": age as f64 / 1_000.0,
        }));
    }
    ages.sort_unstable();
    let percentile = |p: usize| ages[(ages.len() * p).div_ceil(100) - 1];
    Ok(json!({
        "snowflake": {
            "p50_freshness_ms": percentile(50),
            "p95_freshness_ms": percentile(95),
            "p99_freshness_ms": percentile(99),
        },
        "heartbeat": series,
    }))
}

pub(crate) async fn observe(
    read: impl AsyncFn() -> Result<Option<u64>>,
    workload: impl Future<Output = Result<()>>,
) -> Result<()> {
    let finished = tokio::sync::Notify::new();
    let run = async {
        let result = workload.await;
        finished.notify_one();
        result
    };
    let mut samples = Vec::new();
    let observe = async {
        let mut tick = interval_at(Instant::now() + CADENCE, CADENCE);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        while let Some(heartbeat_ms) = timeout(CADENCE, read())
            .await
            .context("heartbeat read exceeded the sample interval")??
        {
            let observed_ms = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_millis()
                .try_into()?;
            samples.push(Sample {
                observed_ms,
                heartbeat_ms,
            });
            tokio::select! {
                biased;
                _ = finished.notified() => break,
                _ = tick.tick() => {}
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let (result, observations) = tokio::join!(biased; run, observe);
    result?;
    observations?;
    if !samples.is_empty() {
        println!("BENCH_HEARTBEAT {}", measurements(&samples)?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn finishing_load_does_not_discard_a_pending_read_failure() {
        let started = std::cell::Cell::new(false);
        let done = std::cell::Cell::new(false);
        let workload = async {
            started.set(true);
            tokio::task::yield_now().await;
            done.set(true);
            Ok(())
        };
        let result = observe(
            async || {
                assert!(started.get());
                assert!(!done.get());
                tokio::task::yield_now().await;
                assert!(done.get());
                anyhow::bail!("heartbeat unavailable")
            },
            workload,
        )
        .await;
        assert_eq!(result.unwrap_err().to_string(), "heartbeat unavailable");
    }

    #[test]
    fn nearest_rank_does_not_reorder_raw_observations() {
        let samples: Vec<_> = (1..=20)
            .rev()
            .map(|age| Sample {
                observed_ms: 50_000 - age,
                heartbeat_ms: 50_000 - age * 1_002,
            })
            .collect();
        let report = measurements(&samples).unwrap();
        assert_eq!(report["heartbeat"][0]["heartbeat_freshness_seconds"], 20.02);
        assert_eq!(report["heartbeat"][19]["heartbeat_at_ms"], 48_998);
        assert_eq!(
            report["snowflake"],
            json!({
                "p50_freshness_ms": 10_010,
                "p95_freshness_ms": 19_019,
                "p99_freshness_ms": 20_020,
            })
        );
    }

    #[test]
    fn invalid_samples_do_not_create_passing_numbers() {
        assert!(measurements(&[]).is_err());
        let future = |ms: u64| Sample {
            observed_ms: 100,
            heartbeat_ms: 100 + ms,
        };
        assert_eq!(
            measurements(&[future(1_000)]).unwrap()["snowflake"]["p95_freshness_ms"],
            0
        );
        assert!(measurements(&[future(1_001)]).is_err());
    }
}

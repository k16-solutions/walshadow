use std::{collections::BTreeMap, time::Duration};

use anyhow::Result;
use reqwest::StatusCode;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::tenant::reason::sanitized_detail;

tokio::task_local! {
    pub(super) static DELIVERY_ATTEMPT: ();
}

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error("Snowflake HTTP {status}: {detail}")]
    Http {
        status: StatusCode,
        code: Option<String>,
        detail: String,
    },
    #[error("Snowflake HTTP response body interrupted")]
    InterruptedBody(#[source] reqwest::Error),
    #[error("Snowflake channel did not commit batch before timeout")]
    CommitTimeout,
    #[error("Snowflake channel rejected {0} rows")]
    RejectedRows(u64),
    #[error("Snowflake apply receipt missing after commit")]
    ReceiptMissing,
    #[error("Snowflake receipt row count mismatch")]
    ReceiptMismatch,
    #[error("Snowflake batch is incomplete or has conflicting event payloads")]
    IncompleteBatch,
    #[error("Snowflake schema changed without a schema barrier")]
    SchemaMismatch,
    #[error("Snowflake delivery interrupted by shutdown")]
    Shutdown,
}

impl Failure {
    pub(super) fn is_auth_failure(&self) -> bool {
        let Self::Http { status, code, .. } = self else {
            return false;
        };
        *status == StatusCode::UNAUTHORIZED || matches!(code.as_deref(), Some("390144" | "390114"))
    }
}

pub(super) fn log_detail(error: &anyhow::Error) -> String {
    let chain = error.chain().map(|cause| {
        let Some(Failure::Http { status, code, .. }) = cause.downcast_ref::<Failure>() else {
            return cause.to_string();
        };
        format!(
            "Snowflake HTTP {status}, code {}",
            code.as_deref().unwrap_or("unknown")
        )
    });
    sanitized_detail(&chain.collect::<Vec<_>>().join(": "))
}

pub(super) fn retry_reason(error: &anyhow::Error) -> &'static str {
    match error.downcast_ref::<Failure>() {
        Some(failure) if failure.is_auth_failure() => "auth",
        Some(Failure::Http {
            status: StatusCode::TOO_MANY_REQUESTS,
            ..
        }) => "throttled",
        Some(Failure::Http { status, .. }) if status.is_server_error() => "server",
        Some(
            Failure::Http {
                status: StatusCode::REQUEST_TIMEOUT,
                ..
            }
            | Failure::CommitTimeout,
        ) => "timeout",
        _ if error.is::<super::stage::TransientUpload>() => "s3",
        _ if transient(error) => "transport",
        _ => "hard",
    }
}

pub(super) fn transient(error: &anyhow::Error) -> bool {
    if let Some(failure) = error.downcast_ref::<Failure>() {
        return match failure {
            Failure::Http { status, .. } => {
                !failure.is_auth_failure() && matches!(status.as_u16(), 408 | 429 | 500 | 502..=504)
            }
            Failure::CommitTimeout | Failure::InterruptedBody(_) => true,
            _ => false,
        };
    }
    error.is::<super::stage::TransientUpload>()
        || error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|e| e.is_timeout() || e.is_connect() || e.is_request() || e.is_body())
}

#[derive(Debug, Default)]
pub struct RetryStats {
    pub(crate) delivery: Option<std::sync::Arc<super::delivery_stats::DeliveryStats>>,
    pub retries: u64,
    pub transient: u64,
    pub failed: u64,
    delays: BTreeMap<u64, usize>,
}

impl RetryStats {
    pub fn backoff_ms(&self) -> u64 {
        self.delays.last_key_value().map_or(0, |(&ms, _)| ms)
    }

    /// A hard failure, or a transient one that backs off at the cap
    pub fn sustained(&self) -> bool {
        self.failed != 0 || self.backoff_ms() >= BASE_DELAY_MS << MAX_SHIFT
    }
}

#[derive(Debug)]
pub struct Retries {
    pub(super) tenant: String,
    status: watch::Sender<RetryStats>,
    pub(super) admission_stop: CancellationToken,
    pub(super) stop: CancellationToken,
    pub(super) wake: Notify,
}

impl Default for Retries {
    fn default() -> Self {
        let stop = CancellationToken::new();
        Self {
            tenant: String::new(),
            status: watch::Sender::default(),
            admission_stop: stop.child_token(),
            stop,
            wake: Notify::new(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Policy<'a> {
    Transport,
    Table(&'a str),
    Batch(&'a str),
    Outbox(&'a str),
}

#[derive(Debug, thiserror::Error)]
#[error("Snowflake table {0}")]
pub(super) struct BatchTable(pub String);

impl Retries {
    pub(super) fn new(
        tenant: &str,
        delivery: std::sync::Arc<super::delivery_stats::DeliveryStats>,
    ) -> Self {
        Self {
            tenant: tenant.to_owned(),
            status: watch::Sender::new(RetryStats {
                delivery: Some(delivery),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<RetryStats> {
        self.status.subscribe()
    }

    pub(super) fn stop_on_shutdown(&self, shutdown: CancellationToken) {
        let stop = self.stop.clone();
        let admission_stop = self.admission_stop.clone();
        let mut status = self.subscribe();
        crate::task_scope::detach(async move {
            tokio::select! {
                () = stop.cancelled() => return,
                () = shutdown.cancelled() => admission_stop.cancel(),
            }
            if status
                .wait_for(|s| s.transient != 0 || s.failed != 0)
                .await
                .is_ok()
            {
                stop.cancel();
            }
        });
    }

    pub(super) async fn run<T, F: Future<Output = Result<T>>>(
        &self,
        policy: Policy<'_>,
        mut operation: impl FnMut(bool) -> F,
    ) -> Result<T> {
        let mut retry = Retry {
            state: self,
            attempt: 0,
            failed: false,
            delay_ms: 0,
        };
        loop {
            let outcome = tokio::select! {
                biased;
                () = self.stop.cancelled() => return Err(Failure::Shutdown.into()),
                result = Box::pin(DELIVERY_ATTEMPT.scope((), operation(retry.attempt == 0))) => result,
            };
            let Err(error) = outcome else {
                return outcome;
            };
            let hard = !transient(&error);
            if (hard && !matches!(policy, Policy::Outbox(_)))
                || matches!(error.downcast_ref::<Failure>(), Some(Failure::Shutdown))
            {
                return Err(error);
            }
            if let Some(stats) = &self.status.borrow().delivery {
                let op = if matches!(policy, Policy::Outbox(_) | Policy::Batch(_)) {
                    "batch"
                } else {
                    "operation"
                };
                stats.traffic.retry(op, retry_reason(&error));
            }
            retry.wait(policy, hard, &error).await?;
        }
    }
}

struct Retry<'a> {
    state: &'a Retries,
    attempt: u32,
    failed: bool,
    delay_ms: u64,
}

const BASE_DELAY_MS: u64 = 500;
const MAX_SHIFT: u32 = 5;

fn delay_ms(attempt: u32) -> u64 {
    let half = BASE_DELAY_MS << attempt.min(MAX_SHIFT);
    half + Uuid::new_v4().as_u64_pair().0 % (half + 1)
}

impl Retry<'_> {
    async fn wait(&mut self, policy: Policy<'_>, hard: bool, error: &anyhow::Error) -> Result<()> {
        let ms = delay_ms(self.attempt);
        let wake = self.state.wake.notified();
        self.state.status.send_modify(|s| {
            if hard && !self.failed {
                s.failed += 1;
                if self.attempt != 0 {
                    s.transient -= 1;
                }
                self.failed = true;
            } else if self.attempt == 0 {
                s.transient += 1;
            }
            s.retries = s.retries.saturating_add(1);
            *s.delays.entry(ms).or_default() += 1;
        });
        self.delay_ms = ms;
        self.attempt = self.attempt.saturating_add(1);
        let tenant = self.state.tenant.as_str();
        let (table, batch) = match policy {
            Policy::Transport => (None, None),
            Policy::Table(table) => (Some(table), None),
            Policy::Batch(id) | Policy::Outbox(id) => (
                error.downcast_ref::<BatchTable>().map(|t| t.0.as_str()),
                Some(id),
            ),
        };
        let status = error.downcast_ref::<Failure>().and_then(|failure| {
            let Failure::Http { status, .. } = failure else {
                return None;
            };
            Some(status.as_u16())
        });
        let reason_class = match error.downcast_ref::<Failure>() {
            Some(Failure::ReceiptMissing) => "receipt_missing",
            Some(Failure::ReceiptMismatch) => "receipt_mismatch",
            Some(Failure::IncompleteBatch) => "incomplete_batch",
            Some(Failure::SchemaMismatch) => "schema_mismatch",
            Some(Failure::RejectedRows(_)) => "rejected_rows",
            Some(Failure::CommitTimeout) => "commit_timeout",
            _ => retry_reason(error),
        };
        let sanitized_error = log_detail(error);
        if hard {
            tracing::error!(target: "walshadow::snowflake", tenant, table, batch, status, reason_class, %sanitized_error, delay_ms = ms,
                "outbox apply needs attention, fix the cause and run ctl reload to retry now");
        } else {
            tracing::warn!(target: "walshadow::snowflake", tenant, table, batch, status, reason_class, %sanitized_error, delay_ms = ms,
                "transient destination failure, retrying");
        }
        tokio::select! {
            biased;
            () = self.state.stop.cancelled() => return Err(Failure::Shutdown.into()),
            () = wake, if self.failed => {},
            () = tokio::time::sleep(Duration::from_millis(ms)) => {},
        }
        self.state.status.send_modify(|s| self.end_sleep(s));
        Ok(())
    }

    fn end_sleep(&mut self, status: &mut RetryStats) {
        let Some(count) = status.delays.get_mut(&self.delay_ms) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            status.delays.remove(&self.delay_ms);
        }
        self.delay_ms = 0;
    }
}

impl Drop for Retry<'_> {
    fn drop(&mut self) {
        if self.attempt != 0 {
            self.state.status.send_modify(|s| {
                self.end_sleep(s);
                if self.failed {
                    s.failed -= 1;
                } else {
                    s.transient -= 1;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn http(status: u16) -> anyhow::Error {
        anyhow::Error::new(Failure::Http {
            status: StatusCode::from_u16(status).unwrap(),
            code: None,
            detail: "unavailable".into(),
        })
        .context("execute query")
    }

    #[test]
    fn http_logs_keep_context_and_code_without_statement_handles() {
        let error = anyhow::Error::new(Failure::Http {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: Some("100038".into()),
            detail: "100038 sqlState 22018 statement private-handle".into(),
        })
        .context("apply batch");
        assert_eq!(
            log_detail(&error),
            "apply batch: Snowflake HTTP 422 Unprocessable Entity, code 100038"
        );
    }

    #[test]
    fn only_typed_transient_failures_retry() {
        for code in [408, 429, 500, 502, 503, 504] {
            assert!(transient(&http(code)));
        }
        for code in [400, 401, 403, 404, 409, 422, 501] {
            assert!(!transient(&http(code)));
        }
        for e in [
            Failure::IncompleteBatch,
            Failure::ReceiptMismatch,
            Failure::SchemaMismatch,
            Failure::RejectedRows(1),
            Failure::Shutdown,
        ] {
            assert!(!transient(&anyhow::Error::new(e).context("HTTP 503")));
        }
        assert!(!transient(&anyhow::anyhow!(
            "Snowflake streaming append failed: HTTP 503 attempts exhausted"
        )));
        assert!(transient(&Failure::CommitTimeout.into()));
        assert!(transient(&crate::snowflake::stage::TransientUpload.into()));
    }

    #[test]
    fn backoff_doubles_with_jitter_and_stays_capped() {
        for attempt in [0, 1, 2, 3, 4, 5, 6, 64, u32::MAX] {
            let min = 500 << attempt.min(5);
            let values = (0..16).map(|_| delay_ms(attempt)).collect::<Vec<_>>();
            assert!(values.iter().all(|ms| (min..=min * 2).contains(ms)));
            assert!(values.iter().any(|ms| *ms != values[0]));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delivery_logs_distinguish_failures_and_sanitize_diagnostics() {
        use tracing_subscriber::prelude::*;

        let output = tempfile::NamedTempFile::new().unwrap();
        let _guard = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(output.reopen().unwrap())
            .finish()
            .set_default();
        let retries = Retries::default();
        for (failure, kind) in [
            (Failure::ReceiptMissing, "receipt_missing"),
            (Failure::ReceiptMismatch, "receipt_mismatch"),
            (Failure::IncompleteBatch, "incomplete_batch"),
            (Failure::SchemaMismatch, "schema_mismatch"),
            (Failure::RejectedRows(1), "rejected_rows"),
            (Failure::CommitTimeout, "commit_timeout"),
            (
                Failure::Http {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    code: Some("code-canary".to_owned()),
                    detail: "detail-canary".to_owned(),
                },
                "server",
            ),
        ] {
            let mut failure = Some(anyhow::Error::new(failure).context("token=context-canary"));
            retries
                .run(Policy::Outbox("test-batch"), |_| {
                    std::future::ready(failure.take().map_or(Ok(()), Err))
                })
                .await
                .unwrap();
            let log = std::fs::read_to_string(output.path()).unwrap();
            assert!(!log.contains("canary"));
            let line = log.lines().last().unwrap();
            assert!(line.contains(&format!("reason_class=\"{kind}\"")), "{line}");
            assert!(line.contains("sanitized_error=token='***'"), "{line}");
            if kind == "server" {
                assert!(line.contains("status=503"), "{line}");
            }
        }
        let mut failure = Some(anyhow::anyhow!("disk full").context("write batch"));
        retries
            .run(Policy::Outbox("test-batch"), |_| {
                std::future::ready(failure.take().map_or(Ok(()), Err))
            })
            .await
            .unwrap();
        let log = std::fs::read_to_string(output.path()).unwrap();
        let line = log.lines().last().unwrap();
        assert!(line.contains(r#"reason_class="hard""#), "{line}");
        assert!(line.contains("write batch: disk full"), "{line}");
    }

    #[tokio::test(start_paused = true)]
    async fn transient_failures_are_sustained_once_backoff_reaches_the_cap() {
        let retries = Retries::default();
        let mut status = retries.subscribe();
        let start = tokio::time::Instant::now();
        let run = retries.run(Policy::Transport, |_| async { Err::<(), _>(http(503)) });
        let failed = tokio::select! {
            result = run => panic!("retry ended: {result:?}"),
            failed = async { status.wait_for(RetryStats::sustained).await.unwrap().failed } => failed,
        };
        assert_eq!(failed, 0);
        let capped: u64 = (0..MAX_SHIFT).map(|shift| BASE_DELAY_MS << shift).sum();
        assert!(start.elapsed() >= Duration::from_millis(capped));
    }

    #[tokio::test(start_paused = true)]
    async fn long_outages_hold_the_same_delivery_and_clear_backoff() {
        for seconds in [600, 1_800, 3_600, 21_600] {
            let retries = Retries::default();
            let status = retries.subscribe();
            let start = tokio::time::Instant::now();
            let mut calls = 0;
            let result = retries
                .run(Policy::Transport, |first| {
                    assert_eq!(first, calls == 0);
                    calls += 1;
                    let ok = start.elapsed().as_secs() >= seconds;
                    async move {
                        if ok {
                            Ok("original-batch")
                        } else {
                            Err(http(503))
                        }
                    }
                })
                .await
                .unwrap();
            assert_eq!(result, "original-batch");
            assert!((seconds..=seconds + 32).contains(&start.elapsed().as_secs()));
            assert!(calls > 8);
            let stats = status.borrow();
            assert_eq!(stats.retries, calls - 1);
            assert_eq!(
                (stats.transient, stats.failed, stats.backoff_ms()),
                (0, 0, 0)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retry_state_tracks_each_failing_worker_until_success_or_cancellation() {
        let retries = Arc::new(Retries::default());
        let mut status = retries.subscribe();
        let worker = |status| {
            let retries = retries.clone();
            crate::task_scope::spawn(async move {
                retries
                    .run(Policy::Outbox("queued"), |first| async move {
                        if first { Err(http(status)) } else { Ok(()) }
                    })
                    .await
            })
        };
        let hard = worker(403);
        let soft = worker(503);
        status
            .wait_for(|s| s.failed == 1 && s.transient == 1)
            .await
            .unwrap();
        assert!((500..=1000).contains(&status.borrow().backoff_ms()));
        let started = tokio::time::Instant::now();
        retries.wake.notify_waiters();
        hard.await.unwrap().unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(status.borrow().failed, 0);
        assert_eq!(status.borrow().transient, 1);
        assert!(status.borrow().backoff_ms() > 0);
        soft.abort();
        assert!(soft.await.unwrap_err().is_cancelled());
        assert_eq!(status.borrow().backoff_ms(), 0);
        assert_eq!(status.borrow().transient, 0);
        assert_eq!(status.borrow().retries, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_interrupts_backoff_and_active_retries_but_allows_healthy_drain() {
        for in_flight in [false, true] {
            let retries = Arc::new(Retries::default());
            let mut status = retries.subscribe();
            let shutdown = CancellationToken::new();
            retries.stop_on_shutdown(shutdown.clone());
            let task = {
                let retries = retries.clone();
                crate::task_scope::spawn(async move {
                    retries
                        .run(Policy::Transport, |first| async move {
                            if first {
                                return Err(http(503));
                            }
                            std::future::pending::<Result<()>>().await
                        })
                        .await
                })
            };
            status
                .wait_for(|s| s.transient != 0 && (s.backoff_ms() == 0) == in_flight)
                .await
                .unwrap();
            let start = tokio::time::Instant::now();
            shutdown.cancel();
            let error = task.await.unwrap().unwrap_err();
            assert!(matches!(
                error.downcast_ref::<Failure>(),
                Some(Failure::Shutdown)
            ));
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert_eq!(status.borrow().transient, 0);
            assert_eq!(status.borrow().backoff_ms(), 0);
        }
        let retries = Retries::default();
        let shutdown = CancellationToken::new();
        retries.stop_on_shutdown(shutdown.clone());
        shutdown.cancel();
        tokio::task::yield_now().await;
        retries
            .run(Policy::Transport, |_| async { Ok(()) })
            .await
            .unwrap();
    }
}

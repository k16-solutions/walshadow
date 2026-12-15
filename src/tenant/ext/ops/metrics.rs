//! k16 fork: `tenant=` labelled series, attached to `ops::metrics` as its
//! `tenant` child module. See FORK.md.

use super::*;
use crate::tenant::{Registry as TenantRegistry, TenantDecl};

#[derive(Default)]
pub(crate) struct RegistryStatus {
    pub schema: String,
    pub accepted: BTreeMap<String, (String, TenantDecl)>,
    pub rejected: BTreeMap<String, &'static str>,
}

impl fmt::Debug for RegistryStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryStatus")
            .field("schema", &self.schema)
            .field("accepted", &self.accepted.keys())
            .field("rejected", &self.rejected)
            .finish()
    }
}

impl MetricsRegistry {
    pub(super) async fn fill_registry_metrics(&self, snapshot: &mut MetricsSnapshot) {
        let registry = self.registry.read().await;
        snapshot.tenant_registry_rejected_rows = registry.rejected.len() as u64;
        for tenant in &mut snapshot.tenants {
            if let Some((schema, revision)) = &tenant.registry_applied
                && (schema != &registry.schema
                    || registry
                        .accepted
                        .get(&tenant.id)
                        .is_none_or(|(current, _)| current != revision))
            {
                tenant.registry_applied = None;
            }
        }
    }

    pub async fn registry_revision(
        &self,
        registry: &TenantRegistry,
        decl: &TenantDecl,
    ) -> Option<(String, String)> {
        let TenantRegistry::Sql { schema, .. } = registry else {
            return None;
        };
        let rows = self.registry.read().await;
        let (revision, accepted) = rows.accepted.get(&decl.id)?;
        (schema == &rows.schema && accepted == decl).then(|| (schema.clone(), revision.clone()))
    }
}

/// One tenant's view: where it stands and how far it trails the pump
#[derive(Debug, Default, Clone, PartialEq)]
pub struct TenantMetrics {
    pub id: String,
    pub dbname: String,
    /// `priming`, `active` or `detached`
    pub phase: &'static str,
    pub registry_applied: Option<(String, String)>,
    pub ack_lsn: u64,
    pub resume_safe_lsn: u64,
    /// Bytes between the pump's routing position and the tenant's resume floor
    pub lag_bytes: u64,
    pub queue_depth: u64,
    pub xacts_active: u64,
    pub rows_emitted: u64,
    pub backfill_copy_rows: u64,
    /// Highest acknowledged commit `xact_time` (PG epoch µs); `None` until a commit is acknowledged
    pub ack_commit_ts: Option<i64>,
    pub replication_latency: HistogramSnapshot,
}

pub(super) fn encode_tenants(
    tenants: &[TenantMetrics],
    enc: &mut DescriptorEncoder<'_>,
) -> fmt::Result {
    if tenants.is_empty() {
        return Ok(());
    }
    let mut info = declare(
        enc,
        "walshadow_tenant_info",
        "Configured tenant: followed database and lifecycle phase.",
        MetricType::Gauge,
    )?;
    for t in tenants {
        info.encode_family(&[
            ("tenant", t.id.as_str()),
            ("dbname", t.dbname.as_str()),
            ("phase", t.phase),
        ])?
        .encode_gauge(&1u64)?;
    }
    let mut applied = declare(
        enc,
        "walshadow_tenant_registry_applied",
        "SQL registry row applied to the running tenant or reconciled after drain.",
        MetricType::Gauge,
    )?;
    for t in tenants {
        if let Some((schema, revision)) = &t.registry_applied {
            applied
                .encode_family(&[
                    ("tenant", t.id.as_str()),
                    ("registry_schema", schema),
                    ("revision", revision),
                ])?
                .encode_gauge(&1u64)?;
        }
    }
    type Pick = fn(&TenantMetrics) -> u64;
    let gauges: [(&str, &str, Pick); 6] = [
        (
            "walshadow_tenant_ack_lsn",
            "Tenant's contiguous destination acknowledgment.",
            |t| t.ack_lsn,
        ),
        (
            "walshadow_tenant_resume_safe_lsn",
            "Lowest position a restart replays for this tenant; the slot holds WAL back to the least of these.",
            |t| t.resume_safe_lsn,
        ),
        (
            "walshadow_tenant_lag_bytes",
            "Bytes between the pump's routing position and the tenant's resume floor.",
            |t| t.lag_bytes,
        ),
        (
            "walshadow_tenant_queue_depth",
            "Records queued for the tenant's decoder.",
            |t| t.queue_depth,
        ),
        (
            "walshadow_tenant_xacts_active",
            "Transactions the tenant is buffering.",
            |t| t.xacts_active,
        ),
        (
            "walshadow_tenant_backfill_copy_rows",
            "Rows the tenant's COPY initial loads shipped.",
            |t| t.backfill_copy_rows,
        ),
    ];
    for (name, help, pick) in gauges {
        let mut family = declare(enc, name, help, MetricType::Gauge)?;
        for t in tenants {
            family
                .encode_family(&[("tenant", t.id.as_str())])?
                .encode_gauge(&pick(t))?;
        }
    }
    gauge_series(
        enc,
        "walshadow_tenant_ack_commit_timestamp_seconds",
        "Highest source commit time in Unix seconds acknowledged by the tenant (high-water mark). Holds its value while the tenant is idle; absent until a commit is acknowledged, and restarting the daemon clears it until the next commit is acknowledged.",
        "tenant",
        tenants.iter().filter_map(|t| {
            t.ack_commit_ts
                .map(|pg_us| (t.id.as_str(), unix_seconds(pg_us)))
        }),
    )?;
    let mut rows = declare(
        enc,
        "walshadow_tenant_rows_emitted_total",
        "Rows the tenant's pipeline delivered to its destination.",
        MetricType::Counter,
    )?;
    for t in tenants {
        rows.encode_family(&[("tenant", t.id.as_str())])?
            .encode_counter::<NoLabelSet, _, u64>(&t.rows_emitted, None)?;
    }
    let mut latency = declare(
        enc,
        "walshadow_tenant_replication_latency_seconds",
        "Seconds from a transaction's commit on the source to the tenant acknowledging it, one observation per confirmed commit: 1ms doubling to 131s. Clock skew between source and host shifts every sample. Initial loads and table backfills are not counted.",
        MetricType::Histogram,
    )?;
    for t in tenants {
        let value = &t.replication_latency;
        latency
            .encode_family(&[("tenant", t.id.as_str())])?
            .encode_histogram::<NoLabelSet>(
                value.sum,
                value.count,
                value.encoded_buckets(),
                None,
            )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emit::pipeline::ack;
    use crate::emit::pipeline::fatal::Fatal;
    use crate::emit::stats::{EmitterStats, ReplicationLatency};
    use crate::pos::Monotone;

    #[test]
    fn tenant_families_propagate_a_refused_flush() {
        #[derive(Debug)]
        struct Pad(String);
        impl Collector for Pad {
            fn encode(&self, mut enc: DescriptorEncoder) -> fmt::Result {
                gauge(&mut enc, "walshadow_pad", &self.0, 0u64)?;
                encode_tenants(
                    &[TenantMetrics {
                        id: "acme".into(),
                        dbname: "finance".into(),
                        phase: "active",
                        registry_applied: Some(("walshadow".into(), "42:1700000000.000000".into())),
                        ..Default::default()
                    }],
                    &mut enc,
                )
            }
        }
        struct Refuse {
            allow: usize,
            offered: usize,
        }
        impl fmt::Write for Refuse {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.offered += s.len();
                if self.allow == 0 {
                    return Err(fmt::Error);
                }
                self.allow -= 1;
                Ok(())
            }
        }
        let name_at = |text: &str| text.split(' ').next().unwrap().to_owned();
        let mut families = std::collections::BTreeSet::new();
        let mut refused_in = std::collections::BTreeSet::new();
        for pad in (0..4096).step_by(8) {
            let mut registry = Registry::default();
            registry.register_collector(Box::new(Pad("p".repeat(pad))));
            let mut whole = String::new();
            text::encode(&mut whole, &registry).unwrap();
            families.extend(whole.split("# HELP ").skip(1).map(name_at));
            for allow in 0.. {
                let mut refuse = Refuse { allow, offered: 0 };
                if text::encode(&mut refuse, &registry).is_ok() {
                    break;
                }
                let (head, _) = whole[..refuse.offered].rsplit_once("# HELP ").unwrap();
                refused_in.insert(name_at(&whole[head.len() + "# HELP ".len()..]));
            }
        }
        refused_in.remove("walshadow_pad");
        families.remove("walshadow_pad");
        assert_eq!(refused_in, families);
    }

    #[test]
    fn render_labels_every_tenant_series() {
        let hist = ReplicationLatency::default();
        hist.observe(2_500_000);
        let out = render(MetricsSnapshot {
            tenants: vec![
                TenantMetrics {
                    id: "acme".into(),
                    dbname: "acme_db".into(),
                    phase: "active",
                    registry_applied: Some(("order".into(), "42:1700000000.000000".into())),
                    lag_bytes: 7,
                    rows_emitted: 3,
                    ack_commit_ts: Some(1_500_000),
                    replication_latency: hist.snapshot(1e6),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "globex".into(),
                    dbname: "globex_db".into(),
                    phase: "detached",
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        assert!(out.contains(
            "walshadow_tenant_info{tenant=\"acme\",dbname=\"acme_db\",phase=\"active\"} 1"
        ));
        assert!(out.contains(
            r#"walshadow_tenant_registry_applied{tenant="acme",registry_schema="order",revision="42:1700000000.000000"} 1"#
        ));
        assert!(!out.contains(r#"walshadow_tenant_registry_applied{tenant="globex""#));
        assert!(out.contains("walshadow_tenant_lag_bytes{tenant=\"acme\"} 7"));
        assert!(out.contains("walshadow_tenant_rows_emitted_total{tenant=\"acme\"} 3"));
        assert!(out.contains("phase=\"detached\""));
        assert!(out.contains("# TYPE walshadow_tenant_ack_commit_timestamp_seconds gauge"));
        assert!(out.contains(
            "walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"acme\"} 946684801.5"
        ));
        assert!(!out.contains("walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"globex\"}"));
        assert!(out.contains("# TYPE walshadow_tenant_replication_latency_seconds histogram"));
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"acme\"} 1")
        );
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_sum{tenant=\"acme\"} 2.5")
        );
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"2.048\",tenant=\"acme\"} 0"
        ));
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"4.096\",tenant=\"acme\"} 1"
        ));
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"+Inf\",tenant=\"acme\"} 1"
        ));
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"globex\"} 0")
        );
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"+Inf\",tenant=\"globex\"} 0"
        ));
    }

    #[tokio::test]
    async fn idle_tenant_holds_last_ack_commit_ts_across_trailing_advances() {
        let now_pg_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
            - walrus::pg::replication::PG_EPOCH_USEC;
        let idle_commit_ts = 10_000_000i64;
        let active_commit_ts = now_pg_us - 500_000;

        let active_ack_lsn = Arc::new(Monotone::default());
        let active_stats = Arc::new(EmitterStats::default());
        let (active_ack, active_collector) = ack::spawn_observed(
            active_ack_lsn.clone(),
            Fatal::new(),
            Some(active_stats.clone()),
        );

        let idle_ack_lsn = Arc::new(Monotone::default());
        let idle_stats = Arc::new(EmitterStats::default());
        let (idle_ack, idle_collector) =
            ack::spawn_observed(idle_ack_lsn.clone(), Fatal::new(), Some(idle_stats.clone()));

        let mut idle_seqs = idle_ack.seqs(0);
        idle_seqs.mark(100, Some(idle_commit_ts));
        idle_ack.wait_through(1).await.unwrap();

        let mut active_seqs = active_ack.seqs(0);
        active_seqs.mark(200, Some(active_commit_ts));
        active_ack.wait_through(1).await.unwrap();

        idle_ack.trailing(900);
        idle_ack_lsn.watch().wait(Pos::new(900)).await.unwrap();

        let later_commit_ts = now_pg_us - 100_000;
        active_seqs.mark(900, Some(later_commit_ts));
        active_ack.wait_through(2).await.unwrap();

        let snap = MetricsSnapshot {
            tenants: vec![
                TenantMetrics {
                    id: "active".into(),
                    dbname: "active_db".into(),
                    phase: "active",
                    ack_lsn: active_ack_lsn.get().get(),
                    ack_commit_ts: active_ack.probe().borrow().ack_commit_ts,
                    replication_latency: active_stats.replication_latency.snapshot(1e6),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "idle".into(),
                    dbname: "idle_db".into(),
                    phase: "active",
                    ack_lsn: idle_ack_lsn.get().get(),
                    ack_commit_ts: idle_ack.probe().borrow().ack_commit_ts,
                    replication_latency: idle_stats.replication_latency.snapshot(1e6),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "fresh".into(),
                    dbname: "fresh_db".into(),
                    phase: "priming",
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let out = render(snap);
        let idle_ts_line = format!(
            "walshadow_tenant_ack_commit_timestamp_seconds{{tenant=\"idle\"}} {}",
            unix_seconds(idle_commit_ts)
        );
        let active_ts_line = format!(
            "walshadow_tenant_ack_commit_timestamp_seconds{{tenant=\"active\"}} {}",
            unix_seconds(later_commit_ts)
        );
        assert!(out.contains("walshadow_tenant_ack_lsn{tenant=\"idle\"} 900"));
        assert!(out.contains(&idle_ts_line));
        assert!(out.contains(&active_ts_line));
        assert!(!out.contains("walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"fresh\"}"));
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"idle\"} 1")
        );
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"active\"} 2")
        );
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"fresh\"} 0")
        );

        drop((active_seqs, active_ack, idle_seqs, idle_ack));
        active_collector.await.unwrap();
        idle_collector.await.unwrap();
    }
}

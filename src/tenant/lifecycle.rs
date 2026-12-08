use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};

use crate::metrics::TenantMetrics;
use crate::tenant::reason::DEFAULT_MAX_BACKOFF_SECS;
use crate::tenant::router::Eviction;
use crate::tenant::{
    Desired, DetachReason, EvictionBackoff, Phase, TenantDecl, TenantState, TenantsConfig,
    format_utc_secs,
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct DetachedInfo {
    reason_class: Option<DetachReason>,
    detail: Option<String>,
    detached_at: Option<u64>,
    quarantined: bool,
    eviction_count: u32,
    next_retry_at: Option<u64>,
}

impl DetachedInfo {
    fn from_state(state: &TenantState) -> Self {
        Self {
            reason_class: state.reason_class,
            detail: state.reason.clone(),
            detached_at: state.detached_at,
            quarantined: state.quarantined,
            eviction_count: state.eviction_count,
            next_retry_at: state.next_retry_at,
        }
    }

    fn desired_detached(state: Option<&TenantState>) -> Self {
        if let Some(s) = state
            && s.phase == Phase::Detached
        {
            Self {
                reason_class: s.reason_class.or(Some(DetachReason::Operator)),
                detail: s.reason.clone(),
                detached_at: s.detached_at,
                quarantined: false,
                eviction_count: 0,
                next_retry_at: None,
            }
        } else {
            Self {
                reason_class: Some(DetachReason::Operator),
                detail: None,
                detached_at: None,
                quarantined: false,
                eviction_count: 0,
                next_retry_at: None,
            }
        }
    }

    fn sync_backoff(&mut self, backoff: Option<EvictionBackoff>) -> bool {
        let prev = self.next_retry_at;
        if !self.quarantined {
            self.next_retry_at = None;
        } else {
            self.next_retry_at = backoff.and_then(|b| {
                self.next_retry_at.or_else(|| {
                    self.detached_at
                        .map(|at| at.saturating_add(b.delay(self.eviction_count).as_secs()))
                })
            });
        }
        self.next_retry_at != prev
    }
}

fn log_quarantine_skip(when: &str, id: &str, info: &DetachedInfo) {
    let hint = if info.next_retry_at.is_some() {
        "automatic retry scheduled"
    } else {
        "run `ctl tenant attach` to retry"
    };
    tracing::info!(
        target: "walshadow::tenant",
        tenant = %id,
        when,
        reason_class = info.reason_class.map(DetachReason::label).unwrap_or("unknown"),
        reason = info.detail.as_deref().unwrap_or(""),
        next_retry_at = info
            .next_retry_at
            .map(format_utc_secs)
            .as_deref()
            .unwrap_or("none"),
        "skipping re-attach of quarantined tenant ({when}); {hint}",
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RetryState {
    eviction_count: u32,
    active_since: Option<u64>,
}

impl RetryState {
    fn is_healthy(self, now: u64, backoff: Option<EvictionBackoff>) -> bool {
        let Some(since) = self.active_since else {
            return false;
        };
        let threshold = backoff.map_or(DEFAULT_MAX_BACKOFF_SECS, |b| b.max.as_secs());
        now.saturating_sub(since) >= threshold
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootAction {
    Resume,
    Attach,
    Detached,
    Quarantined {
        update_next_retry: Option<Option<u64>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistedState {
    Loaded(TenantState),
    Unreadable,
}

#[derive(Clone, Copy)]
pub struct ReconcileConfig<'a> {
    pub tenants: &'a TenantsConfig,
    pub root: &'a toml::Table,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReconcilePlan {
    pub detach: Vec<(String, Eviction)>,
    pub attach: Vec<String>,
    pub clear_quarantine: Vec<String>,
    pub update_next_retry: Vec<(String, Option<u64>)>,
}

#[derive(Default)]
pub struct TenantTracker {
    detached: BTreeMap<String, DetachedInfo>,
    retry_attempts: BTreeMap<String, RetryState>,
    evictions: BTreeMap<String, [u64; DetachReason::COUNT]>,
}

impl TenantTracker {
    pub fn boot_action(
        &mut self,
        decl: &TenantDecl,
        state: Option<&TenantState>,
        ignore_cursor: bool,
        backoff: Option<EvictionBackoff>,
        now: u64,
    ) -> BootAction {
        if decl.desired == Desired::Detached {
            self.detached
                .insert(decl.id.clone(), DetachedInfo::desired_detached(state));
            return BootAction::Detached;
        }
        if let Some(s) = state {
            if s.phase == Phase::Detached && s.quarantined {
                let mut info = DetachedInfo::from_state(s);
                let update_next_retry = info.sync_backoff(backoff).then_some(info.next_retry_at);
                log_quarantine_skip("boot", &decl.id, &info);
                self.detached.insert(decl.id.clone(), info);
                return BootAction::Quarantined { update_next_retry };
            }
            if s.phase == Phase::Active && s.dbname == decl.dbname && !ignore_cursor {
                if s.eviction_count > 0 {
                    self.retry_attempts.insert(
                        decl.id.clone(),
                        RetryState {
                            eviction_count: s.eviction_count,
                            active_since: Some(now),
                        },
                    );
                }
                return BootAction::Resume;
            }
            if s.phase == Phase::Priming && s.eviction_count > 0 {
                self.retry_attempts.insert(
                    decl.id.clone(),
                    RetryState {
                        eviction_count: s.eviction_count,
                        active_since: None,
                    },
                );
            }
        }
        BootAction::Attach
    }

    pub fn record_detached(
        &mut self,
        id: &str,
        state: &mut TenantState,
        ev: Eviction,
        now: u64,
        backoff: Option<EvictionBackoff>,
    ) {
        let retry_prior = self
            .retry_attempts
            .remove(id)
            .filter(|r| !r.is_healthy(now, backoff))
            .map_or(0, |r| r.eviction_count);
        let prior = retry_prior.max(self.detached.get(id).map_or(0, |d| d.eviction_count));
        state.mark_detached(ev.reason, ev.detail, now, prior, backoff);
        if let Some(idx) = ev.reason.eviction_index() {
            self.evictions.entry(id.to_string()).or_default()[idx] += 1;
        }
        self.detached
            .insert(id.to_string(), DetachedInfo::from_state(state));
    }

    pub fn on_active(&mut self, id: &str, now: u64) {
        self.detached.remove(id);
        if let Some(retry) = self.retry_attempts.get_mut(id) {
            retry.active_since = Some(now);
        }
    }

    pub fn settle_healthy(&mut self, now: u64, backoff: Option<EvictionBackoff>) -> Vec<String> {
        let healthy: Vec<String> = self
            .retry_attempts
            .iter()
            .filter(|(_, r)| r.is_healthy(now, backoff))
            .map(|(id, _)| id.clone())
            .collect();
        for id in &healthy {
            self.retry_attempts.remove(id);
        }
        healthy
    }

    fn is_tracked(&self, id: &str) -> bool {
        self.detached.contains_key(id) || self.retry_attempts.contains_key(id)
    }

    pub fn forget_detached(&mut self, id: &str) {
        self.detached.remove(id);
    }

    pub fn pending_eviction_count(&self, id: &str) -> u32 {
        self.retry_attempts.get(id).map_or(0, |r| r.eviction_count)
    }

    pub async fn prepare_attach_dir(&self, dir: &Path, decl: &TenantDecl) -> Result<()> {
        if tokio::fs::try_exists(dir).await.unwrap_or(false) {
            tokio::fs::remove_dir_all(dir)
                .await
                .with_context(|| format!("clear tenant dir {}", dir.display()))?;
        }
        let pending = self.pending_eviction_count(&decl.id);
        if pending > 0 {
            let mut state = TenantState::new(&decl.id, &decl.dbname, 0);
            state.phase = Phase::Priming;
            state.eviction_count = pending;
            state.store(dir).await?;
        }
        Ok(())
    }

    pub fn evictions(&self, id: &str) -> [u64; DetachReason::COUNT] {
        self.evictions.get(id).copied().unwrap_or_default()
    }

    #[cfg(test)]
    fn detached(&self, id: &str) -> Option<&DetachedInfo> {
        self.detached.get(id)
    }

    pub fn reconcile<'a>(
        &mut self,
        old: ReconcileConfig<'_>,
        next: ReconcileConfig<'_>,
        attached: impl Iterator<Item = &'a str>,
        force_attach: &BTreeSet<String>,
        persisted: &BTreeMap<String, PersistedState>,
    ) -> ReconcilePlan {
        let attached: BTreeSet<&str> = attached.collect();
        let mut plan = ReconcilePlan::default();
        let mut clear_quarantine = BTreeSet::new();
        let mut update_next_retry = BTreeMap::new();
        for id in &attached {
            match next.tenants.get(id) {
                None => plan.detach.push((
                    id.to_string(),
                    Eviction::new(DetachReason::Operator, "removed from config"),
                )),
                Some(d) if d.desired == Desired::Detached => plan.detach.push((
                    id.to_string(),
                    Eviction::new(DetachReason::Operator, "detached by operator"),
                )),
                Some(d) => {
                    let rebind = old
                        .tenants
                        .get(id)
                        .map(|o| {
                            o.identity_differs_across(d, old.root, next.root)
                                .unwrap_or(true)
                        })
                        .unwrap_or(false);
                    if rebind {
                        plan.detach.push((
                            id.to_string(),
                            Eviction::new(
                                DetachReason::Operator,
                                "database or destination identity changed; re-attaching",
                            ),
                        ));
                        plan.attach.push(id.to_string());
                    }
                }
            }
        }
        let removed_detached: Vec<String> = self
            .detached
            .keys()
            .filter(|id| next.tenants.get(id).is_none())
            .cloned()
            .collect();
        for id in removed_detached {
            if let Some(info) = self.detached.remove(&id)
                && info.quarantined
            {
                clear_quarantine.insert(id);
            }
        }
        let removed_retrying: Vec<String> = self
            .retry_attempts
            .keys()
            .filter(|id| next.tenants.get(id).is_none() && !attached.contains(id.as_str()))
            .cloned()
            .collect();
        for id in removed_retrying {
            self.retry_attempts.remove(&id);
            clear_quarantine.insert(id);
        }
        for (id, info) in &mut self.detached {
            if info.sync_backoff(next.tenants.retry_backoff) {
                update_next_retry.insert(id.clone(), info.next_retry_at);
            }
        }
        for d in &next.tenants.decls {
            if d.desired != Desired::Detached || attached.contains(d.id.as_str()) {
                continue;
            }
            let had_retry = self.retry_attempts.remove(&d.id).is_some();
            if let Some(info) = self.detached.get_mut(&d.id) {
                if info.quarantined || had_retry {
                    info.quarantined = false;
                    info.eviction_count = 0;
                    info.next_retry_at = None;
                    clear_quarantine.insert(d.id.clone());
                }
            } else {
                let persisted_state = match persisted.get(&d.id) {
                    Some(PersistedState::Loaded(s)) => Some(s),
                    _ => None,
                };
                if had_retry
                    || persisted_state.is_some_and(|s| s.quarantined || s.eviction_count > 0)
                {
                    clear_quarantine.insert(d.id.clone());
                }
                self.detached.insert(
                    d.id.clone(),
                    DetachedInfo::desired_detached(persisted_state),
                );
            }
        }
        for d in &next.tenants.decls {
            if d.desired != Desired::Active || attached.contains(d.id.as_str()) {
                continue;
            }
            if force_attach.contains(&d.id) {
                self.detached.remove(&d.id);
                self.retry_attempts.remove(&d.id);
                clear_quarantine.insert(d.id.clone());
                plan.attach.push(d.id.clone());
                continue;
            }
            if matches!(persisted.get(&d.id), Some(PersistedState::Unreadable)) {
                continue;
            }
            if !self.is_tracked(&d.id)
                && let Some(PersistedState::Loaded(s)) = persisted.get(&d.id)
            {
                if s.phase == Phase::Detached && s.quarantined {
                    let mut info = DetachedInfo::from_state(s);
                    if info.sync_backoff(next.tenants.retry_backoff) {
                        update_next_retry.insert(d.id.clone(), info.next_retry_at);
                    }
                    self.detached.insert(d.id.clone(), info);
                } else if s.phase == Phase::Priming && s.eviction_count > 0 {
                    self.retry_attempts.insert(
                        d.id.clone(),
                        RetryState {
                            eviction_count: s.eviction_count,
                            active_since: None,
                        },
                    );
                }
            }
            if let Some(info) = self.detached.get(&d.id)
                && info.quarantined
            {
                log_quarantine_skip("reload", &d.id, info);
            } else {
                self.detached.remove(&d.id);
                plan.attach.push(d.id.clone());
            }
        }
        update_next_retry.retain(|id, _| !clear_quarantine.contains(id));
        plan.clear_quarantine = clear_quarantine.into_iter().collect();
        plan.update_next_retry = update_next_retry.into_iter().collect();
        plan
    }

    pub fn next_due_retry<'a>(
        &mut self,
        next: &TenantsConfig,
        attached: impl Iterator<Item = &'a str>,
        now: u64,
    ) -> Option<String> {
        next.retry_backoff?;
        let attached: BTreeSet<&str> = attached.collect();
        let id = self
            .detached
            .iter()
            .filter(|(id, info)| {
                info.quarantined
                    && info.next_retry_at.is_some_and(|at| now >= at)
                    && !attached.contains(id.as_str())
                    && next.get(id).is_some_and(|d| d.desired == Desired::Active)
            })
            .min_by_key(|(_, info)| info.next_retry_at.unwrap_or(u64::MAX))
            .map(|(id, _)| id.clone())?;
        let info = self.detached.remove(&id).expect("due id present");
        self.retry_attempts.insert(
            id.clone(),
            RetryState {
                eviction_count: info.eviction_count,
                active_since: None,
            },
        );
        tracing::info!(
            target: "walshadow::tenant",
            tenant = %id,
            attempt = info.eviction_count,
            reason_class = info.reason_class.map(DetachReason::label).unwrap_or("unknown"),
            reason = info.detail.as_deref().unwrap_or(""),
            "retrying quarantined tenant after backoff",
        );
        Some(id)
    }

    pub fn unattached_metrics(&self, decl: &TenantDecl) -> TenantMetrics {
        let base = TenantMetrics {
            id: decl.id.clone(),
            dbname: decl.dbname.clone(),
            evictions: self.evictions(&decl.id),
            ..Default::default()
        };
        if decl.desired == Desired::Detached {
            let info = self.detached.get(&decl.id);
            return TenantMetrics {
                phase: "detached",
                detach_reason: info
                    .and_then(|d| d.reason_class)
                    .or(Some(DetachReason::Operator)),
                detach_detail: info.and_then(|d| d.detail.clone()),
                detached_at: info.and_then(|d| d.detached_at),
                ..base
            };
        }
        if let Some(info) = self.detached.get(&decl.id)
            && info.quarantined
        {
            return TenantMetrics {
                phase: "detached",
                detach_reason: info.reason_class,
                detach_detail: info.detail.clone(),
                detached_at: info.detached_at,
                next_retry_at: info.next_retry_at,
                ..base
            };
        }
        TenantMetrics {
            phase: "pending",
            ..base
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> (toml::Table, TenantsConfig) {
        let root: toml::Table = toml::from_str(text).unwrap();
        let cfg = TenantsConfig::from_table(&root).unwrap().unwrap();
        (root, cfg)
    }

    fn rc<'a>(cfg: &'a TenantsConfig, root: &'a toml::Table) -> ReconcileConfig<'a> {
        ReconcileConfig { tenants: cfg, root }
    }

    const TWO_TENANTS: &str = "\
        [tenants]\n\
        [tenant.a]\ndbname = 'a_db'\n\
        [tenant.b]\ndbname = 'b_db'\n";

    #[test]
    fn evicted_tenant_stays_detached_across_reloads_until_manual_attach() {
        let (root, cfg) = parse(TWO_TENANTS);
        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Lag, "fell 500 bytes behind"),
            1_700_000_000,
            cfg.retry_backoff,
        );
        assert!(tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.evictions("a")[DetachReason::Lag.index()], 1);

        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        for _ in 0..3 {
            let plan = tracker.reconcile(
                rc(&cfg, &root),
                rc(&cfg, &root),
                ["b"].into_iter(),
                &none,
                &empty,
            );
            assert!(plan.attach.is_empty());
            assert!(plan.detach.is_empty());
            assert!(plan.clear_quarantine.is_empty());
        }

        let (root_with_c, cfg_with_c) =
            parse(&format!("{TWO_TENANTS}[tenant.c]\ndbname = 'c_db'\n"));
        let plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg_with_c, &root_with_c),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.attach, ["c"]);

        let view_a = tracker.unattached_metrics(cfg.get("a").unwrap());
        assert_eq!(view_a.phase, "detached");
        assert_eq!(view_a.detach_reason, Some(DetachReason::Lag));
        assert_eq!(
            view_a.detach_detail.as_deref(),
            Some("fell 500 bytes behind")
        );
        assert_eq!(view_a.detached_at, Some(1_700_000_000));
        assert_eq!(view_a.next_retry_at, None);

        let force = BTreeSet::from(["a".to_string()]);
        let plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &force,
            &empty,
        );
        assert_eq!(plan.attach, ["a"]);
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert!(tracker.detached("a").is_none());
        assert_eq!(
            tracker.unattached_metrics(cfg.get("a").unwrap()).phase,
            "pending"
        );
        assert_eq!(
            tracker.evictions("a")[DetachReason::Lag.index()],
            1,
            "eviction counter stays monotonic after manual attach"
        );
    }

    #[test]
    fn stall_retry_activate_stall_doubles_backoff_until_healthy() {
        let (_, cfg) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let mut tracker = TenantTracker::default();

        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Stall, "stalled"),
            1000,
            cfg.retry_backoff,
        );
        assert_eq!(state_a.eviction_count, 1);
        assert_eq!(state_a.next_retry_at, Some(1010));

        assert_eq!(
            tracker.next_due_retry(&cfg, ["b"].into_iter(), 1010),
            Some("a".into())
        );
        assert_eq!(tracker.pending_eviction_count("a"), 1);

        tracker.on_active("a", 1015);
        assert!(tracker.settle_healthy(1074, cfg.retry_backoff).is_empty());
        assert_eq!(tracker.pending_eviction_count("a"), 1);

        let mut active_state = TenantState::new("a", "a_db", 100);
        active_state.phase = Phase::Active;
        active_state.eviction_count = 1;
        tracker.record_detached(
            "a",
            &mut active_state,
            Eviction::new(DetachReason::Stall, "stalled again"),
            1020,
            cfg.retry_backoff,
        );
        assert_eq!(active_state.eviction_count, 2);
        assert_eq!(active_state.next_retry_at, Some(1040));

        assert_eq!(
            tracker.next_due_retry(&cfg, ["b"].into_iter(), 1040),
            Some("a".into())
        );
        tracker.on_active("a", 1045);
        assert_eq!(tracker.settle_healthy(1105, cfg.retry_backoff), ["a"]);
        assert_eq!(tracker.pending_eviction_count("a"), 0);

        let mut after_healthy = TenantState::new("a", "a_db", 100);
        after_healthy.eviction_count = 2;
        tracker.record_detached(
            "a",
            &mut after_healthy,
            Eviction::new(DetachReason::Stall, "stalled much later"),
            1200,
            cfg.retry_backoff,
        );
        assert_eq!(after_healthy.eviction_count, 1);
        assert_eq!(after_healthy.next_retry_at, Some(1210));
    }

    #[test]
    fn failed_attach_before_dir_replace_does_not_count_up_from_stale_state() {
        let (root, cfg) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut stale = TenantState::new("a", "a_db", 100);
        stale.eviction_count = 3;
        tracker.record_detached(
            "a",
            &mut stale,
            Eviction::new(DetachReason::Attach, "first"),
            1000,
            cfg.retry_backoff,
        );
        assert_eq!(stale.eviction_count, 1);

        let force = BTreeSet::from(["a".to_string()]);
        let empty = BTreeMap::new();
        let plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            std::iter::empty(),
            &force,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert_eq!(plan.attach, ["a"]);

        let mut unreplaced = TenantState::new("a", "a_db", 100);
        unreplaced.eviction_count = 4;
        tracker.record_detached(
            "a",
            &mut unreplaced,
            Eviction::new(DetachReason::Attach, "db missing"),
            1050,
            cfg.retry_backoff,
        );
        assert_eq!(unreplaced.eviction_count, 1);
        assert_eq!(unreplaced.next_retry_at, Some(1060));
    }

    #[test]
    fn operator_detach_and_removal_clear_quarantine_for_retrying_and_quarantined_tenants() {
        let (root_on, cfg_on) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n\
             [tenant.c]\ndbname = 'c_db'\n",
        );
        let mut tracker = TenantTracker::default();
        for id in ["a", "b", "c"] {
            let mut s = TenantState::new(id, &format!("{id}_db"), 100);
            tracker.record_detached(
                id,
                &mut s,
                Eviction::new(DetachReason::Error, "boom"),
                1000,
                cfg_on.retry_backoff,
            );
        }
        assert_eq!(
            tracker.next_due_retry(&cfg_on, std::iter::empty(), 1010),
            Some("a".into())
        );
        assert_eq!(
            tracker.next_due_retry(&cfg_on, std::iter::empty(), 1010),
            Some("b".into())
        );
        assert_eq!(
            tracker.next_due_retry(&cfg_on, std::iter::empty(), 1010),
            Some("c".into())
        );
        assert_eq!(
            tracker.next_due_retry(&cfg_on, std::iter::empty(), 1010),
            None
        );
        let mut s_c = TenantState::new("c", "c_db", 100);
        tracker.record_detached(
            "c",
            &mut s_c,
            Eviction::new(DetachReason::Attach, "still broken"),
            1010,
            cfg_on.retry_backoff,
        );

        let (root_next, cfg_next) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\nstate = 'detached'\n",
        );
        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_next, &root_next),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a", "b", "c"]);
        assert_eq!(tracker.pending_eviction_count("a"), 0);
        assert_eq!(tracker.pending_eviction_count("b"), 0);
        assert!(tracker.detached("b").is_none());
        assert!(tracker.detached("c").is_none());
        assert!(!tracker.detached("a").unwrap().quarantined);
    }

    #[test]
    fn reconcile_consults_persisted_state_when_tenant_returns() {
        let (root_only_b, cfg_only_b) = parse("[tenants]\n[tenant.b]\ndbname = 'b_db'\n");
        let (root_with_all, cfg_with_all) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n\
             [tenant.c]\ndbname = 'c_db'\n\
             [tenant.d]\ndbname = 'd_db'\nstate = 'detached'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut quarantined_a = TenantState::new("a", "a_db", 100);
        quarantined_a.mark_detached(DetachReason::Lag, "fell behind".into(), 1000, 1, None);
        let mut priming_c = TenantState::new("c", "c_db", 100);
        priming_c.phase = Phase::Priming;
        priming_c.eviction_count = 2;
        let mut quarantined_d = TenantState::new("d", "d_db", 100);
        quarantined_d.mark_detached(DetachReason::Stall, "stalled".into(), 1000, 0, None);

        let persisted = BTreeMap::from([
            ("a".to_string(), PersistedState::Loaded(quarantined_a)),
            ("c".to_string(), PersistedState::Loaded(priming_c)),
            ("d".to_string(), PersistedState::Loaded(quarantined_d)),
        ]);
        let none = BTreeSet::new();
        let plan = tracker.reconcile(
            rc(&cfg_only_b, &root_only_b),
            rc(&cfg_with_all, &root_with_all),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        assert_eq!(plan.attach, ["c"]);
        assert_eq!(plan.clear_quarantine, ["d"]);
        assert!(tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.detached("a").unwrap().eviction_count, 2);
        assert_eq!(tracker.pending_eviction_count("c"), 2);
        assert!(!tracker.detached("d").unwrap().quarantined);
        assert_eq!(
            tracker.detached("d").unwrap().reason_class,
            Some(DetachReason::Stall)
        );
    }

    #[test]
    fn backoff_policy_toggle_on_reload_and_restart_derives_or_clears_next_retry() {
        let (root_off, cfg_off) = parse(TWO_TENANTS);
        let (root_on, cfg_on) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 15\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Lag, "fell behind"),
            1000,
            cfg_off.retry_backoff,
        );
        assert_eq!(state_a.next_retry_at, None);
        assert_eq!(
            tracker
                .unattached_metrics(cfg_off.get("a").unwrap())
                .next_retry_at,
            None
        );

        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let plan = tracker.reconcile(
            rc(&cfg_off, &root_off),
            rc(&cfg_on, &root_on),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.update_next_retry, vec![("a".into(), Some(1015))]);
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, Some(1015));
        assert_eq!(
            tracker
                .unattached_metrics(cfg_on.get("a").unwrap())
                .next_retry_at,
            Some(1015)
        );

        let plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_off, &root_off),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.update_next_retry, vec![("a".into(), None)]);
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, None);
        assert_eq!(
            tracker
                .unattached_metrics(cfg_off.get("a").unwrap())
                .next_retry_at,
            None
        );
        assert_eq!(
            tracker.next_due_retry(&cfg_off, ["b"].into_iter(), 9999),
            None
        );

        let mut booted_on = TenantTracker::default();
        assert_eq!(
            booted_on.boot_action(
                cfg_on.get("a").unwrap(),
                Some(&state_a),
                false,
                cfg_on.retry_backoff,
                1005,
            ),
            BootAction::Quarantined {
                update_next_retry: Some(Some(1015)),
            }
        );
        assert_eq!(booted_on.detached("a").unwrap().next_retry_at, Some(1015));

        let mut state_with_retry = state_a.clone();
        state_with_retry.next_retry_at = Some(1015);
        let mut booted_off = TenantTracker::default();
        assert_eq!(
            booted_off.boot_action(
                cfg_off.get("a").unwrap(),
                Some(&state_with_retry),
                false,
                cfg_off.retry_backoff,
                1005,
            ),
            BootAction::Quarantined {
                update_next_retry: Some(None),
            }
        );
        assert_eq!(booted_off.detached("a").unwrap().next_retry_at, None);
        assert_eq!(
            booted_off
                .unattached_metrics(cfg_off.get("a").unwrap())
                .next_retry_at,
            None
        );
    }

    #[test]
    fn operator_detach_is_not_an_eviction_and_reconcile_handles_removal_and_rebind() {
        let (root_active, cfg_active) = parse(TWO_TENANTS);
        let (root_det, cfg_det) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\nstate = 'detached'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let none = BTreeSet::new();
        let empty = BTreeMap::new();

        let plan = tracker.reconcile(
            rc(&cfg_active, &root_active),
            rc(&cfg_det, &root_det),
            ["a", "b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(
            plan.detach,
            vec![(
                "a".into(),
                Eviction::new(DetachReason::Operator, "detached by operator")
            )]
        );
        assert!(plan.attach.is_empty());

        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Operator, "detached by operator"),
            1_700_000_010,
            cfg_det.retry_backoff,
        );
        assert!(!tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.evictions("a"), [0; DetachReason::COUNT]);
        let view_a = tracker.unattached_metrics(cfg_det.get("a").unwrap());
        assert_eq!(view_a.phase, "detached");
        assert_eq!(view_a.detach_reason, Some(DetachReason::Operator));

        let plan = tracker.reconcile(
            rc(&cfg_det, &root_det),
            rc(&cfg_active, &root_active),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.attach, ["a"]);

        let (root_rebind, cfg_rebind) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db_v2'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let plan = tracker.reconcile(
            rc(&cfg_active, &root_active),
            rc(&cfg_rebind, &root_rebind),
            ["a", "b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.detach.len(), 1);
        assert_eq!(plan.detach[0].0, "a");
        assert_eq!(plan.detach[0].1.reason, DetachReason::Operator);
        assert_eq!(plan.attach, ["a"]);

        let (root_only_b, cfg_only_b) = parse("[tenants]\n[tenant.b]\ndbname = 'b_db'\n");
        let plan = tracker.reconcile(
            rc(&cfg_rebind, &root_rebind),
            rc(&cfg_only_b, &root_only_b),
            ["a", "b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(
            plan.detach,
            vec![(
                "a".into(),
                Eviction::new(DetachReason::Operator, "removed from config")
            )]
        );
        tracker.forget_detached("a");
        assert!(tracker.detached("a").is_none());
    }

    #[test]
    fn detaching_quarantined_tenant_clears_quarantine_and_newly_detached_config_records_operator() {
        let (root_active, cfg_active) = parse(TWO_TENANTS);
        let (root_det, cfg_det) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\nstate = 'detached'\n\
             [tenant.b]\ndbname = 'b_db'\n\
             [tenant.c]\ndbname = 'c_db'\nstate = 'detached'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Stall, "stalled"),
            1_700_000_000,
            EvictionBackoff::from_secs(Some(10), Some(60)).unwrap(),
        );
        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let plan = tracker.reconcile(
            rc(&cfg_active, &root_active),
            rc(&cfg_det, &root_det),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert!(!tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, None);
        assert_eq!(
            tracker.detached("c").unwrap().reason_class,
            Some(DetachReason::Operator)
        );
    }

    #[tokio::test]
    async fn exponential_backoff_schedule_survives_daemon_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (_, cfg) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 30\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Error, "pipeline failed: boom"),
            1000,
            cfg.retry_backoff,
        );
        state_a.store(dir.path()).await.unwrap();
        assert_eq!(state_a.eviction_count, 1);
        assert_eq!(state_a.next_retry_at, Some(1010));

        let mut restarted = TenantTracker::default();
        let loaded = TenantState::load(dir.path()).await.unwrap();
        assert_eq!(
            restarted.boot_action(
                cfg.get("a").unwrap(),
                loaded.as_ref(),
                false,
                cfg.retry_backoff,
                1005,
            ),
            BootAction::Quarantined {
                update_next_retry: None,
            }
        );
        assert_eq!(
            restarted.next_due_retry(&cfg, ["b"].into_iter(), 1009),
            None
        );
        assert_eq!(
            restarted.next_due_retry(&cfg, ["b"].into_iter(), 1010),
            Some("a".into())
        );
        assert_eq!(restarted.pending_eviction_count("a"), 1);

        let mut fresh_state = TenantState::new("a", "a_db", 0);
        restarted.record_detached(
            "a",
            &mut fresh_state,
            Eviction::new(DetachReason::Attach, "attach failed: conn refused"),
            1010,
            cfg.retry_backoff,
        );
        assert_eq!(fresh_state.eviction_count, 2);
        assert_eq!(fresh_state.next_retry_at, Some(1030));
        assert_eq!(
            restarted.next_due_retry(&cfg, ["b"].into_iter(), 1029),
            None
        );
        assert_eq!(
            restarted.next_due_retry(&cfg, ["b"].into_iter(), 1030),
            Some("a".into())
        );

        let mut third = TenantState::new("a", "a_db", 0);
        restarted.record_detached(
            "a",
            &mut third,
            Eviction::new(DetachReason::Attach, "attach failed again"),
            1030,
            cfg.retry_backoff,
        );
        assert_eq!(third.eviction_count, 3);
        assert_eq!(third.next_retry_at, Some(1060));

        let (_, cfg_off) = parse(TWO_TENANTS);
        assert_eq!(
            restarted.next_due_retry(&cfg_off, ["b"].into_iter(), 9999),
            None
        );

        assert_eq!(
            restarted.next_due_retry(&cfg, ["b"].into_iter(), 1060),
            Some("a".into())
        );
        restarted.on_active("a", 1065);
        let mut after_healthy = TenantState::new("a", "a_db", 100);
        restarted.record_detached(
            "a",
            &mut after_healthy,
            Eviction::new(DetachReason::Stall, "stalled"),
            2000,
            cfg.retry_backoff,
        );
        assert_eq!(after_healthy.eviction_count, 1);
        assert_eq!(after_healthy.next_retry_at, Some(2010));
    }

    #[test]
    fn boot_action_covers_resume_attach_detached_and_mid_retry_states() {
        let (_, cfg) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\nstate = 'detached'\n",
        );
        let mut tracker = TenantTracker::default();
        let a = cfg.get("a").unwrap();
        let b = cfg.get("b").unwrap();

        assert_eq!(
            tracker.boot_action(a, None, false, None, 1000),
            BootAction::Attach
        );

        let mut active = TenantState::new("a", "a_db", 10);
        active.phase = Phase::Active;
        active.eviction_count = 2;
        assert_eq!(
            tracker.boot_action(a, Some(&active), false, None, 1000),
            BootAction::Resume
        );
        assert_eq!(tracker.pending_eviction_count("a"), 2);
        assert_eq!(
            tracker.boot_action(a, Some(&active), true, None, 1000),
            BootAction::Attach
        );

        let mut priming = TenantState::new("a", "a_db", 10);
        priming.phase = Phase::Priming;
        priming.eviction_count = 3;
        assert_eq!(
            tracker.boot_action(a, Some(&priming), false, None, 1000),
            BootAction::Attach
        );
        assert_eq!(tracker.pending_eviction_count("a"), 3);

        assert_eq!(
            tracker.boot_action(b, None, false, None, 1000),
            BootAction::Detached
        );
        assert_eq!(
            tracker.detached("b").unwrap().reason_class,
            Some(DetachReason::Operator)
        );

        let mut det = TenantState::new("b", "b_db", 10);
        det.mark_detached(
            DetachReason::Operator,
            "detached by operator".into(),
            1_700_000_000,
            0,
            None,
        );
        assert_eq!(
            tracker.boot_action(b, Some(&det), false, None, 1000),
            BootAction::Detached
        );
        assert_eq!(
            tracker.detached("b").unwrap().detached_at,
            Some(1_700_000_000)
        );
    }

    #[test]
    fn every_eviction_reason_increments_its_own_counter() {
        let mut tracker = TenantTracker::default();
        for reason in DetachReason::ALL.into_iter().filter(|r| r.is_eviction()) {
            let mut state = TenantState::new("a", "a_db", 10);
            tracker.record_detached(
                "a",
                &mut state,
                Eviction::new(reason, format!("detail for {}", reason.label())),
                1_700_000_000,
                None,
            );
        }
        assert_eq!(tracker.evictions("a"), [1, 1, 1, 1, 1, 0]);
    }

    #[tokio::test]
    async fn prepare_attach_dir_preserves_eviction_count_across_mid_retry_crash() {
        let dir = tempfile::tempdir().unwrap();
        let tenant_dir = dir.path().join("a");
        let (_, cfg) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n",
        );
        let decl = cfg.get("a").unwrap();
        let mut tracker = TenantTracker::default();

        tokio::fs::create_dir_all(&tenant_dir).await.unwrap();
        tokio::fs::write(tenant_dir.join("stale"), b"old")
            .await
            .unwrap();
        tracker.prepare_attach_dir(&tenant_dir, decl).await.unwrap();
        assert!(!tenant_dir.join("stale").exists());
        assert!(TenantState::load(&tenant_dir).await.unwrap().is_none());

        let mut s = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut s,
            Eviction::new(DetachReason::Attach, "first"),
            1000,
            cfg.retry_backoff,
        );
        assert_eq!(
            tracker.next_due_retry(&cfg, std::iter::empty(), 1010),
            Some("a".into())
        );
        tracker.record_detached(
            "a",
            &mut s,
            Eviction::new(DetachReason::Attach, "second"),
            1010,
            cfg.retry_backoff,
        );
        s.store(&tenant_dir).await.unwrap();
        tokio::fs::write(tenant_dir.join("stale"), b"old")
            .await
            .unwrap();
        assert_eq!(
            tracker.next_due_retry(&cfg, std::iter::empty(), 1030),
            Some("a".into())
        );

        tracker.prepare_attach_dir(&tenant_dir, decl).await.unwrap();
        assert!(!tenant_dir.join("stale").exists());
        let persisted = TenantState::load(&tenant_dir).await.unwrap().unwrap();
        assert_eq!(persisted.phase, Phase::Priming);
        assert_eq!(persisted.eviction_count, 2);

        let mut restarted = TenantTracker::default();
        assert_eq!(
            restarted.boot_action(decl, Some(&persisted), false, cfg.retry_backoff, 1031),
            BootAction::Attach
        );
        assert_eq!(restarted.pending_eviction_count("a"), 2);
        let mut after_crash = TenantState::new("a", "a_db", 0);
        restarted.record_detached(
            "a",
            &mut after_crash,
            Eviction::new(DetachReason::Attach, "still broken"),
            1035,
            cfg.retry_backoff,
        );
        assert_eq!(after_crash.eviction_count, 3);
        assert_eq!(after_crash.next_retry_at, Some(1075));
    }

    #[tokio::test]
    async fn disable_then_reenable_backoff_with_longer_interval_persists_no_stale_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let (root_short, cfg_short) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let (root_off, cfg_off) = parse(TWO_TENANTS);
        let (root_long, cfg_long) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 60\n\
             retry_max_backoff_secs = 120\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Lag, "lagged"),
            1000,
            cfg_short.retry_backoff,
        );
        state_a.store(dir.path()).await.unwrap();
        assert_eq!(state_a.next_retry_at, Some(1010));

        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let plan_off = tracker.reconcile(
            rc(&cfg_short, &root_short),
            rc(&cfg_off, &root_off),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan_off.update_next_retry, vec![("a".into(), None)]);
        state_a.next_retry_at = plan_off.update_next_retry[0].1;
        state_a.store(dir.path()).await.unwrap();

        let plan_long = tracker.reconcile(
            rc(&cfg_off, &root_off),
            rc(&cfg_long, &root_long),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan_long.update_next_retry, vec![("a".into(), Some(1060))]);
        state_a.next_retry_at = plan_long.update_next_retry[0].1;
        state_a.store(dir.path()).await.unwrap();

        let mut restarted = TenantTracker::default();
        let loaded = TenantState::load(dir.path()).await.unwrap().unwrap();
        assert_eq!(
            restarted.boot_action(
                cfg_long.get("a").unwrap(),
                Some(&loaded),
                false,
                cfg_long.retry_backoff,
                1020,
            ),
            BootAction::Quarantined {
                update_next_retry: None,
            }
        );
        assert_eq!(
            restarted.next_due_retry(&cfg_long, ["b"].into_iter(), 1020),
            None
        );
        assert_eq!(
            restarted.next_due_retry(&cfg_long, ["b"].into_iter(), 1060),
            Some("a".into())
        );

        let mut stale = TenantState::new("a", "a_db", 10);
        stale.mark_detached(
            DetachReason::Lag,
            "lagged".into(),
            1000,
            0,
            cfg_short.retry_backoff,
        );
        stale.store(dir.path()).await.unwrap();
        let mut boot_off = TenantTracker::default();
        let loaded = TenantState::load(dir.path()).await.unwrap().unwrap();
        assert_eq!(
            boot_off.boot_action(
                cfg_off.get("a").unwrap(),
                Some(&loaded),
                false,
                cfg_off.retry_backoff,
                1005,
            ),
            BootAction::Quarantined {
                update_next_retry: Some(None),
            }
        );
        stale.next_retry_at = None;
        stale.store(dir.path()).await.unwrap();

        let mut boot_long = TenantTracker::default();
        let loaded = TenantState::load(dir.path()).await.unwrap().unwrap();
        assert_eq!(
            boot_long.boot_action(
                cfg_long.get("a").unwrap(),
                Some(&loaded),
                false,
                cfg_long.retry_backoff,
                1020,
            ),
            BootAction::Quarantined {
                update_next_retry: Some(Some(1060)),
            }
        );
        assert_eq!(
            boot_long.next_due_retry(&cfg_long, ["b"].into_iter(), 1020),
            None
        );
        assert_eq!(
            boot_long.next_due_retry(&cfg_long, ["b"].into_iter(), 1060),
            Some("a".into())
        );
    }

    #[test]
    fn next_due_retry_releases_one_at_a_time_keeping_others_quarantined() {
        let (_, cfg_on) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let (_, cfg_off) = parse(TWO_TENANTS);
        let mut tracker = TenantTracker::default();
        let mut s_a = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut s_a,
            Eviction::new(DetachReason::Lag, "lag a"),
            1005,
            cfg_on.retry_backoff,
        );
        let mut s_b = TenantState::new("b", "b_db", 11);
        tracker.record_detached(
            "b",
            &mut s_b,
            Eviction::new(DetachReason::Stall, "stall b"),
            1000,
            cfg_on.retry_backoff,
        );

        assert_eq!(
            tracker.next_due_retry(&cfg_on, std::iter::empty(), 1020),
            Some("b".into())
        );
        let view_a = tracker.unattached_metrics(cfg_on.get("a").unwrap());
        assert_eq!(view_a.phase, "detached");
        assert_eq!(view_a.detach_reason, Some(DetachReason::Lag));
        assert_eq!(view_a.next_retry_at, Some(1015));

        assert_eq!(
            tracker.next_due_retry(&cfg_off, std::iter::empty(), 1020),
            None
        );
        assert!(tracker.detached("a").unwrap().quarantined);
    }

    #[test]
    fn unreadable_persisted_state_stays_out_of_attach_until_forced() {
        let (root_det, cfg_det) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\nstate = 'detached'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let (root_act, cfg_act) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n\
             [tenant.c]\ndbname = 'c_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let none = BTreeSet::new();
        let unreadable = BTreeMap::from([
            ("a".to_string(), PersistedState::Unreadable),
            ("c".to_string(), PersistedState::Unreadable),
        ]);

        let plan = tracker.reconcile(
            rc(&cfg_det, &root_det),
            rc(&cfg_det, &root_det),
            ["b"].into_iter(),
            &none,
            &unreadable,
        );
        assert!(plan.attach.is_empty());
        assert_eq!(
            tracker.detached("a").unwrap().reason_class,
            Some(DetachReason::Operator)
        );

        let plan = tracker.reconcile(
            rc(&cfg_det, &root_det),
            rc(&cfg_act, &root_act),
            ["b"].into_iter(),
            &none,
            &unreadable,
        );
        assert!(plan.attach.is_empty());

        let force = BTreeSet::from(["c".to_string()]);
        let plan = tracker.reconcile(
            rc(&cfg_act, &root_act),
            rc(&cfg_act, &root_act),
            ["b"].into_iter(),
            &force,
            &unreadable,
        );
        assert_eq!(plan.attach, ["c"]);
    }

    #[test]
    fn reload_and_restart_agree_on_detach_reason_for_retrying_tenant_and_returned_quarantine() {
        let (root_on, cfg_on) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 15\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let (root_det, cfg_det) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 15\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\nstate = 'detached'\n\
             [tenant.b]\ndbname = 'b_db'\n\
             [tenant.c]\ndbname = 'c_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Lag, "fell behind"),
            1000,
            cfg_on.retry_backoff,
        );
        assert_eq!(
            tracker.next_due_retry(&cfg_on, ["b"].into_iter(), 1015),
            Some("a".into())
        );

        let mut state_c = TenantState::new("c", "c_db", 12);
        state_c.mark_detached(DetachReason::Stall, "stalled".into(), 1000, 0, None);

        let persisted = BTreeMap::from([
            ("a".to_string(), PersistedState::Loaded(state_a.clone())),
            ("c".to_string(), PersistedState::Loaded(state_c)),
        ]);
        let none = BTreeSet::new();
        let plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_det, &root_det),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert_eq!(plan.update_next_retry, vec![("c".into(), Some(1015))]);

        let mut booted = TenantTracker::default();
        assert_eq!(
            booted.boot_action(
                cfg_det.get("a").unwrap(),
                Some(&state_a),
                false,
                cfg_det.retry_backoff,
                1020,
            ),
            BootAction::Detached
        );
        assert_eq!(tracker.detached("a"), booted.detached("a"));
        assert_eq!(
            tracker.detached("a").unwrap().reason_class,
            Some(DetachReason::Lag)
        );
        assert_eq!(tracker.detached("a").unwrap().detached_at, Some(1000));
    }
}

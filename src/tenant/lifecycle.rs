use std::collections::{BTreeMap, BTreeSet};

use crate::tenant::{
    Desired, DetachReason, EvictionBackoff, Phase, TenantDecl, TenantState, TenantsConfig,
    format_utc_secs,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DetachedInfo {
    pub reason_class: Option<DetachReason>,
    pub detail: Option<String>,
    pub detached_at: Option<u64>,
    pub quarantined: bool,
    pub eviction_count: u32,
    pub next_retry_at: Option<u64>,
}

impl DetachedInfo {
    pub fn from_state(state: &TenantState) -> Self {
        Self {
            reason_class: state.reason_class,
            detail: state.reason.clone(),
            detached_at: state.detached_at,
            quarantined: state.quarantined,
            eviction_count: state.eviction_count,
            next_retry_at: state.next_retry_at,
        }
    }

    pub fn operator_configured() -> Self {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootAction {
    Resume,
    Attach,
    Detached,
    Quarantined,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReconcilePlan {
    pub detach: Vec<(String, DetachReason, String)>,
    pub attach: Vec<String>,
    pub skipped_quarantined: Vec<String>,
    pub clear_quarantine: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryAttempt {
    pub id: String,
    pub eviction_count: u32,
    pub reason_class: Option<DetachReason>,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnattachedView {
    pub phase: &'static str,
    pub detach_reason: Option<DetachReason>,
    pub detach_detail: Option<String>,
    pub detached_at: Option<u64>,
    pub next_retry_at: Option<u64>,
    pub evictions: [u64; DetachReason::EVICTION_COUNT],
}

#[derive(Default)]
pub struct TenantTracker {
    detached: BTreeMap<String, DetachedInfo>,
    retry_attempts: BTreeMap<String, u32>,
    evictions: BTreeMap<String, [u64; DetachReason::EVICTION_COUNT]>,
}

impl TenantTracker {
    pub fn boot_action(
        &mut self,
        decl: &TenantDecl,
        state: Option<&TenantState>,
        ignore_cursor: bool,
    ) -> BootAction {
        if decl.desired == Desired::Detached {
            let info = match state {
                Some(s) if s.phase == Phase::Detached => DetachedInfo {
                    reason_class: s.reason_class.or(Some(DetachReason::Operator)),
                    detail: s.reason.clone(),
                    detached_at: s.detached_at,
                    quarantined: false,
                    eviction_count: 0,
                    next_retry_at: None,
                },
                _ => DetachedInfo::operator_configured(),
            };
            self.detached.insert(decl.id.clone(), info);
            return BootAction::Detached;
        }
        if let Some(s) = state {
            if s.phase == Phase::Detached && s.quarantined {
                let info = DetachedInfo::from_state(s);
                tracing::info!(
                    target: "walshadow::tenant",
                    tenant = %decl.id,
                    reason_class = info.reason_class.map(DetachReason::label).unwrap_or("unknown"),
                    reason = info.detail.as_deref().unwrap_or(""),
                    next_retry_at = info
                        .next_retry_at
                        .map(format_utc_secs)
                        .as_deref()
                        .unwrap_or("none"),
                    "skipping re-attach of quarantined tenant at boot; run `ctl tenant attach` to retry",
                );
                self.detached.insert(decl.id.clone(), info);
                return BootAction::Quarantined;
            }
            if s.phase == Phase::Active && s.dbname == decl.dbname && !ignore_cursor {
                return BootAction::Resume;
            }
            if s.phase == Phase::Priming && s.eviction_count > 0 {
                self.retry_attempts
                    .insert(decl.id.clone(), s.eviction_count);
            }
        }
        BootAction::Attach
    }

    pub fn record_detached(
        &mut self,
        id: &str,
        state: &mut TenantState,
        class: DetachReason,
        detail: String,
        now: u64,
        backoff: Option<EvictionBackoff>,
    ) -> DetachedInfo {
        let prior = self
            .retry_attempts
            .remove(id)
            .unwrap_or(0)
            .max(self.detached.get(id).map_or(0, |d| d.eviction_count));
        state.mark_detached(class, detail, now, prior, backoff);
        if let Some(idx) = class.eviction_index() {
            self.evictions.entry(id.to_string()).or_default()[idx] += 1;
        }
        let info = DetachedInfo::from_state(state);
        self.detached.insert(id.to_string(), info.clone());
        info
    }

    pub fn on_manual_attach(&mut self, id: &str) {
        self.detached.remove(id);
        self.retry_attempts.remove(id);
    }

    pub fn on_active(&mut self, id: &str) {
        self.detached.remove(id);
        self.retry_attempts.remove(id);
    }

    pub fn pending_eviction_count(&self, id: &str) -> u32 {
        self.retry_attempts.get(id).copied().unwrap_or(0)
    }

    pub fn evictions(&self, id: &str) -> [u64; DetachReason::EVICTION_COUNT] {
        self.evictions.get(id).copied().unwrap_or_default()
    }

    pub fn detached(&self, id: &str) -> Option<&DetachedInfo> {
        self.detached.get(id)
    }

    pub fn reconcile<'a>(
        &mut self,
        old: &TenantsConfig,
        next: &TenantsConfig,
        old_root: &toml::Table,
        next_root: &toml::Table,
        attached: impl Iterator<Item = &'a str>,
        force_attach: &BTreeSet<String>,
    ) -> ReconcilePlan {
        let attached: BTreeSet<&str> = attached.collect();
        let mut plan = ReconcilePlan::default();
        for id in &attached {
            match next.get(id) {
                None => plan.detach.push((
                    id.to_string(),
                    DetachReason::Operator,
                    "removed from config".into(),
                )),
                Some(d) if d.desired == Desired::Detached => plan.detach.push((
                    id.to_string(),
                    DetachReason::Operator,
                    "detached by operator".into(),
                )),
                Some(d) => {
                    let rebind = old
                        .get(id)
                        .map(|o| {
                            o.identity_differs_across(d, old_root, next_root)
                                .unwrap_or(true)
                        })
                        .unwrap_or(false);
                    if rebind {
                        plan.detach.push((
                            id.to_string(),
                            DetachReason::Operator,
                            "database or destination identity changed; re-attaching".into(),
                        ));
                        plan.attach.push(id.to_string());
                    }
                }
            }
        }
        self.detached.retain(|id, _| next.get(id).is_some());
        self.retry_attempts.retain(|id, _| next.get(id).is_some());
        for d in &next.decls {
            if d.desired != Desired::Detached || attached.contains(d.id.as_str()) {
                continue;
            }
            self.retry_attempts.remove(&d.id);
            if let Some(info) = self.detached.get_mut(&d.id) {
                if info.quarantined {
                    info.quarantined = false;
                    info.eviction_count = 0;
                    info.next_retry_at = None;
                    plan.clear_quarantine.push(d.id.clone());
                }
            } else {
                self.detached
                    .insert(d.id.clone(), DetachedInfo::operator_configured());
            }
        }
        for d in &next.decls {
            if d.desired != Desired::Active || attached.contains(d.id.as_str()) {
                continue;
            }
            if force_attach.contains(&d.id) {
                self.on_manual_attach(&d.id);
                plan.attach.push(d.id.clone());
            } else if let Some(info) = self.detached.get(&d.id)
                && info.quarantined
            {
                tracing::info!(
                    target: "walshadow::tenant",
                    tenant = %d.id,
                    reason_class = info.reason_class.map(DetachReason::label).unwrap_or("unknown"),
                    reason = info.detail.as_deref().unwrap_or(""),
                    next_retry_at = info
                        .next_retry_at
                        .map(format_utc_secs)
                        .as_deref()
                        .unwrap_or("none"),
                    "skipping re-attach of quarantined tenant on reload; run `ctl tenant attach` to retry",
                );
                plan.skipped_quarantined.push(d.id.clone());
            } else {
                self.detached.remove(&d.id);
                plan.attach.push(d.id.clone());
            }
        }
        plan
    }

    pub fn due_retries<'a>(
        &mut self,
        next: &TenantsConfig,
        attached: impl Iterator<Item = &'a str>,
        now: u64,
    ) -> Vec<RetryAttempt> {
        if next.retry_backoff.is_none() {
            return Vec::new();
        }
        let attached: BTreeSet<&str> = attached.collect();
        let due_ids: Vec<String> = self
            .detached
            .iter()
            .filter(|(id, info)| {
                info.quarantined
                    && info.next_retry_at.is_some_and(|at| now >= at)
                    && !attached.contains(id.as_str())
                    && next.get(id).is_some_and(|d| d.desired == Desired::Active)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut out = Vec::with_capacity(due_ids.len());
        for id in due_ids {
            let info = self.detached.remove(&id).expect("due id present");
            self.retry_attempts.insert(id.clone(), info.eviction_count);
            tracing::info!(
                target: "walshadow::tenant",
                tenant = %id,
                attempt = info.eviction_count,
                reason_class = info.reason_class.map(DetachReason::label).unwrap_or("unknown"),
                reason = info.detail.as_deref().unwrap_or(""),
                "retrying quarantined tenant after backoff",
            );
            out.push(RetryAttempt {
                id,
                eviction_count: info.eviction_count,
                reason_class: info.reason_class,
                reason: info.detail,
            });
        }
        out
    }

    pub fn unattached_view(&self, decl: &TenantDecl) -> UnattachedView {
        let evictions = self.evictions(&decl.id);
        if decl.desired == Desired::Detached {
            let info = self.detached.get(&decl.id);
            return UnattachedView {
                phase: "detached",
                detach_reason: info
                    .and_then(|d| d.reason_class)
                    .or(Some(DetachReason::Operator)),
                detach_detail: info.and_then(|d| d.detail.clone()),
                detached_at: info.and_then(|d| d.detached_at),
                next_retry_at: None,
                evictions,
            };
        }
        if let Some(info) = self.detached.get(&decl.id)
            && info.quarantined
        {
            return UnattachedView {
                phase: "detached",
                detach_reason: info.reason_class,
                detach_detail: info.detail.clone(),
                detached_at: info.detached_at,
                next_retry_at: info.next_retry_at,
                evictions,
            };
        }
        UnattachedView {
            phase: "pending",
            detach_reason: None,
            detach_detail: None,
            detached_at: None,
            next_retry_at: None,
            evictions,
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
            DetachReason::Lag,
            "fell 500 bytes behind".into(),
            1_700_000_000,
            cfg.retry_backoff,
        );
        assert!(tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.evictions("a")[DetachReason::Lag.index()], 1);

        let none = BTreeSet::new();
        for _ in 0..3 {
            let plan = tracker.reconcile(&cfg, &cfg, &root, &root, ["b"].into_iter(), &none);
            assert!(plan.attach.is_empty());
            assert!(plan.detach.is_empty());
            assert_eq!(plan.skipped_quarantined, ["a"]);
        }

        let (root_with_c, cfg_with_c) =
            parse(&format!("{TWO_TENANTS}[tenant.c]\ndbname = 'c_db'\n"));
        let plan = tracker.reconcile(
            &cfg,
            &cfg_with_c,
            &root,
            &root_with_c,
            ["b"].into_iter(),
            &none,
        );
        assert_eq!(plan.attach, ["c"]);
        assert_eq!(plan.skipped_quarantined, ["a"]);

        let view_a = tracker.unattached_view(cfg.get("a").unwrap());
        assert_eq!(view_a.phase, "detached");
        assert_eq!(view_a.detach_reason, Some(DetachReason::Lag));
        assert_eq!(
            view_a.detach_detail.as_deref(),
            Some("fell 500 bytes behind")
        );
        assert_eq!(view_a.detached_at, Some(1_700_000_000));
        assert_eq!(view_a.next_retry_at, None);

        let force = BTreeSet::from(["a".to_string()]);
        let plan = tracker.reconcile(&cfg, &cfg, &root, &root, ["b"].into_iter(), &force);
        assert_eq!(plan.attach, ["a"]);
        assert!(plan.skipped_quarantined.is_empty());
        assert!(tracker.detached("a").is_none());
        assert_eq!(
            tracker.unattached_view(cfg.get("a").unwrap()).phase,
            "pending"
        );
        assert_eq!(
            tracker.evictions("a")[DetachReason::Lag.index()],
            1,
            "eviction counter stays monotonic after manual attach"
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

        let plan = tracker.reconcile(
            &cfg_active,
            &cfg_det,
            &root_active,
            &root_det,
            ["a", "b"].into_iter(),
            &none,
        );
        assert_eq!(
            plan.detach,
            vec![(
                "a".into(),
                DetachReason::Operator,
                "detached by operator".into()
            )]
        );
        assert!(plan.attach.is_empty());

        let mut state_a = TenantState::new("a", "a_db", 100);
        tracker.record_detached(
            "a",
            &mut state_a,
            DetachReason::Operator,
            "detached by operator".into(),
            1_700_000_010,
            cfg_det.retry_backoff,
        );
        assert!(!tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.evictions("a"), [0; DetachReason::EVICTION_COUNT]);
        let view_a = tracker.unattached_view(cfg_det.get("a").unwrap());
        assert_eq!(view_a.phase, "detached");
        assert_eq!(view_a.detach_reason, Some(DetachReason::Operator));

        let plan = tracker.reconcile(
            &cfg_det,
            &cfg_active,
            &root_det,
            &root_active,
            ["b"].into_iter(),
            &none,
        );
        assert_eq!(plan.attach, ["a"]);

        let (root_rebind, cfg_rebind) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db_v2'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let plan = tracker.reconcile(
            &cfg_active,
            &cfg_rebind,
            &root_active,
            &root_rebind,
            ["a", "b"].into_iter(),
            &none,
        );
        assert_eq!(plan.detach.len(), 1);
        assert_eq!(plan.detach[0].0, "a");
        assert_eq!(plan.detach[0].1, DetachReason::Operator);
        assert_eq!(plan.attach, ["a"]);

        let (root_only_b, cfg_only_b) = parse("[tenants]\n[tenant.b]\ndbname = 'b_db'\n");
        let plan = tracker.reconcile(
            &cfg_rebind,
            &cfg_only_b,
            &root_rebind,
            &root_only_b,
            ["a", "b"].into_iter(),
            &none,
        );
        assert_eq!(
            plan.detach,
            vec![(
                "a".into(),
                DetachReason::Operator,
                "removed from config".into()
            )]
        );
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
            DetachReason::Stall,
            "stalled".into(),
            1_700_000_000,
            EvictionBackoff::from_secs(Some(10), Some(60)).unwrap(),
        );
        let none = BTreeSet::new();
        let plan = tracker.reconcile(
            &cfg_active,
            &cfg_det,
            &root_active,
            &root_det,
            ["b"].into_iter(),
            &none,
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
        let (root, cfg) = parse(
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
            DetachReason::Error,
            "pipeline failed: boom".into(),
            1000,
            cfg.retry_backoff,
        );
        state_a.store(dir.path()).await.unwrap();
        assert_eq!(state_a.eviction_count, 1);
        assert_eq!(state_a.next_retry_at, Some(1010));

        let mut restarted = TenantTracker::default();
        let loaded = TenantState::load(dir.path()).await.unwrap();
        assert_eq!(
            restarted.boot_action(cfg.get("a").unwrap(), loaded.as_ref(), false),
            BootAction::Quarantined
        );
        assert!(
            restarted
                .due_retries(&cfg, ["b"].into_iter(), 1009)
                .is_empty()
        );
        let due = restarted.due_retries(&cfg, ["b"].into_iter(), 1010);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, "a");
        assert_eq!(due[0].eviction_count, 1);
        assert_eq!(due[0].reason_class, Some(DetachReason::Error));
        assert_eq!(restarted.pending_eviction_count("a"), 1);

        let mut fresh_state = TenantState::new("a", "a_db", 0);
        restarted.record_detached(
            "a",
            &mut fresh_state,
            DetachReason::Attach,
            "attach failed: conn refused".into(),
            1010,
            cfg.retry_backoff,
        );
        assert_eq!(fresh_state.eviction_count, 2);
        assert_eq!(fresh_state.next_retry_at, Some(1030));
        assert!(
            restarted
                .due_retries(&cfg, ["b"].into_iter(), 1029)
                .is_empty()
        );
        let due = restarted.due_retries(&cfg, ["b"].into_iter(), 1030);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].eviction_count, 2);

        let mut third = TenantState::new("a", "a_db", 0);
        restarted.record_detached(
            "a",
            &mut third,
            DetachReason::Attach,
            "attach failed again".into(),
            1030,
            cfg.retry_backoff,
        );
        assert_eq!(third.eviction_count, 3);
        assert_eq!(third.next_retry_at, Some(1060));

        let (_, cfg_off) = parse(TWO_TENANTS);
        assert!(
            restarted
                .due_retries(&cfg_off, ["b"].into_iter(), 9999)
                .is_empty()
        );

        let due = restarted.due_retries(&cfg, ["b"].into_iter(), 1060);
        assert_eq!(due.len(), 1);
        restarted.on_active("a");
        assert_eq!(restarted.pending_eviction_count("a"), 0);
        let mut after_active = TenantState::new("a", "a_db", 100);
        restarted.record_detached(
            "a",
            &mut after_active,
            DetachReason::Stall,
            "stalled".into(),
            2000,
            cfg.retry_backoff,
        );
        assert_eq!(after_active.eviction_count, 1);
        assert_eq!(after_active.next_retry_at, Some(2010));
        let _ = root;
    }

    #[test]
    fn boot_action_covers_resume_attach_detached_and_mid_retry_priming() {
        let (_, cfg) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\nstate = 'detached'\n",
        );
        let mut tracker = TenantTracker::default();
        let a = cfg.get("a").unwrap();
        let b = cfg.get("b").unwrap();

        assert_eq!(tracker.boot_action(a, None, false), BootAction::Attach);

        let mut active = TenantState::new("a", "a_db", 10);
        active.phase = Phase::Active;
        assert_eq!(
            tracker.boot_action(a, Some(&active), false),
            BootAction::Resume
        );
        assert_eq!(
            tracker.boot_action(a, Some(&active), true),
            BootAction::Attach
        );

        let mut priming = TenantState::new("a", "a_db", 10);
        priming.phase = Phase::Priming;
        priming.eviction_count = 2;
        assert_eq!(
            tracker.boot_action(a, Some(&priming), false),
            BootAction::Attach
        );
        assert_eq!(tracker.pending_eviction_count("a"), 2);

        assert_eq!(tracker.boot_action(b, None, false), BootAction::Detached);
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
            tracker.boot_action(b, Some(&det), false),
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
        for reason in DetachReason::EVICTIONS {
            let mut state = TenantState::new("a", "a_db", 10);
            tracker.record_detached(
                "a",
                &mut state,
                reason,
                format!("detail for {}", reason.label()),
                1_700_000_000,
                None,
            );
        }
        assert_eq!(tracker.evictions("a"), [1, 1, 1, 1, 1]);
    }
}

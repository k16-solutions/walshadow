use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};

use crate::metrics::TenantMetrics;
use crate::tenant::reason::DEFAULT_MAX_BACKOFF_SECS;
use crate::tenant::router::Eviction;
use crate::tenant::{
    Desired, DetachReason, EvictionBackoff, Phase, STATE_FILE, TenantDecl, TenantState,
    TenantsConfig, format_utc_secs, tenant_dir,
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

    fn synced_next_retry(&self, backoff: Option<EvictionBackoff>) -> Option<u64> {
        if !self.quarantined {
            return None;
        }
        let backoff = backoff?;
        self.detached_at
            .map(|at| at.saturating_add(backoff.delay(self.eviction_count).as_secs()))
            .or(self.next_retry_at)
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
    settle_after: u64,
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
    Detached {
        clear_quarantine: bool,
    },
    Quarantined {
        update_next_retry: Option<Option<u64>>,
    },
    Unreadable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistedState {
    Loaded(TenantState),
    Unreadable,
}

impl PersistedState {
    fn loaded(&self) -> Option<&TenantState> {
        match self {
            Self::Loaded(state) => Some(state),
            Self::Unreadable => None,
        }
    }
}

#[derive(Clone, Copy)]
pub struct ReconcileConfig<'a> {
    pub tenants: &'a TenantsConfig,
    pub root: &'a toml::Table,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ClearOutcome {
    Attached,
    Removed,
    Detached(DetachedInfo),
    ForceAttach,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReconcilePlan {
    pub detach: Vec<(String, Eviction)>,
    pub attach: Vec<String>,
    pub clear_quarantine: Vec<String>,
    pub update_next_retry: Vec<(String, Option<u64>)>,
    clear_outcomes: BTreeMap<String, ClearOutcome>,
}

pub async fn update_persisted_state(
    spill_dir: &Path,
    id: &str,
    op: &str,
    f: impl FnOnce(&mut TenantState) -> bool,
) -> Result<()> {
    let dir = tenant_dir(spill_dir, id);
    let mut state = match TenantState::load(&dir).await {
        Ok(Some(state)) => state,
        Ok(None) => return Ok(()),
        Err(e) => {
            tracing::error!(
                target: "walshadow::tenant",
                tenant = %id,
                error = %format!("{e:#}"),
                "could not load tenant state to {op}",
            );
            return Err(e);
        }
    };
    if !f(&mut state) {
        return Ok(());
    }
    if let Err(e) = state.store(&dir).await {
        tracing::error!(
            target: "walshadow::tenant",
            tenant = %id,
            error = %format!("{e:#}"),
            "could not store tenant state to {op}",
        );
        return Err(e);
    }
    Ok(())
}

pub async fn clear_persisted_quarantine(spill_dir: &Path, id: &str) -> Result<()> {
    update_persisted_state(spill_dir, id, "clear quarantine", |state| {
        if !state.quarantined && state.eviction_count == 0 && state.next_retry_at.is_none() {
            return false;
        }
        state.quarantined = false;
        state.eviction_count = 0;
        state.next_retry_at = None;
        true
    })
    .await
}

pub async fn persist_next_retry(
    spill_dir: &Path,
    id: &str,
    next_retry_at: Option<u64>,
) -> Result<()> {
    update_persisted_state(spill_dir, id, "update next_retry_at", |state| {
        if !state.quarantined || state.next_retry_at == next_retry_at {
            return false;
        }
        state.next_retry_at = next_retry_at;
        true
    })
    .await
}

async fn clear_dir_except(dir: &Path, keep: &str) -> std::io::Result<()> {
    let mut entries = match tokio::fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    while let Some(entry) = entries.next_entry().await? {
        if entry.file_name() == keep {
            continue;
        }
        let path = entry.path();
        if entry.file_type().await?.is_dir() {
            tokio::fs::remove_dir_all(&path).await?;
        } else {
            tokio::fs::remove_file(&path).await?;
        }
    }
    Ok(())
}

#[derive(Default)]
pub struct TenantTracker {
    detached: BTreeMap<String, DetachedInfo>,
    retry_attempts: BTreeMap<String, RetryState>,
    evictions: BTreeMap<String, [u64; DetachReason::COUNT]>,
    pending_clears: BTreeSet<String>,
    unreadable: BTreeSet<String>,
}

impl TenantTracker {
    pub fn boot_action(
        &mut self,
        decl: &TenantDecl,
        state: Option<&PersistedState>,
        ignore_cursor: bool,
        backoff: Option<EvictionBackoff>,
    ) -> BootAction {
        if matches!(state, Some(PersistedState::Unreadable)) {
            self.unreadable.insert(decl.id.clone());
        } else {
            self.unreadable.remove(&decl.id);
        }
        if decl.desired == Desired::Detached {
            let loaded = state.and_then(PersistedState::loaded);
            if let Some(s) = loaded
                && (s.quarantined || s.eviction_count > 0)
            {
                if s.phase == Phase::Detached {
                    self.detached
                        .insert(decl.id.clone(), DetachedInfo::from_state(s));
                }
                if s.eviction_count > 0 && !s.quarantined {
                    self.retry_attempts.insert(
                        decl.id.clone(),
                        RetryState {
                            eviction_count: s.eviction_count,
                            active_since: None,
                            settle_after: 0,
                        },
                    );
                }
                return BootAction::Detached {
                    clear_quarantine: true,
                };
            }
            self.detached
                .insert(decl.id.clone(), DetachedInfo::desired_detached(loaded));
            return BootAction::Detached {
                clear_quarantine: false,
            };
        }
        let s = match state {
            Some(PersistedState::Loaded(s)) => s,
            Some(PersistedState::Unreadable) => return BootAction::Unreadable,
            None => return BootAction::Attach,
        };
        if s.phase == Phase::Detached && s.quarantined {
            let info = DetachedInfo::from_state(s);
            let next_retry = info.synced_next_retry(backoff);
            let update_next_retry = (next_retry != info.next_retry_at).then_some(next_retry);
            log_quarantine_skip("boot", &decl.id, &info);
            self.detached.insert(decl.id.clone(), info);
            return BootAction::Quarantined { update_next_retry };
        }
        let resume = s.phase == Phase::Active && s.dbname == decl.dbname && !ignore_cursor;
        if matches!(s.phase, Phase::Active | Phase::Priming) && s.eviction_count > 0 {
            self.retry_attempts.insert(
                decl.id.clone(),
                RetryState {
                    eviction_count: s.eviction_count,
                    active_since: None,
                    settle_after: 0,
                },
            );
        }
        if resume {
            BootAction::Resume
        } else {
            BootAction::Attach
        }
    }

    pub async fn boot_persisted(
        &mut self,
        spill_dir: &Path,
        decl: &TenantDecl,
        ignore_cursor: bool,
        backoff: Option<EvictionBackoff>,
    ) -> (BootAction, Option<TenantState>) {
        let dir = tenant_dir(spill_dir, &decl.id);
        let persisted = match TenantState::load(&dir).await {
            Ok(Some(state)) => Some(PersistedState::Loaded(state)),
            Ok(None) => None,
            Err(e) => {
                tracing::error!(
                    target: "walshadow::tenant",
                    tenant = %decl.id,
                    error = %format!("{e:#}"),
                    "could not load tenant state at boot; repair it or run `ctl tenant attach`",
                );
                Some(PersistedState::Unreadable)
            }
        };
        let action = self.boot_action(decl, persisted.as_ref(), ignore_cursor, backoff);
        let resumed = match action {
            BootAction::Detached {
                clear_quarantine: true,
            } => {
                if clear_persisted_quarantine(spill_dir, &decl.id)
                    .await
                    .is_ok()
                {
                    let loaded = persisted.as_ref().and_then(PersistedState::loaded);
                    self.retry_attempts.remove(&decl.id);
                    self.detached
                        .insert(decl.id.clone(), DetachedInfo::desired_detached(loaded));
                } else {
                    self.pending_clears.insert(decl.id.clone());
                }
                None
            }
            BootAction::Quarantined {
                update_next_retry: Some(next_retry_at),
            } => {
                if persist_next_retry(spill_dir, &decl.id, next_retry_at)
                    .await
                    .is_ok()
                    && let Some(info) = self.detached.get_mut(&decl.id)
                {
                    info.next_retry_at = next_retry_at;
                }
                None
            }
            BootAction::Resume => persisted.as_ref().and_then(PersistedState::loaded).cloned(),
            BootAction::Detached {
                clear_quarantine: false,
            }
            | BootAction::Quarantined {
                update_next_retry: None,
            }
            | BootAction::Attach
            | BootAction::Unreadable => None,
        };
        (action, resumed)
    }

    pub fn record_detached(
        &mut self,
        id: &str,
        state: &mut TenantState,
        ev: Eviction,
        now: u64,
        backoff: Option<EvictionBackoff>,
    ) {
        self.pending_clears.remove(id);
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

    pub fn healthy_retries(&self, now: u64, backoff: Option<EvictionBackoff>) -> Vec<String> {
        self.retry_attempts
            .iter()
            .filter(|(_, r)| now >= r.settle_after && r.is_healthy(now, backoff))
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub async fn settle_retry(&mut self, spill_dir: &Path, id: &str, now: u64) -> bool {
        if clear_persisted_quarantine(spill_dir, id).await.is_ok() {
            self.pending_clears.remove(id);
            self.retry_attempts.remove(id);
            true
        } else {
            self.retry_attempts
                .get_mut(id)
                .expect("healthy retry present")
                .settle_after = now.saturating_add(60);
            false
        }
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
        let pending = self.pending_eviction_count(&decl.id);
        if pending == 0 {
            if tokio::fs::try_exists(dir).await.unwrap_or(false) {
                tokio::fs::remove_dir_all(dir)
                    .await
                    .with_context(|| format!("clear tenant dir {}", dir.display()))?;
            }
            return Ok(());
        }
        clear_dir_except(dir, STATE_FILE)
            .await
            .with_context(|| format!("clear tenant dir {}", dir.display()))?;
        let mut state = TenantState::new(&decl.id, &decl.dbname, 0);
        state.phase = Phase::Priming;
        state.eviction_count = pending;
        state.store(dir).await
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
        self.unreadable = persisted
            .iter()
            .filter(|(id, state)| {
                matches!(state, PersistedState::Unreadable) && !force_attach.contains(id.as_str())
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut plan = ReconcilePlan::default();
        let mut clear_quarantine = BTreeMap::new();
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
                    } else if self.retry_attempts.contains_key(*id)
                        && (force_attach.contains(*id) || self.pending_clears.contains(*id))
                    {
                        clear_quarantine.insert(id.to_string(), ClearOutcome::Attached);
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
            if self.detached.get(&id).is_some_and(|i| i.quarantined) {
                clear_quarantine.insert(id, ClearOutcome::Removed);
            } else if !self.retry_attempts.contains_key(&id) {
                self.detached.remove(&id);
            }
        }
        let removed_retrying: Vec<String> = self
            .retry_attempts
            .keys()
            .filter(|id| next.tenants.get(id).is_none() && !attached.contains(id.as_str()))
            .cloned()
            .collect();
        for id in removed_retrying {
            clear_quarantine.insert(id, ClearOutcome::Removed);
        }
        for id in &self.pending_clears {
            if next.tenants.get(id).is_none() {
                clear_quarantine.insert(id.clone(), ClearOutcome::Removed);
            }
        }
        for (id, info) in &self.detached {
            if clear_quarantine.contains_key(id)
                || self.has_unreadable_state(id)
                || force_attach.contains(id)
            {
                continue;
            }
            let next_retry = info.synced_next_retry(next.tenants.retry_backoff);
            if next_retry != info.next_retry_at {
                update_next_retry.insert(id.clone(), next_retry);
            }
        }
        for d in &next.tenants.decls {
            if d.desired != Desired::Detached || attached.contains(d.id.as_str()) {
                continue;
            }
            let had_retry =
                self.retry_attempts.contains_key(&d.id) || self.pending_clears.contains(&d.id);
            if let Some(info) = self.detached.get(&d.id) {
                if info.quarantined || had_retry {
                    let mut cleared = info.clone();
                    cleared.quarantined = false;
                    cleared.eviction_count = 0;
                    cleared.next_retry_at = None;
                    clear_quarantine.insert(d.id.clone(), ClearOutcome::Detached(cleared));
                }
            } else {
                let persisted_state = persisted.get(&d.id).and_then(PersistedState::loaded);
                let target = DetachedInfo::desired_detached(persisted_state);
                if had_retry
                    || persisted_state.is_some_and(|s| s.quarantined || s.eviction_count > 0)
                {
                    clear_quarantine.insert(d.id.clone(), ClearOutcome::Detached(target));
                } else {
                    self.detached.insert(d.id.clone(), target);
                }
            }
        }
        for d in &next.tenants.decls {
            if d.desired != Desired::Active || attached.contains(d.id.as_str()) {
                continue;
            }
            if force_attach.contains(&d.id) || self.pending_clears.contains(&d.id) {
                let unreadable = matches!(persisted.get(&d.id), Some(PersistedState::Unreadable));
                let retry_clear =
                    self.pending_clears.contains(&d.id) && !force_attach.contains(&d.id);
                let needs_clear = retry_clear
                    || !unreadable
                        && (self.detached.get(&d.id).is_some_and(|i| i.quarantined)
                            || self.retry_attempts.contains_key(&d.id)
                            || persisted
                                .get(&d.id)
                                .and_then(PersistedState::loaded)
                                .is_some_and(|s| s.quarantined || s.eviction_count > 0));
                if needs_clear {
                    clear_quarantine.insert(d.id.clone(), ClearOutcome::ForceAttach);
                } else {
                    self.pending_clears.remove(&d.id);
                    self.detached.remove(&d.id);
                    self.retry_attempts.remove(&d.id);
                    plan.attach.push(d.id.clone());
                }
                continue;
            }
            if self.has_unreadable_state(&d.id) {
                continue;
            }
            if !self.is_tracked(&d.id)
                && let Some(PersistedState::Loaded(s)) = persisted.get(&d.id)
            {
                if s.phase == Phase::Detached && s.quarantined {
                    let info = DetachedInfo::from_state(s);
                    let next_retry = info.synced_next_retry(next.tenants.retry_backoff);
                    if next_retry != info.next_retry_at {
                        update_next_retry.insert(d.id.clone(), next_retry);
                    }
                    self.detached.insert(d.id.clone(), info);
                } else if matches!(s.phase, Phase::Active | Phase::Priming) && s.eviction_count > 0
                {
                    self.retry_attempts.insert(
                        d.id.clone(),
                        RetryState {
                            eviction_count: s.eviction_count,
                            active_since: None,
                            settle_after: 0,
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
        update_next_retry.retain(|id, _| !clear_quarantine.contains_key(id));
        plan.clear_quarantine = clear_quarantine
            .keys()
            .filter(|id| !attached.contains(id.as_str()))
            .cloned()
            .collect();
        plan.clear_outcomes = clear_quarantine;
        plan.update_next_retry = update_next_retry.into_iter().collect();
        plan
    }

    fn apply_clear_outcome(&mut self, id: &str, outcome: &ClearOutcome) -> bool {
        match outcome {
            ClearOutcome::Attached | ClearOutcome::Removed => {
                self.detached.remove(id);
                self.retry_attempts.remove(id);
                false
            }
            ClearOutcome::Detached(info) => {
                self.retry_attempts.remove(id);
                self.detached.insert(id.to_string(), info.clone());
                false
            }
            ClearOutcome::ForceAttach => {
                self.detached.remove(id);
                self.retry_attempts.remove(id);
                true
            }
        }
    }

    pub async fn persist_next_change(
        &mut self,
        spill_dir: &Path,
        plan: &mut ReconcilePlan,
    ) -> bool {
        if let Some((id, outcome)) = plan.clear_outcomes.pop_first() {
            if clear_persisted_quarantine(spill_dir, &id).await.is_err() {
                self.pending_clears.insert(id);
            } else {
                self.pending_clears.remove(&id);
                if self.apply_clear_outcome(&id, &outcome) && !plan.attach.contains(&id) {
                    plan.attach.push(id);
                }
            }
        } else if let Some((id, next_retry_at)) = plan.update_next_retry.pop() {
            if persist_next_retry(spill_dir, &id, next_retry_at)
                .await
                .is_ok()
                && let Some(info) = self.detached.get_mut(&id)
            {
                info.next_retry_at = next_retry_at;
            }
        } else {
            return false;
        }
        true
    }

    pub fn can_attach(&self, id: &str) -> bool {
        !self.has_unreadable_state(id)
            && !self.pending_clears.contains(id)
            && !self.detached.get(id).is_some_and(|d| d.quarantined)
    }

    pub fn has_unreadable_state(&self, id: &str) -> bool {
        self.unreadable.contains(id)
    }

    pub fn next_due_retry<'a>(
        &mut self,
        next: &TenantsConfig,
        attached: impl Iterator<Item = &'a str>,
        now: u64,
    ) -> Option<String> {
        let attached: BTreeSet<&str> = attached.collect();
        let id = self
            .detached
            .iter()
            .filter(|(id, info)| {
                info.quarantined
                    && next.retry_backoff.is_some()
                    && !self.pending_clears.contains(id.as_str())
                    && !self.has_unreadable_state(id)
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
                settle_after: 0,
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
        if self.has_unreadable_state(&decl.id) {
            return TenantMetrics {
                phase: "unreadable",
                ..base
            };
        }
        if decl.desired == Desired::Detached {
            let info = self.detached.get(&decl.id);
            return TenantMetrics {
                phase: "detached",
                detach_reason: Some(DetachReason::Operator),
                detach_detail: info
                    .filter(|d| d.reason_class == Some(DetachReason::Operator))
                    .and_then(|d| d.detail.clone()),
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

    impl TenantTracker {
        async fn persist_reconcile_plan(&mut self, dir: &Path, plan: &mut ReconcilePlan) {
            while self.persist_next_change(dir, plan).await {}
        }

        async fn settle_healthy(
            &mut self,
            dir: &Path,
            now: u64,
            backoff: Option<EvictionBackoff>,
        ) -> Vec<String> {
            let mut settled = Vec::new();
            for id in self.healthy_retries(now, backoff) {
                if self.settle_retry(dir, &id, now).await {
                    settled.push(id);
                }
            }
            settled
        }
    }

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

    #[tokio::test]
    async fn evicted_tenant_stays_detached_across_reloads_until_manual_attach() {
        let spill = tempfile::tempdir().unwrap();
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
        let mut plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &force,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert!(plan.attach.is_empty());
        assert!(tracker.detached("a").unwrap().quarantined);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(plan.attach, ["a"]);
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

    #[tokio::test]
    async fn stall_retry_activate_stall_doubles_backoff_until_healthy() {
        let spill = tempfile::tempdir().unwrap();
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
        assert!(
            tracker
                .settle_healthy(spill.path(), 1074, cfg.retry_backoff)
                .await
                .is_empty()
        );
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
        assert_eq!(
            tracker
                .settle_healthy(spill.path(), 1105, cfg.retry_backoff)
                .await,
            ["a"]
        );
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

    #[tokio::test]
    async fn failed_attach_before_dir_replace_does_not_count_up_from_stale_state() {
        let spill = tempfile::tempdir().unwrap();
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
        let mut plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            std::iter::empty(),
            &force,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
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

    #[tokio::test]
    async fn operator_detach_and_removal_clear_quarantine_for_retrying_and_quarantined_tenants() {
        let spill = tempfile::tempdir().unwrap();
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
        let mut plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_next, &root_next),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a", "b", "c"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(tracker.pending_eviction_count("a"), 0);
        assert_eq!(tracker.pending_eviction_count("b"), 0);
        assert!(tracker.detached("b").is_none());
        assert!(tracker.detached("c").is_none());
        assert!(!tracker.detached("a").unwrap().quarantined);
    }

    #[tokio::test]
    async fn reconcile_consults_persisted_state_when_tenant_returns() {
        let spill = tempfile::tempdir().unwrap();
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
        let mut plan = tracker.reconcile(
            rc(&cfg_only_b, &root_only_b),
            rc(&cfg_with_all, &root_with_all),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        assert_eq!(plan.attach, ["c"]);
        assert_eq!(plan.clear_quarantine, ["d"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert!(tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.detached("a").unwrap().eviction_count, 2);
        assert_eq!(tracker.pending_eviction_count("c"), 2);
        assert!(!tracker.detached("d").unwrap().quarantined);
        assert_eq!(
            tracker.detached("d").unwrap().reason_class,
            Some(DetachReason::Stall)
        );
    }

    #[tokio::test]
    async fn backoff_policy_toggle_on_reload_and_restart_derives_or_clears_next_retry() {
        let spill = tempfile::tempdir().unwrap();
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
        state_a.store(&tenant_dir(spill.path(), "a")).await.unwrap();
        assert_eq!(state_a.next_retry_at, None);
        assert_eq!(
            tracker
                .unattached_metrics(cfg_off.get("a").unwrap())
                .next_retry_at,
            None
        );

        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let mut plan = tracker.reconcile(
            rc(&cfg_off, &root_off),
            rc(&cfg_on, &root_on),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.update_next_retry, vec![("a".into(), Some(1015))]);
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, None);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, Some(1015));
        assert_eq!(
            tracker
                .unattached_metrics(cfg_on.get("a").unwrap())
                .next_retry_at,
            Some(1015)
        );

        let mut plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_off, &root_off),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.update_next_retry, vec![("a".into(), None)]);
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, Some(1015));
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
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
            booted_on
                .boot_persisted(
                    spill.path(),
                    cfg_on.get("a").unwrap(),
                    false,
                    cfg_on.retry_backoff
                )
                .await
                .0,
            BootAction::Quarantined {
                update_next_retry: Some(Some(1015)),
            }
        );
        assert_eq!(booted_on.detached("a").unwrap().next_retry_at, Some(1015));

        let mut booted_off = TenantTracker::default();
        assert_eq!(
            booted_off
                .boot_persisted(
                    spill.path(),
                    cfg_off.get("a").unwrap(),
                    false,
                    cfg_off.retry_backoff
                )
                .await
                .0,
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

    #[tokio::test]
    async fn detaching_quarantined_tenant_clears_quarantine_and_newly_detached_config_records_operator()
     {
        let spill = tempfile::tempdir().unwrap();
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
        let mut plan = tracker.reconcile(
            rc(&cfg_active, &root_active),
            rc(&cfg_det, &root_det),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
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
        let loaded = TenantState::load(dir.path())
            .await
            .unwrap()
            .map(PersistedState::Loaded);
        assert_eq!(
            restarted.boot_action(
                cfg.get("a").unwrap(),
                loaded.as_ref(),
                false,
                cfg.retry_backoff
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
            restarted.next_due_retry(&cfg_off, ["b"].into_iter(), 1059),
            None
        );

        assert_eq!(
            restarted.next_due_retry(&cfg_off, ["b"].into_iter(), 1060),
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

    #[tokio::test]
    async fn a_policy_change_retimes_persisted_retries_from_the_original_eviction() {
        let spill = tempfile::tempdir().unwrap();
        let dir = tenant_dir(spill.path(), "a");
        let (root, cfg) =
            parse("[tenants]\nretry_initial_backoff_secs = 60\n[tenant.a]\ndbname = 'a_db'");
        let (short_root, short) = parse(
            "[tenants]\nretry_initial_backoff_secs = 10\nretry_max_backoff_secs = 20\n[tenant.a]\ndbname = 'a_db'",
        );
        let mut state = TenantState::new("a", "a_db", 10);
        state.mark_detached(
            DetachReason::Lag,
            "lagged".into(),
            1000,
            2,
            cfg.retry_backoff,
        );
        state.store(&dir).await.unwrap();
        let mut tracker = TenantTracker::default();
        let decl = cfg.get("a").unwrap();
        tracker
            .boot_persisted(spill.path(), decl, false, cfg.retry_backoff)
            .await;
        let mut plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&short, &short_root),
            std::iter::empty(),
            &BTreeSet::new(),
            &BTreeMap::new(),
        );
        assert_eq!(plan.update_next_retry, [("a".into(), Some(1020))]);
        assert_eq!(tracker.detached("a").unwrap().next_retry_at, Some(1240));
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(
            TenantState::load(&dir)
                .await
                .unwrap()
                .unwrap()
                .next_retry_at,
            Some(1020)
        );
        assert_eq!(
            tracker.next_due_retry(&short, std::iter::empty(), 1020),
            Some("a".into())
        );

        let mut restarted = TenantTracker::default();
        restarted
            .boot_persisted(spill.path(), decl, false, cfg.retry_backoff)
            .await;
        assert_eq!(
            TenantState::load(&dir)
                .await
                .unwrap()
                .unwrap()
                .next_retry_at,
            Some(1240)
        );
        assert_eq!(
            restarted.next_due_retry(&cfg, std::iter::empty(), 1021),
            None
        );
        assert_eq!(
            restarted.next_due_retry(&cfg, std::iter::empty(), 1240),
            Some("a".into())
        );
    }

    #[test]
    fn slow_failed_resume_preserves_consecutive_evictions() {
        let (_, cfg) = parse(
            "[tenants]\nretry_initial_backoff_secs = 10\nretry_max_backoff_secs = 60\n[tenant.a]\ndbname = 'a_db'",
        );
        let mut state = TenantState::new("a", "a_db", 10);
        state.phase = Phase::Active;
        state.eviction_count = 2;
        let mut tracker = TenantTracker::default();
        assert_eq!(
            tracker.boot_action(
                cfg.get("a").unwrap(),
                Some(&PersistedState::Loaded(state.clone())),
                false,
                cfg.retry_backoff
            ),
            BootAction::Resume
        );
        tracker.record_detached(
            "a",
            &mut state,
            Eviction::new(DetachReason::Open, "resume failed"),
            1100,
            cfg.retry_backoff,
        );
        assert_eq!(state.eviction_count, 3);
        assert_eq!(state.next_retry_at, Some(1140));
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
            tracker.boot_action(a, None, false, None),
            BootAction::Attach
        );

        let mut active = TenantState::new("a", "a_db", 10);
        active.phase = Phase::Active;
        active.eviction_count = 2;
        let active_p = PersistedState::Loaded(active);
        assert_eq!(
            tracker.boot_action(a, Some(&active_p), false, None),
            BootAction::Resume
        );
        assert_eq!(tracker.pending_eviction_count("a"), 2);
        let mut tracker = TenantTracker::default();
        assert_eq!(
            tracker.boot_action(a, Some(&active_p), true, None),
            BootAction::Attach
        );
        assert_eq!(tracker.pending_eviction_count("a"), 2);
        assert!(tracker.healthy_retries(10_000, None).is_empty());

        let mut priming = TenantState::new("a", "a_db", 10);
        priming.phase = Phase::Priming;
        priming.eviction_count = 3;
        let priming_p = PersistedState::Loaded(priming);
        assert_eq!(
            tracker.boot_action(a, Some(&priming_p), false, None),
            BootAction::Attach
        );
        assert_eq!(tracker.pending_eviction_count("a"), 3);

        assert_eq!(
            tracker.boot_action(b, None, false, None),
            BootAction::Detached {
                clear_quarantine: false,
            }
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
        let det_p = PersistedState::Loaded(det);
        assert_eq!(
            tracker.boot_action(b, Some(&det_p), false, None),
            BootAction::Detached {
                clear_quarantine: false,
            }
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
        let persisted_p = PersistedState::Loaded(persisted);
        assert_eq!(
            restarted.boot_action(decl, Some(&persisted_p), false, cfg.retry_backoff),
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
        let spill = tempfile::tempdir().unwrap();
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
        state_a.store(&tenant_dir(spill.path(), "a")).await.unwrap();
        assert_eq!(state_a.next_retry_at, Some(1010));

        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let mut plan_off = tracker.reconcile(
            rc(&cfg_short, &root_short),
            rc(&cfg_off, &root_off),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan_off.update_next_retry, vec![("a".into(), None)]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan_off)
            .await;

        let mut plan_long = tracker.reconcile(
            rc(&cfg_off, &root_off),
            rc(&cfg_long, &root_long),
            ["b"].into_iter(),
            &none,
            &empty,
        );
        assert_eq!(plan_long.update_next_retry, vec![("a".into(), Some(1060))]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan_long)
            .await;

        let mut restarted = TenantTracker::default();
        assert_eq!(
            restarted
                .boot_persisted(
                    spill.path(),
                    cfg_long.get("a").unwrap(),
                    false,
                    cfg_long.retry_backoff
                )
                .await
                .0,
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
        stale.store(&tenant_dir(spill.path(), "a")).await.unwrap();
        let mut boot_off = TenantTracker::default();
        assert_eq!(
            boot_off
                .boot_persisted(
                    spill.path(),
                    cfg_off.get("a").unwrap(),
                    false,
                    cfg_off.retry_backoff
                )
                .await
                .0,
            BootAction::Quarantined {
                update_next_retry: Some(None),
            }
        );

        let mut boot_long = TenantTracker::default();
        assert_eq!(
            boot_long
                .boot_persisted(
                    spill.path(),
                    cfg_long.get("a").unwrap(),
                    false,
                    cfg_long.retry_backoff
                )
                .await
                .0,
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
        assert!(tracker.has_unreadable_state("c"));

        let force = BTreeSet::from(["c".to_string()]);
        let plan = tracker.reconcile(
            rc(&cfg_act, &root_act),
            rc(&cfg_act, &root_act),
            ["b"].into_iter(),
            &force,
            &unreadable,
        );
        assert_eq!(plan.attach, ["c"]);
        assert!(!tracker.has_unreadable_state("c"));
    }

    #[test]
    fn unreadable_reload_blocks_armed_retry_until_state_recovers() {
        let (root, cfg) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let mut tracker = TenantTracker::default();
        let mut state = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state,
            Eviction::new(DetachReason::Lag, "lagged"),
            1000,
            cfg.retry_backoff,
        );
        let none = BTreeSet::new();
        let unreadable = BTreeMap::from([("a".to_string(), PersistedState::Unreadable)]);
        let plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &none,
            &unreadable,
        );
        assert!(plan.attach.is_empty());
        assert_eq!(tracker.next_due_retry(&cfg, ["b"].into_iter(), 1010), None);
        assert!(tracker.detached("a").unwrap().quarantined);

        let readable = BTreeMap::from([("a".to_string(), PersistedState::Loaded(state))]);
        let plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &none,
            &readable,
        );
        assert!(plan.attach.is_empty());
        assert_eq!(
            tracker.next_due_retry(&cfg, ["b"].into_iter(), 1010),
            Some("a".into())
        );
        assert_eq!(tracker.pending_eviction_count("a"), 1);
    }

    #[test]
    fn open_and_attach_evictions_remain_quarantined_unless_retries_are_enabled() {
        let (_, cfg) = parse(TWO_TENANTS);
        let decl = cfg.get("a").unwrap();
        for reason in [DetachReason::Open, DetachReason::Attach] {
            let mut tracker = TenantTracker::default();
            let mut state = TenantState::new("a", "a_db", 10);
            tracker.record_detached(
                "a",
                &mut state,
                Eviction::new(reason, "invalid database"),
                1000,
                None,
            );
            assert_eq!(state.next_retry_at, None);
            assert_eq!(
                tracker.next_due_retry(&cfg, ["b"].into_iter(), u64::MAX),
                None
            );
            for prior in [None, Some(1060)] {
                state.next_retry_at = prior;
                let mut restarted = TenantTracker::default();
                assert_eq!(
                    restarted.boot_action(
                        decl,
                        Some(&PersistedState::Loaded(state.clone())),
                        false,
                        None
                    ),
                    BootAction::Quarantined {
                        update_next_retry: prior.map(|_| None)
                    }
                );
                assert_eq!(
                    restarted.next_due_retry(&cfg, ["b"].into_iter(), u64::MAX),
                    None
                );
            }
        }
    }

    #[tokio::test]
    async fn reload_and_restart_agree_on_detach_reason_for_retrying_tenant_and_returned_quarantine()
    {
        let spill = tempfile::tempdir().unwrap();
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
        state_a.store(&tenant_dir(spill.path(), "a")).await.unwrap();
        assert_eq!(
            tracker.next_due_retry(&cfg_on, ["b"].into_iter(), 1015),
            Some("a".into())
        );

        let mut state_c = TenantState::new("c", "c_db", 12);
        state_c.mark_detached(DetachReason::Stall, "stalled".into(), 1000, 0, None);
        state_c.store(&tenant_dir(spill.path(), "c")).await.unwrap();

        let persisted = BTreeMap::from([
            ("a".to_string(), PersistedState::Loaded(state_a.clone())),
            ("c".to_string(), PersistedState::Loaded(state_c)),
        ]);
        let none = BTreeSet::new();
        let mut plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_det, &root_det),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert_eq!(plan.update_next_retry, vec![("c".into(), Some(1015))]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;

        state_a.store(&tenant_dir(spill.path(), "a")).await.unwrap();
        let mut booted = TenantTracker::default();
        assert_eq!(
            booted
                .boot_persisted(
                    spill.path(),
                    cfg_det.get("a").unwrap(),
                    false,
                    cfg_det.retry_backoff
                )
                .await
                .0,
            BootAction::Detached {
                clear_quarantine: true,
            }
        );
        assert_eq!(tracker.detached("a"), booted.detached("a"));
        for session in [&tracker, &booted] {
            let visible = session.unattached_metrics(cfg_det.get("a").unwrap());
            assert_eq!(visible.detach_reason, Some(DetachReason::Operator));
            assert_eq!(visible.detach_detail, None);
            assert_eq!(visible.next_retry_at, None);
        }
        assert_eq!(
            tracker.detached("a").unwrap().reason_class,
            Some(DetachReason::Lag)
        );
        assert_eq!(tracker.detached("a").unwrap().detached_at, Some(1000));
    }

    #[tokio::test]
    async fn failed_state_writes_keep_old_memory_state_and_retry_on_next_reconcile() {
        use std::os::unix::fs::PermissionsExt;

        let spill = tempfile::tempdir().unwrap();
        let (root_off, cfg_off) = parse(TWO_TENANTS);
        let (root_only_b, cfg_only_b) = parse("[tenants]\n[tenant.b]\ndbname = 'b_db'\n");
        let (root_on, cfg_on) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 15\n\
             retry_max_backoff_secs = 60\n\
             [tenant.b]\ndbname = 'b_db'\n",
        );
        let (root_det_b, cfg_det_b) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 15\n\
             retry_max_backoff_secs = 60\n\
             [tenant.b]\ndbname = 'b_db'\nstate = 'detached'\n",
        );

        let mut tracker = TenantTracker::default();
        let mut state_a = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state_a,
            Eviction::new(DetachReason::Lag, "fell behind"),
            1000,
            cfg_off.retry_backoff,
        );
        let dir_a = tenant_dir(spill.path(), "a");
        state_a.store(&dir_a).await.unwrap();

        let mut state_b = TenantState::new("b", "b_db", 11);
        tracker.record_detached(
            "b",
            &mut state_b,
            Eviction::new(DetachReason::Stall, "stalled"),
            1000,
            cfg_off.retry_backoff,
        );
        let dir_b = tenant_dir(spill.path(), "b");
        state_b.store(&dir_b).await.unwrap();

        std::fs::set_permissions(&dir_a, std::fs::Permissions::from_mode(0o500)).unwrap();
        std::fs::set_permissions(&dir_b, std::fs::Permissions::from_mode(0o500)).unwrap();

        let none = BTreeSet::new();
        let empty = BTreeMap::new();
        let mut plan = tracker.reconcile(
            rc(&cfg_off, &root_off),
            rc(&cfg_on, &root_on),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(plan.clear_quarantine, ["a"]);
        assert_eq!(plan.update_next_retry, vec![("b".into(), Some(1015))]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;

        assert!(tracker.detached("a").unwrap().quarantined);
        assert_eq!(tracker.detached("b").unwrap().next_retry_at, None);
        assert!(
            TenantState::load(&dir_a)
                .await
                .unwrap()
                .unwrap()
                .quarantined
        );
        assert_eq!(
            TenantState::load(&dir_b)
                .await
                .unwrap()
                .unwrap()
                .next_retry_at,
            None
        );

        let force_b = BTreeSet::from(["b".to_string()]);
        let mut plan_force = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_on, &root_on),
            std::iter::empty(),
            &force_b,
            &empty,
        );
        assert_eq!(plan_force.clear_quarantine, ["a", "b"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan_force)
            .await;
        assert!(plan_force.attach.is_empty());
        assert!(tracker.detached("b").unwrap().quarantined);

        let mut plan_det = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_det_b, &root_det_b),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(plan_det.clear_quarantine, ["a", "b"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan_det)
            .await;
        assert!(tracker.detached("b").unwrap().quarantined);

        std::fs::set_permissions(&dir_a, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&dir_b, std::fs::Permissions::from_mode(0o700)).unwrap();

        let mut retry_plan = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_on, &root_on),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(retry_plan.clear_quarantine, ["a", "b"]);
        assert!(retry_plan.update_next_retry.is_empty());
        tracker
            .persist_reconcile_plan(spill.path(), &mut retry_plan)
            .await;

        assert!(tracker.detached("a").is_none());
        let saved_a = TenantState::load(&dir_a).await.unwrap().unwrap();
        assert!(!saved_a.quarantined);
        assert_eq!(saved_a.eviction_count, 0);
        assert_eq!(saved_a.next_retry_at, None);

        assert_eq!(retry_plan.attach, ["b"]);
        assert!(tracker.detached("b").is_none());
        let saved_b = TenantState::load(&dir_b).await.unwrap().unwrap();
        assert!(!saved_b.quarantined);
        assert_eq!(saved_b.next_retry_at, None);

        assert!(clear_persisted_quarantine(spill.path(), "a").await.is_ok());
        assert!(
            persist_next_retry(spill.path(), "a", Some(1234))
                .await
                .is_ok()
        );
        assert!(
            persist_next_retry(spill.path(), "b", Some(1015))
                .await
                .is_ok()
        );

        let persisted_readd = BTreeMap::from([("a".to_string(), PersistedState::Loaded(saved_a))]);
        let readd_plan = tracker.reconcile(
            rc(&cfg_only_b, &root_only_b),
            rc(&cfg_off, &root_off),
            ["b"].into_iter(),
            &none,
            &persisted_readd,
        );
        assert_eq!(readd_plan.attach, ["a"]);

        let mut plan_det_ok = tracker.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_det_b, &root_det_b),
            std::iter::empty(),
            &none,
            &empty,
        );
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan_det_ok)
            .await;
        assert!(!tracker.detached("b").unwrap().quarantined);
        assert!(
            !TenantState::load(&dir_b)
                .await
                .unwrap()
                .unwrap()
                .quarantined
        );

        let (root_empty, cfg_empty) = parse("[tenants]\n");
        let rm_op_plan = tracker.reconcile(
            rc(&cfg_det_b, &root_det_b),
            rc(&cfg_empty, &root_empty),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert!(rm_op_plan.clear_quarantine.is_empty());
        assert!(tracker.detached("b").is_none());

        state_b.store(&dir_b).await.unwrap();
        std::fs::set_permissions(&dir_b, std::fs::Permissions::from_mode(0o500)).unwrap();
        let mut boot_q = TenantTracker::default();
        assert_eq!(
            boot_q
                .boot_persisted(
                    spill.path(),
                    cfg_on.get("b").unwrap(),
                    false,
                    cfg_on.retry_backoff
                )
                .await
                .0,
            BootAction::Quarantined {
                update_next_retry: Some(Some(1015)),
            }
        );
        assert_eq!(boot_q.detached("b").unwrap().next_retry_at, None);
        std::fs::set_permissions(&dir_b, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut boot_q_retry = boot_q.reconcile(
            rc(&cfg_on, &root_on),
            rc(&cfg_on, &root_on),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(
            boot_q_retry.update_next_retry,
            vec![("b".into(), Some(1015))]
        );
        boot_q
            .persist_reconcile_plan(spill.path(), &mut boot_q_retry)
            .await;
        assert_eq!(boot_q.detached("b").unwrap().next_retry_at, Some(1015));

        tokio::fs::remove_dir_all(&dir_a).await.unwrap();
        let mut boot_missing = TenantTracker::default();
        assert_eq!(
            boot_missing
                .boot_persisted(spill.path(), cfg_off.get("a").unwrap(), false, None)
                .await,
            (BootAction::Attach, None)
        );

        let dir_c = tenant_dir(spill.path(), "c");
        let mut active_c = TenantState::new("c", "c_db", 12);
        active_c.phase = Phase::Active;
        active_c.eviction_count = 1;
        active_c.store(&dir_c).await.unwrap();
        let (_, cfg_c) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.c]\ndbname = 'c_db'\n",
        );
        let mut boot_c = TenantTracker::default();
        let (action, resumed) = boot_c
            .boot_persisted(
                spill.path(),
                cfg_c.get("c").unwrap(),
                false,
                cfg_c.retry_backoff,
            )
            .await;
        assert_eq!(action, BootAction::Resume);
        assert_eq!(resumed.unwrap().db_oid, 12);
        assert_eq!(boot_c.pending_eviction_count("c"), 1);
        assert!(boot_c.healthy_retries(1100, cfg_c.retry_backoff).is_empty());
        boot_c.on_active("c", 1100);
        assert!(boot_c.healthy_retries(1159, cfg_c.retry_backoff).is_empty());
        assert_eq!(boot_c.healthy_retries(1160, cfg_c.retry_backoff), ["c"]);

        std::fs::set_permissions(&dir_c, std::fs::Permissions::from_mode(0o500)).unwrap();
        assert!(
            boot_c
                .settle_healthy(spill.path(), 1160, cfg_c.retry_backoff)
                .await
                .is_empty()
        );
        assert_eq!(boot_c.pending_eviction_count("c"), 1);
        std::fs::set_permissions(&dir_c, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            boot_c
                .settle_healthy(spill.path(), 1160, cfg_c.retry_backoff)
                .await,
            Vec::<String>::new()
        );
        assert_eq!(
            boot_c
                .settle_healthy(spill.path(), 1220, cfg_c.retry_backoff)
                .await,
            ["c"]
        );
        assert_eq!(boot_c.pending_eviction_count("c"), 0);
        assert_eq!(
            TenantState::load(&dir_c)
                .await
                .unwrap()
                .unwrap()
                .eviction_count,
            0
        );

        let mut priming_c = TenantState::new("c", "c_db", 12);
        priming_c.phase = Phase::Priming;
        priming_c.eviction_count = 2;
        priming_c.store(&dir_c).await.unwrap();
        let (root_det_c, cfg_det_c) = parse(
            "[tenants]\n\
             [tenant.c]\ndbname = 'c_db'\nstate = 'detached'\n",
        );
        std::fs::set_permissions(&dir_c, std::fs::Permissions::from_mode(0o500)).unwrap();
        let mut boot_det_c = TenantTracker::default();
        assert_eq!(
            boot_det_c
                .boot_persisted(spill.path(), cfg_det_c.get("c").unwrap(), false, None)
                .await
                .0,
            BootAction::Detached {
                clear_quarantine: true,
            }
        );
        assert_eq!(boot_det_c.pending_eviction_count("c"), 2);
        std::fs::set_permissions(&dir_c, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut retry_det_c = boot_det_c.reconcile(
            rc(&cfg_det_c, &root_det_c),
            rc(&cfg_det_c, &root_det_c),
            std::iter::empty(),
            &none,
            &empty,
        );
        assert_eq!(retry_det_c.clear_quarantine, ["c"]);
        boot_det_c
            .persist_reconcile_plan(spill.path(), &mut retry_det_c)
            .await;
        assert_eq!(boot_det_c.pending_eviction_count("c"), 0);
        assert_eq!(
            TenantState::load(&dir_c)
                .await
                .unwrap()
                .unwrap()
                .eviction_count,
            0
        );

        tokio::fs::write(dir_c.join(STATE_FILE), b"corrupt = [")
            .await
            .unwrap();
        assert!(clear_persisted_quarantine(spill.path(), "c").await.is_err());
    }

    async fn active_retry(dir: &Path, cfg: &TenantsConfig) -> (TenantTracker, TenantState) {
        let mut tracker = TenantTracker::default();
        let mut state = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state,
            Eviction::new(DetachReason::Attach, "unavailable"),
            1000,
            cfg.retry_backoff,
        );
        assert_eq!(
            tracker.next_due_retry(cfg, ["b"].into_iter(), 1060),
            Some("a".into())
        );
        state.clear_detach();
        state.phase = Phase::Active;
        state.attached_lsn = 100;
        state.start_lsn = 120;
        state.store(dir).await.unwrap();
        tracker.on_active("a", 1061);
        (tracker, state)
    }

    #[tokio::test]
    async fn force_attach_clears_active_retry_in_place() {
        let spill = tempfile::tempdir().unwrap();
        let dir = tenant_dir(spill.path(), "a");
        let (root, cfg) =
            parse(&TWO_TENANTS.replace("[tenants]", "[tenants]\nretry_initial_backoff_secs = 60"));
        let (mut tracker, mut state) = active_retry(&dir, &cfg).await;
        let config = rc(&cfg, &root);
        let reconcile = |tracker: &mut TenantTracker, force: &BTreeSet<String>| {
            tracker.reconcile(
                config,
                config,
                ["a", "b"].into_iter(),
                force,
                &BTreeMap::new(),
            )
        };
        let force = BTreeSet::from(["a".to_string()]);
        let none = BTreeSet::new();
        assert_eq!(reconcile(&mut tracker, &none), ReconcilePlan::default());
        assert_eq!(tracker.pending_eviction_count("a"), 1);

        let mut plan = reconcile(&mut tracker, &force);
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(plan, ReconcilePlan::default());
        assert_eq!(tracker.pending_eviction_count("a"), 0);
        state.eviction_count = 0;
        assert_eq!(TenantState::load(&dir).await.unwrap(), Some(state));
        assert_eq!(reconcile(&mut tracker, &force), ReconcilePlan::default());
        assert_eq!(tracker.evictions("a")[DetachReason::Attach.index()], 1);
    }

    #[tokio::test]
    async fn failed_active_retry_clear_retries_unless_evicted_again() {
        let (root, cfg) =
            parse(&TWO_TENANTS.replace("[tenants]", "[tenants]\nretry_initial_backoff_secs = 60"));
        let config = rc(&cfg, &root);
        for evict in [false, true] {
            let spill = tempfile::tempdir().unwrap();
            let dir = tenant_dir(spill.path(), "a");
            let (mut tracker, mut state) = active_retry(&dir, &cfg).await;
            let blocked = dir.join(format!("{STATE_FILE}.tmp"));
            tokio::fs::create_dir(&blocked).await.unwrap();
            let mut plan = tracker.reconcile(
                config,
                config,
                ["a", "b"].into_iter(),
                &BTreeSet::from(["a".to_string()]),
                &BTreeMap::new(),
            );
            tracker
                .persist_reconcile_plan(spill.path(), &mut plan)
                .await;
            assert_eq!(plan, ReconcilePlan::default());
            assert_eq!(tracker.pending_eviction_count("a"), 1);
            assert_eq!(TenantState::load(&dir).await.unwrap().unwrap(), state);
            tokio::fs::remove_dir(blocked).await.unwrap();

            if evict {
                tracker.record_detached(
                    "a",
                    &mut state,
                    Eviction::new(DetachReason::Attach, "failed again"),
                    1062,
                    cfg.retry_backoff,
                );
                assert_eq!(state.eviction_count, 2);
                state.store(&dir).await.unwrap();
            } else {
                state.eviction_count = 0;
            }
            let attached = ["a", "b"].into_iter().filter(|id| !evict || *id != "a");
            let mut reload =
                tracker.reconcile(config, config, attached, &BTreeSet::new(), &BTreeMap::new());
            tracker
                .persist_reconcile_plan(spill.path(), &mut reload)
                .await;
            assert_eq!(reload, ReconcilePlan::default());
            assert_eq!(tracker.pending_eviction_count("a"), 0);
            assert_eq!(TenantState::load(&dir).await.unwrap(), Some(state));
        }
    }

    #[tokio::test]
    async fn failed_force_attach_clear_retries_on_a_plain_reload() {
        let spill = tempfile::tempdir().unwrap();
        let (root, cfg) = parse(TWO_TENANTS);
        let mut tracker = TenantTracker::default();
        let mut state = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state,
            Eviction::new(DetachReason::Lag, "lagged"),
            1000,
            None,
        );
        let dir = tenant_dir(spill.path(), "a");
        state.store(&dir).await.unwrap();
        let blocked = dir.join(format!("{STATE_FILE}.tmp"));
        tokio::fs::create_dir(&blocked).await.unwrap();
        let force = BTreeSet::from(["a".to_string()]);
        let persisted = BTreeMap::from([("a".to_string(), PersistedState::Loaded(state))]);
        let mut plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &force,
            &persisted,
        );
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert!(plan.attach.is_empty());
        assert!(tracker.detached("a").unwrap().quarantined);
        tokio::fs::remove_dir(&blocked).await.unwrap();
        let mut plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &BTreeSet::new(),
            &persisted,
        );
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(plan.attach, ["a"]);
        assert!(!TenantState::load(&dir).await.unwrap().unwrap().quarantined);
    }

    #[tokio::test]
    async fn readding_tenant_retries_failed_removal_clear_before_attachment() {
        let spill = tempfile::tempdir().unwrap();
        let (root, cfg) = parse(
            "[tenants]\nretry_initial_backoff_secs = 10\nretry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n[tenant.b]\ndbname = 'b_db'\n",
        );
        let (removed_root, removed_cfg) = parse("[tenants]\n[tenant.b]\ndbname = 'b_db'\n");
        let mut tracker = TenantTracker::default();
        let mut state = TenantState::new("a", "a_db", 10);
        tracker.record_detached(
            "a",
            &mut state,
            Eviction::new(DetachReason::Lag, "lagged"),
            1000,
            cfg.retry_backoff,
        );
        let dir = tenant_dir(spill.path(), "a");
        state.store(&dir).await.unwrap();
        let blocked_tmp = dir.join(format!("{STATE_FILE}.tmp"));
        tokio::fs::create_dir(&blocked_tmp).await.unwrap();
        let none = BTreeSet::new();
        let persisted = BTreeMap::from([("a".to_string(), PersistedState::Loaded(state))]);
        let mut remove = tracker.reconcile(
            rc(&cfg, &root),
            rc(&removed_cfg, &removed_root),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        tracker
            .persist_reconcile_plan(spill.path(), &mut remove)
            .await;
        assert!(tracker.detached("a").unwrap().quarantined);
        let mut readd = tracker.reconcile(
            rc(&removed_cfg, &removed_root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        assert_eq!(readd.clear_quarantine, ["a"]);
        tracker
            .persist_reconcile_plan(spill.path(), &mut readd)
            .await;
        assert!(readd.attach.is_empty());
        assert_eq!(tracker.next_due_retry(&cfg, ["b"].into_iter(), 1010), None);
        tokio::fs::remove_dir(&blocked_tmp).await.unwrap();
        let mut reload = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            ["b"].into_iter(),
            &none,
            &persisted,
        );
        tracker
            .persist_reconcile_plan(spill.path(), &mut reload)
            .await;
        assert_eq!(reload.attach, ["a"]);
        assert!(tracker.detached("a").is_none());
        assert!(!TenantState::load(&dir).await.unwrap().unwrap().quarantined);
    }

    #[tokio::test]
    async fn prepare_attach_dir_never_removes_state_before_atomic_replacement() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let tdir = dir.path().join("a");
        let (_, cfg) = parse(
            "[tenants]\n\
             retry_initial_backoff_secs = 10\n\
             retry_max_backoff_secs = 60\n\
             [tenant.a]\ndbname = 'a_db'\n",
        );
        let decl = cfg.get("a").unwrap();
        let mut tracker = TenantTracker::default();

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
        s.store(&tdir).await.unwrap();
        assert_eq!(
            tracker.next_due_retry(&cfg, std::iter::empty(), 1030),
            Some("a".into())
        );
        assert_eq!(tracker.pending_eviction_count("a"), 2);

        let state_path = tdir.join(STATE_FILE);
        let ino_before = std::fs::metadata(&state_path).unwrap().ino();

        tokio::fs::write(tdir.join("stale"), b"old").await.unwrap();
        tokio::fs::create_dir_all(tdir.join("nested"))
            .await
            .unwrap();
        tokio::fs::write(tdir.join("nested").join("x"), b"old")
            .await
            .unwrap();
        clear_dir_except(&tdir, STATE_FILE).await.unwrap();
        assert!(!tdir.join("stale").exists());
        assert!(!tdir.join("nested").exists());
        assert_eq!(std::fs::metadata(&state_path).unwrap().ino(), ino_before);
        assert_eq!(
            TenantState::load(&tdir)
                .await
                .unwrap()
                .unwrap()
                .eviction_count,
            2
        );

        let locked = tdir.join("locked");
        tokio::fs::create_dir_all(&locked).await.unwrap();
        tokio::fs::write(locked.join("child"), b"old")
            .await
            .unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
        assert!(tracker.prepare_attach_dir(&tdir, decl).await.is_err());
        assert_eq!(std::fs::metadata(&state_path).unwrap().ino(), ino_before);
        assert_eq!(
            TenantState::load(&tdir)
                .await
                .unwrap()
                .unwrap()
                .eviction_count,
            2
        );
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
        tokio::fs::remove_dir_all(&locked).await.unwrap();

        std::fs::set_permissions(&tdir, std::fs::Permissions::from_mode(0o500)).unwrap();
        assert!(tracker.prepare_attach_dir(&tdir, decl).await.is_err());
        assert_eq!(std::fs::metadata(&state_path).unwrap().ino(), ino_before);
        assert_eq!(
            TenantState::load(&tdir)
                .await
                .unwrap()
                .unwrap()
                .eviction_count,
            2
        );
        std::fs::set_permissions(&tdir, std::fs::Permissions::from_mode(0o700)).unwrap();

        tokio::fs::write(tdir.join("stale"), b"old").await.unwrap();
        tokio::fs::create_dir_all(tdir.join("nested"))
            .await
            .unwrap();
        tokio::fs::write(tdir.join("nested").join("x"), b"old")
            .await
            .unwrap();
        tracker.prepare_attach_dir(&tdir, decl).await.unwrap();
        assert!(!tdir.join("stale").exists());
        assert!(!tdir.join("nested").exists());
        assert!(!tdir.join(format!("{STATE_FILE}.tmp")).exists());
        let replaced = TenantState::load(&tdir).await.unwrap().unwrap();
        assert_eq!(replaced.phase, Phase::Priming);
        assert_eq!(replaced.eviction_count, 2);

        let missing = dir.path().join("absent");
        tracker.prepare_attach_dir(&missing, decl).await.unwrap();
        let created = TenantState::load(&missing).await.unwrap().unwrap();
        assert_eq!(created.phase, Phase::Priming);
        assert_eq!(created.eviction_count, 2);

        assert!(clear_dir_except(&state_path, STATE_FILE).await.is_err());
    }

    #[tokio::test]
    async fn boot_on_unreadable_state_skips_attach_without_eviction_or_overwrite_until_forced() {
        let spill = tempfile::tempdir().unwrap();
        let (root, cfg) = parse(
            "[tenants]\n\
             [tenant.a]\ndbname = 'a_db'\n\
             [tenant.b]\ndbname = 'b_db'\nstate = 'detached'\n",
        );
        let dir_a = tenant_dir(spill.path(), "a");
        let dir_b = tenant_dir(spill.path(), "b");
        tokio::fs::create_dir_all(&dir_a).await.unwrap();
        tokio::fs::create_dir_all(&dir_b).await.unwrap();
        let corrupt = b"not valid toml = [";
        tokio::fs::write(dir_a.join(STATE_FILE), corrupt)
            .await
            .unwrap();
        tokio::fs::write(dir_b.join(STATE_FILE), corrupt)
            .await
            .unwrap();

        let mut tracker = TenantTracker::default();
        assert_eq!(
            tracker
                .boot_persisted(
                    spill.path(),
                    cfg.get("a").unwrap(),
                    false,
                    cfg.retry_backoff
                )
                .await,
            (BootAction::Unreadable, None)
        );
        assert_eq!(tracker.evictions("a"), [0; DetachReason::COUNT]);
        assert!(tracker.detached("a").is_none());
        assert_eq!(
            tracker.unattached_metrics(cfg.get("a").unwrap()).phase,
            "unreadable"
        );
        assert_eq!(
            tokio::fs::read(dir_a.join(STATE_FILE)).await.unwrap(),
            corrupt
        );

        assert_eq!(
            tracker
                .boot_persisted(
                    spill.path(),
                    cfg.get("b").unwrap(),
                    false,
                    cfg.retry_backoff
                )
                .await,
            (
                BootAction::Detached {
                    clear_quarantine: false,
                },
                None,
            )
        );
        assert_eq!(tracker.evictions("b"), [0; DetachReason::COUNT]);
        assert_eq!(
            tracker.detached("b").unwrap().reason_class,
            Some(DetachReason::Operator)
        );
        assert_eq!(
            tokio::fs::read(dir_b.join(STATE_FILE)).await.unwrap(),
            corrupt
        );

        let none = BTreeSet::new();
        let unreadable = BTreeMap::from([
            ("a".to_string(), PersistedState::Unreadable),
            ("b".to_string(), PersistedState::Unreadable),
        ]);
        let mut plan = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            std::iter::empty(),
            &none,
            &unreadable,
        );
        assert!(plan.attach.is_empty());
        assert!(plan.clear_quarantine.is_empty());
        tracker
            .persist_reconcile_plan(spill.path(), &mut plan)
            .await;
        assert_eq!(
            tokio::fs::read(dir_a.join(STATE_FILE)).await.unwrap(),
            corrupt
        );

        let force = BTreeSet::from(["a".to_string()]);
        let mut forced = tracker.reconcile(
            rc(&cfg, &root),
            rc(&cfg, &root),
            std::iter::empty(),
            &force,
            &unreadable,
        );
        assert_eq!(forced.attach, ["a"]);
        assert!(forced.clear_quarantine.is_empty());
        tracker
            .persist_reconcile_plan(spill.path(), &mut forced)
            .await;
        tracker
            .prepare_attach_dir(&dir_a, cfg.get("a").unwrap())
            .await
            .unwrap();
        assert!(TenantState::load(&dir_a).await.unwrap().is_none());
    }
}

use anyhow::Result;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::aws::Aws;
use crate::config::{Action, Placement, Selection};
use crate::model::{Command, Failure, Job, Plan, State, Step};
use crate::observe::{self, Kubernetes, Observation, Phase};
use crate::registry::{self, Change};
use crate::snowflake::{self, Session};

impl Job {
    pub fn new(p: &Placement<'_>, caller: &str, plan: Plan, now: i64) -> Self {
        Self {
            id: p.id.into(),
            dbname: p.dbname.into(),
            cluster: p.cluster.into(),
            owner: Uuid::new_v4(),
            binding: p.binding(),
            actor: caller.into(),
            action: Action::Create,
            plan,
            applied: None,
            detached: false,
            public_key: None,
            secondary_fingerprint: p.client.secondary_fingerprint(),
            registry_revision: None,
            state: State::Provisioning,
            step: Step::Preflight,
            report: None,
            observation: None,
            error: None,
            attempts: 0,
            attach_retries: 0,
            after: now,
            due: Some(now),
            started: now,
            revision: 0,
        }
    }

    pub fn view(&self, now: i64) -> Value {
        let observed = self
            .observation
            .as_ref()
            .filter(|o| o.sampled_at >= now - observe::FRESH);
        let state = if observed.is_none() && matches!(self.state, State::Priming | State::Active) {
            State::Registered
        } else {
            self.state
        };
        json!({
            "id": self.id, "dbname": self.dbname, "cluster": self.cluster,
            "selection": self.plan.selection,
            "applied_selection": self.applied.as_ref().map(|p| &p.selection),
            "state": state, "step": self.step, "operation": self.action, "error": self.error,
            "preflight": self.report, "observation": observed, "next_attempt": self.due,
            "resync": self.action == Action::Attach,
            "volume_cleanup_required": self.action == Action::Offboard && self.applied.is_some(),
        })
    }

    pub fn request(
        &mut self,
        p: &Placement<'_>,
        caller: &str,
        command: &Command,
        now: i64,
    ) -> Result<(), &'static str> {
        use Step::*;
        if !self.matches(p) {
            return Err("placement_changed");
        }
        if self.state == State::Offboarded {
            return Err("retired");
        }
        if self.state != State::Failed && !matches!(self.step, Idle | Monitor | ConfirmActive) {
            return Err("operation_in_progress");
        }
        if self.action == Action::Offboard && !matches!(command, Command::Retry) {
            return Err("offboarding_in_progress");
        }
        let (action, step) = match command {
            Command::Retry if self.state == State::Failed => (
                self.action,
                match self.step {
                    AwaitSync => Refresh,
                    AwaitPurge => AwaitDeletion,
                    _ => self.step,
                },
            ),
            Command::Offboard => {
                let step = if self.applied.is_some() {
                    Detach
                } else {
                    match self.step {
                        Preflight | CheckStage => Idle,
                        WriteKey => DeleteKey,
                        Provision => Drop,
                        Register => Remove,
                        _ => return Err("invalid_transition"),
                    }
                };
                (Action::Offboard, step)
            }
            Command::Update(update)
                if self.applied.is_some()
                    && (matches!(self.state, State::Active | State::Priming)
                        || (self.state == State::Detached && self.detached)
                        || (self.state == State::Failed
                            && self.step == Preflight
                            && self.action == Action::Update)) =>
            {
                if update.tier.is_none() && update.tables.is_none() {
                    return Err("empty_update");
                }
                let applied = self.applied.as_ref().ok_or("invalid_transition")?;
                let old = &applied.selection;
                let next = Selection {
                    tier: update.tier.clone().unwrap_or_else(|| old.tier.clone()),
                    tables: update.tables.clone().or_else(|| old.tables.clone()),
                };
                let plan = p
                    .plan(next, self.public_key.as_deref())
                    .map_err(|_| "invalid_selection")?;
                let mut live = applied
                    .spec
                    .parse::<toml::Table>()
                    .map_err(|_| "invalid_spec")?;
                let mut new = plan
                    .spec
                    .parse::<toml::Table>()
                    .map_err(|_| "invalid_spec")?;
                live["snowflake"]["warehouse"] = plan.warehouse.clone().into();
                live["stream"]["replicate_all"] = plan.selection.tables.is_none().into();
                live.remove("table");
                new.remove("table");
                if live != new {
                    return Err("restart_or_resync_required");
                }
                self.plan = plan;
                (Action::Update, Preflight)
            }
            Command::Detach
                if self.applied.is_some()
                    && (self.state != State::Failed
                        || !matches!(self.step, GrantTier | Update | RevokeTier)) =>
            {
                self.plan = self.applied.clone().ok_or("invalid_transition")?;
                (Action::Detach, Detach)
            }
            Command::Attach if self.state == State::Detached => (Action::Attach, Preflight),
            _ => return Err("invalid_transition"),
        };
        self.actor = caller.into();
        self.action = action;
        self.started = now;
        self.attempts = 0;
        self.attach_retries = 0;
        self.state = match action {
            Action::Offboard if step == Idle => State::Offboarded,
            Action::Offboard => State::Offboarding,
            _ if self.applied.is_some() => State::Registered,
            _ => State::Provisioning,
        };
        if step == Preflight {
            self.report = None;
        }
        self.observation = None;
        self.schedule(step, now);
        Ok(())
    }

    fn schedule(&mut self, step: Step, at: i64) {
        self.step = step;
        self.attempts = 0;
        self.error = None;
        self.due = (step != Step::Idle).then_some(at);
    }

    pub fn fail(&mut self, failure: Failure, now: i64) {
        self.attempts += 1;
        self.error = Some(match failure {
            Failure::Retry(code) | Failure::Stop(code) => code.into(),
        });
        if self.step == Step::Monitor && matches!(failure, Failure::Retry(_)) {
            self.observation = None;
            self.state = State::Registered;
            self.due = Some(now + 30);
        } else if matches!(failure, Failure::Retry(_)) && self.attempts < 5 {
            self.due = Some(now + (5 << (self.attempts - 1)));
        } else {
            self.state = State::Failed;
            self.due = None;
        }
    }

    fn observed(&mut self, observation: Option<Observation>, now: i64) {
        use Step::*;
        let Some(o) = observation.filter(|o| o.sampled_at > self.after) else {
            self.observation = None;
            if self.step == Monitor {
                self.state = State::Registered;
            }
            self.schedule(self.step, now + 15);
            return;
        };
        let phase = o.phase;
        let reason = o.reason.clone();
        self.observation = Some(o);
        if self.step == ConfirmDetached {
            if phase != Phase::Detached {
                self.schedule(ConfirmDetached, now + 15);
            } else if self.action == Action::Offboard {
                self.schedule(Remove, now);
            } else if self.action == Action::Detach {
                self.state = State::Detached;
                self.detached = true;
                self.schedule(Idle, now);
            } else if self.action == Action::Create && self.attach_retries == 0 {
                self.schedule(Refresh, now);
            } else {
                self.schedule(Refresh, now + (10 << self.attach_retries));
            }
            return;
        }
        if self.step == ConfirmActive
            && (phase == Phase::Detached || (phase == Phase::Pending && now - self.after >= 180))
        {
            if now - self.after < 60 {
                self.schedule(ConfirmActive, now + 15);
                return;
            }
            if (phase == Phase::Pending || matches!(reason.as_deref(), Some("attach" | "open")))
                && self.attach_retries < 3
            {
                self.attach_retries += 1;
                self.schedule(Detach, now);
                return;
            }
            if phase == Phase::Pending {
                self.fail(Failure::Stop("attachment_not_observed"), now);
                return;
            }
        }
        self.state = match phase {
            Phase::Priming => State::Priming,
            Phase::Active => State::Active,
            Phase::Pending => State::Registered,
            Phase::Detached => State::Detached,
        };
        let step = if phase == Phase::Pending {
            self.step
        } else {
            Monitor
        };
        self.schedule(step, now + 15);
        if phase == Phase::Detached {
            self.error = Some("unexpected_detach".into());
        }
    }
}

pub struct Services {
    pub kube: Kubernetes,
    pub aws: Aws,
    pub http: reqwest::Client,
}

impl Services {
    pub async fn advance(
        &self,
        p: &Placement<'_>,
        job: &mut Job,
        reservations: &[String],
        now: i64,
        connect: impl FnOnce(&Placement<'_>, &Job) -> Result<Session>,
    ) -> Result<(), Failure> {
        use Step::*;
        if !job.matches(p) {
            return Err(Failure::Stop("placement_changed"));
        }
        if job.step != Monitor
            && !p
                .cfg
                .inventory
                .callers
                .get(&job.actor)
                .is_some_and(|grant| {
                    grant.tenants.contains(&job.id)
                        && grant.actions.contains(&job.action)
                        && (!job.action.requires_tier()
                            || grant.tiers.contains(&job.plan.selection.tier))
                })
        {
            return Err(Failure::Stop("access_revoked"));
        }
        if job.step != Monitor
            && job.action.requires_tier()
            && !p
                .plan(job.plan.selection.clone(), job.public_key.as_deref())
                .is_ok_and(|plan| plan == job.plan)
        {
            return Err(Failure::Stop("selection_changed"));
        }
        let sql = || connect(p, job).map_err(|_| Failure::Stop("invalid_provisioner"));
        let unavailable = Failure::Retry("external_secret_unavailable");
        let step = match job.step {
            Preflight => {
                let report = registry::check_source(p, job, reservations).await?;
                let blocked = report.blocked();
                job.report = Some(report);
                if blocked {
                    return Err(Failure::Stop("preflight_blocked"));
                }
                match job.action {
                    Action::Create => CheckStage,
                    Action::Update => GrantTier,
                    Action::Attach => Detach,
                    _ => return Err(Failure::Stop("invalid_transition")),
                }
            }
            CheckStage => {
                self.aws.stage_empty(p, false).await?;
                WriteKey
            }
            WriteKey => {
                job.public_key = Some(self.aws.create_key(p, job.owner).await?);
                job.plan = p
                    .plan(job.plan.selection.clone(), job.public_key.as_deref())
                    .map_err(|_| Failure::Stop("invalid_registry_spec"))?;
                Provision
            }
            Provision => {
                let public = job
                    .public_key
                    .as_deref()
                    .ok_or(Failure::Stop("key_missing"))?;
                snowflake::provision(&sql()?, p, job, public).await?;
                Register
            }
            Register => {
                job.registry_revision =
                    registry::change(p, job, Change::Register, reservations).await?;
                job.applied = Some(job.plan.clone());
                job.state = State::Registered;
                job.after = now;
                ConfirmDetached
            }
            Refresh => {
                self.kube.refresh(p).await.map_err(|_| unavailable)?;
                job.after = now;
                AwaitSync
            }
            AwaitSync | AwaitPurge => {
                if self
                    .kube
                    .refreshed(p, job.after, now)
                    .await
                    .map_err(|_| unavailable)?
                {
                    let next = if job.step == AwaitPurge {
                        Retire
                    } else {
                        Activate
                    };
                    job.schedule(next, now + 120);
                } else if now - job.after > 600 {
                    return Err(Failure::Stop("external_secret_not_ready"));
                } else {
                    job.schedule(job.step, now + 10);
                }
                return Ok(());
            }
            Activate => {
                job.registry_revision =
                    registry::change(p, job, Change::Activate, reservations).await?;
                job.after = now;
                job.detached = false;
                job.observation = None;
                ConfirmActive
            }
            ConfirmActive | ConfirmDetached | Monitor | RevokeTier => {
                let observation =
                    observe::observe(&self.http, p, now, job.registry_revision.as_deref())
                        .await
                        .map_err(|_| Failure::Retry("metrics_unavailable"))?;
                if job.step != RevokeTier {
                    job.observed(observation, now);
                    return Ok(());
                }
                if !observation.is_some_and(|o| {
                    o.sampled_at > job.after
                        && if job.detached {
                            o.phase == Phase::Detached
                        } else {
                            matches!(o.phase, Phase::Priming | Phase::Active)
                        }
                }) {
                    job.schedule(RevokeTier, now + 15);
                    return Ok(());
                }
                registry::change(p, job, Change::VerifyApplied, reservations).await?;
                snowflake::tier(&sql()?, p, job, true).await?;
                job.applied = Some(job.plan.clone());
                if job.detached {
                    job.state = State::Detached;
                    Idle
                } else {
                    Monitor
                }
            }
            GrantTier => {
                snowflake::tier(&sql()?, p, job, false).await?;
                Update
            }
            Update => {
                job.registry_revision =
                    registry::change(p, job, Change::Update, reservations).await?;
                job.after = now;
                RevokeTier
            }
            Detach => {
                job.registry_revision =
                    registry::change(p, job, Change::Detach, reservations).await?;
                job.after = now;
                job.observation = None;
                ConfirmDetached
            }
            Remove => {
                if job.registry_revision.is_none()
                    || job.observation.as_ref().is_none_or(|o| {
                        o.phase != Phase::Detached
                            || o.sampled_at <= job.after
                            || o.sampled_at < now - observe::FRESH
                    })
                {
                    let next =
                        match registry::change(p, job, Change::VerifyAbsent, reservations).await {
                            Ok(_) => Drop,
                            Err(Failure::Stop("registry_conflict"))
                                if job.registry_revision.is_none() =>
                            {
                                Detach
                            }
                            Err(Failure::Stop("registry_conflict")) => ConfirmDetached,
                            Err(e) => return Err(e),
                        };
                    job.schedule(next, now);
                    return Ok(());
                }
                registry::change(p, job, Change::Remove, reservations).await?;
                Drop
            }
            Drop => {
                registry::change(p, job, Change::VerifyAbsent, reservations).await?;
                snowflake::drop_objects(&sql()?, p, job).await?;
                if job.applied.is_some() {
                    EmptyStage
                } else {
                    DeleteKey
                }
            }
            EmptyStage => {
                registry::change(p, job, Change::VerifyAbsent, reservations).await?;
                if self.aws.stage_empty(p, true).await? {
                    DeleteKey
                } else {
                    EmptyStage
                }
            }
            DeleteKey | AwaitDeletion => {
                registry::change(p, job, Change::VerifyAbsent, reservations).await?;
                let removed = self.aws.delete_key(p, job.owner).await?;
                if job.step == DeleteKey || removed {
                    self.kube.refresh(p).await.map_err(|_| unavailable)?;
                }
                if !removed {
                    job.schedule(AwaitDeletion, now + 3600);
                    return Ok(());
                }
                job.after = now;
                AwaitPurge
            }
            Retire => {
                registry::change(p, job, Change::VerifyAbsent, reservations).await?;
                if self
                    .aws
                    .metadata(p, &job.owner.to_string())
                    .await?
                    .is_some()
                {
                    return Err(Failure::Stop("secret_conflict"));
                }
                if job.applied.is_some() {
                    self.aws.stage_empty(p, false).await?;
                }
                if job.public_key.is_some() && snowflake::user_exists(&sql()?, p, job).await? {
                    return Err(Failure::Stop("snowflake_user_still_present"));
                }
                job.state = State::Offboarded;
                Idle
            }
            Idle => return Err(Failure::Stop("invalid_transition")),
        };
        job.schedule(step, now);
        Ok(())
    }
}

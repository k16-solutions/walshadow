//! k16 fork: tenant activation and reserved ClickHouse destinations,
//! attached to `config` as its `tenant` child module. See FORK.md.

use super::*;

/// While priming, nothing is in scope whatever the config says; once primed,
/// the tables in scope at the tenant's start carry their initial load as
/// opt-ins, persisted by the tenant so a restart resumes unfinished loads
#[derive(Debug, Default, Clone)]
pub struct Activation {
    pub priming: bool,
    pub initial_loads: HashMap<RelName, String>,
}

impl Activation {
    pub fn prepare(&self, base: &mut EmitterConfig) {
        if self.priming {
            // Table rules scope relations too (`[table.*] replicate = true`),
            // not only opt-ins: clear them all until the start scope publishes
            base.replicate_all = false;
            base.table_opt_ins.clear();
            base.table_initial_loads.clear();
            base.table_entries.clear();
        }
    }

    pub(super) fn apply(&self, resolved: &mut ResolvedConfig, schema: Option<&str>) {
        for (rel, load) in &self.initial_loads {
            let Some(rule) = resolved.tenant_rule(rel, schema) else {
                resolved.table_opt_ins.remove(rel);
                resolved.tables.remove(rel);
                continue;
            };
            let entry = resolved.table_opt_ins.entry(rel.clone()).or_default();
            entry.replicate = Some(true);
            entry.initial_load = Some(rule.initial_load.unwrap_or_else(|| load.clone()));
        }
    }
}

impl ResolvedConfig {
    pub fn tenant_rule(&self, rel: &RelName, schema: Option<&str>) -> Option<TableRule> {
        let rule = self.rule(rel);
        rule.replicate
            .unwrap_or_else(|| {
                self.replicate_all && !crate::pg::is_system_namespace(&rel.namespace, schema)
            })
            .then_some(rule)
    }
}

impl ConfigResolver {
    pub(super) async fn tenant_config(
        &self,
        merged: toml::Table,
    ) -> Result<Option<(toml::Table, Option<crate::tenant::TenantDecl>)>, EmitterError> {
        crate::tenant::reject_database_sections(&merged)
            .map_err(|e| EmitterError::Config(format!("{e:#}")))?;
        let tenants = if merged.contains_key("tenants") || merged.contains_key("tenant") {
            let mut destinations = crate::tenant::check::Destinations::default();
            self.collect_reservations(&mut destinations);
            destinations
                .validate_async(&merged)
                .await
                .map_err(|e| EmitterError::Config(format!("{e:#}")))?
        } else {
            None
        };
        if let Some(id) = self.tenant.get() {
            let tenants = tenants
                .ok_or_else(|| EmitterError::Config("tenants are no longer configured".into()))?;
            // Removal and detach are the tenant supervisor's; this tenant's
            // snapshot stays until it tears the tenant down
            let Some(decl) = tenants.get(id) else {
                return Ok(None);
            };
            return Ok(Some((decl.effective_table(&merged), Some(decl.clone()))));
        }
        Ok(Some((merged, None)))
    }

    /// Replace the activation layer; the next [`reload`](Self::reload)
    /// publishes it
    pub async fn set_activation(&self, activation: Activation) {
        self.inner.lock().await.opt_in.activation = activation;
    }

    /// What `base` would resolve to under this resolver's overlay and CLI
    /// layers, without publishing: lets a tenant decide its start scope from
    /// the full config before any of it takes effect
    pub async fn preview(&self, base: &EmitterConfig) -> ResolvedConfig {
        let inner = self.inner.lock().await;
        self.resolve_live(base, &inner).0
    }

    pub(super) fn resolve_live(
        &self,
        base: &EmitterConfig,
        inner: &MergeInputs,
    ) -> (ResolvedConfig, u64) {
        let prev = self.tx.borrow().column_rules.clone();
        let (mut resolved, rejections) =
            Self::resolve(base, &inner.overlay, &self.cli, &inner.opt_in, &prev);
        if self.tenant.get().is_some() {
            let schema = base.runtime_config_schema.as_deref();
            for rel in inner
                .opt_in
                .derived
                .keys()
                .chain(inner.opt_in.mappings.keys())
            {
                if !base.tables.contains_key(rel)
                    && !resolved
                        .namespaces
                        .get(&*rel.namespace)
                        .is_some_and(|ns| ns.auto_create)
                    && resolved.tenant_rule(rel, schema).is_none()
                {
                    resolved.tables.remove(rel);
                }
            }
        }
        (resolved, rejections)
    }

    /// Serve tenant `id`: reloads see only its effective config
    pub async fn bind_tenant(&self, id: &str, activation: Activation) {
        let _ = self.tenant.set(id.to_string());
        let mut inner = self.inner.lock().await;
        inner.opt_in.activation = activation;
        if !inner.opt_in.activation.initial_loads.is_empty() {
            self.republish(&inner).await;
        }
    }

    pub fn tenant_opened(&self, decl: &crate::tenant::TenantDecl) {
        *self.applied_tenant.write().unwrap() = Some(decl.clone());
    }

    pub fn tenant_applied(&self, decl: &crate::tenant::TenantDecl) -> bool {
        self.applied_tenant.read().unwrap().as_ref() == Some(decl)
    }

    /// Bind before any mapping is published; seeded runtime rows obey the
    /// same destination reservations as later WAL updates
    pub fn reserve_destinations(
        &self,
        scopes: Arc<crate::tenant::ChScopes>,
    ) -> Result<(), EmitterError> {
        let _ = self.reserved.set(scopes);
        self.check_destinations(&self.tx.borrow())
    }

    pub(crate) fn collect_reservations(
        &self,
        destinations: &mut crate::tenant::check::Destinations,
    ) {
        if let (Some(id), Some(scopes)) = (self.tenant.get(), self.reserved.get()) {
            destinations
                .attached_clickhouse
                .extend(scopes.iter().cloned().map(|key| (key, id.clone())));
        }
    }

    pub(super) fn check_destinations(&self, resolved: &ResolvedConfig) -> Result<(), EmitterError> {
        let Some(scopes) = self.reserved.get() else {
            return Ok(());
        };
        // TOAST mirrors use each connection's default database even before
        // any user relation is mapped
        for conn in std::iter::once(&resolved.conn).chain(resolved.instances.values()) {
            if !scopes.contains(&crate::tenant::ch_scope(conn, &conn.database)) {
                return Err(EmitterError::Config(format!(
                    "{}:{} database {} is outside this tenant's reserved destinations; \
                     detach and re-attach after reserving it in the tenant config",
                    conn.host, conn.port, conn.database,
                )));
            }
        }
        for mapping in resolved.tables.values() {
            for target in mapping.targets() {
                let conn = match target.instance.as_deref() {
                    Some(name) => resolved.instances.get(name).ok_or_else(|| {
                        EmitterError::Config(format!("unknown ClickHouse instance `{name}`"))
                    })?,
                    None => &resolved.conn,
                };
                if !scopes.contains(&crate::tenant::ch_scope(conn, &target.database)) {
                    return Err(EmitterError::Config(format!(
                        "{} on {}:{} is outside this tenant's reserved destinations; \
                         detach and re-attach after reserving it in the tenant config",
                        target.sql(),
                        conn.host,
                        conn.port,
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn tenant(&self) -> Option<&str> {
        self.tenant.get().map(String::as_str)
    }
}

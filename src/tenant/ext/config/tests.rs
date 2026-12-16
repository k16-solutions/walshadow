// k16 fork: tests for `config`'s tenant activation and reserved destinations.
// `include!`d inside upstream's `config::tests` so they share its fixtures
// and imports; rustfmt skips included files, so run it on this one by hand.
// See FORK.md.

/// A tenant's start scope carries its initial load onto a table rule that
/// names none, and leaves one that does alone
#[tokio::test]
async fn activation_fills_a_missing_initial_load_only() {
    let base = EmitterConfig::from_toml_str(
        "[ch]\n[table.public.early]\nreplicate = true\ntarget_table = \"early\"\n\
         [table.public.kept]\nreplicate = true\ninitial_load = \"none\"\n",
    )
    .unwrap();
    let early = RelName::new("public", "early");
    let kept = RelName::new("public", "kept");
    let activation = Activation {
        priming: false,
        initial_loads: [
            (early.clone(), "copy".into()),
            (kept.clone(), "copy".into()),
        ]
        .into_iter()
        .collect(),
    };
    let (resolver, rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        None,
        toml::Table::new(),
        dummy_handles(),
        ResolverBoot::default(),
    );
    resolver.bind_tenant("acme", activation).await;
    let snap = rx.borrow();
    let load = |rel: &RelName| snap.table_opt_ins[rel].initial_load.clone();
    assert_eq!(load(&early).as_deref(), Some("copy"));
    assert_eq!(load(&kept).as_deref(), Some("none"));
    assert_eq!(
        snap.table_opt_ins[&early].target_table.as_deref(),
        Some("early")
    );
}

#[tokio::test]
async fn start_loads_follow_patterns_exclusions_and_the_runtime_overlay() {
    let mut base = EmitterConfig::from_toml_str(
        "[ch]\n[table.public.'orders*']\nmatch = 'glob'\nreplicate = true\n\
         [table.public.orders_old]\nreplicate = false\n\
         [table.public.manual]\nreplicate = true\n",
    )
    .unwrap();
    let rel = |name: &str| RelName::new("public", name);
    let mut overlay = ConfigOverlay::default();
    overlay.tables.insert(
        rel("manual"),
        TableRow {
            replicate: Some(false),
            ..Default::default()
        },
    );
    let activation = Activation {
        priming: false,
        initial_loads: [
            rel("orders"),
            rel("orders_old"),
            rel("manual"),
            rel("other"),
            RelName::new("pg_catalog", "pg_class"),
        ]
        .map(|name| (name, "copy".into()))
        .into_iter()
        .collect(),
    };
    for replicate_all in [false, true] {
        base.replicate_all = replicate_all;
        let (resolver, rx) = ConfigResolver::new(
            &base,
            CliOverrides::default(),
            None,
            toml::Table::new(),
            dummy_handles(),
            ResolverBoot {
                overlay: overlay.clone(),
                ..Default::default()
            },
        );
        resolver.bind_tenant("acme", activation.clone()).await;
        let snap = rx.borrow();
        let selected = &snap.table_opt_ins;
        assert_eq!(
            selected[&rel("orders")].initial_load.as_deref(),
            Some("copy")
        );
        assert_eq!(selected.contains_key(&rel("other")), replicate_all);
        assert_eq!(selected.len(), 1 + usize::from(replicate_all));
    }
}

#[tokio::test]
async fn tenant_reload_drops_deselected_start_tables_before_acknowledging_the_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let one = "[source]\ndbname = 'postgres'\n[tenants]\nregistry = 'sql'\n\
        [tenant.acme]\ndbname = 'finance'\n[tenant.acme.ch]\ndatabase = 'acme'\n\
        [tenant.acme.stream]\nreplicate_all = false\n\
        [tenant.acme.table.public.orders]\nreplicate = true\n";
    let all = format!("{one}[tenant.acme.table.public.lines]\nreplicate = true\n")
        .replace("replicate_all = false", "replicate_all = true");
    let write = |text: &str| {
        std::fs::write(&path, text).unwrap();
        let root = toml::from_str(text).unwrap();
        let decl = crate::tenant::TenantsConfig::from_table(&root)
            .unwrap()
            .unwrap()
            .decls
            .remove(0);
        (decl, root)
    };
    let (original, root) = write(&all);
    let base = EmitterConfig::from_table(&original.effective_table(&root)).unwrap();
    let mapping = dummy_handles();
    let (resolver, rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        Some(path.clone()),
        toml::Table::new(),
        mapping.clone(),
        ResolverBoot::default(),
    );
    let orders = rel_desc("public", "orders");
    let lines = rel_desc("public", "lines");
    resolver.bind_tenant(&original.id, Default::default()).await;
    resolver
        .set_activation(Activation {
            priming: false,
            initial_loads: [&orders, &lines]
                .map(|desc| (desc.rel_name.clone(), "copy".into()))
                .into_iter()
                .collect(),
        })
        .await;
    resolver.reload().await.unwrap();
    for desc in [&orders, &lines] {
        resolver.materialize_opt_in(desc, None, None).await;
    }
    let late = rel_desc("public", "late");
    let derived = TableMapping {
        target: TableTarget::new("acme", "late"),
        columns: Vec::new(),
        tees: Vec::new(),
    };
    resolver
        .register_derived_mapping(&late, derived.clone())
        .await;
    assert_eq!(mapping.snapshot().len(), 3);
    let (narrowed, _) = write(one);
    assert!(resolver.tenant_applied(&original));
    assert!(!resolver.tenant_applied(&narrowed));
    let broad = mapping.snapshot();
    let selected = std::slice::from_ref(&late.rel_name);
    let held = mapping.guard_matches(&broad, selected).await.unwrap();
    let mut delayed = rx.clone();
    let stale = delayed.borrow_and_update().clone();
    let writer = {
        let resolver = resolver.clone();
        tokio::spawn(async move { resolver.reload().await })
    };
    while resolver.tenant_applied(&original) {
        assert!(!writer.is_finished());
        tokio::task::yield_now().await;
    }
    assert!(!resolver.tenant_applied(&narrowed));
    assert!(mapping.unmoved(&broad));
    drop(held);
    writer.await.unwrap().unwrap();
    assert!(resolver.tenant_applied(&narrowed));
    assert!(stale.tables.contains_key(&late.rel_name));
    delayed.changed().await.unwrap();
    assert!(!delayed.borrow().tables.contains_key(&late.rel_name));
    assert!(mapping.guard_matches(&broad, selected).await.is_none());
    let snap = rx.borrow().clone();
    assert_eq!(snap.table_opt_ins.len(), 1);
    assert_eq!(
        snap.table_opt_ins[&orders.rel_name].initial_load.as_deref(),
        Some("copy")
    );
    assert!(snap.tables.contains_key(&orders.rel_name));
    assert!(!snap.tables.contains_key(&lines.rel_name));
    assert!(!mapping.snapshot().contains_key(&lines.rel_name));
    assert!(!snap.tables.contains_key(&late.rel_name));
    assert!(!mapping.snapshot().contains_key(&late.rel_name));
    assert!(!resolver.tenant_applied(&original));
    resolver.register_derived_mapping(&late, derived).await;
    assert!(!mapping.snapshot().contains_key(&late.rel_name));
    write(&format!(
        "{one}[tenant.acme.namespace.public]\nauto_create = true\n"
    ));
    resolver.reload().await.unwrap();
    assert!(mapping.snapshot().contains_key(&late.rel_name));
}

#[tokio::test]
async fn tenant_runtime_retarget_keeps_both_published_maps_in_reserved_scope() {
    let base = base_with("retain");
    let mapping = dummy_handles();
    let (resolver, rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        None,
        toml::Table::new(),
        mapping.clone(),
        ResolverBoot::default(),
    );
    resolver
        .reserve_destinations(Arc::new(crate::tenant::clickhouse_scopes(&base)))
        .unwrap();
    let desc = rel_desc("public", "events");
    resolver.materialize_opt_in(&desc, None, None).await;
    let prior = rx.borrow().clone();
    resolver
        .apply_config_event(ConfigEvent::TableUpserted {
            rel: desc.rel_name.clone(),
            row: TableRow {
                target_database: Some("another_tenant".into()),
                ..Default::default()
            },
        })
        .await;
    assert!(Arc::ptr_eq(&prior, &rx.borrow()));
    assert_eq!(resolver.rejections(), 1);
    assert_eq!(
        mapping.snapshot()[&desc.rel_name].target.database,
        "default"
    );
    resolver
        .apply_config_event(ConfigEvent::TableUpserted {
            rel: desc.rel_name.clone(),
            row: TableRow {
                target_table: Some("renamed".into()),
                ..Default::default()
            },
        })
        .await;
    assert_eq!(rx.borrow().tables[&desc.rel_name].target.table, "renamed");
    assert_eq!(resolver.rejections(), 0);
}

#[tokio::test]
async fn tenant_seed_and_tees_cannot_publish_unreserved_routes() {
    let base = base_with("retain");
    let (resolver, rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        None,
        toml::Table::new(),
        dummy_handles(),
        ResolverBoot::default(),
    );
    let desc = rel_desc("public", "events");
    resolver
        .materialize_opt_in(&desc, Some("another_tenant".into()), None)
        .await;
    assert!(
        resolver
            .reserve_destinations(Arc::new(crate::tenant::clickhouse_scopes(&base)))
            .is_err()
    );
    assert_eq!(
        rx.borrow().tables[&desc.rel_name].target.database,
        "another_tenant"
    );

    let tee_base = EmitterConfig::from_toml_str(
        "[ch]\n[table.public.events]\nreplicate = true\n\
         tee = [{ database = 'another_tenant', table = 'audit' }]\n",
    )
    .unwrap();
    let (resolver, rx) = ConfigResolver::new(
        &tee_base,
        CliOverrides::default(),
        None,
        toml::Table::new(),
        dummy_handles(),
        ResolverBoot::default(),
    );
    resolver
        .reserve_destinations(Arc::new(crate::tenant::clickhouse_scopes(&base)))
        .unwrap();
    let mapping = TableMapping {
        target: TableTarget::new("default", "events"),
        columns: Vec::new(),
        tees: vec![crate::mapping::Tee {
            database: Some("another_tenant".into()),
            table: "audit".into(),
            instance: None,
            engine: None,
            order_by: Vec::new(),
            primary_key: Vec::new(),
        }],
    };
    resolver.register_derived_mapping(&desc, mapping).await;
    assert!(rx.borrow().tables.is_empty());
    assert_eq!(resolver.rejections(), 1);
}

#[tokio::test]
async fn tenant_reload_cannot_repoint_an_empty_pipeline_outside_reserved_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let base = base_with("retain");
    let (resolver, rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        Some(path.clone()),
        toml::Table::new(),
        dummy_handles(),
        ResolverBoot::default(),
    );
    resolver
        .reserve_destinations(Arc::new(crate::tenant::clickhouse_scopes(&base)))
        .unwrap();
    let prior = rx.borrow().clone();
    tokio::fs::write(&path, "[ch]\nhost = 'another_tenant'\n")
        .await
        .unwrap();
    let err = resolver.reload().await.unwrap_err().to_string();
    assert!(
        err.contains("outside this tenant's reserved destinations"),
        "{err}"
    );
    assert!(Arc::ptr_eq(&prior, &rx.borrow()));
    assert!(rx.borrow().tables.is_empty());
}

#[tokio::test]
async fn tenant_reload_rejects_shared_destinations_before_publishing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = |database: &str| {
        format!(
            "[source]\ndbname = 'postgres'\n[tenants]\n\
         [tenant.a]\ndbname = 'app'\n[tenant.a.ch]\nhost = 'ch'\ndatabase = 'a'\n\
         [tenant.b]\ndbname = 'other'\n[tenant.b.ch]\nhost = 'ch'\ndatabase = '{database}'\n",
        )
    };
    let root: toml::Table = toml::from_str(&config("b")).unwrap();
    let tenants = crate::tenant::TenantsConfig::from_table(&root)
        .unwrap()
        .unwrap();
    let base =
        EmitterConfig::from_table(&tenants.get("a").unwrap().effective_table(&root)).unwrap();
    let (resolver, rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        Some(path.clone()),
        toml::Table::new(),
        dummy_handles(),
        ResolverBoot::default(),
    );
    resolver.bind_tenant("a", Default::default()).await;
    let mut scopes = crate::tenant::clickhouse_scopes(&base);
    scopes.insert(crate::tenant::ch_scope(
        &base.conn,
        "reserved_at_attachment",
    ));
    scopes.insert(crate::tenant::ch_scope(&base.conn, "next"));
    resolver.reserve_destinations(Arc::new(scopes)).unwrap();
    let current = tenants.get("a").unwrap();
    assert!(!resolver.tenant_applied(current));
    resolver.tenant_opened(current);
    assert!(resolver.tenant_applied(current));
    tokio::fs::write(&path, config("b")).await.unwrap();
    resolver.reload().await.unwrap();
    let prior = rx.borrow().clone();
    for database in ["a", "reserved_at_attachment"] {
        tokio::fs::write(&path, config(database)).await.unwrap();
        let err = resolver.reload().await.unwrap_err().to_string();
        assert!(err.contains("both reach ClickHouse database"), "{err}");
        assert!(Arc::ptr_eq(&prior, &rx.borrow()));
    }
    let reloader = crate::control::Reloader::default();
    reloader
        .set_tenant_resolver("a", Some(resolver.clone()))
        .await;
    assert!(
        reloader
            .load_tenants(&path, toml::Table::new())
            .await
            .is_err()
    );
    reloader.set_tenant_resolver("a", None).await;
    reloader
        .load_tenants(&path, toml::Table::new())
        .await
        .unwrap();
    let mut proposed = current.clone();
    proposed.body["ch"]["database"] = "next".into();
    let update = |other| config(other).replace("database = 'a'", "database = 'next'");
    tokio::fs::write(&path, update("next")).await.unwrap();
    let err = resolver.reload().await.unwrap_err().to_string();
    assert!(err.contains("both reach ClickHouse database"), "{err}");
    assert!(Arc::ptr_eq(&prior, &rx.borrow()));
    assert!(resolver.tenant_applied(current));
    assert!(!resolver.tenant_applied(&proposed));
    tokio::fs::write(&path, update("b")).await.unwrap();
    reloader.reload().await.unwrap();
    reloader
        .set_tenant_resolver("a", Some(resolver.clone()))
        .await;
    assert!(!resolver.tenant_applied(current));
    assert!(resolver.tenant_applied(&proposed));
    assert_eq!(rx.borrow().conn.database, "next");
}

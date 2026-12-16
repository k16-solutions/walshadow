// k16 fork: tests for `config`'s tenant activation and reserved destinations.
// `include!`d inside upstream's `config::tests` so they share its fixtures
// and imports; rustfmt skips included files, so run it on this one by hand.
// See FORK.md.

#[tokio::test]
async fn cluster_limits_are_bound_to_the_session() {
    let config = |settings: &str| -> toml::Table {
        toml::from_str(&format!("[tenants]\n{settings}")).unwrap()
    };
    let bind = |settings: &str| {
        let root = config(settings);
        let base = EmitterConfig::from_table(&root).unwrap();
        let tenants = crate::tenant::TenantsConfig::from_table(&root)
            .unwrap()
            .unwrap();
        let (resolver, _) = ConfigResolver::new(
            &base,
            CliOverrides::default(),
            None,
            toml::Table::new(),
            dummy_handles(),
            ResolverBoot::default(),
        );
        resolver.bind_load_limits(&tenants, &base);
        resolver
    };
    let uncapped = bind("");
    uncapped
        .tenant_config(config("capacity = 128\n[bootstrap]\ncopy_concurrency = 8"))
        .await
        .unwrap();
    let limit = "max_resident_bytes = 603979776";
    let capped = bind(limit);
    capped
        .tenant_config(config(&format!("{limit}\nstall_timeout_secs = 120")))
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("walshadow.toml");
    let reloader = crate::control::Reloader::default();
    for (resolver, settings) in [
        (&uncapped, "[bootstrap]\ncopy_concurrency = 2"),
        (&uncapped, limit),
        (&capped, ""),
        (&capped, "max_resident_bytes = 1073741824"),
        (&capped, "max_resident_bytes = 603979776\ncapacity = 65"),
    ] {
        let next = config(settings);
        let err = resolver.tenant_config(next.clone()).await.unwrap_err();
        assert!(err.to_string().contains("restart"), "{err}");
        reloader.set_resolvers(vec![resolver.clone()]).await;
        tokio::fs::write(&path, toml::to_string(&next).unwrap())
            .await
            .unwrap();
        let err = reloader
            .load_tenants(&path, toml::Table::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("restart"), "{err}");
    }
    tokio::fs::write(
        &path,
        format!("[tenants]\n{limit}\nstall_timeout_secs = 120"),
    )
    .await
    .unwrap();
    reloader
        .load_tenants(&path, toml::Table::new())
        .await
        .unwrap();
}

/// A tenant's start scope carries its initial load onto a table rule that
/// names none, and leaves one that does alone
#[test]
fn activation_fills_a_missing_initial_load_only() {
    let mut base = EmitterConfig::from_toml_str(
        "[ch]\n[table.public.early]\nreplicate = true\ntarget_table = \"early\"\n\
         [table.public.kept]\nreplicate = true\ninitial_load = \"none\"\n",
    )
    .unwrap();
    let row = |load: &str| TableRow {
        replicate: Some(true),
        initial_load: Some(load.into()),
        ..TableRow::default()
    };
    let early = RelName::new("public", "early");
    let kept = RelName::new("public", "kept");
    Activation {
        priming: false,
        opt_ins: [(early.clone(), row("copy")), (kept.clone(), row("copy"))]
            .into_iter()
            .collect(),
    }
    .apply(&mut base);
    let load = |rel: &RelName| base.table_opt_ins[rel].initial_load.clone();
    assert_eq!(load(&early).as_deref(), Some("copy"));
    assert_eq!(load(&kept).as_deref(), Some("none"));
    assert_eq!(
        base.table_opt_ins[&early].target_table.as_deref(),
        Some("early")
    );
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
    resolver.bind_tenant("a");
    let mut scopes = crate::tenant::clickhouse_scopes(&base);
    scopes.insert(crate::tenant::ch_scope(
        &base.conn,
        "reserved_at_attachment",
    ));
    resolver.reserve_destinations(Arc::new(scopes)).unwrap();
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
    reloader.set_tenant_resolver("a", Some(resolver)).await;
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
}

#![cfg(target_os = "linux")]

use std::path::Path;
use std::process::{Command, Output};

fn validate(config: &Path) -> Output {
    Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
        .args(["validate", "--config"])
        .arg(config)
        .output()
        .expect("spawn walshadow-stream")
}

#[test]
fn collision_names_the_route_on_the_conflicting_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("walshadow.toml");
    let confd = dir.path().join("walshadow.d");
    std::fs::create_dir(&confd).unwrap();
    std::fs::write(
        &base,
        "[source]\nhost='pg'\ndbname='postgres'\n[tenants]\n\
         [tenant.a]\ndbname='a'\n[tenant.a.ch]\nhost='ch'\ndatabase='shared'\n\
         [tenant.b]\ndbname='b'\n[tenant.b.ch]\nhost='other'\ndatabase='shared'\n",
    )
    .unwrap();
    let route = confd.join("70-route.toml");
    for (body, key) in [
        (
            "[tenant.b.ch.instances.mirror]\nhost='CH'\ndatabase='shared'\n",
            "ch.instances.mirror.database",
        ),
        (
            "[tenant.b.ch.instances.mirror]\nhost='ch'\ndatabase='other'\n[tenant.b.namespace.public]\ntarget_database='shared'\n",
            "namespace.public.target_database",
        ),
        (
            "[tenant.b.ch.instances.mirror]\nhost='ch'\ndatabase='other'\n[tenant.b.table.public.orders]\nreplicate=true\ntarget_database='shared'\n",
            "table.public.orders.target_database",
        ),
        (
            "[tenant.b.ch.instances.mirror]\nhost='ch'\ndatabase='other'\n[tenant.b.table.public.orders]\nreplicate=true\ntee=[{database='shared',table='audit',instance='mirror'}]\n",
            "table.public.orders.tee",
        ),
    ] {
        std::fs::write(&route, body).unwrap();
        let out = validate(&base);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        let expected = format!("{}: tenant.b.{key}:", route.display());
        assert!(stderr.contains(&expected), "stderr was: {stderr}");
    }
}

#[test]
fn retry_errors_name_the_offending_fragment_alongside_capacity_errors() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("walshadow.toml");
    let confd = dir.path().join("walshadow.d");
    std::fs::create_dir(&confd).unwrap();
    std::fs::write(
        &base,
        "[source]\nhost='pg'\ndbname='postgres'\n[tenants]\ncapacity=1\n\
         [tenant.a]\ndbname='a'\n[tenant.a.ch]\nhost='ch'\ndatabase='a'\n\
         [tenant.b]\ndbname='b'\n[tenant.b.ch]\nhost='ch'\ndatabase='b'\n",
    )
    .unwrap();
    let initial = confd.join("10-initial.toml");
    let max = confd.join("20-max.toml");
    std::fs::write(&max, "[tenants]\nretry_max_backoff_secs=30\n").unwrap();
    for (delay, file, key) in [
        (None, &max, "retry_max_backoff_secs"),
        (Some("0"), &initial, "retry_initial_backoff_secs"),
        (Some("60"), &max, "retry_max_backoff_secs"),
        (
            Some("'bad-initial'"),
            &initial,
            "retry_initial_backoff_secs",
        ),
        (Some("-1"), &initial, "retry_initial_backoff_secs"),
    ] {
        if let Some(delay) = delay {
            std::fs::write(
                &initial,
                format!("[tenants]\nretry_initial_backoff_secs={delay}\n"),
            )
            .unwrap();
        }
        let out = validate(&base);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!stderr.contains("bad-initial"), "{stderr}");
        for expected in [
            format!("{}: tenants.{key}:", file.display()),
            format!("{}: tenants.capacity:", base.display()),
        ] {
            assert!(stderr.contains(&expected), "stderr was: {stderr}");
        }
    }
    std::fs::write(&max, "[tenants]\nretry_max_backoff_secs='bad-max'\n").unwrap();
    let out = validate(&base);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("bad-max"), "{stderr}");
    for expected in [
        format!("{}: tenants.retry_initial_backoff_secs:", initial.display()),
        format!("{}: tenants.retry_max_backoff_secs:", max.display()),
        format!("{}: tenants.capacity:", base.display()),
    ] {
        assert!(stderr.contains(&expected), "stderr was: {stderr}");
    }
}

#[test]
fn validate_exits_zero_for_valid_config_and_nonzero_for_broken_fragment() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("walshadow.toml");
    let confd = dir.path().join("walshadow.d");
    std::fs::create_dir(&confd).unwrap();
    std::fs::write(
        &base,
        "[source]\nhost = \"pg\"\ndbname = \"postgres\"\n[tenants]\n",
    )
    .unwrap();
    std::fs::write(
        confd.join("60-tenant-acme.toml"),
        "[tenant.acme]\ndbname = \"acme\"\n[tenant.acme.ch]\nhost = \"ch\"\ndatabase = \"acme\"\n",
    )
    .unwrap();

    let out = validate(&base);
    assert!(
        out.status.success(),
        "expected exit 0, got {:?}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );

    let bad_frag = confd.join("70-broken.toml");
    std::fs::write(&bad_frag, "[tenant.acme.ch]\nport = \"not-a-port\"\n").unwrap();

    let out = validate(&base);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let expected = format!("{}: tenant.acme.ch.port:", bad_frag.display());
    assert!(stderr.contains(&expected), "stderr was: {stderr}");
}

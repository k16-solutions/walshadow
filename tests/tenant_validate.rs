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
fn retry_and_resource_errors_name_the_offending_fragments() {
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
    let memory = confd.join("30-memory.toml");
    std::fs::write(&memory, "[tenants]\nmax_resident_bytes='bad-memory'\n").unwrap();
    for (start, limit, bad_initial, bad_max) in [
        (None, "30", false, true),
        (Some("0"), "30", true, false),
        (Some("60"), "30", false, true),
        (Some("'bad-initial'"), "30", true, false),
        (Some("-1"), "30", true, false),
        (Some("'bad-initial'"), "'bad-max'", true, true),
        (Some("0"), "'bad-max'", true, true),
        (Some("'bad-initial'"), "0", true, true),
        (Some("10"), "30", false, false),
    ] {
        let retry = start.map_or_else(String::new, |v| format!("retry_initial_backoff_secs={v}"));
        std::fs::write(&initial, format!("[tenants]\n{retry}\n")).unwrap();
        std::fs::write(&max, format!("[tenants]\nretry_max_backoff_secs={limit}\n")).unwrap();
        let out = validate(&base);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!stderr.contains("bad-"), "{stderr}");
        for (file, key, invalid) in [
            (&base, "capacity", true),
            (&memory, "max_resident_bytes", true),
            (&initial, "retry_initial_backoff_secs", bad_initial),
            (&max, "retry_max_backoff_secs", bad_max),
        ] {
            let expected = format!("{}: tenants.{key}:", file.display());
            assert_eq!(stderr.contains(&expected), invalid, "{stderr}");
        }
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

#[test]
fn validate_checks_resident_memory_before_connecting() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("walshadow.toml");
    let confd = config.with_extension("d");
    std::fs::create_dir(&confd).unwrap();
    std::fs::write(
        &config,
        "[source]\nhost='pg'\ndbname='postgres'\n[tenants]\ncapacity=1\n\
        [tenant.a]\ndbname='a'\n[tenant.a.ch]\nhost='ch'\ndatabase='a'\n",
    )
    .unwrap();
    let memory = confd.join("20-memory.toml");
    for bytes in [1 << 20, 80 << 20, 192 << 20] {
        std::fs::write(&memory, format!("[tenants]\nmax_resident_bytes={bytes}\n")).unwrap();
        let out = validate(&config);
        if bytes == 192 << 20 {
            assert!(out.status.success(), "{out:?}");
        } else {
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            let error = String::from_utf8(out.stderr).unwrap();
            assert!(
                error.contains(&format!(
                    "{}: tenants.max_resident_bytes:",
                    memory.display()
                )),
                "{error}"
            );
            assert!(error.contains("TOAST"), "{error}");
        }
    }
}

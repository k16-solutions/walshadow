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

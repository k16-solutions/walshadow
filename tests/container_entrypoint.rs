use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

const STUB: &str = "#!/bin/sh\nprintf 'ENV %s\\n' \"${WALSHADOW_CH_CONFIG:-}\"\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done\n";

fn run(dir: &Path, env: &[(&str, &str)], args: &[&str]) -> Vec<String> {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let stub = bin.join("walshadow-stream");
    std::fs::write(&stub, STUB).unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    let entrypoint = Path::new(env!("CARGO_MANIFEST_DIR")).join("docker/entrypoint.sh");
    let mut cmd = Command::new("sh");
    cmd.arg(entrypoint).args(args).env_clear();
    cmd.env("PATH", format!("{}:/usr/bin:/bin", bin.display()));
    for (k, v) in [
        ("WALSHADOW_SHADOW_DATA", "shadow"),
        ("WALSHADOW_OUT_DIR", "out"),
        ("WALSHADOW_SPILL_DIR", "spill"),
        ("WALSHADOW_SHADOW_SOCKET_DIR", "sock"),
    ] {
        cmd.env(k, dir.join(v));
    }
    cmd.env("WALSHADOW_PG_URL", "postgres://u@h/db");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn flag<'a>(lines: &'a [String], name: &str) -> Option<&'a str> {
    let i = lines.iter().position(|l| l == name)?;
    lines.get(i + 1).map(String::as_str)
}

#[test]
fn bootstrap_mode_is_passed_only_when_set() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("w.toml");
    let cfg = cfg.to_str().unwrap();

    let lines = run(dir.path(), &[("WALSHADOW_CONFIG", cfg)], &[]);
    assert_eq!(flag(&lines, "--bootstrap-mode"), None);
    assert!(!lines.iter().any(|l| l == "--shadow-dbname"));
    assert_eq!(flag(&lines, "--metrics-bind"), Some("0.0.0.0:9484"));

    let env = [
        ("WALSHADOW_CONFIG", cfg),
        ("WALSHADOW_BOOTSTRAP_MODE", "off"),
    ];
    let lines = run(dir.path(), &env, &[]);
    assert_eq!(flag(&lines, "--bootstrap-mode"), Some("off"));

    let lines = run(dir.path(), &env, &["--bootstrap-mode", "direct"]);
    assert_eq!(lines.iter().filter(|l| *l == "--bootstrap-mode").count(), 1);
    assert_eq!(flag(&lines, "--bootstrap-mode"), Some("direct"));

    let lines = run(dir.path(), &env, &["--bootstrap-mode=object_store"]);
    assert!(!lines.iter().any(|l| l == "--bootstrap-mode"));
    assert!(lines.iter().any(|l| l == "--bootstrap-mode=object_store"));
}

#[test]
fn discrete_source_verifies_the_server_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("w.toml");
    let mut env = vec![
        ("WALSHADOW_CONFIG", cfg.to_str().unwrap()),
        ("WALSHADOW_SOURCE_HOST", "source.example.org"),
    ];
    let url = run(dir.path(), &env, &[]);
    assert_eq!(flag(&url, "--host"), None);
    assert_eq!(flag(&url, "--sslmode"), None);
    env.push(("WALSHADOW_PG_URL", ""));
    let discrete = run(dir.path(), &env, &[]);
    assert_eq!(flag(&discrete, "--host"), Some("source.example.org"));
    assert_eq!(flag(&discrete, "--sslmode"), Some("verify-full"));
    env.push(("WALSHADOW_SOURCE_SSLMODE", "disable"));
    assert_eq!(
        flag(&run(dir.path(), &env, &[]), "--sslmode"),
        Some("disable")
    );
}

#[test]
fn config_and_metrics_names() {
    let dir = tempfile::tempdir().unwrap();
    let new = dir.path().join("new.toml");
    let old = dir.path().join("old.toml");
    let (new, old) = (new.to_str().unwrap(), old.to_str().unwrap());

    let lines = run(dir.path(), &[("WALSHADOW_CH_CONFIG", old)], &[]);
    assert_eq!(flag(&lines, "--config"), Some(old));
    assert!(dir.path().join("old.d").is_dir());

    let env = [
        ("WALSHADOW_CONFIG", new),
        ("WALSHADOW_CH_CONFIG", old),
        ("WALSHADOW_METRICS_BIND", "127.0.0.1:9999"),
    ];
    let lines = run(dir.path(), &env, &[]);
    assert_eq!(flag(&lines, "--config"), Some(new));
    assert_eq!(flag(&lines, "--metrics-bind"), Some("127.0.0.1:9999"));

    let lines = run(dir.path(), &env, &["init", "--all-tables"]);
    assert_eq!(
        lines,
        [format!("ENV {new}"), "init".into(), "--all-tables".into()]
    );
}

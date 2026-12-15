//! `walshadow-stream` startup refusals that need no source or shadow

use std::process::{Command, Output};

fn stream(args: &[&str]) -> Output {
    Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
        .args(args)
        .env_remove("WALSHADOW_CONTROL_SOCKET")
        .env_remove("WALSHADOW_CH_CONFIG")
        .env_remove("WALSHADOW_PG_URL")
        .env_remove("WALSHADOW_CH_URL")
        .output()
        .expect("spawn walshadow-stream")
}

/// Daemon args that pass validation, beside `extra`
fn daemon(tmp: &tempfile::TempDir, extra: &[&str]) -> Output {
    let dir = |name: &str| tmp.path().join(name).to_str().unwrap().to_owned();
    let (out, spill, sock, data) = (dir("out"), dir("spill"), dir("sock"), dir("data"));
    let mut args = vec![
        "--out-dir",
        &out,
        "--spill-dir",
        &spill,
        "--shadow-socket-dir",
        &sock,
        "--bootstrap-shadow-data-dir",
        &data,
        "--walsender-bind",
        "127.0.0.1:1",
    ];
    args.extend(extra);
    stream(&args)
}

fn stderr(out: &Output) -> String {
    assert!(!out.status.success(), "{out:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn help_names_connection_variables_without_their_values() {
    for args in [
        &["--help"][..],
        &["init", "--help"],
        &["-h"],
        &["init", "-h"],
    ] {
        let out = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|path| ("LLVM_PROFILE_FILE", path)))
            .env("WALSHADOW_PG_URL", "postgres://u:pg-canary@h/d")
            .env("WALSHADOW_CH_URL", "clickhouse://h/d?password=ch-canary")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        let help = String::from_utf8(out.stdout).unwrap();
        assert!(help.contains("WALSHADOW_PG_URL"));
        assert!(help.contains("WALSHADOW_CH_URL"));
        assert!(
            !help.contains("canary"),
            "connection URL leaked in {args:?}"
        );
        assert!(out.stderr.is_empty());
    }
}

#[test]
fn malformed_connection_urls_report_the_problem_without_echoing_input() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("config.toml");
    let source = "postgres://u:pg-canary@h:bad/d";
    let dest = "clickhouse://h/d?password=ch-canary&secure=bool-canary";
    for (out, reason) in [
        (daemon(&tmp, &["--source-url", source]), "port"),
        (daemon(&tmp, &["--ch-url", dest]), "secure"),
        (
            stream(&[
                "init",
                "--config",
                config.to_str().unwrap(),
                "--source-url",
                source,
            ]),
            "port",
        ),
        (stream(&["ctl", "source", source]), "port"),
        (stream(&["ctl", "dest", dest]), "secure"),
    ] {
        assert_eq!(out.status.code(), Some(1));
        let error = String::from_utf8(out.stderr).unwrap();
        assert!(error.contains(reason));
        assert!(!error.contains("canary"), "connection input leaked");
        assert!(out.stdout.is_empty());
    }
}

#[test]
fn malformed_tenant_spec_does_not_print_the_source_line() {
    let tmp = tempfile::tempdir().unwrap();
    let spec = tmp.path().join("tenant.toml");
    std::fs::write(&spec, "[ch]\npassword = 'db-canary").unwrap();
    let out = stream(&[
        "ctl",
        "tenant",
        "update",
        "acme",
        "--spec",
        spec.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    let error = String::from_utf8(out.stderr).unwrap();
    assert!(!error.contains("canary"), "tenant spec leaked");
    assert!(error.contains("line 2, column"));
}

#[test]
fn raw_tenant_command_omits_malformed_config_from_stderr() {
    use std::io::Write;
    use std::process::Stdio;

    let mut child = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
        .args(["ctl", "tenant-put"])
        .env_remove("WALSHADOW_CONTROL_SOCKET")
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"[tenant.acme.ch]\npassword = 'db-canary")
        .unwrap();
    let error = stderr(&child.wait_with_output().unwrap());
    assert!(!error.contains("canary"));
    assert!(error.contains("line 2, column"));
}

#[test]
fn malformed_root_and_fragment_keep_locations_without_printing_passwords() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("ch-config.toml");
    let dir = root.with_extension("d");
    std::fs::create_dir(&dir).unwrap();
    for path in [&root, &dir.join("20-tenant.toml")] {
        std::fs::write(path, "[ch]\npassword = 'db-canary").unwrap();
        let out = daemon(&tmp, &["--ch-config", root.to_str().unwrap()]);
        let error = stderr(&out);
        assert!(!error.contains("canary"));
        assert!(!String::from_utf8_lossy(&out.stdout).contains("canary"));
        assert!(error.contains(path.to_str().unwrap()));
        assert!(error.contains("line 2, column"), "{error}");
        std::fs::remove_file(path).unwrap();
    }
}

#[test]
fn connection_errors_identify_options_without_echoing_arbitrary_input() {
    for (command, url, diagnostic) in [
        (
            "source",
            "postgres://u:canary@localhost/db?sslmode=canary",
            "sslmode",
        ),
        (
            "source",
            "postgres://h/d?slot=test&application_name=canary",
            "parameter #2",
        ),
        (
            "dest",
            "clickhouse://h/d?unknown-canary=yes",
            "parameter #1",
        ),
    ] {
        let out = stream(&["ctl", command, url]);
        let error = stderr(&out);
        assert!(!error.contains("canary"));
        assert!(error.contains(diagnostic), "{error}");
    }
}

#[test]
fn validation_locates_mistyped_passwords_without_printing_them() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("config.toml");
    for section in ["ch", "source"] {
        std::fs::write(&config, format!("[{section}]\npassword = 12345678")).unwrap();
        let out = stream(&["validate", "--config", config.to_str().unwrap()]);
        let error = stderr(&out);
        assert!(!error.contains("12345678"));
        assert!(!String::from_utf8_lossy(&out.stdout).contains("12345678"));
        assert!(error.contains(&format!("{section}.password")), "{error}");
        assert!(error.contains(config.to_str().unwrap()), "{error}");
    }
}

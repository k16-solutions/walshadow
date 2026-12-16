//! `walshadow-stream` startup refusals that need no source or shadow

use std::process::{Command, Output};

fn stream(args: &[&str]) -> Output {
    Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
        .args(args)
        .env_remove("WALSHADOW_CONTROL_SOCKET")
        .env("RUST_LOG", "warn,walshadow=info,walshadow::trace=trace")
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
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
fn ctl_names_the_socket_it_cannot_reach() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("missing.sock");
    let err = stderr(&stream(&[
        "ctl",
        "--socket",
        socket.to_str().unwrap(),
        "status",
    ]));
    assert!(err.contains("connect control socket"), "{err}");
    assert!(err.contains("missing.sock"), "{err}");
}

#[test]
fn control_socket_without_config_refuses_start() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("control.sock");
    let err = stderr(&daemon(
        &tmp,
        &["--control-socket", socket.to_str().unwrap()],
    ));
    assert!(
        err.contains("--control-socket requires --ch-config"),
        "{err}"
    );
}

#[test]
fn unreadable_config_refuses_start() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("broken.toml");
    std::fs::write(&config, "[[[").unwrap();
    let err = stderr(&daemon(&tmp, &["--ch-config", config.to_str().unwrap()]));
    assert!(
        err.contains("load config") && err.contains("broken.toml"),
        "{err}"
    );
}

#[test]
fn daemon_log_format_defaults_to_text_and_rejects_unknown_values() {
    let tmp = tempfile::tempdir().unwrap();
    for format in [&[][..], &["--log-format", "text"]] {
        let out = daemon(&tmp, &[format, &["--control-socket", "unused"]].concat());
        let log = stderr(&out);
        assert!(out.stdout.is_empty());
        assert!(log.contains("INFO walshadow: open file limit"), "{log}");
        assert!(log.contains("--control-socket requires --ch-config"));
    }
    let out = stream(&["--log-format", "xml"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(stderr(&out).contains("possible values: text, json"));
}

#[test]
fn json_logs_include_startup_and_failure_without_endpoint_or_config_values() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("broken.toml");
    std::fs::write(&config, "password = 'config-canary").unwrap();
    let out = daemon(
        &tmp,
        &[
            "--log-format",
            "json",
            "--otlp-endpoint",
            "::endpoint-canary::",
            "--ch-config",
            config.to_str().unwrap(),
        ],
    );
    assert!(out.stdout.is_empty());
    assert_eq!(out.status.code(), Some(1));
    let log = stderr(&out);
    assert!(!log.contains("canary") && !log.contains('\x1b'));
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e["fields"]["message"] == "OTLP exporter init failed")
    );
    assert!(
        events
            .iter()
            .any(|e| e["target"] == "walshadow" && e["fields"]["now"].is_number())
    );
    assert_eq!(events.last().unwrap()["level"], "ERROR");
    assert_eq!(events.last().unwrap()["fields"]["message"], "daemon failed");
    let out = daemon(
        &tmp,
        &["--log-format", "json", "--control-socket", "unused"],
    );
    let log = stderr(&out);
    let fatal: serde_json::Value = serde_json::from_str(log.lines().last().unwrap()).unwrap();
    assert_eq!(
        fatal["fields"]["message"],
        "--control-socket requires --ch-config"
    );
}

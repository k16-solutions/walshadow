#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

use walshadow::init::{CH_URL_ENV, PG_URL_ENV};
use walshadow::snowflake::config::{DestinationConfig, SnowflakeConfig};

#[test]
fn init_help_keeps_connection_urls_private() {
    let out = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
        .args(["init", "--help"])
        .env(PG_URL_ENV, "postgres://user:source-canary@localhost/app")
        .env(CH_URL_ENV, "clickhouse://user:ch-canary@localhost/cdc")
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    assert!(!help.contains("canary"));
    for word in [
        "--destination",
        "clickhouse",
        "snowflake",
        PG_URL_ENV,
        CH_URL_ENV,
    ] {
        assert!(help.contains(word), "missing {word}");
    }
}

#[test]
fn invalid_source_does_not_print_the_connection_url() {
    let tmp = tempfile::tempdir().unwrap();
    let out = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap())
        .current_dir(tmp.path())
        .args([
            "init",
            "--destination",
            "snowflake",
            "--config",
            "local.toml",
        ])
        .env(
            PG_URL_ENV,
            "postgres://user:source-canary@localhost/db?application_name=trial",
        )
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(!String::from_utf8_lossy(&out.stdout).contains("source-canary"));
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!error.contains("source-canary"));
    assert!(error.contains("unknown parameter"));
    assert!(error.contains("supported:"));
    assert!(!tmp.path().join("local.toml").exists());
}

#[test]
fn snowflake_init_needs_only_postgres_and_validates_after_editing() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::make_source(&tmp);
    source.initdb().unwrap();
    source.write_base_conf().unwrap();
    fx::append_source_conf(&source).unwrap();
    source.start().unwrap();
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump("CREATE TABLE public.orders (id int PRIMARY KEY)")
        .unwrap();

    let bin = std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap();
    let path = tmp.path().join("snowflake.toml");
    let socket = source.config().socket_dir.to_str().unwrap();
    let url = format!(
        "postgres://postgres@/postgres?host={}&port={}&sslmode=disable&password=source-canary",
        socket.replace('/', "%2F"),
        fx::PG_SOURCE_PORT,
    );
    let init = Command::new(&bin)
        .args(["init", "--destination", "snowflake", "--config"])
        .arg(&path)
        .args(["--table", "public", "orders"])
        .env(PG_URL_ENV, &url)
        .env(CH_URL_ENV, "unused-clickhouse-canary")
        .output()
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let stdout = String::from_utf8(init.stdout).unwrap();
    assert!(stdout.contains("validate --config"));
    assert!(!stdout.contains("canary"));
    assert!(!String::from_utf8_lossy(&init.stderr).contains("canary"));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let body = fs::read_to_string(&path).unwrap();
    assert!(!body.contains("unused-clickhouse-canary"));
    let previous = tmp.path().join("previous.toml");
    fs::write(&path, "old").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    fs::hard_link(&path, &previous).unwrap();
    let force = Command::new(&bin)
        .current_dir(tmp.path())
        .args([
            "init",
            "--force",
            "--destination",
            "snowflake",
            "--config",
            "snowflake.toml",
        ])
        .args(["--table", "public", "orders"])
        .env(PG_URL_ENV, url)
        .output()
        .unwrap();
    assert!(force.status.success(), "{force:?}");
    assert_eq!(fs::read_to_string(&previous).unwrap(), "old");
    assert_eq!(
        fs::metadata(&previous).unwrap().permissions().mode() & 0o777,
        0o644
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), body);
    let mut root: toml::Table = body.parse().unwrap();
    assert!(!root.contains_key("ch"));
    assert_eq!(root["source"]["host"].as_str(), Some(socket));
    assert_eq!(root["source"]["password"].as_str(), Some("source-canary"));
    assert_eq!(root["destination"]["kind"].as_str(), Some("snowflake"));
    assert_eq!(root["stream"]["replicate_all"].as_bool(), Some(false));
    let orders = &root["table"]["public"]["orders"];
    assert_eq!(orders["replicate"].as_bool(), Some(true));
    assert_eq!(orders["initial_load"].as_str(), Some("copy"));
    let unedited = Command::new(&bin)
        .args(["validate", "--config"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(!unedited.status.success());
    assert!(!String::from_utf8_lossy(&unedited.stderr).contains("source-canary"));
    assert_eq!(root["snowflake"]["account_url"].as_str(), Some(""));
    assert_eq!(root["snowflake"]["stage"]["bucket"].as_str(), Some(""));
    let mut example = include_str!("../config/snowflake.toml")
        .parse::<toml::Table>()
        .unwrap();
    let snowflake = example.get_mut("snowflake").unwrap();
    snowflake["account_url"] = "".into();
    snowflake["stage"]["bucket"] = "".into();
    let settings = |doc: &toml::Table| {
        doc["snowflake"]
            .clone()
            .try_into::<SnowflakeConfig>()
            .unwrap()
    };
    assert_eq!(settings(&root), settings(&example));
    assert!(DestinationConfig::from_table(&root).is_err());

    let sf = root.get_mut("snowflake").unwrap();
    sf["account_url"] = "https://acme-test.snowflakecomputing.com".into();
    sf["user"] = "SERVICE".into();
    sf["role"] = "REPLICATOR".into();
    sf["warehouse"] = "INGEST".into();
    sf["database"] = "REPLICA".into();
    sf["auth"]["token_file"] = "/secrets/token".into();
    sf["state"]["directory"] = "/data/state".into();
    sf["stage"]["name"] = "REPLICA.WALSHADOW_INTERNAL.LOAD_STAGE".into();
    sf["stage"]["bucket"] = "replication".into();
    sf["stage"]["region"] = "us-west-2".into();
    sf["stage"]["prefix"] = "walshadow/orders".into();
    fs::write(&path, toml::to_string(&root).unwrap()).unwrap();
    let validate = Command::new(bin)
        .args(["validate", "--config"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(validate.status.success(), "{validate:?}");
}

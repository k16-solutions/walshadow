use std::fs;
use std::io::Write;
use std::process::Command;

use anyhow::{Result, ensure};
use walshadow::shadow::Shadow;

use super::fx;

pub fn start(source: &Shadow, replica_dir: &tempfile::TempDir) -> Result<Shadow> {
    let standby = fx::make_source(replica_dir);
    let sc = standby.config();
    let backup = Command::new("pg_basebackup")
        .arg("-h")
        .arg(&source.config().socket_dir)
        .args([
            "-p",
            &source.config().port.to_string(),
            "-U",
            "postgres",
            "-R",
            "-c",
            "fast",
            "--no-sync",
            "-D",
        ])
        .arg(&sc.data_dir)
        .output()?;
    ensure!(
        backup.status.success(),
        "pg_basebackup failed: {}",
        String::from_utf8_lossy(&backup.stderr)
    );
    let mut conf = fs::OpenOptions::new()
        .append(true)
        .open(sc.data_dir.join("postgresql.conf"))?;
    writeln!(
        conf,
        "unix_socket_directories = '{}'",
        sc.socket_dir.display()
    )?;
    drop(conf);
    standby.start()?;
    Ok(standby)
}

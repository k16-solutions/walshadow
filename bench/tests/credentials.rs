use std::{fs, process::Command};

#[test]
fn failed_connections_keep_passwords_out_of_results() {
    let tmp = tempfile::tempdir().unwrap();
    let secret = "secret canary='private'";
    for (name, password) in [
        ("split", vec!["--pg-password".to_owned(), secret.to_owned()]),
        ("joined", vec![format!("--pg-password={secret}")]),
    ] {
        let output = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-ec2-bench").unwrap())
            .args(["--run-name", name, "--results-dir"])
            .arg(tmp.path())
            .args(["--bench", "single-row", "--pg-host"])
            .arg(tmp.path())
            .args(["--ch-host", "127.0.0.1"])
            .args(password)
            .args([
                "--metrics-url=http://localhost/test?query=canary",
                "--prepare-cmd=hook-canary",
            ])
            .args(["--stop-cmd", "hook-canary", "--reset-cmd=hook-canary"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let log = fs::read_to_string(tmp.path().join(name).join("bench.txt")).unwrap();
        assert!(log.contains("connect source Postgres"));
        assert!(log.contains("--bench single-row"));
        for text in [
            &log[..],
            &String::from_utf8_lossy(&output.stdout),
            &String::from_utf8_lossy(&output.stderr),
        ] {
            assert!(!text.contains("canary"));
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn tries_postgres_hosts_in_order() {
    use tokio::net::UnixListener;
    let dir = tempfile::tempdir().unwrap();
    let paths = [dir.path().join("one"), dir.path().join("two")];
    let [first, second] = paths.each_ref().map(|path| {
        fs::create_dir(path).unwrap();
        UnixListener::bind(path.join(".s.PGSQL.5432")).unwrap()
    });
    let mut child =
        tokio::process::Command::new(std::env::var("CARGO_BIN_EXE_walshadow-ec2-bench").unwrap())
            .args(["--bench", "single-row", "--pg-host"])
            .arg(format!("{},{}", paths[0].display(), paths[1].display()))
            .args(["--ch-host", "127.0.0.1"])
            .kill_on_drop(true)
            .spawn()
            .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for host in [first, second] {
            tokio::select! {
                connection = host.accept() => drop(connection.unwrap()),
                _ = child.wait() => panic!("did not try both configured PostgreSQL hosts"),
            }
        }
        assert!(!child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

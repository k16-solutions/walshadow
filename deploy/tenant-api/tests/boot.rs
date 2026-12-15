use std::path::Path;
use std::process::Command;

use anyhow::{Result, ensure};

#[test]
fn isolated_binary_uses_tls_and_persists_denials() -> Result<()> {
    let dir = tempfile::tempdir_in("/dev/shm")?;
    let ca = dir.path().join("tls.crt");
    let key = dir.path().join("tls.key");
    let cert = Command::new("openssl")
        .env_clear()
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
        ])
        .arg(&key)
        .arg("-out")
        .arg(&ca)
        .output()?;
    ensure!(cert.status.success(), "generate local certificate");
    let mut cmd = Command::new("bwrap");
    cmd.args([
        "--unshare-all",
        "--new-session",
        "--die-with-parent",
        "--clearenv",
        "--setenv",
        "PATH",
        "/usr/bin:/bin",
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--tmpfs",
        "/dev/shm",
    ]);
    for path in ["/usr", "/bin", "/lib", "/lib64"] {
        if Path::new(path).exists() {
            cmd.args(["--ro-bind", path, path]);
        }
    }
    cmd.arg("--ro-bind")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures"))
        .arg("/fixtures");
    cmd.args(["--tmpfs", "/etc/tenant-api"]);
    for file in [
        "/etc/ssl/certs/ca-certificates.crt",
        "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt",
        "/run/secrets/tenant-api/tls.crt",
    ] {
        cmd.arg("--ro-bind").arg(&ca).arg(file);
    }
    cmd.arg("--ro-bind")
        .arg(&key)
        .arg("/run/secrets/tenant-api/tls.key");
    cmd.arg("--bind").arg(dir.path()).arg("/var/lib/tenant-api");
    let profile = std::env::var_os("LLVM_PROFILE_FILE");
    if profile.is_some() {
        cmd.args([
            "--setenv",
            "LLVM_PROFILE_FILE",
            "/var/lib/tenant-api/boot-%p-%m.profraw",
        ]);
    }
    let script = r#"
cp /fixtures/tenant-api.json /etc/tenant-api/
echo '{"password":"must-never-appear"}' > /etc/tenant-api/inventory.json
if /api 2>/dev/shm/error; then exit 1; fi
grep -q 'invalid inventory or shared outputs' /dev/shm/error
if grep -q 'must-never-appear' /dev/shm/error; then exit 1; fi
cp /fixtures/inventory.json /etc/tenant-api/
/api & pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
url=https://127.0.0.1:8443
probe() { curl --noproxy '*' --max-time 3 --cacert /run/secrets/tenant-api/tls.crt -s "$@"; }
test "$(probe --retry-connrefused --retry 3 --retry-delay 1 -o /dev/null -w '%{http_code}' "$url/healthz")" = 204
test "$(probe -w '%{http_code}' -o /dev/shm/denied "$url/tenants")" = 401
test "$(cat /dev/shm/denied)" = '{"error":"unauthenticated"}'
probe "$url/metrics" | grep -q '^walshadow_tenant_api_failed 0$'
kill -TERM "$pid"
wait "$pid"
"#;
    let result = cmd
        .args([
            "--ro-bind",
            env!("CARGO_BIN_EXE_walshadow-tenant-api"),
            "/api",
        ])
        .args(["--", "/bin/sh", "-eu", "-c", script])
        .output()?;
    ensure!(
        result.status.success(),
        "isolated service failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    if let Some(profile) = profile {
        let target = Path::new(&profile).parent().unwrap();
        for entry in std::fs::read_dir(dir.path())? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "profraw") {
                let output = tempfile::Builder::new()
                    .prefix("tenant-api-")
                    .suffix(".profraw")
                    .tempfile_in(target)?;
                std::fs::copy(&path, output.path())?;
                output.keep()?;
            }
        }
    }
    let db = rusqlite::Connection::open(dir.path().join("jobs.db"))?;
    let count: i64 = db.query_row(
        "SELECT count(*) FROM audit
         WHERE actor='anonymous' AND action='list' AND result='unauthenticated'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, 1);
    Ok(())
}

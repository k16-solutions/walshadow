use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::Command;

use anyhow::{Result, ensure};

#[test]
fn isolated_binary_uses_tls_and_counts_denials() -> Result<()> {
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
    let bundle = dir.path().join("prometheus-ca.crt");
    std::fs::write(&bundle, "must-never-appear")?;
    let owner = dir.path().metadata()?;
    let mut cmd = Command::new("docker");
    cmd.args([
        "run",
        "--rm",
        "--network=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--user",
        &format!("{}:{}", owner.uid(), owner.gid()),
        "--tmpfs",
        &format!(
            "/etc/tenant-api:mode=0700,uid={},gid={}",
            owner.uid(),
            owner.gid()
        ),
        "-v",
        "/usr:/usr:ro",
    ]);
    let fixtures = std::env::var_os("WALSHADOW_TEST_API_CONFIG")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures"));
    cmd.arg("-v")
        .arg(format!("{}:/fixtures:ro", fixtures.display()));
    for file in [
        "/etc/ssl/certs/ca-certificates.crt",
        "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt",
        "/run/secrets/tenant-api/tls.crt",
    ] {
        cmd.arg("-v").arg(format!("{}:{file}:ro", ca.display()));
    }
    cmd.arg("-v").arg(format!(
        "{}:/run/secrets/tenant-api/tls.key:ro",
        key.display()
    ));
    cmd.arg("-v").arg(format!(
        "{}:/run/secrets/tenant-api/prometheus-ca.crt:ro",
        bundle.display()
    ));
    cmd.arg("-v")
        .arg(format!("{}:/var/lib/tenant-api", dir.path().display()));
    let profile = std::env::var_os("LLVM_PROFILE_FILE");
    if profile.is_some() {
        cmd.args([
            "--env",
            "LLVM_PROFILE_FILE=/var/lib/tenant-api/boot-%p-%m.profraw",
        ]);
    }
    let script = r#"
cp /fixtures/tenant-api.json /etc/tenant-api/
echo '{"password":"must-never-appear"}' > /etc/tenant-api/inventory.json
if /api 2>/dev/shm/error; then exit 1; fi
grep -q 'invalid inventory or shared outputs' /dev/shm/error
if grep -q 'must-never-appear' /dev/shm/error; then exit 1; fi
cp /fixtures/inventory.json /etc/tenant-api/
if /api 2>/dev/shm/error; then exit 1; fi
grep -q 'invalid Prometheus client configuration' /dev/shm/error
if grep -q 'must-never-appear' /dev/shm/error; then exit 1; fi
cat /run/secrets/tenant-api/tls.crt > /var/lib/tenant-api/prometheus-ca.crt
/api & pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
url=https://127.0.0.1:8443
probe() { curl --noproxy '*' --max-time 3 --cacert /run/secrets/tenant-api/tls.crt -s "$@"; }
test "$(probe --retry-connrefused --retry 3 --retry-delay 1 -o /dev/null -w '%{http_code}' "$url/healthz")" = 204
test "$(probe -w '%{http_code}' -o /dev/shm/denied "$url/tenants")" = 401
test "$(cat /dev/shm/denied)" = '{"error":"unauthenticated"}'
probe "$url/metrics" | grep -q '^walshadow_tenant_api_failed 0$'
probe "$url/metrics" | grep -q '^walshadow_tenant_api_unauthenticated_total 1$'
kill -TERM "$pid"
wait "$pid"
"#;
    let result = cmd
        .arg("-v")
        .arg(format!(
            "{}:/api:ro",
            env!("CARGO_BIN_EXE_walshadow-tenant-api")
        ))
        .args([
            "ubuntu@sha256:73b999393d07f2bf65a40373778a44dc9a6d54ad7718d29247d8ff9413c4d6a8",
            "/bin/sh",
            "-eu",
            "-c",
            script,
        ])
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
    assert_eq!(count, 0);
    Ok(())
}

//! k16 fork: source PostgreSQL credentials read from a file at each connect.
//! See FORK.md and [source credentials file](../../docs/source-credentials.md).
//!
//! `[source] credentials_file` names a JSON object holding `username` and
//! `password`. That is the shape AWS Secrets Manager stores database secrets
//! in, so External Secrets can project a secret into the pod unchanged. Other
//! keys (`engine`, `host`, `port`, …) are ignored: the endpoint stays in
//! `[source]`.
//!
//! The login travels inside [`PgConfig`], so no upstream signature changes:
//! [`defer`] puts the file's path where the username goes, and [`resolve`],
//! called by each connect primitive, reads the file and swaps in its login.
//! A rotated secret reaches the next connection without a reload, and
//! connections already open keep the login they started with. The file's
//! contents never enter the config, so a rotation is not a `[source]` change
//! and never swaps the replication feed. Errors name the path, never what the
//! file holds.

use std::borrow::Cow;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::io::AsyncReadExt;
use walrus::pg::replication::conn::{PgConfig, ReplicationConn};

/// Starts the username of a [`PgConfig`] whose login is read from the file
/// named after it. Reserved: `[source]` refuses a `user` or `replica_user`
/// starting with it
pub const DEFERRED_USER: &str = "credentials_file:";
pub(crate) const DEFERRED_REPLICA: &str = "replica_credentials_file:";
pub(crate) const REPLICA_ROUTE: &str = "|replica";

/// Username and password read from a credentials file. `Debug` prints
/// neither
pub struct Credentials {
    pub username: String,
    pub password: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credentials { .. }")
    }
}

/// Read the credentials file as it is now
pub async fn read(path: &Path) -> Result<Credentials> {
    const MAX_BYTES: usize = 64 * 1024;
    let shown = path.display();
    let context = || format!("read source credentials file {shown}");
    let file = tokio::fs::File::open(path).await.with_context(context)?;
    let mut bytes = Vec::new();
    file.take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .with_context(context)?;
    ensure!(
        bytes.len() <= MAX_BYTES,
        "source credentials file {shown} exceeds 64 KiB"
    );
    parse(&bytes).with_context(|| format!("source credentials file {shown}"))
}

/// Messages carry the JSON position and the key at fault, never a value:
/// serde's own type errors quote the value they rejected
fn parse(bytes: &[u8]) -> Result<Credentials> {
    let doc: serde_json::Value = serde_json::from_slice(bytes).map_err(|e| {
        anyhow!(
            "not valid JSON ({:?} error at line {} column {})",
            e.classify(),
            e.line(),
            e.column()
        )
    })?;
    let serde_json::Value::Object(mut doc) = doc else {
        bail!("not a JSON object with `username` and `password`");
    };
    let mut field = |key: &str| match doc.remove(key) {
        Some(serde_json::Value::String(s)) => Ok(s),
        Some(_) => Err(anyhow!("`{key}` is not a string")),
        None => Err(anyhow!("no `{key}`")),
    };
    let username = field("username")?;
    let password = field("password")?;
    ensure!(!username.is_empty(), "`username` is empty");
    Ok(Credentials { username, password })
}

pub(crate) fn file_login(path: &Path) -> (String, Option<String>) {
    (format!("{DEFERRED_USER}{}", path.display()), None)
}

/// `cfg` taking its login from `file` at each connect, unchanged without one
pub fn defer(mut cfg: PgConfig, file: Option<&Path>) -> PgConfig {
    if let Some(path) = file {
        (cfg.user, cfg.password) = file_login(path);
    }
    cfg
}

/// The credentials file a [`defer`]red `cfg` reads, `None` for a fixed login
pub fn deferred(cfg: &PgConfig) -> Option<&Path> {
    cfg.user
        .strip_prefix(DEFERRED_USER)
        .or_else(|| cfg.user.strip_prefix(DEFERRED_REPLICA))
        .map(Path::new)
}

/// Parameters for a connection opened now: a deferred `cfg` with its file's
/// current login, any other `cfg` as it is
pub async fn resolve(cfg: &PgConfig) -> Result<Cow<'_, PgConfig>> {
    let Some(path) = deferred(cfg) else {
        return Ok(Cow::Borrowed(cfg));
    };
    let mut creds = read(path).await?;
    if cfg.user.starts_with(DEFERRED_REPLICA) {
        ensure!(
            !creds.username.contains('|'),
            "use an unrouted username in the source credentials file {}",
            path.display()
        );
        creds.username.push_str(REPLICA_ROUTE);
    }
    Ok(Cow::Owned(PgConfig {
        user: creds.username,
        password: Some(creds.password),
        ..cfg.clone()
    }))
}

pub(crate) async fn connect_replication(cfg: &PgConfig) -> Result<ReplicationConn> {
    let login = resolve(cfg).await?;
    connect_as(cfg, &login).await
}

pub(crate) async fn connect_as(cfg: &PgConfig, login: &PgConfig) -> Result<ReplicationConn> {
    ReplicationConn::connect(login)
        .await
        .map_err(|err| connect_error(cfg, err))
}

pub(crate) fn connect_error(cfg: &PgConfig, err: anyhow::Error) -> anyhow::Error {
    let Some(path) = deferred(cfg) else {
        return err;
    };
    let code = if let Some(db) = err
        .downcast_ref::<tokio_postgres::Error>()
        .and_then(tokio_postgres::Error::as_db_error)
    {
        Some(db.code().code())
    } else {
        // wal-rus src/pg/replication/conn.rs flattens ErrorResponse to
        // "stage: severity SQLSTATE: message".
        let Some(("auth" | "scram" | "startup", response)) = err
            .downcast_ref::<String>()
            .and_then(|message| message.split_once(": "))
        else {
            return err;
        };
        response
            .split_once(':')
            .and_then(|(status, _)| status.rsplit_once(' '))
            .map(|(_, code)| code)
    };
    let path = path.display();
    if let Some(code) = code
        && code.len() == 5
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return anyhow!("source connection with credentials file {path} failed (SQLSTATE {code})");
    }
    anyhow!("source connection with credentials file {path} failed")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pg(user: &str, password: Option<&str>) -> PgConfig {
        crate::emitter_config::SourceConn {
            host: "db".into(),
            user: user.into(),
            password: password.map(Into::into),
            dbname: "app".into(),
            sslmode: walrus::pg::replication::tls::SslMode::Disable,
            ..Default::default()
        }
        .to_pg_config()
    }

    #[test]
    fn parse_takes_username_and_password_and_ignores_other_keys() {
        let creds = parse(
            br#"{"engine":"postgres","host":"elsewhere","username":"walshadow_a","password":"s3cret","port":5432}"#,
        )
        .unwrap();
        assert_eq!(
            (creds.username.as_str(), creds.password.as_str()),
            ("walshadow_a", "s3cret")
        );
        assert_eq!(format!("{creds:?}"), "Credentials { .. }");
    }

    /// Every rejection names the fault and never echoes what the file holds
    #[test]
    fn parse_errors_never_quote_values() {
        for (body, want) in [
            (r#"{"username":"u","password":"sekrit""#, "not valid JSON"),
            (r#"sekrit"#, "not valid JSON"),
            (r#""sekrit""#, "not a JSON object"),
            (r#"{"username":"u"}"#, "no `password`"),
            (r#"{"password":"sekrit"}"#, "no `username`"),
            (
                r#"{"username":"u","password":["sekrit"]}"#,
                "`password` is not a string",
            ),
            (
                r#"{"username":{"v":"sekrit"},"password":"p"}"#,
                "`username` is not a string",
            ),
            (
                r#"{"username":"","password":"sekrit"}"#,
                "`username` is empty",
            ),
        ] {
            let err = format!("{:#}", parse(body.as_bytes()).expect_err(body));
            assert!(err.contains(want), "{body}: {err}");
            assert!(!err.contains("sekrit"), "{body}: {err}");
        }
    }

    #[tokio::test]
    async fn every_resolve_rereads_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.json");
        std::fs::write(&path, r#"{"username":"walshadow_a","password":"pw-a"}"#).unwrap();
        // Config-supplied credentials lose to the file's
        let cfg = defer(pg("ignored", Some("ignored")), Some(&path));
        assert_eq!(deferred(&cfg), Some(path.as_path()));
        assert_eq!(cfg.password, None);
        let first = resolve(&cfg).await.unwrap();
        assert_eq!(
            (first.user.as_str(), first.password.as_deref()),
            ("walshadow_a", Some("pw-a"))
        );

        std::fs::write(&path, r#"{"username":"walshadow_b","password":"pw-b"}"#).unwrap();
        let next = resolve(&cfg).await.unwrap();
        assert_eq!(
            (next.user.as_str(), next.password.as_deref()),
            ("walshadow_b", Some("pw-b"))
        );
        // The endpoint rides along unchanged
        assert_eq!((next.host.as_str(), next.database.as_str()), ("db", "app"));
        // The deferred config holds the path, never the file's contents
        let held = format!("{cfg:?}");
        assert!(
            !held.contains("pw-") && !held.contains("walshadow_"),
            "{held}"
        );
    }

    #[tokio::test]
    async fn credentials_file_size_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("login.json");
        let mut doc = br#"{"username":"role","password":"pw-canary"}"#.to_vec();
        doc.resize(64 * 1024, b' ');
        std::fs::write(&path, &doc).unwrap();
        assert_eq!(read(&path).await.unwrap().username, "role");
        doc.push(b' ');
        std::fs::write(&path, doc).unwrap();
        let err = format!("{:#}", read(&path).await.unwrap_err());
        assert!(err.contains("login.json") && err.contains("64 KiB"));
        assert!(!err.contains("pw-canary"));
        assert!(read(dir.path()).await.is_err());
    }

    #[tokio::test]
    async fn missing_file_names_only_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.json");
        let cfg = defer(pg("", None), Some(&path));
        let err = format!("{:#}", resolve(&cfg).await.unwrap_err());
        assert!(err.contains(&path.display().to_string()), "{err}");
    }

    #[tokio::test]
    async fn feed_keeps_the_login_sent_before_rotation() {
        use crate::source::source_feed::SourceFeed;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("login.json");
        let rotate = |role: &str| {
            let data = serde_json::json!({"username": role, "password": "only-for-test"});
            std::fs::write(&path, data.to_string()).unwrap();
        };
        rotate("first_role");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = defer(pg("", None), Some(&path));
        cfg.host = "127.0.0.1".into();
        cfg.port = listener.local_addr().unwrap().port();
        let accept = async |expected: &str, rotated: &str| {
            let (mut socket, _) = listener.accept().await.unwrap();
            let size = socket.read_u32().await.unwrap() as usize;
            let mut startup = vec![0; size - 4];
            socket.read_exact(&mut startup).await.unwrap();
            let user = format!("user\0{expected}\0");
            assert!(startup.windows(user.len()).any(|s| s == user.as_bytes()));
            rotate(rotated);
            for (tag, body) in [
                (b'R', &0u32.to_be_bytes()[..]),
                (b'S', b"server_version\x0016.3\0"),
                (b'S', b"session_authorization\0proxy_role\0"),
                (b'Z', b"I"),
            ] {
                socket.write_u8(tag).await.unwrap();
                socket.write_u32(body.len() as u32 + 4).await.unwrap();
                socket.write_all(body).await.unwrap();
            }
        };
        let (feed, ()) = tokio::join!(SourceFeed::connect(&cfg), accept("first_role", "next_role"));
        let mut feed = feed.unwrap();
        let (sql, ()) = tokio::join!(feed.sql_client(), accept("next_role", "last_role"));
        sql.unwrap();
        assert_eq!(feed.take_replication_role().as_deref(), Some("first_role"));
        assert!(feed.take_replication_role().is_none());
        assert_eq!(resolve(feed.pg_config()).await.unwrap().user, "last_role");
        assert!(feed.pg_config().password.is_none());
    }

    #[tokio::test]
    async fn rejected_file_logins_keep_only_the_path_and_sqlstate() {
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        use crate::backfill::backup_sink::DiskLanderSink;
        use crate::backfill::backup_source::BackupSource;
        use crate::backfill::backup_source_direct::DirectSource;
        use crate::source::source_feed::{SourceFeed, open_sql_client};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.json");
        std::fs::write(
            &path,
            r#"{"username":"rotating_role","password":"secret_pw"}"#,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = pg("fixed_role", None);
        cfg.host = "127.0.0.1".into();
        cfg.port = listener.local_addr().unwrap().port();
        let reject = async || {
            let (mut socket, _) = listener.accept().await.unwrap();
            let len = socket.read_u32().await.unwrap() as usize;
            socket.read_exact(&mut vec![0; len - 4]).await.unwrap();
            let fields = b"SFATAL\0C28P01\0Mrejected rotating_role\0Dsecret_pw\0\0";
            socket.write_u8(b'E').await.unwrap();
            socket.write_u32(fields.len() as u32 + 4).await.unwrap();
            socket.write_all(fields).await.unwrap();
        };

        let (fixed, ()) = tokio::join!(open_sql_client(&cfg), reject());
        let fixed = fixed.unwrap_err();
        assert!(fixed.is::<tokio_postgres::Error>());

        let cfg = defer(cfg, Some(&path));
        let (sql, ()) = tokio::join!(open_sql_client(&cfg), reject());
        let (feed, ()) = tokio::join!(SourceFeed::connect(&cfg), reject());
        let source = Box::new(DirectSource::new(cfg, Default::default()));
        let backup = source.run(
            dir.path().to_owned(),
            Arc::new(DiskLanderSink::new(Default::default())),
            Arc::default(),
        );
        let (backup, ()) = tokio::join!(backup, reject());
        for err in [sql.unwrap_err(), feed.err().unwrap(), backup.unwrap_err()] {
            let chain = format!("{err:#}");
            assert!(!chain.contains("rotating_role") && !chain.contains("secret_pw"));
            assert!(chain.contains(path.to_str().unwrap()) && chain.contains("SQLSTATE 28P01"));
            assert!(!err.is::<tokio_postgres::Error>());
        }
    }

    #[test]
    fn replication_errors_never_use_message_text_as_sqlstate() {
        let cfg = defer(pg("", None), Some(Path::new("source.json")));
        for (message, code) in [
            ("scram: FATAL 28P01: bad login", Some("28P01")),
            ("startup: FATAL 3D000: missing database", Some("3D000")),
            ("startup: FATAL secret: login", None),
            ("auth: FATAL 28p01: login", None),
            ("auth: FATAL : secret 28P01: login", None),
            ("startup: invalid message", None),
        ] {
            let err = connect_error(&cfg, anyhow!(message.to_owned()));
            let suffix = code.map(|c| format!(" (SQLSTATE {c})")).unwrap_or_default();
            assert_eq!(
                format!("{err:#}"),
                format!("source connection with credentials file source.json failed{suffix}")
            );
        }
    }

    #[test]
    fn transport_errors_keep_their_cause_for_file_logins() {
        let cfg = defer(pg("", None), Some(Path::new("source.json")));
        for context in [
            "connect to 127.0.0.1:1",
            "connect to unix:/socket",
            "tls negotiation against db:5432",
        ] {
            let err = connect_error(&cfg, anyhow!("refused").context(context.to_owned()));
            assert_eq!(format!("{err:#}"), format!("{context}: refused"));
        }
        let err = connect_error(&cfg, anyhow!("connection closed".to_owned()));
        assert_eq!(err.to_string(), "connection closed");
    }

    #[tokio::test]
    async fn fixed_credentials_pass_through() {
        let cfg = defer(pg("repl", Some("pw")), None);
        assert_eq!(deferred(&cfg), None);
        let resolved = resolve(&cfg).await.unwrap();
        assert!(matches!(resolved, Cow::Borrowed(_)));
        assert_eq!(
            (resolved.user.as_str(), resolved.password.as_deref()),
            ("repl", Some("pw"))
        );
    }
}

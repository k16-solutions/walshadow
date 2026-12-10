//! Source PostgreSQL credentials, read from a file for every new connection
//!
//! `[source] credentials_file` names a JSON object holding `username` and
//! `password`. That is the shape AWS Secrets Manager stores database secrets
//! in, so External Secrets can project a secret into the pod unchanged. Other
//! keys (`engine`, `host`, `port`, …) are ignored: the endpoint stays in
//! `[source]`.
//!
//! [`SourcePg::connect_config`] reads the file each time a source connection
//! opens. A rotated secret reaches the next connection without a reload, and
//! connections already open keep the credentials they started with. The
//! contents never enter the config, so a rotation is not a `[source]` change
//! and never swaps the replication feed. Errors name the path, never what the
//! file holds.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail, ensure};
use walrus::pg::replication::conn::PgConfig;

/// `[source] credentials_file`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CredentialsFile(PathBuf);

/// Username and password read from a [`CredentialsFile`]. `Debug` prints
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

impl CredentialsFile {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Read the file as it is now
    pub async fn read(&self) -> Result<Credentials> {
        let path = self.0.display();
        let bytes = tokio::fs::read(&self.0)
            .await
            .with_context(|| format!("read source credentials file {path}"))?;
        parse(&bytes).with_context(|| format!("source credentials file {path}"))
    }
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

/// Where a new source connection dials and how it authenticates. With a
/// [`CredentialsFile`] the username and password come from the file, read at
/// every [`Self::connect_config`]; without one they are fixed.
///
/// [`crate::config::SourceConn::to_pg_config`] builds it from `[source]`. A
/// bare [`PgConfig`] converts with its own, fixed credentials
#[derive(Clone)]
pub struct SourcePg {
    cfg: PgConfig,
    credentials: Option<CredentialsFile>,
}

impl SourcePg {
    /// `cfg`'s user and password are ignored when `credentials` is set
    pub fn new(cfg: PgConfig, credentials: Option<CredentialsFile>) -> Self {
        Self { cfg, credentials }
    }

    pub fn host(&self) -> &str {
        &self.cfg.host
    }

    pub fn port(&self) -> u16 {
        self.cfg.port
    }

    pub fn database(&self) -> &str {
        &self.cfg.database
    }

    pub fn set_database(&mut self, database: impl Into<String>) {
        self.cfg.database = database.into();
    }

    /// Fixed username, `None` when the credentials file supplies it
    pub fn user(&self) -> Option<&str> {
        self.credentials.is_none().then_some(self.cfg.user.as_str())
    }

    pub fn credentials_file(&self) -> Option<&CredentialsFile> {
        self.credentials.as_ref()
    }

    /// Parameters for a connection opened now, with the credentials file's
    /// current username and password
    pub async fn connect_config(&self) -> Result<PgConfig> {
        let mut cfg = self.cfg.clone();
        if let Some(file) = &self.credentials {
            let creds = file.read().await?;
            cfg.user = creds.username;
            cfg.password = Some(creds.password);
        }
        Ok(cfg)
    }
}

impl From<PgConfig> for SourcePg {
    fn from(cfg: PgConfig) -> Self {
        Self::new(cfg, None)
    }
}

impl From<&PgConfig> for SourcePg {
    fn from(cfg: &PgConfig) -> Self {
        Self::new(cfg.clone(), None)
    }
}

impl From<&SourcePg> for SourcePg {
    fn from(cfg: &SourcePg) -> Self {
        cfg.clone()
    }
}

/// No password, and no username from a credentials file
impl std::fmt::Debug for SourcePg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("SourcePg");
        s.field("host", &self.cfg.host)
            .field("port", &self.cfg.port)
            .field("database", &self.cfg.database);
        match &self.credentials {
            Some(file) => s.field("credentials_file", &file.path()),
            None => s
                .field("user", &self.cfg.user)
                .field("password", &self.cfg.password.as_ref().map(|_| "***")),
        };
        s.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pg(user: &str, password: Option<&str>) -> PgConfig {
        PgConfig {
            host: "db".into(),
            port: 5432,
            user: user.into(),
            password: password.map(Into::into),
            database: "app".into(),
            application_name: "walshadow".into(),
            sslmode: walrus::pg::replication::tls::SslMode::Disable,
            tls: Default::default(),
        }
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
    async fn every_connect_config_rereads_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.json");
        std::fs::write(&path, r#"{"username":"walshadow_a","password":"pw-a"}"#).unwrap();
        // Config-supplied credentials lose to the file's
        let src = SourcePg::new(
            pg("ignored", Some("ignored")),
            Some(CredentialsFile::new(&path)),
        );
        let first = src.connect_config().await.unwrap();
        assert_eq!(
            (first.user.as_str(), first.password.as_deref()),
            ("walshadow_a", Some("pw-a"))
        );

        std::fs::write(&path, r#"{"username":"walshadow_b","password":"pw-b"}"#).unwrap();
        let next = src.clone().connect_config().await.unwrap();
        assert_eq!(
            (next.user.as_str(), next.password.as_deref()),
            ("walshadow_b", Some("pw-b"))
        );
        // The endpoint rides along unchanged
        assert_eq!((next.host.as_str(), next.database.as_str()), ("db", "app"));
        assert_eq!(src.user(), None);
        assert!(!format!("{src:?}").contains("pw-"), "{src:?}");
        assert!(!format!("{src:?}").contains("walshadow_"), "{src:?}");
    }

    #[tokio::test]
    async fn missing_file_names_only_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.json");
        let src = SourcePg::new(pg("", None), Some(CredentialsFile::new(&path)));
        let err = format!("{:#}", src.connect_config().await.unwrap_err());
        assert!(err.contains(&path.display().to_string()), "{err}");
    }

    #[tokio::test]
    async fn fixed_credentials_pass_through() {
        let src = SourcePg::from(pg("repl", Some("pw")));
        let cfg = src.connect_config().await.unwrap();
        assert_eq!(
            (cfg.user.as_str(), cfg.password.as_deref()),
            ("repl", Some("pw"))
        );
        assert_eq!(src.user(), Some("repl"));
        assert!(!format!("{src:?}").contains("pw\""), "{src:?}");
    }
}

//! k16 fork: `[source] credentials_file`, attached to `emitter_config` as its
//! `source_credentials` child module. See FORK.md.

use super::*;

use crate::source_credentials::{DEFERRED_REPLICA, DEFERRED_USER, REPLICA_ROUTE, file_login};

/// Field parse plus the login rules, wherever `[source]` is read: alone, in
/// `EmitterConfig`, and in `ctl apply`'s merged preview
impl<'de> serde::Deserialize<'de> for SourceConn {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let conn = SourceConn::deserialize(d)?;
        conn.check_credentials().map_err(serde::de::Error::custom)?;
        Ok(conn)
    }
}

pub(super) fn de_path<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<std::path::PathBuf>, D::Error> {
    let path = crate::toml_de::de_nonempty(d)?.map(std::path::PathBuf::from);
    if path.as_ref().is_some_and(|p| p.is_relative()) {
        return Err(serde::de::Error::custom(
            "`credentials_file` must be an absolute path",
        ));
    }
    Ok(path)
}

impl SourceConn {
    /// `credentials_file` is the whole login: a `user` or `password` beside it
    /// would be silently ignored, and a fixed `replica_user` stops matching
    /// once a rotation switches roles. The CLI and URL layer's `user` and
    /// `password` never get here ([`Self::yield_credentials`])
    fn check_credentials(&self) -> Result<(), String> {
        for (key, user) in [
            ("user", Some(&self.user)),
            ("replica_user", self.replica_user.as_ref()),
        ] {
            for prefix in [DEFERRED_USER, DEFERRED_REPLICA] {
                if user.is_some_and(|u| u.starts_with(prefix)) {
                    return Err(format!("`{key}` may not start with `{prefix}`"));
                }
            }
        }
        if self.credentials_file.is_none() {
            return Ok(());
        }
        if !self.user.is_empty() || self.password.is_some() {
            return Err(
                "`credentials_file` supplies the username and password, so remove `user` \
                 and `password`"
                    .into(),
            );
        }
        if let Some(user) = &self.replica_user
            && user != REPLICA_ROUTE
        {
            return Err(
                "remove the fixed `replica_user` when using `credentials_file`, or set it to \
                 `|replica` for PlanetScale standby routing"
                    .into(),
            );
        }
        Ok(())
    }

    /// Before `files` merge over `base` (the CLI flags and connection URL): a
    /// `credentials_file` in the files replaces the base's `user` and
    /// `password`, which would otherwise always collide with it (`--user`
    /// has a default)
    pub fn yield_credentials(base: &mut toml::Table, files: &toml::Table) {
        let file_set = files
            .get("source")
            .and_then(|s| s.get("credentials_file"))
            .is_some_and(|p| p.as_str() != Some(""));
        if let Some(toml::Value::Table(source)) = base.get_mut("source")
            && file_set
        {
            source.remove("user");
            source.remove("password");
        }
    }

    /// `to_pg_config`'s login: read from `credentials_file` at each connect
    /// when set ([`crate::source_credentials`])
    pub(super) fn pg_login(&self) -> (String, Option<String>) {
        self.credentials_file
            .as_deref()
            .map_or_else(|| (self.user.clone(), self.password.clone()), file_login)
    }
}

pub(crate) async fn load_effective_with(
    ch_config: &std::path::Path,
    mut root: toml::Table,
    over: Option<(&std::path::Path, &toml::Table)>,
) -> Result<toml::Table, EmitterError> {
    let files = load_merged_with(ch_config, over).await?;
    SourceConn::yield_credentials(&mut root, &files);
    merge_tables(&mut root, files);
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source_credentials::{deferred, resolve};

    fn table(s: &str) -> toml::Table {
        toml::from_str(s).unwrap()
    }

    fn with_file(path: &std::path::Path, rest: &str) -> toml::Table {
        table(&format!(
            "[source]\ncredentials_file = {:?}\n{rest}",
            path.display().to_string()
        ))
    }

    fn credentials_json(user: &str, password: &str) -> String {
        format!(r#"{{"username":"{user}","password":"{password}"}}"#)
    }

    /// Rotation rewrites the file in place: the next connection reads the new
    /// role, and `[source]` compares equal, so the pump keeps its feed
    #[tokio::test]
    async fn credentials_file_rotation_is_not_a_source_change() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.json");
        std::fs::write(&path, credentials_json("walshadow_a", "pw-a")).unwrap();
        let root = with_file(&path, "host = \"primary\"\ndbname = \"app\"\n");
        let before = SourceConn::from_table(&root).unwrap();
        assert_eq!(before.credentials_file.as_deref(), Some(path.as_path()));
        let cfg = before.to_pg_config();
        assert_eq!(deferred(&cfg), Some(path.as_path()));
        let first = resolve(&cfg).await.unwrap();
        assert_eq!(
            (first.user.as_str(), first.password.as_deref()),
            ("walshadow_a", Some("pw-a"))
        );

        std::fs::write(&path, credentials_json("walshadow_b", "pw-b")).unwrap();
        let after = SourceConn::from_table(&root).unwrap();
        assert_eq!(before, after, "a rotated secret must not swap the feed");
        let next = resolve(&cfg).await.unwrap();
        assert_eq!(
            (next.user.as_str(), next.password.as_deref()),
            ("walshadow_b", Some("pw-b"))
        );
        // Neither the file's role nor its password reaches Debug
        let shown = format!("{after:?}");
        assert!(
            shown.contains("source.json") && !shown.contains("walshadow_"),
            "{shown}"
        );

        // Pointing at another file is a `[source]` change
        let mut moved = root.clone();
        moved["source"]["credentials_file"] = "/run/secrets/walshadow/other.json".into();
        assert_ne!(SourceConn::from_table(&moved).unwrap(), before);
    }

    /// A physical standby replays the primary's roles, so it authenticates
    /// from the same file
    #[tokio::test]
    async fn credentials_file_covers_the_standby() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.json");
        std::fs::write(&path, credentials_json("walshadow_a", "pw-a")).unwrap();
        let root = with_file(&path, "host = \"primary\"\nreplica_host = \"standby\"\n");
        let replica = SourceConn::from_table(&root)
            .unwrap()
            .replica_pg_config()
            .expect("replica configured");
        let cfg = resolve(&replica).await.unwrap();
        assert_eq!(
            (
                cfg.host.as_str(),
                cfg.user.as_str(),
                cfg.password.as_deref()
            ),
            ("standby", "walshadow_a", Some("pw-a"))
        );
    }

    #[tokio::test]
    async fn replica_route_tracks_rotation_without_changing_primary_login() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica:source.json");
        let root = with_file(&path, "host = \"primary\"\nreplica_user = \"|replica\"\n");
        let conn = SourceConn::from_table(&root).unwrap();
        let primary = conn.to_pg_config();
        let replica = conn.replica_pg_config().unwrap();
        assert_eq!(deferred(&replica), Some(path.as_path()));
        for (role, password) in [("alpha", "pw-a"), ("bravo", "pw-b")] {
            std::fs::write(&path, credentials_json(role, password)).unwrap();
            assert_eq!(resolve(&primary).await.unwrap().user, role);
            let login = resolve(&replica).await.unwrap();
            assert_eq!(login.host, primary.host);
            assert_eq!(login.user, format!("{role}|replica"));
            assert_eq!(login.password.as_deref(), Some(password));
            assert!(!format!("{replica:?}").contains(role));
        }
        std::fs::write(&path, credentials_json("bravo|primary", "pw-b")).unwrap();
        let err = resolve(&replica).await.unwrap_err().to_string();
        assert!(err.contains(path.to_str().unwrap()));
        assert!(!err.contains("bravo") && !err.contains("pw-b"));
    }

    /// Both parse paths refuse a second login beside the file, `ctl apply`
    /// included
    #[test]
    fn credentials_file_refuses_user_password_and_replica_user() {
        for (extra, want) in [
            ("user = \"repl\"", "remove `user` and `password`"),
            ("password = \"pw\"", "remove `user` and `password`"),
            ("replica_user = \"repl|replica\"", "`replica_user`"),
        ] {
            let src = format!("[source]\ncredentials_file = \"/run/secrets/pg.json\"\n{extra}\n");
            let err = SourceConn::from_table(&table(&src)).expect_err(&src);
            assert!(err.contains(want), "{src}: {err}");
            let err = EmitterConfig::from_table(&table(&src))
                .expect_err(&src)
                .to_string();
            assert!(err.contains(want), "{src}: {err}");
            assert!(!err.contains("pw\""), "{src}: {err}");
        }
        // Empty reads as unset, like the other optional `[source]` strings
        let unset = table("[source]\ncredentials_file = \"\"\nuser = \"repl\"\n");
        let conn = SourceConn::from_table(&unset).unwrap();
        assert!(conn.credentials_file.is_none());
        assert_eq!(deferred(&conn.to_pg_config()), None);
    }

    #[test]
    fn credentials_file_requires_an_absolute_path() {
        let root = with_file(std::path::Path::new("login.json"), "");
        let err = SourceConn::from_table(&root).unwrap_err();
        assert!(err.contains("credentials_file") && err.contains("absolute"));
    }

    #[test]
    fn direct_source_config_keeps_only_the_deferred_login() {
        let path = std::path::Path::new("/run/secrets/walshadow-source/source.json");
        let source = SourceConn {
            credentials_file: Some(path.into()),
            user: "discarded".into(),
            password: Some("discarded".into()),
            ..Default::default()
        };
        let cfg = source.to_pg_config();
        assert_eq!(deferred(&cfg), Some(path));
        assert_eq!(cfg.password, None);
    }

    /// Only `credentials_file` makes a deferred login
    #[test]
    fn deferred_user_prefix_is_reserved() {
        for key in ["user", "replica_user"] {
            for prefix in [DEFERRED_USER, DEFERRED_REPLICA] {
                let src = format!("[source]\n{key} = \"{prefix}/etc/passwd\"\n");
                let err = SourceConn::from_table(&table(&src)).expect_err(&src);
                assert!(
                    err.contains(&format!("`{key}` may not start")),
                    "{src}: {err}"
                );
            }
        }
    }

    /// `--user` always has a value and a URL may carry a password: the files'
    /// `credentials_file` replaces both instead of colliding with them
    #[test]
    fn credentials_file_replaces_cli_and_url_credentials() {
        let cli = "[source]\nhost = \"cli-host\"\nuser = \"postgres\"\npassword = \"pw\"\n";
        let files = table("[source]\ncredentials_file = \"/run/secrets/pg.json\"\n");
        let mut base = table(cli);
        SourceConn::yield_credentials(&mut base, &files);
        merge_tables(&mut base, files);
        let conn = SourceConn::from_table(&base).unwrap();
        assert_eq!(conn.host, "cli-host");
        assert_eq!((conn.user.as_str(), conn.password), ("", None));

        // Without one, the base layer keeps its credentials
        for files in [
            "[source]\nhost = \"file-host\"\n",
            "[source]\ncredentials_file = \"\"\n",
        ] {
            let mut base = table(cli);
            SourceConn::yield_credentials(&mut base, &table(files));
            assert_eq!(base["source"]["user"].as_str(), Some("postgres"), "{files}");
        }
    }

    /// `load_effective` is where the daemon and `ctl` layer the CLI under
    /// the files
    #[tokio::test]
    async fn load_effective_yields_the_cli_login() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("ch-config.toml");
        std::fs::write(&config, include_str!("../../../config/snowflake.toml")).unwrap();
        let cli = table("[source]\nuser = \"postgres\"\npassword = \"cli\"\n");
        let merged = load_effective(&config, cli).await.unwrap();
        let conn = SourceConn::from_table(&merged).unwrap();
        assert_eq!((conn.user.as_str(), conn.password), ("", None));
        assert_eq!(
            conn.credentials_file.as_deref(),
            Some(std::path::Path::new(
                "/run/secrets/walshadow-source/source.json"
            ))
        );
    }
}

use super::*;

impl InitOpts {
    pub(super) fn publish_config(&self, doc: &Table) -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = self
            .config
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let private = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(dir)
            .with_context(|| format!("stage config in {}", dir.display()))?;
        let file = tempfile::NamedTempFile::new_in(private.path())?;
        write_config(file.path(), doc)?;
        if self.force {
            file.persist(&self.config)
        } else {
            file.persist_noclobber(&self.config)
        }
        .with_context(|| format!("publish {}", self.config.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn config_publication_never_writes_through_an_existing_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("existing.toml");
        let path = dir.path().join("config.toml");
        std::fs::write(&target, "old").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        let doc = build_config(Table::new(), Table::new(), &[], "none");
        let mut opts = InitOpts {
            config: path.clone(),
            source_url: None,
            ch_url: None,
            tables: Vec::new(),
            all_tables: false,
            namespace: None,
            initial_load: "none".into(),
            force: false,
        };
        assert!(opts.publish_config(&doc).is_err());
        assert!(path.is_symlink());
        opts.force = true;
        opts.publish_config(&doc).unwrap();
        assert!(!path.is_symlink());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "old");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}

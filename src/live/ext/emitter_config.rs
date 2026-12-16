use std::path::{Path, PathBuf};
use std::sync::Arc;

tokio::task_local! {
    static PROJECTION: (PathBuf, Arc<(PathBuf, toml::Table)>);
}

pub(crate) async fn reload_with<T>(
    config: &Path,
    fragment: PathBuf,
    table: toml::Table,
    reload: impl Future<Output = T>,
) -> T {
    PROJECTION
        .scope((config.to_owned(), Arc::new((fragment, table))), reload)
        .await
}

pub(super) fn projection(config: &Path) -> Option<Arc<(PathBuf, toml::Table)>> {
    PROJECTION
        .try_with(|(path, fragment)| (path == config).then(|| fragment.clone()))
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emitter_config::{load_effective, load_merged_with};

    #[tokio::test]
    async fn overrides_are_scoped_to_one_reload_and_config_path() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("main.toml");
        let other = dir.path().join("other.toml");
        let fragment = config.with_extension("d").join("40-live.toml");
        let read = async |path: &Path| load_effective(path, toml::Table::new()).await.unwrap();
        let table: toml::Table = "paused = true".parse().unwrap();
        reload_with(&config, fragment.clone(), table.clone(), async {
            assert_eq!(read(&config).await, table);
            assert_eq!(load_merged_with(&config, None).await.unwrap(), table);
            let explicit = toml::Table::new();
            assert!(
                load_merged_with(&config, Some((&fragment, &explicit)))
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(read(&other).await.is_empty());
            let same = config.clone();
            let unrelated =
                tokio::spawn(
                    async move { load_effective(&same, toml::Table::new()).await.unwrap() },
                );
            assert!(unrelated.await.unwrap().is_empty());
            assert_eq!(read(&config).await, table);
        })
        .await;
        assert!(read(&config).await.is_empty());
    }
}

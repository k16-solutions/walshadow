use std::fs::{File, Metadata};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use rustix::fs::{Mode, OFlags, open, openat, readlinkat};
use rustix::io::Errno;

#[cfg(target_os = "linux")]
const HANDLE: OFlags = OFlags::PATH.union(OFlags::CLOEXEC);
#[cfg(not(target_os = "linux"))]
const HANDLE: OFlags = OFlags::RDONLY
    .union(OFlags::NONBLOCK)
    .union(OFlags::CLOEXEC);

pub(super) fn directory(dir: &Path) -> Result<Option<File>> {
    ensure!(
        dir.is_absolute(),
        "[snowflake_policy] credential_dir {} must be an absolute path",
        dir.display()
    );
    match open(dir, HANDLE | OFlags::DIRECTORY, Mode::empty()) {
        Ok(fd) => Ok(Some(fd.into())),
        Err(Errno::NOENT) => Ok(None),
        Err(e) => Err(e).with_context(|| {
            format!(
                "[snowflake_policy] credential_dir {} must be a directory",
                dir.display()
            )
        }),
    }
}

#[cfg(target_os = "linux")]
fn descriptor(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

enum Entry {
    Open(File, Metadata),
    Link(std::ffi::CString),
}

pub(super) fn resolve(path: &Path, dir: &Path, root: Option<&File>) -> Result<Option<File>> {
    let check_file = |target: &Path| -> Result<()> {
        let bytes = target.as_os_str().as_bytes();
        ensure!(
            !bytes.contains(&0) && !bytes.ends_with(b"/") && !bytes.ends_with(b"/."),
            "Snowflake credential path {} is not a regular file",
            path.display()
        );
        Ok(())
    };
    check_file(path)?;
    let outside = || {
        format!(
            "Snowflake credential path {} resolves outside allowed credential_dir {}",
            path.display(),
            dir.display()
        )
    };
    let relative = |absolute: &Path| -> Result<PathBuf> {
        if let Ok(tail) = absolute.strip_prefix(dir) {
            return Ok(tail.to_owned());
        }
        #[cfg(target_os = "linux")]
        let canonical = std::fs::read_link(descriptor(root.with_context(outside)?))?;
        #[cfg(not(target_os = "linux"))]
        let canonical = dir.canonicalize()?;
        Ok(absolute
            .strip_prefix(canonical)
            .with_context(outside)?
            .to_owned())
    };
    let mut pending = relative(path)?;
    let mut parents = Vec::<File>::new();
    let mut links = 0;
    loop {
        let mut parts = pending.iter();
        let Some(name) = parts.next() else {
            bail!(
                "Snowflake credential path {} is not a regular file",
                path.display()
            );
        };
        if name == ".." {
            parents.pop().with_context(outside)?;
        } else if name != "." {
            let parent = parents.last().or(root);
            let opened =
                parent.map(|dir| openat(dir, name, HANDLE | OFlags::NOFOLLOW, Mode::empty()));
            let entry = match opened {
                Some(Ok(fd)) => {
                    let file = File::from(fd);
                    let meta = file.metadata()?;
                    #[cfg(target_os = "linux")]
                    if meta.is_symlink() {
                        Entry::Link(readlinkat(&file, "", Vec::new())?)
                    } else {
                        Entry::Open(file, meta)
                    }
                    #[cfg(not(target_os = "linux"))]
                    Entry::Open(file, meta)
                }
                #[cfg(not(target_os = "linux"))]
                Some(Err(Errno::LOOP)) => {
                    Entry::Link(readlinkat(parent.with_context(outside)?, name, Vec::new())?)
                }
                None | Some(Err(Errno::NOENT)) => {
                    ensure!(!parts.any(|part| part == ".."), "{}", outside());
                    return Ok(None);
                }
                Some(Err(e)) => return Err(e.into()),
            };
            let (file, meta) = match entry {
                Entry::Open(file, meta) => (file, meta),
                Entry::Link(target) => {
                    links += 1;
                    ensure!(links <= 40, "too many symlinks");
                    let target = Path::new(std::ffi::OsStr::from_bytes(target.to_bytes()));
                    if parts.as_path().as_os_str().is_empty() {
                        check_file(target)?;
                    }
                    let mut next = if target.is_absolute() {
                        parents.clear();
                        relative(target)?
                    } else {
                        target.to_owned()
                    };
                    next.extend(parts);
                    pending = next;
                    continue;
                }
            };
            if parts.as_path().as_os_str().is_empty() {
                ensure!(
                    meta.is_file(),
                    "Snowflake credential path {} is not a regular file",
                    path.display()
                );
                return Ok(Some(file));
            }
            ensure!(
                meta.is_dir(),
                "Snowflake credential path {} has a non-directory parent",
                path.display()
            );
            parents.push(file);
        }
        pending = parts.as_path().to_owned();
    }
}

pub(super) async fn open_file(
    path: &Path,
    dir: Option<&Path>,
) -> Result<(tokio::fs::File, Metadata)> {
    let path = path.to_owned();
    let dir = dir.map(Path::to_owned);
    tokio::task::spawn_blocking(move || {
        let file = if let Some(dir) = dir {
            let lookup = || {
                let root = directory(&dir)?;
                resolve(&path, &dir, root.as_ref())
            };
            let handle = match lookup()? {
                Some(file) => file,
                None => lookup()?.context("credential file not found")?,
            };
            #[cfg(target_os = "linux")]
            let handle = File::open(descriptor(&handle))?;
            handle
        } else {
            File::open(&path)?
        };
        let metadata = file.metadata()?;
        Ok((tokio::fs::File::from_std(file), metadata))
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn pinned_file_survives_a_secret_rotation_and_unlink() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        for version in ["v1", "v2"] {
            std::fs::create_dir(dir.join(version)).unwrap();
            std::fs::write(dir.join(version).join("token"), version).unwrap();
        }
        let path = dir.join("token");
        symlink("..data/token", &path).unwrap();
        symlink("v1", dir.join("..data")).unwrap();
        let (mut old, _) = open_file(&path, Some(dir)).await.unwrap();
        symlink("v2", dir.join("..next")).unwrap();
        std::fs::rename(dir.join("..next"), dir.join("..data")).unwrap();
        std::fs::remove_dir_all(dir.join("v1")).unwrap();
        let (mut new, _) = open_file(&path, Some(dir)).await.unwrap();
        let mut contents = String::new();
        old.read_to_string(&mut contents).await.unwrap();
        new.read_to_string(&mut contents).await.unwrap();
        assert_eq!(contents, "v1v2");
    }

    #[tokio::test]
    async fn load_and_read_resolve_parent_components_after_symlinks() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("credentials");
        std::fs::create_dir_all(dir.join("real/nested")).unwrap();
        std::fs::write(dir.join("real/token"), "real").unwrap();
        std::fs::write(dir.join("token"), "decoy").unwrap();
        symlink("./real/nested", dir.join("link")).unwrap();
        symlink("../outside", dir.join("escape")).unwrap();
        symlink("loop", dir.join("loop")).unwrap();
        symlink("token/", dir.join("trailing")).unwrap();
        let handle = directory(&dir).unwrap();
        let too_long = dir.join("a".repeat(256));
        let error = resolve(&too_long, &dir, handle.as_ref()).unwrap_err();
        assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::NAMETOOLONG));
        let path = dir.join("link/../token");
        assert!(resolve(&path, &dir, handle.as_ref()).unwrap().is_some());
        let (mut file, _) = open_file(&path, Some(&dir)).await.unwrap();
        let mut contents = String::new();
        file.read_to_string(&mut contents).await.unwrap();
        assert_eq!(contents, "real");
        for bad in [
            "link/../../../token",
            "missing/../token",
            "escape",
            "loop",
            "token/sub",
            "token/",
            "token/.",
            "trailing",
            "missing/invalid\0",
        ] {
            let path = dir.join(bad);
            assert!(resolve(&path, &dir, handle.as_ref()).is_err(), "{bad}");
            assert!(open_file(&path, Some(&dir)).await.is_err(), "{bad}");
        }
    }
}

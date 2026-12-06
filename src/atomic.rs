//! Replacing a file so that a crash leaves either the old or the new one.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// Replaces the file at `path` with `bytes`, with permissions `mode`, by
/// writing a temporary file beside it and renaming that over it.
pub(crate) fn write(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let tmp = temporary(path, bytes, mode)?;
    fs::rename(&tmp, path)?;
    File::open(dir(path))?.sync_all()
}

/// Makes the file at `path`, with `bytes` and permissions `mode`, all at
/// once, failing with [`io::ErrorKind::AlreadyExists`] if something is
/// already there.
pub(crate) fn create(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let tmp = temporary(path, bytes, mode)?;
    let linked = fs::hard_link(&tmp, path);
    fs::remove_file(&tmp)?;
    linked?;
    File::open(dir(path))?.sync_all()
}

/// Replaces the file at `path` with a symlink to `target`, atomically.
pub(crate) fn symlink(target: &Path, path: &Path) -> io::Result<()> {
    let tmp = temporary_path(path)?;
    remove_stale(&tmp)?;
    std::os::unix::fs::symlink(target, &tmp)?;
    fs::rename(&tmp, path)?;
    File::open(dir(path))?.sync_all()
}

/// A file beside `path` holding `bytes`, with permissions `mode`, synced.
fn temporary(path: &Path, bytes: &[u8], mode: u32) -> io::Result<PathBuf> {
    let tmp = temporary_path(path)?;
    // A file left by a crash may have other permissions, so start afresh.
    remove_stale(&tmp)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)?;
    // The umask may have narrowed the mode.
    file.set_permissions(fs::Permissions::from_mode(mode))?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(tmp)
}

/// Where a temporary file for `path` goes, beside it.
fn temporary_path(path: &Path) -> io::Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("the path has no file name"))?;
    let mut tmp_name = OsString::from(".");
    tmp_name.push(name);
    tmp_name.push(".heighliner-tmp");
    Ok(path.with_file_name(tmp_name))
}

/// Removes `tmp`, a temporary file a crash may have left.
fn remove_stale(tmp: &Path) -> io::Result<()> {
    match fs::remove_file(tmp) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// The directory `path` is in.
fn dir(path: &Path) -> &Path {
    match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bare_file_name_is_in_the_current_directory() {
        assert_eq!(dir(Path::new("config.toml")), Path::new("."));
        assert_eq!(dir(Path::new("etc/config.toml")), Path::new("etc"));
        assert_eq!(dir(Path::new("/config.toml")), Path::new("/"));
    }

    #[test]
    fn a_stale_temporary_file_doesnt_loosen_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let stale = dir.path().join(".state.json.heighliner-tmp");
        fs::write(&stale, "stale").unwrap();
        fs::set_permissions(&stale, fs::Permissions::from_mode(0o644)).unwrap();
        write(&path, b"x", 0o600).unwrap();
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert!(!stale.exists());
    }

    #[test]
    fn creating_never_replaces_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        create(&path, b"new", 0o600).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let error = create(&path, b"other", 0o600).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_file_is_replaced_by_a_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "old").unwrap();
        symlink(Path::new("/elsewhere"), &path).unwrap();
        assert_eq!(fs::read_link(&path).unwrap(), Path::new("/elsewhere"));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

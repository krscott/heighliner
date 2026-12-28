//! The listings that bisync keeps of both sides: their files' names, and
//! their format, of which bisync promises neither.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::run::LeftOut;
use crate::atomic;

/// bisync's listings of both sides, by path, as the last sync that finished
/// left them.
#[derive(Clone)]
pub struct Listings(BTreeMap<PathBuf, String>);

impl Listings {
    /// Reads those in `dir`, if there are any files in both, and readies
    /// them for bisync to compare with.
    ///
    /// bisync sets them aside when it fails, to be told what to do. They
    /// still serve: what that sync did get to is the same on both sides,
    /// which bisync leaves be, and the rest still differs from them. Those of
    /// an empty folder don't, nor do ones lost in a crash, which are empty
    /// too.
    pub fn recover(dir: &Path) -> io::Result<Option<Self>> {
        let mut found = BTreeMap::new();
        let entries = match fs::read_dir(dir) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            entries => entries?,
        };
        for entry in entries {
            let path = entry?.path();
            match path.extension().and_then(OsStr::to_str) {
                Some("lst") => {
                    let text = fs::read_to_string(&path)?;
                    found.entry(path).or_insert(text);
                }
                Some("lst-err") => {
                    let text = fs::read_to_string(&path)?;
                    found.insert(path.with_extension("lst"), text);
                }
                // No other sync runs, so its rclone died.
                Some("lck") => fs::remove_file(path)?,
                _ => {}
            }
        }
        found.retain(|_, text| has_entries(text));
        let listings = Self(found);
        if listings.0.len() != 2 {
            return Ok(None);
        }
        listings.write_without(&LeftOut::new())?;
        Ok(Some(listings))
    }

    /// Writes them for bisync to compare with, but for the lines of
    /// `left_out`, and returns whether both still have any files.
    pub fn write_without(&self, left_out: &LeftOut) -> io::Result<bool> {
        let mut any = true;
        for (path, text) in &self.0 {
            let lines = text.split_inclusive('\n');
            let kept: String = lines.filter(|line| !lists(line, left_out)).collect();
            any &= has_entries(&kept);
            atomic::write(path, kept.as_bytes(), 0o600)?;
            match fs::remove_file(path.with_extension("lst-err")) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        Ok(any)
    }

    /// The paths they list.
    pub fn files(&self) -> Vec<String> {
        let lines = self.0.values().flat_map(|text| text.lines());
        let files: BTreeSet<String> = lines.filter_map(listed_path).collect();
        files.into_iter().collect()
    }

    /// Adds their lines of `left_out` to the listings that bisync has since
    /// written.
    pub fn append(&self, left_out: &LeftOut) -> io::Result<()> {
        if left_out.is_empty() {
            return Ok(());
        }
        for (path, text) in &self.0 {
            let mut now = fs::read_to_string(path)?;
            now.extend(
                text.split_inclusive('\n')
                    .filter(|line| lists(line, left_out)),
            );
            atomic::write(path, now.as_bytes(), 0o600)?;
        }
        Ok(())
    }
}

/// Whether `listing` lists anything.
fn has_entries(listing: &str) -> bool {
    listing.lines().any(|line| !line.starts_with('#'))
}

/// The path that `line` of a listing ends in, in quotes.
fn listed_path(line: &str) -> Option<String> {
    let (_, path) = line.split_once(" \"")?;
    serde_json::from_str(&format!("\"{path}")).ok()
}

/// Whether `line` of a listing is of one of `files`.
fn lists(line: &str, files: &LeftOut) -> bool {
    listed_path(line).is_some_and(|path| files.contains_key(&path))
}

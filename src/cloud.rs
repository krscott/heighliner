//! Cloud Folders: folders in cloud storage accounts that Nodes keep in sync
//! with local directories, apart from Items and Syncthing (ADR-0015).
//!
//! rclone moves the files, in a service of its own, since it alone needs
//! the internet; heighliner drives it through its API on a unix socket
//! ([`rclone`]) and decides when and how it syncs ([`run`]). Every Node that
//! declares a Cloud Folder syncs with the cloud by itself, so none depends
//! on another. rclone's name for a storage service is all a new one needs.

use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::hlc::Timestamp;
use crate::model::{AbsPath, InvalidValue};

mod listings;
pub mod login;
pub mod rclone;
pub mod run;

/// A Cloud Folder's name, unique among its Node's, which rclone's
/// configuration on that Node names its login by.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CloudName(String);

impl CloudName {
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidValue> {
        let name = name.into();
        let alphanumeric = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
        if name.len() > 64
            || !name.starts_with(alphanumeric)
            || !name.ends_with(alphanumeric)
            || !name.chars().all(|c| alphanumeric(c) || "-_".contains(c))
        {
            return Err(InvalidValue {
                what: "cloud folder name",
                value: name,
                reason: "use lowercase letters, digits, - and _, starting and ending with a letter or digit (64 characters at most)",
            });
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for CloudName {
    type Error = InvalidValue;

    fn try_from(name: String) -> Result<Self, InvalidValue> {
        Self::new(name)
    }
}

impl From<CloudName> for String {
    fn from(name: CloudName) -> Self {
        name.0
    }
}

impl std::str::FromStr for CloudName {
    type Err = InvalidValue;

    fn from_str(name: &str) -> Result<Self, InvalidValue> {
        Self::new(name)
    }
}

impl fmt::Display for CloudName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A storage service, by rclone's name for it, such as `drive` for Google
/// Drive or `dropbox`. rclone says whether it knows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Service(String);

impl Service {
    pub fn new(service: impl Into<String>) -> Result<Self, InvalidValue> {
        let service = service.into();
        let fits = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == ' ';
        if service.trim() != service || service.is_empty() || !service.chars().all(fits) {
            return Err(InvalidValue {
                what: "cloud service",
                value: service,
                reason: "give rclone's name for it, such as drive for Google Drive",
            });
        }
        Ok(Self(service))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn is_google_drive(&self) -> bool {
        self.0 == "drive"
    }

    /// The rclone options a login to it is made with.
    fn login_options(&self) -> &'static [(&'static str, &'static str)] {
        if self.is_google_drive() {
            // Google's own documents aren't files, and only copies of them
            // could be. A shortcut to a folder looks like that folder, so
            // deleting it locally would delete what it leads to.
            &[
                ("scope", "drive"),
                ("skip_gdocs", "true"),
                ("skip_shortcuts", "true"),
            ]
        } else {
            &[]
        }
    }
}

impl TryFrom<String> for Service {
    type Error = InvalidValue;

    fn try_from(service: String) -> Result<Self, InvalidValue> {
        Self::new(service)
    }
}

impl From<Service> for String {
    fn from(service: Service) -> Self {
        service.0
    }
}

impl fmt::Display for Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.as_str() {
            "drive" => "Google Drive",
            service => service,
        })
    }
}

/// How many minutes apart a Cloud Folder syncs unless it says otherwise.
pub const DEFAULT_EVERY_MINUTES: NonZeroU32 = NonZeroU32::new(5).expect("not 0");

/// The files holding an app's own ID and secret with a service, which some
/// services want logins made with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientFiles {
    pub id: AbsPath,
    pub secret: AbsPath,
}

/// A Cloud Folder as its Node declares it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudFolder {
    pub service: Service,
    /// The folder in the account, or all of it if empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub folder: String,
    /// The local directory.
    pub path: AbsPath,
    /// rclone filter patterns of what not to sync.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excludes: Vec<String>,
    pub every_minutes: NonZeroU32,
    #[serde(default)]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientFiles>,
}

impl CloudFolder {
    pub fn new(service: Service, path: AbsPath) -> Self {
        Self {
            service,
            folder: String::new(),
            path,
            excludes: Vec::new(),
            every_minutes: DEFAULT_EVERY_MINUTES,
            paused: false,
            client: None,
        }
    }

    /// Why it can't be synced as it stands, if it can't.
    pub fn check(&self) -> Result<(), String> {
        let folder = &self.folder;
        if !folder.is_empty()
            && (folder.contains(|c: char| c.is_control() || c == '"')
                || folder
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == ".."))
        {
            return Err(format!(
                "folder: {folder:?} isn't a folder in the account; write it as Documents/work, or leave it out for the whole account"
            ));
        }
        if let Some(exclude) = self
            .excludes
            .iter()
            .find(|exclude| exclude.trim().is_empty() || exclude.contains(char::is_control))
        {
            return Err(format!("excludes: {exclude:?} isn't a pattern"));
        }
        Ok(())
    }

    /// Where it is in the cloud, for people.
    pub fn place(&self) -> String {
        match self.folder.as_str() {
            "" => self.service.to_string(),
            folder => format!("{} ({folder})", self.service),
        }
    }
}

/// A Node's Cloud Folders, as its record holds them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeClouds {
    pub folders: BTreeMap<CloudName, CloudFolder>,
}

impl NodeClouds {
    /// Whether each is sound and has a directory of its own; if not, says
    /// which isn't.
    pub fn check(&self) -> Result<(), String> {
        let mut seen: Vec<(&CloudName, &AbsPath)> = Vec::new();
        for (name, cloud) in &self.folders {
            cloud
                .check()
                .map_err(|error| format!("clouds.{name}.{error}"))?;
            // bisync names files after all three, to which it adds a few
            // characters of its own.
            if name.as_str().len() + cloud.folder.len() + cloud.path.as_str().len() > 220 {
                return Err(format!(
                    "clouds.{name}: its name, folder and path are too long together; they may have 220 characters"
                ));
            }
            if let Some((other, _)) = seen.iter().find(|(_, path)| path.overlaps(&cloud.path)) {
                return Err(format!("clouds.{name}.path: overlaps clouds.{other}'s"));
            }
            seen.push((name, &cloud.path));
        }
        Ok(())
    }
}

/// What was wrong with a Cloud Folder's latest sync.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trouble {
    pub kind: TroubleKind,
    /// As a sentence, or rclone's words.
    pub message: String,
    /// When the first of the failures in a row was.
    pub since: Timestamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TroubleKind {
    /// Its Node isn't set up to sync Cloud Folders.
    Disabled,
    /// Nobody has logged in to the service on its Node, or the login no
    /// longer works.
    Login,
    /// Syncing would delete so much that it waits to be told to.
    Approval,
    /// Some files can't be synced. The rest are in sync.
    Files,
    /// Anything else, such as being offline.
    Failed,
}

/// How long a Cloud Folder that had synced may fail to before that is a
/// problem, since a Node is often offline for a while.
const FAILING_GRACE: Duration = Duration::from_secs(60 * 60);

/// How a Cloud Folder goes, as its Node last saw it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudState {
    /// When the sync now running started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub syncing_since: Option<Timestamp>,
    /// When both sides were last made the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trouble: Option<Trouble>,
    /// How many files there are that a sync kept beside the version that
    /// won, when both sides had changed one.
    #[serde(default)]
    pub conflicts: usize,
    /// Some of them, by their paths in the folder.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicting: Vec<String>,
    /// How many of the service's own documents aren't synced, if counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documents: Option<u64>,
    /// The directory on its Node keeping files that a sync replaced or
    /// deleted there, if there are any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub displaced: Option<String>,
}

impl CloudState {
    /// What needs the user, if anything, at `now`.
    pub fn problem(&self, now: Timestamp) -> Option<&Trouble> {
        self.trouble.as_ref().filter(|trouble| {
            !matches!(trouble.kind, TroubleKind::Failed | TroubleKind::Files)
                || self.synced_at.is_none()
                || now >= trouble.since.saturating_add(FAILING_GRACE)
        })
    }
}

/// What ends trouble with a Cloud Folder: a command to run on its Node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Remedy {
    /// What introduces the command.
    pub lead: &'static str,
    pub command: String,
}

/// What ends trouble of `kind` with `name`, if a command does.
pub fn remedy(kind: TroubleKind, name: &CloudName) -> Option<Remedy> {
    let (lead, command) = match kind {
        TroubleKind::Login => ("run", format!("heighliner cloud login {name}")),
        TroubleKind::Approval => (
            "if that's right, run",
            format!("heighliner cloud sync {name} --approve"),
        ),
        TroubleKind::Disabled | TroubleKind::Files | TroubleKind::Failed => return None,
    };
    Some(Remedy { lead, command })
}

/// What each of a Node's Cloud Folders does, by name.
pub type CloudStates = BTreeMap<CloudName, CloudState>;

#[cfg(test)]
mod tests;

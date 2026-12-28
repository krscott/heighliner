//! Apps: web applications on a Node that heighliner serves to the owner's
//! devices, each on a port of its own (ADR-0014), and the web links shown
//! with them in the UI's Apps menu.

use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroU16;
use std::ops::RangeInclusive;

use serde::{Deserialize, Serialize};

use crate::model::InvalidValue;

/// The ports Apps are served on. A tailnet policy and the firewall open
/// them once, for every App there will be.
pub const PORTS: RangeInclusive<u16> = 7200..=7299;

/// The port an App is served on, on its Node's Tailscale addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct AppPort(u16);

impl TryFrom<u16> for AppPort {
    type Error = InvalidValue;

    fn try_from(port: u16) -> Result<Self, InvalidValue> {
        if !PORTS.contains(&port) {
            return Err(InvalidValue {
                what: "app port",
                value: port.to_string(),
                reason: "must be from 7200 to 7299",
            });
        }
        Ok(Self(port))
    }
}

impl From<AppPort> for u16 {
    fn from(port: AppPort) -> Self {
        port.0
    }
}

impl fmt::Display for AppPort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// An App's name, which the Apps menu shows.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AppName(String);

impl AppName {
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidValue> {
        let name = name.into();
        if name.len() > 64
            || !name.starts_with(|c: char| c.is_ascii_alphanumeric())
            || name.ends_with(' ')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b" ._-".contains(&b))
        {
            return Err(InvalidValue {
                what: "app name",
                value: name,
                reason: "start with a letter or digit and use only letters, digits, spaces, ., _ and - (64 characters at most)",
            });
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for AppName {
    type Error = InvalidValue;

    fn try_from(name: String) -> Result<Self, InvalidValue> {
        Self::new(name)
    }
}

impl From<AppName> for String {
    fn from(name: AppName) -> Self {
        name.0
    }
}

impl fmt::Display for AppName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for AppName {
    type Err = InvalidValue;

    fn from_str(name: &str) -> Result<Self, InvalidValue> {
        Self::new(name)
    }
}

/// An App as its Node declares it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct App {
    /// Where the owner's devices open it.
    pub port: AppPort,
    /// Where it listens on its Node's localhost.
    pub local_port: NonZeroU16,
}

/// The absolute HTTP or HTTPS URL of a web link, as it was written.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LinkUrl(String);

impl LinkUrl {
    pub fn new(url: impl Into<String>) -> Result<Self, InvalidValue> {
        // Keep the original URL because HTTP request URIs drop fragments.
        let url = url.into();
        if !url.parse::<axum::http::Uri>().is_ok_and(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https"))
                && uri.host().is_some_and(|host| !host.is_empty())
        }) {
            return Err(InvalidValue {
                what: "link",
                value: url,
                reason: "expected an absolute HTTP or HTTPS URL",
            });
        }
        Ok(Self(url))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for LinkUrl {
    type Error = InvalidValue;

    fn try_from(url: String) -> Result<Self, InvalidValue> {
        Self::new(url)
    }
}

impl From<LinkUrl> for String {
    fn from(url: LinkUrl) -> Self {
        url.0
    }
}

/// What a Node puts in the Apps menu.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeMenu {
    #[serde(default)]
    pub apps: BTreeMap<AppName, App>,
    /// Web links, each by its label.
    #[serde(default)]
    pub links: BTreeMap<String, LinkUrl>,
}

impl NodeMenu {
    pub fn is_empty(&self) -> bool {
        self.apps.is_empty() && self.links.is_empty()
    }

    /// Whether each App has a port of its own; if not, says which don't.
    pub fn check(&self) -> Result<(), String> {
        let mut taken = BTreeMap::new();
        for (name, app) in &self.apps {
            if let Some(other) = taken.insert(app.port, name) {
                return Err(format!(
                    "apps.{name}.port: {} is already apps.{other}'s",
                    app.port
                ));
            }
        }
        Ok(())
    }

    /// The port for a new App named `name`, if one is free. It follows
    /// from the name, so an App added again usually keeps its address, and
    /// one that is removed rarely leaves its address, and what browsers
    /// stored for it, to another.
    pub fn free_port(&self, name: &AppName) -> Option<AppPort> {
        let hash = openssl::sha::sha256(name.as_str().as_bytes());
        let count = PORTS.len();
        let first = usize::from(u16::from_be_bytes([hash[0], hash[1]])) % count;
        PORTS
            .skip(first)
            .chain(PORTS.take(first))
            .map(AppPort)
            .find(|port| self.apps.values().all(|app| app.port != *port))
    }
}

/// Whether an App can be opened, as its Node last saw it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum AppState {
    Running,
    /// Nothing listens on its local port.
    NotRunning,
    /// Its Node can't serve it.
    Error {
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(name: &str) -> AppName {
        AppName::new(name).unwrap()
    }

    fn app(port: AppPort) -> App {
        App {
            port,
            local_port: NonZeroU16::MIN,
        }
    }

    #[test]
    fn names_are_short_and_plain() {
        for valid in ["manikin", "ComfyUI", "Pose capture", "a.b_c-1", "7"] {
            assert!(AppName::new(valid).is_ok(), "{valid}");
        }
        let long = "a".repeat(65);
        for invalid in ["", " a", "a ", "-a", "a/b", "a\nb", "é", "<b>", &long] {
            assert!(AppName::new(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn a_port_follows_from_the_name_until_it_is_taken() {
        let mut menu = NodeMenu::default();
        let first = menu.free_port(&name("manikin")).unwrap();
        assert_eq!(menu.free_port(&name("manikin")), Some(first));
        assert_ne!(menu.free_port(&name("steersman")), Some(first));
        // Every port is given out once.
        for i in 0..PORTS.len() {
            let port = menu.free_port(&name("manikin")).unwrap();
            menu.apps.insert(name(&format!("app{i}")), app(port));
            menu.check().unwrap();
        }
        assert_eq!(menu.free_port(&name("manikin")), None);
    }

    #[test]
    fn apps_cant_share_a_port() {
        let port = AppPort::try_from(7200).unwrap();
        let menu = NodeMenu {
            apps: BTreeMap::from([(name("a"), app(port)), (name("b"), app(port))]),
            ..NodeMenu::default()
        };
        assert_eq!(
            menu.check().unwrap_err(),
            "apps.b.port: 7200 is already apps.a's"
        );
        assert!(AppPort::try_from(7199).is_err());
        assert!(AppPort::try_from(7300).is_err());
    }
}

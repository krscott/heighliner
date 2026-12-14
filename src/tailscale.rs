//! A small client for the Tailscale local API, which `tailscaled` serves on a
//! unix socket.
//!
//! The local API is not an officially stable interface, so this module keeps
//! to two read-only endpoints (`status` and `whois`) and to the fields
//! heighliner needs; everything else in their responses is ignored.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use hyper::StatusCode;
use hyper::body::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::net::UnixStream;

use crate::http::{self, BoxError};
use crate::model::NodeId;

/// Where `tailscaled` listens on Linux.
pub const DEFAULT_SOCKET: &str = "/var/run/tailscale/tailscaled.sock";

/// How long a local API call may take.
const TIMEOUT: Duration = Duration::from_secs(5);

/// A Tailscale user ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UserId(i64);

impl UserId {
    #[cfg(test)]
    pub(crate) const fn new(id: i64) -> Self {
        Self(id)
    }
}

/// The user who owns this device. Only their untagged devices can be Nodes
/// (ADR-0003): tagging a device moves its ownership to Tailscale's shared
/// tagged-devices user.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Owner(UserId);

impl Owner {
    /// Whether a device of `user`, with or without tags, is the owner's.
    pub fn owns(&self, user: UserId, tagged: bool) -> bool {
        !tagged && user == self.0
    }
}

/// A device on the tailnet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Device {
    pub id: NodeId,
    /// The machine name: the first label of its MagicDNS name.
    pub name: String,
    /// Its MagicDNS name, without the trailing dot; empty if it has none.
    pub dns_name: String,
    pub user: UserId,
    pub tagged: bool,
    pub ips: Vec<IpAddr>,
    /// Whether Tailscale reports it online, if known.
    pub online: Option<bool>,
    /// Whether it keeps the tailnet's network map on disk, so that after a
    /// restart it can reach the other devices before the control server
    /// answers.
    pub caches_network_maps: bool,
}

/// This device, which is owned by a user, and the others on its tailnet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tailnet {
    me: Device,
    owner: Owner,
    others: Vec<Device>,
    complete: bool,
}

impl Tailnet {
    /// Fails if this device is tagged, since it then has no owner.
    pub fn new(me: Device, others: Vec<Device>) -> Result<Self, Error> {
        if me.tagged {
            return Err(Error::Tagged);
        }
        Ok(Self {
            owner: Owner(me.user),
            me,
            others,
            complete: true,
        })
    }

    pub fn me(&self) -> &Device {
        &self.me
    }

    pub fn owner(&self) -> Owner {
        self.owner
    }

    /// A partial peer list can establish presence, never absence.
    pub fn has_departed(&self, node: &NodeId) -> bool {
        self.complete
            && *node != self.me.id
            && !self.owned_devices().any(|device| device.id == *node)
    }

    pub fn others(&self) -> &[Device] {
        &self.others
    }

    /// The other devices the owner owns, which are the ones that can be
    /// Nodes.
    pub fn owned_devices(&self) -> impl Iterator<Item = &Device> {
        self.others
            .iter()
            .filter(|device| self.owner.owns(device.user, device.tagged))
    }
}

/// Who is on the other end of a tailnet connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub node: NodeId,
    /// The machine name, as in [`Device::name`].
    pub name: String,
    pub user: UserId,
    pub tagged: bool,
}

/// The parts of the local API heighliner uses. [`Client`] talks to
/// `tailscaled`; tests use a fake.
pub trait LocalApi: Send + Sync + 'static {
    /// Fails with [`Error::Tagged`] if this device is tagged.
    fn status(&self) -> impl Future<Output = Result<Tailnet, Error>> + Send;

    /// This device alone, which is cheaper to ask for than the whole
    /// tailnet.
    fn this_device(&self) -> impl Future<Output = Result<Device, Error>> + Send;

    /// Identifies the device a TCP connection from `addr` comes from, or
    /// `None` if `addr` isn't on the tailnet.
    fn whois(
        &self,
        addr: SocketAddr,
    ) -> impl Future<Output = Result<Option<Identity>, Error>> + Send;
}

/// Why a local API call failed.
#[derive(Debug)]
pub enum Error {
    Connect {
        socket: PathBuf,
        source: io::Error,
    },
    Http {
        path: String,
        source: BoxError,
    },
    Timeout {
        path: String,
    },
    Status {
        path: String,
        status: StatusCode,
        body: String,
    },
    Decode {
        path: String,
        source: serde_json::Error,
    },
    /// `tailscaled` is up but not connected to the tailnet, for example
    /// because it needs a login.
    NotConnected {
        state: String,
    },
    /// This device is tagged, so it isn't owned by a user.
    Tagged,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect { socket, source } => {
                let hint = if source.kind() == io::ErrorKind::PermissionDenied {
                    "check that this user may use it"
                } else {
                    "is tailscaled running?"
                };
                write!(
                    f,
                    "can't connect to tailscaled at {}: {source}; {hint}",
                    socket.display()
                )
            }
            Self::Http { path, source } => write!(f, "tailscaled request {path} failed: {source}"),
            Self::Timeout { path } => write!(
                f,
                "tailscaled didn't answer {path} within {}s",
                TIMEOUT.as_secs()
            ),
            Self::Status { path, status, body } => {
                write!(f, "tailscaled answered {path} with {status}: {}", body.trim())
            }
            Self::Decode { path, source } => {
                write!(f, "can't read tailscaled's answer to {path}: {source}")
            }
            Self::NotConnected { state } => write!(
                f,
                "tailscale is not connected (state {state}); run `tailscale up`"
            ),
            Self::Tagged => f.write_str(
                "this device is tagged, but heighliner only runs on devices owned by a user; remove its tags",
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connect { source, .. } => Some(source),
            Self::Http { source, .. } => Some(source.as_ref()),
            Self::Decode { source, .. } => Some(source),
            Self::Timeout { .. }
            | Self::Status { .. }
            | Self::NotConnected { .. }
            | Self::Tagged => None,
        }
    }
}

/// A client for the local API on a unix socket.
#[derive(Clone, Debug)]
pub struct Client {
    socket: PathBuf,
}

impl Client {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    /// Sends a GET and returns the status and body.
    async fn get(&self, path: &str) -> Result<(StatusCode, Bytes), Error> {
        let request = async {
            let stream =
                UnixStream::connect(&self.socket)
                    .await
                    .map_err(|source| Error::Connect {
                        socket: self.socket.clone(),
                        source,
                    })?;
            // tailscaled refuses local API requests with any other host.
            http::get(stream, "local-tailscaled.sock", path)
                .await
                .map_err(|source| Error::Http {
                    path: path.to_owned(),
                    source,
                })
        };
        tokio::time::timeout(TIMEOUT, request)
            .await
            .map_err(|_| Error::Timeout {
                path: path.to_owned(),
            })?
    }
}

/// Decodes a successful JSON answer to `path`.
fn decode<T: DeserializeOwned>(path: &str, status: StatusCode, body: &[u8]) -> Result<T, Error> {
    if !status.is_success() {
        return Err(Error::Status {
            path: path.to_owned(),
            status,
            body: String::from_utf8_lossy(body).into_owned(),
        });
    }
    serde_json::from_slice(body).map_err(|source| Error::Decode {
        path: path.to_owned(),
        source,
    })
}

impl Client {
    async fn get_status(&self, path: &str) -> Result<StatusResponse, Error> {
        let (status, body) = self.get(path).await?;
        decode(path, status, &body)
    }
}

impl LocalApi for Client {
    async fn status(&self) -> Result<Tailnet, Error> {
        const PATH: &str = "/localapi/v0/status";
        self.get_status(PATH).await?.into_tailnet(PATH)
    }

    async fn this_device(&self) -> Result<Device, Error> {
        const PATH: &str = "/localapi/v0/status?peers=false";
        self.get_status(PATH).await?.take_me(PATH)
    }

    async fn whois(&self, addr: SocketAddr) -> Result<Option<Identity>, Error> {
        let path = format!(
            "/localapi/v0/whois?addr={}&proto=tcp",
            http::percent_encode(&addr.to_string())
        );
        let (status, body) = self.get(&path).await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let whois: WhoIsResponse = decode(&path, status, &body)?;
        Ok(Some(whois.into_identity()))
    }
}

/// The machine name in a MagicDNS name such as `laptop.tailnet.ts.net.`.
fn machine_name(dns_name: &str) -> String {
    dns_name.split('.').next().unwrap_or_default().to_owned()
}

fn is_tagged(tags: Option<Vec<String>>) -> bool {
    tags.is_some_and(|tags| !tags.is_empty())
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StatusResponse {
    backend_state: String,
    /// Decoded only when connected: without a network map, tailscaled
    /// fills it with zero values.
    #[serde(rename = "Self", default)]
    me: serde_json::Value,
    /// Keyed by node key. Each is decoded on its own, since tailscaled can
    /// list a device it knows only partly, without a stable ID.
    /// Require the field, even though an empty peer map can be null.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    peer: Option<BTreeMap<String, serde_json::Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PeerStatus {
    /// The stable node ID.
    #[serde(rename = "ID")]
    id: NodeId,
    #[serde(rename = "DNSName", default)]
    dns_name: String,
    #[serde(rename = "UserID")]
    user_id: UserId,
    tags: Option<Vec<String>>,
    #[serde(rename = "TailscaleIPs")]
    tailscale_ips: Option<Vec<IpAddr>>,
    /// Whether the device is connected to Tailscale's control plane.
    /// A missing or null `Online` means unknown. Only `Some(false)` means offline.
    online: Option<bool>,
    /// Its node attributes, with their values.
    cap_map: Option<BTreeMap<String, serde_json::Value>>,
}

impl PeerStatus {
    fn into_device(self) -> Device {
        Device {
            name: machine_name(&self.dns_name),
            dns_name: self.dns_name.trim_end_matches('.').to_owned(),
            id: self.id,
            user: self.user_id,
            tagged: is_tagged(self.tags),
            ips: self.tailscale_ips.unwrap_or_default(),
            online: self.online,
            caches_network_maps: self.cap_map.is_some_and(|attributes| {
                attributes.contains_key("cache-network-maps")
                    && !attributes.contains_key("disable-cache-network-maps")
            }),
        }
    }
}

impl StatusResponse {
    /// This device, if tailscaled is connected.
    fn take_me(&mut self, path: &str) -> Result<Device, Error> {
        if self.backend_state != "Running" {
            return Err(Error::NotConnected {
                state: self.backend_state.clone(),
            });
        }
        let me: PeerStatus =
            serde_json::from_value(self.me.take()).map_err(|source| Error::Decode {
                path: path.to_owned(),
                source,
            })?;
        Ok(me.into_device())
    }

    fn into_tailnet(mut self, path: &str) -> Result<Tailnet, Error> {
        let me = self.take_me(path)?;
        let mut complete = true;
        let others = self
            .peer
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(node_key, peer)| {
                // Known only from WireGuard, not yet from the network map.
                if peer.get("ID").and_then(serde_json::Value::as_str) == Some("") {
                    return None;
                }
                match serde_json::from_value::<PeerStatus>(peer) {
                    Ok(peer) => Some(peer.into_device()),
                    Err(error) => {
                        complete = false;
                        tracing::warn!(%node_key, %error, "skipping a tailnet device tailscaled describes unexpectedly");
                        None
                    }
                }
            })
            .collect();
        let mut tailnet = Tailnet::new(me, others)?;
        tailnet.complete = complete;
        Ok(tailnet)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WhoIsResponse {
    node: WhoIsNode,
    user_profile: WhoIsUser,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WhoIsNode {
    #[serde(rename = "StableID")]
    stable_id: NodeId,
    /// The MagicDNS name.
    #[serde(default)]
    name: String,
    tags: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct WhoIsUser {
    #[serde(rename = "ID")]
    id: UserId,
}

impl WhoIsResponse {
    fn into_identity(self) -> Identity {
        Identity {
            name: machine_name(&self.node.name),
            node: self.node.stable_id,
            user: self.user_profile.id,
            tagged: is_tagged(self.node.tags),
        }
    }
}

#[cfg(test)]
pub(crate) mod fake;
#[cfg(test)]
mod tests;

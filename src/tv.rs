//! TVs: smart TVs on a Node's LAN, declared in its config file, which the
//! daemon controls for the UI and the CLI (ADR-0009). Only LG webOS TVs are
//! supported, through [`webos`].
//!
//! The daemon holds one connection to a TV while it is in use: while a TV
//! page is open, and for [`IDLE`] after its last command. Using a TV with no
//! saved key pairs with it, which has the TV show a prompt to accept. The
//! state directory holds its key, MAC addresses for wake, the last known
//! apps and inputs, and the order apps were launched in.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use self::webos::{Client, Transport};

pub mod webos;

/// How long a connection stays open after its last use with no page open.
const IDLE: Duration = Duration::from_secs(60);

/// How long to wait before connecting again while a page is open, after
/// the TV couldn't be reached.
const RETRY: Duration = Duration::from_secs(2);

/// How often a connection in use asks whether the TV is still on, so that
/// one that went into standby, or stopped answering without closing the
/// connection, as when it loses power, is noticed.
const CHECK_EVERY: Duration = Duration::from_secs(5);

/// How long a TV may take to come on and answer after being woken.
const WAKE_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) const WAKE_HELP: &str =
    "Check the TV’s network connection and enable “TV On With Mobile” or “Mobile TV On”.";

/// Why a TV that answers counts as off.
const IN_STANDBY: &str = "it's in standby";

/// The most text one request may type.
pub const MAX_TEXT: usize = 1000;

/// The file in the state directory holding each TV's key, MAC
/// addresses and menus.
const PAIRINGS_FILE: &str = "tvs.json";

/// A TV's name: its key in its Node's config file.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TvName(String);

impl TvName {
    pub fn new(name: impl Into<String>) -> Result<Self, String> {
        let name = name.into();
        let fits = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "-_.".contains(c);
        match name.chars().next() {
            Some(first) if first.is_ascii_alphanumeric() && name.chars().all(fits) => {
                Ok(Self(name))
            }
            _ => Err(format!(
                "{name:?} isn't a TV name: use lowercase letters, digits, -, _ and ., starting with a letter or digit"
            )),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for TvName {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::new(name)
    }
}

impl From<TvName> for String {
    fn from(name: TvName) -> Self {
        name.0
    }
}

impl fmt::Display for TvName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A TV as its Node's config file declares it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tv {
    /// Its address on the Node's LAN, which should be reserved for it:
    /// pairing is tied to it. IPv4, as Wake-on-LAN's broadcast is.
    pub address: Ipv4Addr,
}

/// A network interface's MAC address, written as six hex bytes separated
/// by colons or dashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Mac([u8; 6]);

impl std::str::FromStr for Mac {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = || format!("{text:?} isn't a MAC address");
        let mut bytes = [0; 6];
        let mut parts = text.split([':', '-']);
        for byte in &mut bytes {
            let part = parts
                .next()
                .filter(|part| part.len() == 2)
                .ok_or_else(invalid)?;
            *byte = u8::from_str_radix(part, 16).map_err(|_| invalid())?;
        }
        match parts.next() {
            None => Ok(Self(bytes)),
            Some(_) => Err(invalid()),
        }
    }
}

impl TryFrom<String> for Mac {
    type Error = String;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<Mac> for String {
    fn from(mac: Mac) -> Self {
        mac.to_string()
    }
}

impl fmt::Display for Mac {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c, d, e, g] = self.0;
        write!(f, "{a:02x}:{b:02x}:{c:02x}:{d:02x}:{e:02x}:{g:02x}")
    }
}

/// A button on the TV's remote.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Button {
    Up,
    Down,
    Left,
    Right,
    Ok,
    Back,
    Home,
    /// The TV's settings.
    Menu,
    VolumeUp,
    VolumeDown,
    Mute,
    Play,
    Pause,
    Rewind,
    FastForward,
}

impl Button {
    /// What webOS calls it.
    fn webos(self) -> &'static str {
        match self {
            Self::Up => "UP",
            Self::Down => "DOWN",
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
            Self::Ok => "ENTER",
            Self::Back => "BACK",
            Self::Home => "HOME",
            Self::Menu => "MENU",
            Self::VolumeUp => "VOLUMEUP",
            Self::VolumeDown => "VOLUMEDOWN",
            Self::Mute => "MUTE",
            Self::Play => "PLAY",
            Self::Pause => "PAUSE",
            Self::Rewind => "REWIND",
            Self::FastForward => "FASTFORWARD",
        }
    }
}

/// One of a TV's inputs, such as an HDMI port.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Input {
    /// What switching to it names it by.
    pub id: String,
    pub label: String,
    /// Whether something is plugged in, unknown for saved inputs.
    pub connected: Option<bool>,
}

/// An app the TV offers in its launcher.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct App {
    pub id: String,
    pub title: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Menus {
    inputs: Option<Vec<Input>>,
    apps: Option<Vec<App>>,
    #[serde(default)]
    recent: Vec<String>,
}

impl Menus {
    fn saved_inputs(&self) -> Option<Vec<Input>> {
        let mut inputs = self.inputs.clone()?;
        for input in &mut inputs {
            input.connected = None;
        }
        Some(inputs)
    }

    fn set_apps(&mut self, mut apps: Vec<App>) {
        self.recent
            .retain(|id| apps.iter().any(|app| &app.id == id));
        apps.sort_by_cached_key(|app| {
            (
                self.recent
                    .iter()
                    .position(|id| id == &app.id)
                    .unwrap_or(usize::MAX),
                app.title.to_lowercase(),
            )
        });
        self.apps = Some(apps);
    }

    fn launched(&mut self, id: String) {
        if let Some(apps) = &mut self.apps
            && let Some(index) = apps.iter().position(|app| app.id == id)
        {
            apps[..=index].rotate_right(1);
        }
        // The CLI can launch by ID before discovery succeeds.
        self.recent.retain(|other| other != &id);
        self.recent.insert(0, id);
    }
}

/// What to do with a TV.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "kebab-case")]
pub enum Action {
    /// Wake it with Wake-on-LAN, and wait for it to answer.
    On,
    Off,
    /// Press these buttons, in order.
    Press {
        buttons: Vec<Button>,
    },
    /// Wake if needed and launch an app by ID.
    App {
        id: String,
    },
    /// Wake if needed and switch to the input with this ID.
    Input {
        id: String,
    },
    /// Edit the text field its system keyboard is open for: delete
    /// `delete` characters before the cursor, type `text`, then press
    /// Enter if `enter`.
    Text {
        #[serde(default)]
        delete: u32,
        #[serde(default)]
        text: String,
        #[serde(default)]
        enter: bool,
    },
}

/// How a TV's connection stands, as its page shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum TvState {
    /// Wake-on-LAN was sent and the remote is waiting for the TV.
    Waking,
    Connecting,
    /// It shows its pairing prompt, waiting for someone to accept it.
    Pairing,
    /// It is on and connected.
    On {
        inputs: Vec<Input>,
        apps: Vec<App>,
    },
    /// TCP connected but the secure session failed.
    TlsFailed {
        why: String,
    },
    /// It can't be reached, which usually means it's off.
    Off {
        why: String,
        inputs: Vec<Input>,
        apps: Vec<App>,
    },
}

/// Why something couldn't be done with a TV.
#[derive(Debug)]
pub enum Error {
    /// The TV was removed or reassigned while waiting for it.
    Changed,
    /// It couldn't be reached.
    Unreachable(String),
    Pairing(String),
    Tls(String),
    /// It refused or failed a request.
    Failed(webos::Error),
    /// Turning it on needs its MAC address, which isn't known yet, and it
    /// couldn't be learned from it, for the reason given.
    NoMac(String),
    /// The Wake-on-LAN packet couldn't be sent.
    Wake(String),
    /// It was woken, but didn't answer in time.
    DidNotWake(String),
    /// The text is longer than [`MAX_TEXT`].
    TooLong,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Changed => {
                f.write_str("the TV declaration changed; check the selected TV and try again")
            }
            Self::Unreachable(why) => write!(f, "the TV is off or can't be reached: {why}"),
            Self::Pairing(why) | Self::Tls(why) => f.write_str(why),
            Self::Failed(error) => error.fmt(f),
            Self::NoMac(why) => write!(
                f,
                "can't turn the TV on: its MAC address isn't known yet, and heighliner couldn't learn it from the TV: {why}"
            ),
            Self::Wake(why) => write!(f, "can't send the Wake-on-LAN packet: {why}"),
            Self::DidNotWake(why) => write!(
                f,
                "the TV didn't respond within a minute: {why}. {WAKE_HELP}"
            ),
            Self::TooLong => write!(f, "can't type more than {MAX_TEXT} characters at once"),
        }
    }
}

impl std::error::Error for Error {}

/// Why talking to the TV at `ip` failed, saying what to do when the
/// daemon's sandbox stopped it.
fn describe(ip: Ipv4Addr, error: &webos::Error) -> String {
    match error.io() {
        Some(io) if io.kind() == io::ErrorKind::PermissionDenied => sandboxed(ip),
        _ => error.to_string(),
    }
}

fn sandboxed(ip: Ipv4Addr) -> String {
    format!(
        "this Node's sandbox doesn't let heighliner reach {ip}; add its network to services.heighliner.tvNetworks"
    )
}

/// What the daemon keeps of a TV it paired with.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Pairing {
    /// Older records have only the TV name. Bind them on first use.
    #[serde(default)]
    address: Option<Ipv4Addr>,
    /// The key the TV last gave, which lets anything holding it control
    /// the TV.
    #[serde(default)]
    key: Option<String>,
    /// Its network interfaces' MAC addresses.
    #[serde(default)]
    macs: Vec<Mac>,
    #[serde(default, deserialize_with = "read_menus")]
    menus: Menus,
}

// A damaged cache should never cost the TV its pairing key.
fn read_menus<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Menus, D::Error> {
    Ok(serde_json::from_value(serde_json::Value::deserialize(d)?).unwrap_or_default())
}

/// Each TV's [`Pairing`], in a file only the daemon reads.
struct Pairings {
    path: PathBuf,
    known: Mutex<Known>,
}

struct Known {
    pairings: BTreeMap<TvName, Pairing>,
    /// Whether `pairings` differ from the file, after a write failed.
    unsaved: bool,
}

impl Pairings {
    fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(PAIRINGS_FILE);
        let saved = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(path = %path.display(), %error, "can't read the TVs' keys; each TV asks to pair again");
                BTreeMap::new()
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "can't read the TVs' keys; each TV asks to pair again");
                BTreeMap::new()
            }
        };
        Self {
            path,
            known: Mutex::new(Known {
                pairings: saved,
                unsaved: false,
            }),
        }
    }

    fn get(&self, tv: &TvName, ip: Ipv4Addr) -> Pairing {
        self.known
            .lock()
            .unwrap()
            .pairings
            .get(tv)
            .filter(|p| p.address.is_none_or(|address| address == ip))
            .cloned()
            .unwrap_or_default()
    }

    /// Changes what is kept of `tv` with `change`, saving it if that
    /// changed it or an earlier save failed.
    fn update(&self, tv: &TvName, change: impl FnOnce(&mut Pairing)) {
        let mut known = self.known.lock().unwrap();
        let pairing = known.pairings.entry(tv.clone()).or_default();
        let before = pairing.clone();
        change(pairing);
        if *pairing == before && !known.unsaved {
            return;
        }
        let bytes = serde_json::to_vec_pretty(&known.pairings).expect("pairings serialize");
        known.unsaved = match crate::atomic::write(&self.path, &bytes, 0o600) {
            Ok(()) => false,
            Err(error) => {
                tracing::warn!(path = %self.path.display(), %error, "can't save the TVs' keys");
                true
            }
        };
    }
}

/// The TVs this Node controls, each with the connection it holds while the
/// TV is in use.
pub struct Tvs {
    transport: Transport,
    pairings: Arc<Pairings>,
    sessions: Mutex<HashMap<TvName, Arc<Session>>>,
}

impl Tvs {
    /// TVs reached as they serve SSAP, their keys kept in `state_dir`.
    pub fn open(state_dir: &Path) -> Self {
        Self::with_transport(state_dir, Transport::tls())
    }

    fn with_transport(state_dir: &Path, transport: Transport) -> Self {
        Self {
            transport,
            pairings: Arc::new(Pairings::open(state_dir)),
            sessions: Mutex::default(),
        }
    }

    /// TVs reached over plain websockets on `port`, as a test's fake TV
    /// serves them.
    #[cfg(test)]
    pub(crate) fn plain(state_dir: &Path, port: u16) -> Self {
        Self::with_transport(state_dir, Transport::plain(port))
    }

    /// The session of the TV `name`, declared as `tv`; a new one if its
    /// address changed.
    fn session(&self, name: &TvName, tv: &Tv) -> Arc<Session> {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(session) = sessions.get(name) {
            if session.ip == tv.address {
                return session.clone();
            }
            session.replaced.store(true, Ordering::SeqCst);
        }
        self.pairings.update(name, |p| {
            if p.address.is_none() && p.key.is_some() {
                p.address = Some(tv.address);
            }
        });
        let session = Arc::new(Session {
            replaced: AtomicBool::new(false),
            name: name.clone(),
            ip: tv.address,
            transport: self.transport.clone(),
            pairings: self.pairings.clone(),
            state: watch::Sender::new(Connection {
                link: Link::Idle,
                menus: self.pairings.get(name, tv.address).menus,
                wakes: 0,
            }),
            holders: AtomicUsize::new(0),
            last_used: Mutex::new(Instant::now()),
            running: AtomicBool::new(false),
            retry_now: Notify::new(),
        });
        sessions.insert(name.clone(), session.clone());
        session
    }

    /// Keeps a connection to the TV open until the returned watcher is
    /// dropped, as a page does, and tells it how the connection stands.
    pub fn watch(&self, name: &TvName, tv: &Tv) -> Watcher {
        let session = self.session(name, tv);
        let hold = Hold::new(&session);
        session.start();
        let states = session.state.subscribe();
        let last = states.borrow().state();
        Watcher {
            states,
            last,
            _hold: hold,
        }
    }

    /// The connection to the TV, once ready.
    async fn ready(&self, name: &TvName, tv: &Tv) -> Result<(Hold, Arc<Client>), Error> {
        let session = self.session(name, tv);
        let hold = Hold::new(&session);
        let client = session.client().await?;
        Ok((hold, client))
    }

    /// Carries out `action` on the TV.
    pub async fn act(&self, name: &TvName, tv: &Tv, action: Action) -> Result<(), Error> {
        self.act_if_declared(name, tv, action, || true).await
    }

    /// Recheck the destination after waiting for a selection's TV to wake.
    pub(crate) async fn act_if_declared(
        &self,
        name: &TvName,
        tv: &Tv,
        action: Action,
        declared: impl Fn() -> bool,
    ) -> Result<(), Error> {
        match action {
            Action::On => self.turn_on(name, tv).await,
            Action::Off => {
                let (_hold, client) = self.ready(name, tv).await?;
                client.turn_off().await.map_err(Error::Failed)
            }
            Action::Press { buttons } => {
                let (_hold, client) = self.ready(name, tv).await?;
                for button in buttons {
                    client.press(button.webos()).await.map_err(Error::Failed)?;
                }
                Ok(())
            }
            Action::App { id } => {
                let (hold, client) = self.for_selection(name, tv, declared).await?;
                client.launch(&id).await.map_err(Error::Failed)?;
                hold.0.update_menus(|menus| menus.launched(id));
                Ok(())
            }
            Action::Input { id } => {
                let (_hold, client) = self.for_selection(name, tv, declared).await?;
                client.switch_input(&id).await.map_err(Error::Failed)
            }
            Action::Text {
                delete,
                text,
                enter,
            } => {
                if text.chars().count() > MAX_TEXT {
                    return Err(Error::TooLong);
                }
                let (_hold, client) = self.ready(name, tv).await?;
                if delete > 0 {
                    client
                        .delete_characters(delete)
                        .await
                        .map_err(Error::Failed)?;
                }
                if !text.is_empty() {
                    client.insert_text(&text).await.map_err(Error::Failed)?;
                }
                if enter {
                    client.send_enter().await.map_err(Error::Failed)?;
                }
                Ok(())
            }
        }
    }

    async fn for_selection(
        &self,
        name: &TvName,
        tv: &Tv,
        declared: impl Fn() -> bool,
    ) -> Result<(Hold, Arc<Client>), Error> {
        // A TV can enter standby without closing the socket between power checks.
        let why = match self.ready(name, tv).await {
            Ok((hold, client)) => {
                if client.in_standby().await {
                    client.close(IN_STANDBY);
                }
                if !client.is_closed() {
                    return declared().then_some((hold, client)).ok_or(Error::Changed);
                }
                client.closed().await
            }
            Err(Error::Unreachable(why)) => why,
            Err(error) => return Err(error),
        };
        if !declared() {
            return Err(Error::Changed);
        }
        if self.pairings.get(name, tv.address).macs.is_empty() {
            return Err(Error::NoMac(why));
        }
        self.turn_on(name, tv).await?;
        if !declared() {
            return Err(Error::Changed);
        }
        let ready = self.ready(name, tv).await?;
        declared().then_some(ready).ok_or(Error::Changed)
    }

    /// A TV can disappear during the query. Preserve explicit refusals.
    fn saved_menu<T>(
        &self,
        name: &TvName,
        tv: &Tv,
        error: Error,
        menu: impl FnOnce(Menus) -> Option<T>,
    ) -> Result<T, Error> {
        match error {
            Error::Unreachable(_)
            | Error::Failed(
                webos::Error::Closed(_) | webos::Error::Timeout(_) | webos::Error::Websocket(_),
            ) => menu(self.pairings.get(name, tv.address).menus).ok_or(error),
            _ => Err(error),
        }
    }

    pub async fn inputs(&self, name: &TvName, tv: &Tv) -> Result<Vec<Input>, Error> {
        let live = async {
            let (hold, client) = self.ready(name, tv).await?;
            let inputs = client.inputs().await.map_err(Error::Failed)?;
            hold.0.update_menus(|m| m.inputs = Some(inputs.clone()));
            Ok(inputs)
        };
        live.await
            .or_else(|error| self.saved_menu(name, tv, error, |m| m.saved_inputs()))
    }

    pub async fn apps(&self, name: &TvName, tv: &Tv) -> Result<Vec<App>, Error> {
        let live = async {
            let (hold, client) = self.ready(name, tv).await?;
            let apps = client.apps().await.map_err(Error::Failed)?;
            hold.0.update_menus(|m| m.set_apps(apps));
            Ok(hold.0.state.borrow().menus.apps.clone().unwrap_or_default())
        };
        live.await
            .or_else(|error| self.saved_menu(name, tv, error, |m| m.apps))
    }

    /// Wakes the TV with Wake-on-LAN, then waits for it to answer. With its
    /// MAC addresses not known yet, it first reaches the TV, on or in
    /// standby, to learn them.
    async fn turn_on(&self, name: &TvName, tv: &Tv) -> Result<(), Error> {
        let session = self.session(name, tv);
        let mut macs = self.pairings.get(name, tv.address).macs;
        if macs.is_empty() {
            // Reaching it, on or in standby, learns them.
            let _hold = Hold::new(&session);
            let reached = session.client().await;
            macs = self.pairings.get(name, tv.address).macs;
            match reached {
                Ok(_) => return Ok(()),
                Err(Error::Unreachable(why)) if macs.is_empty() => return Err(Error::NoMac(why)),
                Err(error) if macs.is_empty() => return Err(error),
                Err(_) => {}
            }
        }
        wake(tv.address, &macs).map_err(|error| {
            Error::Wake(if error.kind() == io::ErrorKind::PermissionDenied {
                sandboxed(tv.address)
            } else {
                error.to_string()
            })
        })?;
        // The packet is on its way even if the requesting page now closes.
        session.wait_for_wake(WAKE_TIMEOUT).await
    }
}

/// Sends Wake-on-LAN packets for each of `macs` to the broadcast address,
/// from the address this Node reaches `ip` from, so they leave on the
/// TV's LAN.
fn wake(ip: Ipv4Addr, macs: &[Mac]) -> io::Result<()> {
    let local = {
        let probe = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
        probe.connect((ip, 9))?;
        probe.local_addr()?.ip()
    };
    let socket = UdpSocket::bind(SocketAddr::new(local, 0))?;
    socket.set_broadcast(true)?;
    for mac in macs {
        socket.send_to(&magic_packet(mac), (Ipv4Addr::BROADCAST, 9))?;
    }
    Ok(())
}

/// The Wake-on-LAN packet for `mac`: six 0xff bytes, then the address 16
/// times.
fn magic_packet(mac: &Mac) -> Vec<u8> {
    let mut packet = vec![0xff; 6];
    for _ in 0..16 {
        packet.extend_from_slice(&mac.0);
    }
    packet
}

/// How a session's connection stands.
#[derive(Clone)]
enum Link {
    /// Nothing is using the TV, so there's no connection.
    Idle,
    Connecting,
    Pairing,
    On {
        client: Arc<Client>,
    },
    TlsFailed {
        why: String,
    },
    Off {
        why: String,
        pairing_failed: bool,
    },
}

struct Connection {
    link: Link,
    menus: Menus,
    /// Overlapping requests can finish independently.
    wakes: usize,
}

impl Link {
    fn ready(&self) -> bool {
        matches!(self, Self::On { client } if !client.is_closed())
    }

    fn failed(&self) -> bool {
        matches!(self, Self::Off { .. } | Self::TlsFailed { .. })
    }
}

impl Connection {
    fn state(&self) -> TvState {
        match &self.link {
            Link::Pairing => TvState::Pairing,
            Link::On { .. } => TvState::On {
                inputs: self.menus.inputs.clone().unwrap_or_default(),
                apps: self.menus.apps.clone().unwrap_or_default(),
            },
            // Even a TLS handshake can time out while the TV starts.
            _ if self.wakes > 0 => TvState::Waking,
            Link::Idle | Link::Connecting => TvState::Connecting,
            Link::TlsFailed { why } => TvState::TlsFailed { why: why.clone() },
            Link::Off { why, .. } => TvState::Off {
                why: why.clone(),
                inputs: self.menus.saved_inputs().unwrap_or_default(),
                apps: self.menus.apps.clone().unwrap_or_default(),
            },
        }
    }
}

/// A TV in use, and the task that connects to it.
struct Session {
    /// A session at the new address owns the saved pairing now.
    replaced: AtomicBool,
    name: TvName,
    ip: Ipv4Addr,
    transport: Transport,
    pairings: Arc<Pairings>,
    state: watch::Sender<Connection>,
    /// The pages and commands using it.
    holders: AtomicUsize,
    last_used: Mutex<Instant>,
    /// Whether the task that connects is running.
    running: AtomicBool,
    /// Has the task try again now, rather than after [`RETRY`] or, paused,
    /// when asked.
    retry_now: Notify,
}

impl Session {
    fn update_pairing(&self, change: impl FnOnce(&mut Pairing)) {
        self.pairings.update(&self.name, |pairing| {
            if self.replaced.load(Ordering::SeqCst) {
                return;
            }
            if pairing.address != Some(self.ip) {
                *pairing = Pairing {
                    address: Some(self.ip),
                    ..Pairing::default()
                };
            }
            change(pairing);
        });
    }

    fn update_menus(&self, change: impl FnOnce(&mut Menus)) {
        self.update_pairing(|pairing| {
            change(&mut pairing.menus);
            self.state.send_modify(|connection| {
                connection.menus.clone_from(&pairing.menus);
            });
        });
    }

    fn set_link(&self, link: Link) {
        self.state.send_modify(|c| c.link = link);
    }

    async fn wait_for_wake(self: &Arc<Self>, timeout: Duration) -> Result<(), Error> {
        let hold = Hold::new(self);
        self.state.send_modify(|c| c.wakes += 1);
        self.start();
        self.retry();
        let mut states = self.state.subscribe();
        tokio::spawn(async move {
            let session = &hold.0;
            let settled = states.wait_for(|c| {
                c.link.ready()
                    || matches!(
                        c.link,
                        Link::Off {
                            pairing_failed: true,
                            ..
                        }
                    )
            });
            let result = match tokio::time::timeout(timeout, settled).await {
                Ok(Ok(state)) => match &state.link {
                    Link::Off { why, .. } => Err(Error::Pairing(why.clone())),
                    _ => Ok(()),
                },
                _ => Err(match &session.state.borrow().link {
                    Link::TlsFailed { why } => Error::Tls(why.clone()),
                    Link::Off { why, .. } => Error::DidNotWake(why.clone()),
                    _ => Error::DidNotWake("it didn't answer in time".to_owned()),
                }),
            };
            session.state.send_modify(|c| c.wakes -= 1);
            result
        })
        .await
        .expect("the wake task completes")
    }

    /// Starts the task that connects, unless it is running.
    fn start(self: &Arc<Self>) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        if matches!(
            self.state.borrow().link,
            Link::Idle | Link::Off { .. } | Link::TlsFailed { .. }
        ) {
            self.set_link(Link::Connecting);
        }
        let session = self.clone();
        tokio::spawn(async move { session.run().await });
    }

    fn in_use(&self) -> bool {
        self.holders.load(Ordering::SeqCst) > 0
    }

    fn idle(&self) -> bool {
        !self.in_use() && self.last_used.lock().unwrap().elapsed() >= IDLE
    }

    /// Has the task, if it is waiting to connect again, try now.
    fn retry(&self) {
        let retrying = self.state.send_if_modified(|connection| {
            let link = &mut connection.link;
            let failed = link.failed();
            if failed {
                *link = Link::Connecting;
            }
            failed
        });
        if retrying {
            self.retry_now.notify_one();
        }
    }

    /// The connection, once ready, connecting if needed: if the last try
    /// failed, it tries again rather than give its old reason. Fails
    /// saying why the connection failed.
    async fn client(self: &Arc<Self>) -> Result<Arc<Client>, Error> {
        self.start();
        self.retry();
        let mut states = self.state.subscribe();
        let settled = states
            .wait_for(|c| c.link.ready() || c.link.failed())
            .await
            .expect("the session holds its sender");
        match &settled.link {
            Link::On { client, .. } => Ok(client.clone()),
            Link::Off {
                why,
                pairing_failed: true,
            } => Err(Error::Pairing(why.clone())),
            Link::Off { why, .. } => Err(Error::Unreachable(why.clone())),
            Link::TlsFailed { why } => Err(Error::Tls(why.clone())),
            _ => unreachable!("waited for one of these"),
        }
    }

    /// Connects, and keeps connecting while the TV is in use, until it has
    /// been idle for [`IDLE`].
    async fn run(self: Arc<Self>) {
        loop {
            self.connect_while_used().await;
            self.running.store(false, Ordering::SeqCst);
            // Started using in the meantime, it carries on.
            if !self.in_use() || self.running.swap(true, Ordering::SeqCst) {
                return;
            }
        }
    }

    async fn connect_while_used(&self) {
        let mut ticks = tokio::time::interval(Duration::from_secs(1));
        loop {
            let paused = match self.connect().await {
                Ok(client) => {
                    let mut checked = Instant::now();
                    let why = loop {
                        tokio::select! {
                            why = client.closed() => break why,
                            _ = ticks.tick() => {
                                if self.idle() {
                                    self.set_link(Link::Idle);
                                    return;
                                }
                                // One that doesn't answer is closed then.
                                if checked.elapsed() >= CHECK_EVERY {
                                    checked = Instant::now();
                                    if client.in_standby().await {
                                        client.close(IN_STANDBY);
                                    }
                                }
                            }
                        }
                    };
                    tracing::info!(tv = %self.name, %why, "the connection to the TV ended");
                    self.set_link(Link::Off {
                        why,
                        pairing_failed: false,
                    });
                    false
                }
                Err(error) => {
                    let paused = error.is_unanswered_prompt();
                    let why = describe(self.ip, &error);
                    tracing::debug!(tv = %self.name, %why, "can't connect to the TV");
                    self.set_link(match error {
                        webos::Error::Tls { .. } => Link::TlsFailed { why },
                        _ => Link::Off {
                            why,
                            pairing_failed: paused,
                        },
                    });
                    paused
                }
            };
            // Paused, it waits to be asked, as by a page's command.
            let again = Instant::now() + RETRY;
            loop {
                if !self.in_use() {
                    return;
                }
                tokio::select! {
                    () = self.retry_now.notified() => break,
                    _ = ticks.tick() => if !paused && Instant::now() >= again {
                        break;
                    },
                }
            }
        }
    }

    /// Connects and pairs, saving what the TV gives, and makes the
    /// connection the session's.
    async fn connect(&self) -> Result<Arc<Client>, webos::Error> {
        let key = self.pairings.get(&self.name, self.ip).key;
        if !self.state.borrow().link.failed() {
            self.set_link(Link::Connecting);
        }
        let prompted = || {
            tracing::info!(tv = %self.name, "the TV shows its pairing prompt");
            self.set_link(Link::Pairing);
        };
        let paired =
            webos::connect(&self.transport, self.ip.into(), key.as_deref(), prompted).await?;
        let client = Arc::new(paired.client);
        self.update_pairing(|pairing| pairing.key = Some(paired.key));
        // Read even in standby, so that the TV can be woken from it.
        match client.macs().await {
            Ok(macs) if !macs.is_empty() => {
                self.update_pairing(|pairing| pairing.macs = macs);
            }
            Ok(_) => {
                tracing::warn!(tv = %self.name, "the TV gave no MAC address, so it can't be turned on")
            }
            Err(error) => {
                tracing::warn!(tv = %self.name, %error, "can't read the TV's MAC address, so it can't be turned on")
            }
        }
        if client.in_standby().await {
            return Err(webos::Error::Closed(IN_STANDBY.to_owned()));
        }
        let inputs = client.inputs().await;
        self.update_menus(|menus| match inputs {
            Ok(inputs) => menus.inputs = Some(inputs),
            Err(error) => {
                menus.inputs = menus.saved_inputs();
                tracing::warn!(tv = %self.name, %error, "can't list the TV's inputs");
            }
        });
        // A request that timed out closed it.
        if client.is_closed() {
            return Err(webos::Error::Closed(client.closed().await));
        }
        tracing::info!(tv = %self.name, "connected to the TV");
        self.set_link(Link::On {
            client: client.clone(),
        });
        // Apps are optional. The rest of the remote can already be used
        // while a TV that ignores this request takes its time.
        match client.apps().await {
            Ok(apps) => self.update_menus(|menus| menus.set_apps(apps)),
            Err(error) => tracing::warn!(tv = %self.name, %error, "can't list the TV's apps"),
        }
        Ok(client)
    }
}

/// Marks a session in use while it lives.
struct Hold(Arc<Session>);

impl Hold {
    fn new(session: &Arc<Session>) -> Self {
        session.holders.fetch_add(1, Ordering::SeqCst);
        Self(session.clone())
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        *self.0.last_used.lock().unwrap() = Instant::now();
        self.0.holders.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A page's hold on a TV: how its connection stands, as it changes.
pub struct Watcher {
    states: watch::Receiver<Connection>,
    /// How the connection stood when last told.
    last: TvState,
    _hold: Hold,
}

impl Watcher {
    /// How the connection stands now.
    pub fn state(&self) -> &TvState {
        &self.last
    }

    /// Waits for the connection to change, then says how it stands.
    pub async fn changed(&mut self) -> &TvState {
        loop {
            // The session holds the sender as long as this holds it.
            let _ = self.states.changed().await;
            let now = self.states.borrow_and_update().state();
            if now != self.last {
                self.last = now;
                return &self.last;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod fake;

#[cfg(test)]
mod tests;

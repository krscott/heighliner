//! TVs: smart TVs on a Node's LAN, declared in its config file, which the
//! daemon controls for the UI and the CLI (ADR-0009). Only LG webOS TVs are
//! supported, through [`webos`].
//!
//! The daemon holds one connection to a TV while it is in use: while a TV
//! page is open, and for [`IDLE`] after its last command. Using a TV with no
//! saved key pairs with it, which has the TV show a prompt to accept. The
//! key it returns, and its MAC addresses, which turning it on needs, are
//! kept in the state directory.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::Instant;

use self::webos::{Client, Transport};

pub mod webos;

/// How long a connection stays open after its last use with no page open.
const IDLE: Duration = Duration::from_secs(60);

/// How long to wait before connecting again while a page is open, after
/// the TV couldn't be reached.
const RETRY: Duration = Duration::from_secs(2);

/// How long a TV may take to come on and answer after being woken.
const WAKE_TIMEOUT: Duration = Duration::from_secs(20);

/// The most text one request may type.
pub const MAX_TEXT: usize = 1000;

/// The file in the state directory holding each TV's key and MAC
/// addresses.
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
    /// pairing is tied to it.
    pub address: IpAddr,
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
    /// Whether something is plugged into it.
    pub connected: bool,
}

impl From<webos::Input> for Input {
    fn from(input: webos::Input) -> Self {
        Self {
            id: input.id,
            label: input.label,
            connected: input.connected,
        }
    }
}

/// How a TV's connection stands, as its page shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum TvState {
    Connecting,
    /// It shows its pairing prompt, waiting for someone to accept it.
    Pairing,
    /// It is on and connected, with these inputs.
    On {
        inputs: Vec<Input>,
    },
    /// It can't be reached, which usually means it's off.
    Off {
        why: String,
    },
}

/// Why something couldn't be done with a TV.
#[derive(Debug)]
pub enum Error {
    /// It couldn't be reached or paired with.
    Unreachable(String),
    /// It refused or failed a request.
    Failed(webos::Error),
    /// Turning it on needs its MAC address, which isn't known yet.
    NoMac,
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
            Self::Unreachable(why) => write!(f, "the TV is off or can't be reached: {why}"),
            Self::Failed(error) => error.fmt(f),
            Self::NoMac => f.write_str(
                "the TV's MAC address isn't known yet, so it can't be turned on: turn it on by hand once and use it from heighliner",
            ),
            Self::Wake(why) => write!(f, "can't send the Wake-on-LAN packet: {why}"),
            Self::DidNotWake(why) => write!(
                f,
                "the TV didn't come on: {why}; check that its \"TV On With Mobile\" setting is on"
            ),
            Self::TooLong => write!(f, "can't type more than {MAX_TEXT} characters at once"),
        }
    }
}

impl std::error::Error for Error {}

/// Why talking to the TV at `ip` failed, saying what to do when the
/// daemon's sandbox stopped it.
fn describe(ip: IpAddr, error: &webos::Error) -> String {
    match error.io() {
        Some(io) if io.kind() == io::ErrorKind::PermissionDenied => sandboxed(ip),
        _ => error.to_string(),
    }
}

fn sandboxed(ip: IpAddr) -> String {
    format!(
        "this Node's sandbox doesn't let heighliner reach {ip}; add its network to services.heighliner.tvNetworks"
    )
}

/// What the daemon keeps of a TV it paired with.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Pairing {
    /// The key the TV last gave, which lets anything holding it control
    /// the TV.
    #[serde(default)]
    key: Option<String>,
    /// Its network interfaces' MAC addresses.
    #[serde(default)]
    macs: Vec<String>,
}

/// Each TV's [`Pairing`], in a file only the daemon reads.
struct Pairings {
    path: PathBuf,
    saved: Mutex<BTreeMap<TvName, Pairing>>,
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
            saved: Mutex::new(saved),
        }
    }

    fn get(&self, tv: &TvName) -> Pairing {
        self.saved
            .lock()
            .unwrap()
            .get(tv)
            .cloned()
            .unwrap_or_default()
    }

    /// Changes what is kept of `tv` with `change`, saving it if that
    /// changed it.
    fn update(&self, tv: &TvName, change: impl FnOnce(&mut Pairing)) {
        let mut saved = self.saved.lock().unwrap();
        let pairing = saved.entry(tv.clone()).or_default();
        let before = pairing.clone();
        change(pairing);
        if *pairing == before {
            return;
        }
        let bytes = serde_json::to_vec_pretty(&*saved).expect("pairings serialize");
        if let Err(error) = crate::atomic::write(&self.path, &bytes, 0o600) {
            tracing::warn!(path = %self.path.display(), %error, "can't save the TVs' keys");
        }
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
        if let Some(session) = sessions.get(name)
            && session.ip == tv.address
        {
            return session.clone();
        }
        let session = Arc::new(Session {
            name: name.clone(),
            ip: tv.address,
            transport: self.transport.clone(),
            pairings: self.pairings.clone(),
            state: watch::Sender::new(Link::Idle),
            holders: AtomicUsize::new(0),
            last_used: Mutex::new(Instant::now()),
            running: AtomicBool::new(false),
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

    pub async fn press(&self, name: &TvName, tv: &Tv, buttons: &[Button]) -> Result<(), Error> {
        let (_hold, client) = self.ready(name, tv).await?;
        for button in buttons {
            client.press(button.webos()).await.map_err(Error::Failed)?;
        }
        Ok(())
    }

    pub async fn inputs(&self, name: &TvName, tv: &Tv) -> Result<Vec<Input>, Error> {
        let (_hold, client) = self.ready(name, tv).await?;
        let inputs = client.inputs().await.map_err(Error::Failed)?;
        Ok(inputs.into_iter().map(Input::from).collect())
    }

    pub async fn switch_input(&self, name: &TvName, tv: &Tv, id: &str) -> Result<(), Error> {
        let (_hold, client) = self.ready(name, tv).await?;
        client.switch_input(id).await.map_err(Error::Failed)
    }

    /// Edits the text field the TV's system keyboard is open for: deletes
    /// `delete` characters before the cursor, types `text`, then presses
    /// Enter if `enter`.
    pub async fn edit_text(
        &self,
        name: &TvName,
        tv: &Tv,
        delete: u32,
        text: &str,
        enter: bool,
    ) -> Result<(), Error> {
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
            client.insert_text(text).await.map_err(Error::Failed)?;
        }
        if enter {
            client.send_enter().await.map_err(Error::Failed)?;
        }
        Ok(())
    }

    pub async fn turn_off(&self, name: &TvName, tv: &Tv) -> Result<(), Error> {
        let (_hold, client) = self.ready(name, tv).await?;
        client.turn_off().await.map_err(Error::Failed)
    }

    /// Wakes the TV with Wake-on-LAN, then waits for it to answer.
    pub async fn turn_on(&self, name: &TvName, tv: &Tv) -> Result<(), Error> {
        let session = self.session(name, tv);
        if matches!(*session.state.borrow(), Link::On { .. }) {
            return Ok(());
        }
        let macs = self.pairings.get(name).macs;
        if macs.is_empty() {
            return Err(Error::NoMac);
        }
        wake(tv.address, &macs).map_err(|error| {
            Error::Wake(if error.kind() == io::ErrorKind::PermissionDenied {
                sandboxed(tv.address)
            } else {
                error.to_string()
            })
        })?;
        // Held, so the session keeps trying until the TV answers.
        let _hold = Hold::new(&session);
        session.start();
        let mut states = session.state.subscribe();
        let on = tokio::time::timeout(
            WAKE_TIMEOUT,
            states.wait_for(|link| matches!(link, Link::On { .. })),
        )
        .await;
        match on {
            Ok(Ok(_)) => Ok(()),
            _ => Err(Error::DidNotWake(match &*session.state.borrow() {
                Link::Off { why } => why.clone(),
                _ => "it didn't answer in time".to_owned(),
            })),
        }
    }
}

/// Sends Wake-on-LAN packets for each of `macs` to the broadcast address,
/// from the address this Node reaches `ip` from, so they leave on the
/// TV's LAN.
fn wake(ip: IpAddr, macs: &[String]) -> io::Result<()> {
    let local = {
        let probe = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
        probe.connect((ip, 9))?;
        probe.local_addr()?.ip()
    };
    let socket = UdpSocket::bind(SocketAddr::new(local, 0))?;
    socket.set_broadcast(true)?;
    for mac in macs {
        let packet = magic_packet(mac).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{mac:?} isn't a MAC address"),
            )
        })?;
        socket.send_to(&packet, (Ipv4Addr::BROADCAST, 9))?;
    }
    Ok(())
}

/// The Wake-on-LAN packet for `mac`, written as six hex bytes separated by
/// colons or dashes.
fn magic_packet(mac: &str) -> Option<Vec<u8>> {
    let bytes: Vec<u8> = mac
        .split([':', '-'])
        .map(|byte| {
            u8::from_str_radix(byte, 16)
                .ok()
                .filter(|_| byte.len() == 2)
        })
        .collect::<Option<_>>()?;
    if bytes.len() != 6 {
        return None;
    }
    let mut packet = vec![0xff; 6];
    for _ in 0..16 {
        packet.extend_from_slice(&bytes);
    }
    Some(packet)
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
        inputs: Vec<Input>,
    },
    Off {
        why: String,
    },
}

impl Link {
    fn state(&self) -> TvState {
        match self {
            Link::Idle | Link::Connecting => TvState::Connecting,
            Link::Pairing => TvState::Pairing,
            Link::On { inputs, .. } => TvState::On {
                inputs: inputs.clone(),
            },
            Link::Off { why } => TvState::Off { why: why.clone() },
        }
    }
}

/// A TV in use, and the task that connects to it.
struct Session {
    name: TvName,
    ip: IpAddr,
    transport: Transport,
    pairings: Arc<Pairings>,
    state: watch::Sender<Link>,
    /// The pages and commands using it.
    holders: AtomicUsize,
    last_used: Mutex<Instant>,
    /// Whether the task that connects is running.
    running: AtomicBool,
}

impl Session {
    /// Starts the task that connects, unless it is running.
    fn start(self: &Arc<Self>) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        if matches!(*self.state.borrow(), Link::Idle | Link::Off { .. }) {
            self.state.send_replace(Link::Connecting);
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

    /// The connection, once ready, connecting if needed.
    async fn client(self: &Arc<Self>) -> Result<Arc<Client>, Error> {
        self.start();
        let mut states = self.state.subscribe();
        let settled = states
            .wait_for(|link| matches!(link, Link::On { .. } | Link::Off { .. }))
            .await
            .expect("the session holds its sender");
        match &*settled {
            Link::On { client, .. } => Ok(client.clone()),
            Link::Off { why } => Err(Error::Unreachable(why.clone())),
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
        loop {
            match self.connect().await {
                Ok(client) => {
                    let mut idle = tokio::time::interval(Duration::from_secs(1));
                    loop {
                        tokio::select! {
                            () = client.closed() => break,
                            _ = idle.tick() => if self.idle() {
                                self.state.send_replace(Link::Idle);
                                return;
                            },
                        }
                    }
                    tracing::info!(tv = %self.name, "the TV closed the connection");
                    self.state.send_replace(Link::Off {
                        why: "it closed the connection".to_owned(),
                    });
                }
                Err(why) => {
                    tracing::debug!(tv = %self.name, %why, "can't connect to the TV");
                    self.state.send_replace(Link::Off { why });
                }
            }
            if !self.in_use() {
                return;
            }
            tokio::time::sleep(RETRY).await;
            if !self.in_use() {
                return;
            }
        }
    }

    /// Connects and pairs, saving what the TV gives, and makes the
    /// connection the session's.
    async fn connect(&self) -> Result<Arc<Client>, String> {
        let key = self.pairings.get(&self.name).key;
        if !matches!(*self.state.borrow(), Link::Off { .. }) {
            self.state.send_replace(Link::Connecting);
        }
        let prompted = || {
            tracing::info!(tv = %self.name, "the TV shows its pairing prompt");
            self.state.send_replace(Link::Pairing);
        };
        let paired = webos::connect(&self.transport, self.ip, key.as_deref(), prompted)
            .await
            .map_err(|error| describe(self.ip, &error))?;
        let client = Arc::new(paired.client);
        self.pairings
            .update(&self.name, |pairing| pairing.key = Some(paired.key));
        if client.in_standby().await {
            return Err("it's in standby".to_owned());
        }
        match client.macs().await {
            Ok(macs) if !macs.is_empty() => {
                self.pairings
                    .update(&self.name, |pairing| pairing.macs = macs);
            }
            Ok(_) => {
                tracing::warn!(tv = %self.name, "the TV gave no MAC address, so it can't be turned on")
            }
            Err(error) => {
                tracing::warn!(tv = %self.name, %error, "can't read the TV's MAC address, so it can't be turned on")
            }
        }
        let inputs = match client.inputs().await {
            Ok(inputs) => inputs.into_iter().map(Input::from).collect(),
            Err(error) => {
                tracing::warn!(tv = %self.name, %error, "can't list the TV's inputs");
                Vec::new()
            }
        };
        tracing::info!(tv = %self.name, "connected to the TV");
        self.state.send_replace(Link::On {
            client: client.clone(),
            inputs,
        });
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
    states: watch::Receiver<Link>,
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

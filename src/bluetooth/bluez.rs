//! BlueZ on the system bus, which lets any user manage its devices.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::{StreamExt, TryFutureExt};
use tokio::sync::Notify;
use tokio::time::Instant;
use zbus::fdo::{ManagedObjects, ObjectManagerProxy};
use zbus::message::Type;
use zbus::names::OwnedInterfaceName;
use zbus::proxy::{CacheProperties, MethodFlags};
use zbus::{Connection, MatchRule, MessageStream, ObjectPath, OwnedObjectPath, OwnedVariant};

use super::{Address, Error, Paired};

const SERVICE: &str = "org.bluez";
const ADAPTER: &str = "org.bluez.Adapter1";
const DEVICE: &str = "org.bluez.Device1";

/// Where the agent that answers BlueZ while pairing is served.
const AGENT_PATH: &str = "/net/heighliner/agent";

/// How long pairing scans for the Peripheral.
pub const SCAN: Duration = Duration::from_secs(30);

/// How often a scan checks whether the Peripheral has shown up.
const SCAN_POLL: Duration = Duration::from_millis(500);

/// How long BlueZ may take to answer a call, such as one to pair or
/// connect, which can wait on the Peripheral.
const CALL_TIMEOUT: Duration = Duration::from_secs(25);

/// How long to wait after BlueZ signals a change for the rest of its burst,
/// such as a scan's, before seeing what changed.
const SETTLE: Duration = Duration::from_millis(500);

/// How long after a failed read of the paired Peripherals to read them
/// again, whether or not BlueZ signals a change.
const REREAD: Duration = Duration::from_secs(5);

/// How long connecting keeps trying while the Peripheral frees itself
/// from the host it just left.
const CONNECT_RETRIES: Duration = Duration::from_secs(15);

const CONNECT_RETRY_DELAY: Duration = Duration::from_secs(1);

#[zbus::proxy(interface = "org.bluez.Adapter1", default_service = "org.bluez")]
trait Adapter1 {
    fn start_discovery(&self) -> zbus::Result<()>;
    fn stop_discovery(&self) -> zbus::Result<()>;
    fn remove_device(&self, device: &ObjectPath<'_>) -> zbus::Result<()>;
    #[zbus(property)]
    fn set_powered(&self, powered: bool) -> zbus::Result<()>;
}

#[zbus::proxy(interface = "org.bluez.Device1", default_service = "org.bluez")]
trait Device1 {
    fn connect(&self) -> zbus::Result<()>;
    fn disconnect(&self) -> zbus::Result<()>;
    fn pair(&self) -> zbus::Result<()>;
    #[zbus(property)]
    fn set_alias(&self, alias: &str) -> zbus::Result<()>;
    #[zbus(property)]
    fn trusted(&self) -> zbus::Result<bool>;
    #[zbus(property)]
    fn set_trusted(&self, trusted: bool) -> zbus::Result<()>;
}

#[zbus::proxy(
    interface = "org.bluez.AgentManager1",
    default_service = "org.bluez",
    default_path = "/org/bluez"
)]
trait AgentManager1 {
    fn register_agent(&self, agent: &ObjectPath<'_>, capability: &str) -> zbus::Result<()>;
    fn unregister_agent(&self, agent: &ObjectPath<'_>) -> zbus::Result<()>;
}

/// The errors the agent answers BlueZ with.
#[derive(Debug, zbus::DBusError)]
#[zbus(prefix = "org.bluez.Error")]
enum AgentError {
    #[zbus(error)]
    ZBus(zbus::Error),
    Rejected(String),
}

/// Answers BlueZ while one Peripheral pairs: it accepts what needs no
/// code, for that Peripheral only, and refuses PINs and passkeys, which
/// no one is there to enter.
struct Agent {
    device: OwnedObjectPath,
    asked_for_code: Arc<AtomicBool>,
}

impl Agent {
    fn accept(&self, device: &ObjectPath<'_>) -> Result<(), AgentError> {
        if *device == *self.device {
            Ok(())
        } else {
            Err(AgentError::Rejected(
                "not the Peripheral being paired".into(),
            ))
        }
    }

    /// Refuses a PIN or passkey, noting that the Peripheral being paired
    /// asked for one.
    fn refuse_code(&self, device: &ObjectPath<'_>) -> AgentError {
        if *device == *self.device {
            self.asked_for_code.store(true, Ordering::Relaxed);
        }
        AgentError::Rejected("heighliner can't enter a PIN or passkey".into())
    }
}

#[zbus::interface(name = "org.bluez.Agent1")]
impl Agent {
    fn release(&self) {}

    fn request_pin_code(&self, device: ObjectPath<'_>) -> Result<String, AgentError> {
        Err(self.refuse_code(&device))
    }

    fn display_pin_code(&self, device: ObjectPath<'_>, _pin: &str) -> Result<(), AgentError> {
        Err(self.refuse_code(&device))
    }

    fn request_passkey(&self, device: ObjectPath<'_>) -> Result<u32, AgentError> {
        Err(self.refuse_code(&device))
    }

    fn display_passkey(&self, device: ObjectPath<'_>, _passkey: u32, _entered: u16) {
        self.refuse_code(&device);
    }

    fn request_confirmation(
        &self,
        device: ObjectPath<'_>,
        _passkey: u32,
    ) -> Result<(), AgentError> {
        self.accept(&device)
    }

    fn request_authorization(&self, device: ObjectPath<'_>) -> Result<(), AgentError> {
        self.accept(&device)
    }

    fn cancel(&self) {}
}

/// A connection to the system bus, for BlueZ.
#[derive(Clone)]
pub struct Bluez {
    connection: Connection,
    /// Held while pairing, which scans and serves the agent.
    pairing: Arc<tokio::sync::Mutex<()>>,
    /// What [`Bluez::seen`] returns.
    seen: Arc<std::sync::Mutex<Option<Vec<Paired>>>>,
}

/// An adapter, as BlueZ last listed it.
struct Adapter {
    path: OwnedObjectPath,
    powered: bool,
}

/// A device BlueZ knows of, paired or only seen.
struct Device {
    path: OwnedObjectPath,
    adapter: OwnedObjectPath,
    paired: bool,
    /// Whether the current scan has seen it, which BlueZ shows by giving
    /// it a signal strength.
    seen: bool,
    peripheral: Paired,
}

/// BlueZ's adapters and devices.
struct Objects {
    adapters: Vec<Adapter>,
    devices: Vec<Device>,
}

type Properties = HashMap<String, OwnedVariant>;

fn string(properties: &Properties, name: &str) -> Option<String> {
    properties
        .get(name)
        .and_then(|value| <&str>::try_from(value).ok())
        .map(str::to_owned)
}

fn boolean(properties: &Properties, name: &str) -> bool {
    properties
        .get(name)
        .and_then(|value| bool::try_from(value).ok())
        .unwrap_or(false)
}

fn bluez_error(error: zbus::Error) -> Error {
    match error {
        zbus::Error::MethodError(name, message, _) => Error::Bluez {
            name: name.to_string(),
            message,
        },
        zbus::Error::FDO(error) => fdo_error(*error),
        zbus::Error::InputOutput(error) if error.kind() == std::io::ErrorKind::TimedOut => {
            Error::Timeout
        }
        error => Error::Bus(error),
    }
}

fn fdo_error(error: zbus::fdo::Error) -> Error {
    match error {
        zbus::fdo::Error::ServiceUnknown(_) | zbus::fdo::Error::NameHasNoOwner(_) => {
            Error::NoAdapter
        }
        // The bus gave up waiting for BlueZ.
        zbus::fdo::Error::NoReply(_) => Error::Timeout,
        zbus::fdo::Error::ZBus(error) => bluez_error(error),
        error => Error::Bus(error.into()),
    }
}

/// Whether `error` is BlueZ saying `name`, as `org.bluez.Error.<name>`.
fn is_bluez(error: &Error, name: &str) -> bool {
    matches!(error, Error::Bluez { name: said, .. } if said.strip_prefix("org.bluez.Error.") == Some(name))
}

/// BlueZ disables passive LE reconnection on Disconnect only for untrusted
/// devices. Restore trust even if clearing it timed out after taking effect.
async fn retry_disconnect<Read, Write>(
    address: &Address,
    trusted: impl Fn() -> Read,
    set_trusted: impl Fn(bool) -> Write,
    disconnect: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error>
where
    Read: Future<Output = Result<bool, Error>>,
    Write: Future<Output = Result<(), Error>>,
{
    if !trusted().await? {
        return disconnect.await;
    }
    let result = match set_trusted(false).await {
        Ok(()) => disconnect.await,
        Err(error) => Err(error),
    };
    // A failed write may still have taken effect. Read back without caching.
    let restored = set_trusted(true).await;
    if !matches!(trusted().await, Ok(true)) {
        tracing::error!(%address, ?restored, "couldn't verify Bluetooth trust after disconnect");
        return Err(Error::RestoreTrust(address.clone()));
    }
    result
}

impl Objects {
    // A Peripheral paired on one adapter can have a link on another
    // without a second pairing.
    fn links(&self, address: &Address) -> impl Iterator<Item = &Device> {
        self.devices.iter().filter(move |device| {
            device.peripheral.connected && device.peripheral.address == *address
        })
    }

    fn peripherals(&self) -> Vec<Paired> {
        let mut paired: BTreeMap<&Address, Paired> = self
            .devices
            .iter()
            .rev()
            .filter(|device| device.paired)
            .map(|device| (&device.peripheral.address, device.peripheral.clone()))
            .collect();
        for device in &self.devices {
            if device.peripheral.connected
                && let Some(known) = paired.get_mut(&device.peripheral.address)
            {
                known.connected = true;
            }
        }
        paired.into_values().collect()
    }

    fn paired(&self, address: &Address) -> Option<&Device> {
        self.devices
            .iter()
            .find(|device| device.paired && device.peripheral.address == *address)
    }

    fn adapter(&self, path: &OwnedObjectPath) -> Option<&Adapter> {
        self.adapters.iter().find(|adapter| adapter.path == *path)
    }
}

impl Bluez {
    /// Connects to the system bus. BlueZ itself needn't be running yet.
    pub async fn open() -> Result<Self, Error> {
        let connection = zbus::connection::Builder::system()
            .method_timeout(CALL_TIMEOUT)
            .build()
            .await
            .map_err(Error::Bus)?;
        Ok(Self {
            connection,
            pairing: Arc::default(),
            seen: Arc::default(),
        })
    }

    /// Calls `changed` whenever this Node's paired Peripherals change, such
    /// as one connecting, until the connection to the bus closes, keeping
    /// each read for [`Bluez::seen`]. Each burst of BlueZ's signals is
    /// checked once it settles, so a scan's churn, such as signal
    /// strengths, doesn't count. BlueZ stopping or starting counts too,
    /// as does the watch ending, which leaves them unknown.
    pub async fn watch(&self, changed: impl Fn()) -> Result<(), Error> {
        let rule = MatchRule::builder()
            .msg_type(Type::Signal)
            .sender(SERVICE)
            .build()
            .map_err(Error::Bus)?;
        let owner = MatchRule::builder()
            .msg_type(Type::Signal)
            .sender("org.freedesktop.DBus")
            .interface("org.freedesktop.DBus")
            .member("NameOwnerChanged")
            .add_arg(SERVICE)
            .build()
            .map_err(Error::Bus)?;
        let stream = |rule| MessageStream::for_match_rule(rule, &self.connection, None);
        // The few owner changes first, so that BlueZ's many signals, such
        // as a scan's, are read from as soon as they arrive.
        let owners = stream(owner).await.map_err(Error::Bus)?;
        let mut signals =
            futures_util::stream::select(stream(rule).await.map_err(Error::Bus)?, owners);
        // The signals are read all along, so they never back up behind
        // the replies this Node's other calls wait for.
        let signalled = Notify::new();
        let read = async {
            while signals.next().await.is_some() {
                signalled.notify_one();
            }
        };
        let check = async {
            let mut last = None;
            let mut failing = false;
            loop {
                // Read without starting BlueZ, so that one stopped stays
                // so. A read that fails counts as not knowing, and is
                // tried again even if BlueZ signals nothing more.
                let read = self.paired_with(MethodFlags::NO_AUTO_START).await;
                let failed = read.is_err();
                match &read {
                    Err(error) if !failing => tracing::warn!(
                        %error,
                        "can't read this Node's Peripherals from BlueZ; retrying every {} s",
                        REREAD.as_secs()
                    ),
                    Ok(_) if failing => {
                        tracing::info!("reading this Node's Peripherals from BlueZ again")
                    }
                    _ => {}
                }
                failing = failed;
                let now = read.unwrap_or(None);
                if now != last {
                    // Kept before the pages are told, which read it.
                    self.see(now.clone());
                    last = now;
                    changed();
                }
                if failed {
                    let _ = tokio::time::timeout(REREAD, signalled.notified()).await;
                } else {
                    signalled.notified().await;
                }
                tokio::time::sleep(SETTLE).await;
            }
        };
        let watched = tokio::select! {
            () = read => Ok(()),
            never = check => never,
        };
        self.see(None);
        changed();
        watched
    }

    /// Keeps `paired` for [`Bluez::seen`]: `None` if unknown, or if this
    /// Node has no adapter.
    fn see(&self, paired: Option<Vec<Paired>>) {
        *self.seen.lock().unwrap() = paired;
    }

    /// The paired Peripherals as [`Bluez::watch`] last read them, without
    /// asking BlueZ: `None` if unknown, such as while it isn't watching,
    /// or if this Node has no adapter.
    pub fn seen(&self) -> Option<Vec<Paired>> {
        self.seen.lock().unwrap().clone()
    }

    async fn objects(&self) -> Result<Objects, Error> {
        self.objects_with(MethodFlags::empty()).await
    }

    /// What BlueZ manages, asking it with `flags`.
    async fn objects_with(&self, flags: MethodFlags) -> Result<Objects, Error> {
        let manager = ObjectManagerProxy::builder(&self.connection)
            .destination(SERVICE)
            .path("/")
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(Error::Bus)?;
        // Bounded here: unlike the proxy's own calls, a call with flags
        // isn't held to the connection's method timeout.
        let call = manager
            .inner()
            .call_with_flags("GetManagedObjects", flags, &());
        let managed: ManagedObjects = tokio::time::timeout(CALL_TIMEOUT, call)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|error| fdo_error(error.into()))?
            .expect("a reply, which only NO_REPLY_EXPECTED goes without");
        let mut adapters = Vec::new();
        let mut devices = Vec::new();
        let interface = |name: &str| OwnedInterfaceName::try_from(name).expect("a valid name");
        let (adapter_interface, device_interface) = (interface(ADAPTER), interface(DEVICE));
        for (path, interfaces) in managed {
            if let Some(properties) = interfaces.get(&adapter_interface) {
                adapters.push(Adapter {
                    path: path.clone(),
                    powered: boolean(properties, "Powered"),
                });
            }
            let Some(properties) = interfaces.get(&device_interface) else {
                continue;
            };
            let address: Option<Address> =
                string(properties, "Address").and_then(|address| address.parse().ok());
            let adapter = properties
                .get("Adapter")
                .and_then(|value| OwnedObjectPath::try_from(value.try_clone().ok()?).ok());
            let (Some(address), Some(adapter)) = (address, adapter) else {
                continue;
            };
            devices.push(Device {
                path,
                adapter,
                paired: boolean(properties, "Paired"),
                seen: properties.contains_key("RSSI"),
                peripheral: Paired {
                    alias: string(properties, "Alias")
                        .or_else(|| string(properties, "Name"))
                        .unwrap_or_else(|| address.to_string()),
                    address,
                    connected: boolean(properties, "Connected"),
                },
            });
        }
        adapters.sort_by(|a, b| a.path.cmp(&b.path));
        devices.sort_by(|a, b| a.path.cmp(&b.path));
        if adapters.is_empty() {
            return Err(Error::NoAdapter);
        }
        Ok(Objects { adapters, devices })
    }

    pub async fn paired(&self) -> Result<Option<Vec<Paired>>, Error> {
        self.paired_with(MethodFlags::empty()).await
    }

    /// [`Bluez::paired`], asking BlueZ with `flags`.
    async fn paired_with(&self, flags: MethodFlags) -> Result<Option<Vec<Paired>>, Error> {
        let objects = match self.objects_with(flags).await {
            Ok(objects) => objects,
            Err(Error::NoAdapter) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some(objects.peripherals()))
    }

    async fn adapter_proxy(&self, path: &OwnedObjectPath) -> Result<Adapter1Proxy<'static>, Error> {
        Adapter1Proxy::builder(&self.connection)
            .path(path.clone())
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(Error::Bus)
    }

    async fn device_proxy(&self, path: &OwnedObjectPath) -> Result<Device1Proxy<'static>, Error> {
        Device1Proxy::builder(&self.connection)
            .path(path.clone())
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(Error::Bus)
    }

    /// Powers `adapter` on, unless it is.
    async fn power_on(&self, adapter: &Adapter) -> Result<(), Error> {
        if adapter.powered {
            return Ok(());
        }
        let proxy = self.adapter_proxy(&adapter.path).await?;
        proxy.set_powered(true).await.map_err(bluez_error)
    }

    /// The paired device at `address`, with its adapter powered on.
    async fn powered(&self, address: &Address) -> Result<OwnedObjectPath, Error> {
        let objects = self.objects().await?;
        let device = objects.paired(address).ok_or(Error::NotPaired)?;
        if let Some(adapter) = objects.adapter(&device.adapter) {
            self.power_on(adapter).await?;
        }
        Ok(device.path.clone())
    }

    pub async fn connect(&self, address: &Address) -> Result<(), Error> {
        let path = self.powered(address).await?;
        let device = self.device_proxy(&path).await?;
        let deadline = Instant::now() + CONNECT_RETRIES;
        loop {
            let error = match device.connect().await.map_err(bluez_error) {
                Ok(()) => return Ok(()),
                Err(error) if is_bluez(&error, "AlreadyConnected") => return Ok(()),
                Err(error) => error,
            };
            if Instant::now() + CONNECT_RETRY_DELAY > deadline {
                return Err(error);
            }
            tracing::debug!(%address, %error, "connecting failed; retrying");
            tokio::time::sleep(CONNECT_RETRY_DELAY).await;
            // It may have connected to this Node by itself meanwhile.
            let objects = self.objects().await?;
            if objects
                .paired(address)
                .is_some_and(|device| device.peripheral.connected)
            {
                return Ok(());
            }
        }
    }

    pub async fn disconnect(&self, address: &Address, retry: bool) -> Result<(), Error> {
        let objects = self.objects().await?;
        objects.paired(address).ok_or(Error::NotPaired)?;
        let disconnects = objects.links(address).map(async |device| {
            let proxy = self.device_proxy(&device.path).await?;
            let disconnect = async {
                match proxy.disconnect().await.map_err(bluez_error) {
                    Err(error) if !is_bluez(&error, "NotConnected") => Err(error),
                    _ => Ok(()),
                }
            };
            if retry {
                retry_disconnect(
                    address,
                    || proxy.trusted().map_err(bluez_error),
                    |value| proxy.set_trusted(value).map_err(bluez_error),
                    disconnect,
                )
                .await
            } else {
                disconnect.await
            }
        });
        // Finish every attempt even if another adapter fails.
        let errors = futures_util::future::join_all(disconnects).await;
        // A trust failure needs manual attention even if another link failed.
        match errors
            .into_iter()
            .filter_map(Result::err)
            .max_by_key(|error| matches!(error, Error::RestoreTrust(_)))
        {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub async fn forget(&self, address: &Address) -> Result<(), Error> {
        let objects = self.objects().await?;
        let paired: Vec<&Device> = objects
            .devices
            .iter()
            .filter(|device| device.paired && device.peripheral.address == *address)
            .collect();
        if paired.is_empty() {
            return Err(Error::NotPaired);
        }
        for device in paired {
            let adapter = self.adapter_proxy(&device.adapter).await?;
            adapter
                .remove_device(&device.path.as_ref())
                .await
                .map_err(bluez_error)?;
        }
        Ok(())
    }

    pub async fn set_alias(&self, address: &Address, alias: &str) -> Result<(), Error> {
        let objects = self.objects().await?;
        let device = objects.paired(address).ok_or(Error::NotPaired)?;
        let proxy = self.device_proxy(&device.path).await?;
        proxy.set_alias(alias).await.map_err(bluez_error)
    }

    pub async fn pair(&self, address: &Address) -> Result<(), Error> {
        let Ok(pairing) = self.pairing.try_lock() else {
            return Err(Error::Busy);
        };
        let objects = self.objects().await?;
        if objects.paired(address).is_some() {
            return Err(Error::AlreadyPaired);
        }
        let adapter = objects.adapters.first().ok_or(Error::NoAdapter)?;
        self.power_on(adapter).await?;
        let adapter = self.adapter_proxy(&adapter.path).await?;
        adapter.start_discovery().await.map_err(bluez_error)?;
        let found = self.scan(&adapter, address).await;
        // Pairing goes better without a scan alongside it.
        if let Err(error) = adapter.stop_discovery().await {
            tracing::debug!(%error, "can't stop scanning");
        }
        let path = found?;
        let asked_for_code = Arc::new(AtomicBool::new(false));
        let agent = Agent {
            device: path.clone(),
            asked_for_code: asked_for_code.clone(),
        };
        let device = self.device_proxy(&path).await?;
        // Trusted, it can reconnect by itself and use its profiles, such as
        // audio, without asking. BlueZ answers the call to pair only after
        // browsing its services, and authorizes the profiles the Peripheral
        // opens before then, so it is trusted first.
        device.set_trusted(true).await.map_err(bluez_error)?;
        let paired = match self.pair_with_agent(&device, agent).await {
            Err(_) if asked_for_code.load(Ordering::Relaxed) => Err(Error::NeedsCode),
            paired => paired,
        };
        match &paired {
            // The call to pair may have timed out while BlueZ bonds, and the
            // bonding may still finish, trusted. A timed-out registration
            // lands here too; pairing wasn't asked for, so a newly found
            // device is still temporary, and BlueZ forgets it.
            Ok(()) | Err(Error::Timeout) => {}
            // Another operation on the device is under way, not to be
            // undone.
            Err(error) if is_bluez(error, "InProgress") => {}
            // Asked to pair a device, BlueZ stores it; trusted, one whose
            // pairing failed stays stored, unpaired, where heighliner can't
            // see or forget it, so it is removed.
            Err(_) => {
                if let Err(error) = adapter.remove_device(&path.as_ref()).await {
                    tracing::debug!(%error, "can't remove a Peripheral that didn't pair");
                }
            }
        }
        drop(pairing);
        paired
    }

    /// Waits until the scan on `adapter` sees `address`, and returns its
    /// device.
    async fn scan(
        &self,
        adapter: &Adapter1Proxy<'_>,
        address: &Address,
    ) -> Result<OwnedObjectPath, Error> {
        let deadline = Instant::now() + SCAN;
        loop {
            let objects = self.objects().await?;
            let seen = objects.devices.iter().find(|device| {
                device.peripheral.address == *address
                    && device.adapter.as_str() == adapter.inner().path().as_str()
                    && device.seen
            });
            if let Some(device) = seen {
                return Ok(device.path.clone());
            }
            if Instant::now() >= deadline {
                return Err(Error::NotSeen);
            }
            tokio::time::sleep(SCAN_POLL).await;
        }
    }

    /// Pairs `device`, with `agent` answering BlueZ.
    async fn pair_with_agent(&self, device: &Device1Proxy<'_>, agent: Agent) -> Result<(), Error> {
        let agent_path = ObjectPath::from_static_str_unchecked(AGENT_PATH);
        let manager = AgentManager1Proxy::builder(&self.connection)
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(Error::Bus)?;
        // Nothing returns between serving the agent and removing it.
        let server = self.connection.object_server();
        server.at(&agent_path, agent).await.map_err(Error::Bus)?;
        let registered = manager
            .register_agent(&agent_path, "NoInputNoOutput")
            .await
            .map_err(bluez_error);
        let paired = match registered {
            // BlueZ keeps one agent per bus connection, and this one
            // registers only this agent, so one already registered, as when
            // unregistering it last failed, is this one.
            Err(error) if !is_bluez(&error, "AlreadyExists") => Err(error),
            _ => match device.pair().await.map_err(bluez_error) {
                // It paired some other way meanwhile.
                Err(error) if is_bluez(&error, "AlreadyExists") => Ok(()),
                paired => paired,
            },
        };
        // Even after registering seemed to fail, which can be a call that
        // timed out after BlueZ registered it.
        if let Err(error) = manager.unregister_agent(&agent_path).await {
            tracing::debug!(%error, "can't unregister the pairing agent");
        }
        if let Err(error) = server.remove::<Agent, _>(&agent_path).await {
            tracing::debug!(%error, "can't stop serving the pairing agent");
        }
        paired
    }
}

#[test]
fn a_link_on_the_second_adapter_counts() {
    use super::fake::paired;

    let address = "00:11:22:33:44:55";
    let device = |adapter: &str, is_paired, connected| Device {
        path: OwnedObjectPath::try_from(format!("/{adapter}/dev")).unwrap(),
        adapter: OwnedObjectPath::try_from(format!("/{adapter}")).unwrap(),
        paired: is_paired,
        seen: false,
        peripheral: paired(address, adapter, connected),
    };
    let mut objects = Objects {
        adapters: Vec::new(),
        devices: vec![
            device("first", true, false),
            device("second", false, true),
            device("third", true, true),
        ],
    };
    assert_eq!(objects.links(&address.parse().unwrap()).count(), 2);
    objects.devices.pop();
    assert_eq!(objects.peripherals(), [paired(address, "first", true)]);
}

#[tokio::test]
async fn retry_only_restores_trust_it_cleared() {
    use std::cell::Cell;
    let address = "00:11:22:33:44:55".parse().unwrap();
    for initially_trusted in [false, true] {
        let trusted = Cell::new(initially_trusted);
        let writes = Cell::new(0);
        let result = retry_disconnect(
            &address,
            || async { Ok(trusted.get()) },
            |value| {
                writes.set(writes.get() + 1);
                trusted.set(value);
                std::future::ready(Ok(()))
            },
            async {
                assert!(!trusted.get());
                Err(Error::Timeout)
            },
        )
        .await;
        assert!(matches!(result, Err(Error::Timeout)));
        assert_eq!(trusted.get(), initially_trusted);
        assert_eq!(writes.get(), if initially_trusted { 2 } else { 0 });
    }
}

#[tokio::test]
async fn retry_verifies_restoration_even_after_an_ambiguous_write() {
    use std::cell::Cell;
    let address = "00:11:22:33:44:55".parse().unwrap();
    for restore_works in [true, false] {
        let trusted = Cell::new(true);
        let result = retry_disconnect(
            &address,
            || async { Ok(trusted.get()) },
            |value| {
                if !value {
                    trusted.set(false);
                    std::future::ready(Err(Error::Timeout))
                } else {
                    trusted.set(restore_works);
                    std::future::ready(Ok(()))
                }
            },
            async { panic!("clearing trust timed out") },
        )
        .await;
        if restore_works {
            assert!(matches!(result, Err(Error::Timeout)));
        } else {
            assert!(matches!(result, Err(Error::RestoreTrust(ref device)) if device == &address));
        }
    }
}

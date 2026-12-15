//! LG webOS TVs' second-screen protocol, SSAP: JSON requests over a
//! websocket, on port 3001 over TLS with whatever certificate the TV
//! presents (ADR-0009). Buttons go over a second websocket, the pointer
//! socket, which the TV names on request and which takes plain-text frames
//! that it never answers.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_native_tls::{TlsConnector, native_tls};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::{self, Message, http::Uri};

use super::{App, Input, Mac};

/// The port TVs serve SSAP on over TLS.
pub const PORT: u16 = 3001;

/// How long connecting, including the TLS and websocket handshakes, may
/// take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the TV may take to answer a request, or to answer a pairing
/// request before it shows its prompt.
pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// How long someone has to walk to the TV and accept its pairing prompt.
pub const PROMPT_TIMEOUT: Duration = Duration::from_secs(60);

/// What the client asks the TV for leave to do, in the manifest LG's own
/// remote apps send, whose signature the TV checks.
const MANIFEST: &str = include_str!("manifest.json");

/// How the client reaches a TV.
#[derive(Clone, Debug)]
pub struct Transport {
    /// Only test servers may use plain websockets.
    tls: bool,
    port: u16,
}

impl Transport {
    /// TLS on [`PORT`], as TVs serve it.
    pub fn tls() -> Self {
        Self {
            tls: true,
            port: PORT,
        }
    }

    /// Plain websockets on `port`, as a test's fake TV serves them.
    #[cfg(test)]
    pub fn plain(port: u16) -> Self {
        Self { tls: false, port }
    }

    /// TLS on `port`, as a test's server serves it.
    #[cfg(test)]
    pub(super) fn tls_on(port: u16) -> Self {
        Self {
            port,
            ..Self::tls()
        }
    }

    /// Opens a websocket to `path` at `ip`, on this transport's port.
    async fn open(&self, ip: IpAddr, path: &str) -> Result<Ws, Error> {
        let scheme = if self.tls { "wss" } else { "ws" };
        let addr = SocketAddr::new(ip, self.port);
        let url = format!("{scheme}://{addr}{path}");
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        let tcp = tokio::time::timeout_at(deadline, TcpStream::connect(addr))
            .await
            .map_err(|_| Error::Timeout("connecting"))?
            .map_err(|source| Error::Connect { addr, source })?;
        let stream: Box<dyn Io> = if self.tls {
            let tls = tokio::time::timeout_at(deadline, connect_tls(ip, tcp))
                .await
                .map_err(|_| Error::Tls {
                    addr,
                    why: "timed out".to_owned(),
                })?
                .map_err(|error| Error::Tls {
                    addr,
                    why: error.to_string(),
                })?;
            Box::new(tls)
        } else {
            Box::new(tcp)
        };
        let (ws, _) = tokio::time::timeout_at(
            deadline,
            tokio_tungstenite::client_async(url.as_str(), stream),
        )
        .await
        .map_err(|_| Error::Timeout("opening the websocket"))?
        .map_err(Error::Websocket)?;
        Ok(ws)
    }
}

// Older webOS TVs serve self-signed X.509 v1 certificates over TLS 1.2.
// OpenSSL can verify the handshake signature even with these certificates.
async fn connect_tls(
    ip: IpAddr,
    tcp: TcpStream,
) -> Result<tokio_native_tls::TlsStream<TcpStream>, native_tls::Error> {
    let tls = native_tls::TlsConnector::builder()
        .min_protocol_version(Some(native_tls::Protocol::Tlsv12))
        .danger_accept_invalid_certs(true)
        .danger_accept_invalid_hostnames(true)
        .build()?;
    TlsConnector::from(tls).connect(&ip.to_string(), tcp).await
}

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

type Ws = WebSocketStream<Box<dyn Io>>;

/// Why talking to a TV failed.
#[derive(Debug)]
pub enum Error {
    Connect {
        addr: SocketAddr,
        source: io::Error,
    },
    Tls {
        addr: SocketAddr,
        why: String,
    },
    Websocket(tungstenite::Error),
    /// It didn't answer in time, while doing what's named.
    Timeout(&'static str),
    /// No one accepted its pairing prompt in time.
    PromptTimeout,
    /// The connection ended, for the reason given.
    Closed(String),
    /// It turned down pairing.
    Denied(String),
    /// It refused a request, saying why.
    Refused(String),
    /// It answered something this client doesn't understand.
    Unexpected(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect { addr, source } => write!(f, "can't connect to {addr}: {source}"),
            Self::Tls { addr, why } => write!(f, "TLS handshake with {addr} failed: {why}"),
            Self::Websocket(error) => write!(f, "the websocket failed: {error}"),
            Self::Timeout(what) => write!(f, "the TV didn't answer in time {what}"),
            Self::PromptTimeout => f.write_str("no one accepted the TV's pairing prompt in time"),
            Self::Closed(why) => f.write_str(why),
            Self::Denied(why) => write!(f, "the TV turned down pairing: {why}"),
            Self::Refused(why) => write!(f, "the TV refused: {why}"),
            Self::Unexpected(what) => write!(f, "the TV answered something unexpected: {what}"),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    /// Whether pairing waited on someone at the TV, who turned it down or
    /// didn't answer, so asking again at once would only bother them.
    pub fn is_unanswered_prompt(&self) -> bool {
        matches!(self, Self::Denied(_) | Self::PromptTimeout)
    }

    /// The I/O error connecting failed with, if it did.
    pub fn io(&self) -> Option<&io::Error> {
        match self {
            Self::Connect { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// A message from the TV on the SSAP socket.
#[derive(Debug, Deserialize)]
struct Frame {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    payload: Value,
    #[serde(default)]
    error: Option<String>,
}

impl Frame {
    /// The payload of a successful answer, or why the TV refused.
    fn answer(self) -> Result<Value, Error> {
        if self.kind == "error" {
            let error = self.error.unwrap_or_else(|| "no reason given".to_owned());
            return Err(Error::Refused(error));
        }
        if self.payload.get("returnValue") == Some(&Value::Bool(false)) {
            let error = ["errorText", "errorMessage", "errorCode"]
                .iter()
                .find_map(|field| self.payload.get(field))
                .map_or_else(|| "no reason given".to_owned(), text);
            return Err(Error::Refused(error));
        }
        Ok(self.payload)
    }
}

/// A JSON value as text, without quotes if it is a string.
fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// A task aborted when dropped.
struct Task(JoinHandle<()>);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type Pending = Arc<Mutex<HashMap<String, oneshot::Sender<Frame>>>>;

/// Why a connection ended after the TV was turned off.
const TURNED_OFF: &str = "it was turned off";

/// Why a connection ended, once it has.
type Ended = Arc<watch::Sender<Option<String>>>;

/// A paired connection to a TV.
pub struct Client {
    ip: IpAddr,
    transport: Transport,
    sink: tokio::sync::Mutex<SplitSink<Ws, Message>>,
    pending: Pending,
    next_id: AtomicU64,
    ended: Ended,
    /// Set once the TV is asked to turn off, so that its closing the
    /// connection is put down to that.
    turning_off: Arc<AtomicBool>,
    _reader: Task,
    pointer: tokio::sync::Mutex<Option<Pointer>>,
}

/// What pairing returned.
pub struct Paired {
    pub client: Client,
    /// The key to send next time, which may differ from the one sent.
    pub key: String,
}

/// Connects to the TV at `ip` and pairs with it, sending `key` if it has
/// one. If the TV then shows its pairing prompt, `prompted` is called and
/// the TV is given [`PROMPT_TIMEOUT`] for someone to accept it.
pub async fn connect(
    transport: &Transport,
    ip: IpAddr,
    key: Option<&str>,
    prompted: impl FnOnce(),
) -> Result<Paired, Error> {
    let mut ws = transport.open(ip, "/").await?;
    let mut register: Value = serde_json::from_str(MANIFEST).expect("the manifest is JSON");
    register["id"] = json!("register");
    if let Some(key) = key {
        register["payload"]["client-key"] = json!(key);
    }
    ws.send(Message::text(register.to_string()))
        .await
        .map_err(Error::Websocket)?;
    let mut prompted = Some(prompted);
    let mut deadline = Instant::now() + REQUEST_TIMEOUT;
    let key = loop {
        let frame = tokio::time::timeout_at(deadline, next_frame(&mut ws))
            .await
            .map_err(|_| {
                if prompted.is_none() {
                    Error::PromptTimeout
                } else {
                    Error::Timeout("to the pairing request")
                }
            })??;
        if frame.id.as_deref() != Some("register") {
            continue;
        }
        match frame.kind.as_str() {
            "registered" => match frame.payload.get("client-key") {
                Some(Value::String(key)) => break key.clone(),
                _ => return Err(Error::Unexpected("no client key on pairing".to_owned())),
            },
            "error" => {
                return Err(Error::Denied(
                    frame.error.unwrap_or_else(|| "no reason given".to_owned()),
                ));
            }
            _ if frame.payload.get("pairingType").is_some() => {
                if let Some(prompted) = prompted.take() {
                    prompted();
                    deadline = Instant::now() + PROMPT_TIMEOUT;
                }
            }
            _ => {}
        }
    };
    let (sink, stream) = ws.split();
    let pending = Pending::default();
    let ended = Ended::new(watch::Sender::new(None));
    let turning_off = Arc::new(AtomicBool::new(false));
    let reader = tokio::spawn(read(
        stream,
        pending.clone(),
        ended.clone(),
        turning_off.clone(),
    ));
    Ok(Paired {
        client: Client {
            ip,
            transport: transport.clone(),
            sink: tokio::sync::Mutex::new(sink),
            pending,
            next_id: AtomicU64::new(0),
            ended,
            turning_off,
            _reader: Task(reader),
            pointer: tokio::sync::Mutex::new(None),
        },
        key,
    })
}

/// The next SSAP message on `ws`.
async fn next_frame(ws: &mut Ws) -> Result<Frame, Error> {
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                return serde_json::from_str(text.as_str())
                    .map_err(|error| Error::Unexpected(error.to_string()));
            }
            Some(Ok(Message::Close(_))) | None => {
                return Err(Error::Closed("the TV closed the connection".to_owned()));
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(Error::Websocket(error)),
        }
    }
}

/// Hands each answer on `stream` to its request, until the TV closes it.
async fn read(
    mut stream: SplitStream<Ws>,
    pending: Pending,
    ended: Ended,
    turning_off: Arc<AtomicBool>,
) {
    while let Some(Ok(message)) = stream.next().await {
        let Message::Text(text) = message else {
            continue;
        };
        let Ok(frame) = serde_json::from_str::<Frame>(text.as_str()) else {
            tracing::debug!(%text, "ignoring a message from a TV that isn't SSAP");
            continue;
        };
        let waiting = frame
            .id
            .as_ref()
            .and_then(|id| pending.lock().unwrap().remove(id));
        if let Some(waiting) = waiting {
            let _ = waiting.send(frame);
        }
    }
    if turning_off.load(Ordering::SeqCst) {
        end(&ended, TURNED_OFF);
    } else {
        end(&ended, "the TV closed the connection");
    }
    // Their requests fail now rather than at their timeout.
    pending.lock().unwrap().clear();
}

/// Marks the connection ended for `why`, unless it already is.
fn end(ended: &Ended, why: &str) {
    ended.send_if_modified(|ended| {
        let first = ended.is_none();
        if first {
            *ended = Some(why.to_owned());
        }
        first
    });
}

impl Client {
    /// Whether the connection ended.
    pub fn is_closed(&self) -> bool {
        self.ended.borrow().is_some()
    }

    /// Waits until the connection ends, and says why it did.
    pub async fn closed(&self) -> String {
        let mut ended = self.ended.subscribe();
        let why = ended
            .wait_for(Option::is_some)
            .await
            .expect("the client holds the sender");
        why.clone().expect("waited for it")
    }

    /// Ends the connection for `why`, failing the requests waiting on it.
    pub fn close(&self, why: &str) {
        end(&self.ended, why);
        self.pending.lock().unwrap().clear();
    }

    /// Sends a request for `uri` with `payload`, and returns the answer's
    /// payload. A TV that takes over [`REQUEST_TIMEOUT`] to take the request
    /// and answer it is taken to be gone, and the connection is closed.
    async fn request(&self, uri: &str, payload: Value) -> Result<Value, Error> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.send_request(uri, payload))
            .await
            .unwrap_or_else(|_| {
                self.close("the TV stopped answering");
                Err(Error::Timeout("to a request"))
            })
    }

    async fn send_request(&self, uri: &str, payload: Value) -> Result<Value, Error> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed).to_string();
        let (answer, answered) = oneshot::channel();
        self.pending.lock().unwrap().insert(id.clone(), answer);
        if let Some(why) = self.ended.borrow().clone() {
            self.pending.lock().unwrap().remove(&id);
            return Err(Error::Closed(why));
        }
        let request = json!({ "type": "request", "id": id, "uri": uri, "payload": payload });
        let sent = self
            .sink
            .lock()
            .await
            .send(Message::text(request.to_string()))
            .await;
        if let Err(error) = sent {
            self.pending.lock().unwrap().remove(&id);
            let error = Error::Websocket(error);
            self.close(&error.to_string());
            return Err(error);
        }
        match answered.await {
            Ok(frame) => frame.answer(),
            Err(_) => {
                Err(Error::Closed(self.ended.borrow().clone().unwrap_or_else(
                    || "the TV closed the connection".to_owned(),
                )))
            }
        }
    }

    /// The TV's network interfaces' MAC addresses, which Wake-on-LAN
    /// needs; an interface without a valid one is left out.
    pub async fn macs(&self) -> Result<Vec<Mac>, Error> {
        let info = self
            .request(
                "ssap://com.webos.service.connectionmanager/getinfo",
                json!({}),
            )
            .await?;
        Ok(["wiredInfo", "wifiInfo"]
            .iter()
            .filter_map(|interface| info.get(interface)?.get("macAddress")?.as_str())
            .filter_map(|mac| mac.parse().ok())
            .collect())
    }

    /// Whether the TV is in standby: off to the eye, but still answering,
    /// as some do for a while after turning off. A TV that can't say is
    /// taken to be on.
    pub async fn in_standby(&self) -> bool {
        let state = self
            .request(
                "ssap://com.webos.service.tvpower/power/getPowerState",
                json!({}),
            )
            .await;
        match state {
            Ok(state) => matches!(
                state.get("state").and_then(Value::as_str),
                Some("Active Standby" | "Suspend" | "Power Off")
            ),
            Err(_) => false,
        }
    }

    pub async fn apps(&self) -> Result<Vec<App>, Error> {
        // A TV may ignore this optional query. Leave the remote usable in
        // that case and discard the unanswered request.
        let request = self.send_request(
            "ssap://com.webos.applicationManager/listLaunchPoints",
            json!({}),
        );
        let answer = tokio::time::timeout(REQUEST_TIMEOUT, request)
            .await
            .map_err(|_| {
                self.pending
                    .lock()
                    .unwrap()
                    .retain(|_, sender| !sender.is_closed());
                Error::Timeout("listing apps")
            })??;
        let points = answer
            .get("launchPoints")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::Unexpected("no launchPoints in its list of apps".to_owned()))?;
        let mut seen = std::collections::HashSet::new();
        Ok(points
            .iter()
            .filter_map(|point| {
                let id = point.get("id")?.as_str()?;
                if id.is_empty() || point["visible"] == false || !seen.insert(id) {
                    return None;
                }
                let title = point["title"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(id);
                Some(App {
                    id: id.to_owned(),
                    title: title.to_owned(),
                })
            })
            .collect())
    }

    pub async fn launch(&self, id: &str) -> Result<(), Error> {
        self.request("ssap://system.launcher/launch", json!({ "id": id }))
            .await
            .map(drop)
    }

    pub async fn inputs(&self) -> Result<Vec<Input>, Error> {
        let answer = self
            .request("ssap://tv/getExternalInputList", json!({}))
            .await?;
        let devices = answer
            .get("devices")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::Unexpected("no devices in its list of inputs".to_owned()))?;
        Ok(devices
            .iter()
            .filter_map(|device| {
                let id = device.get("id")?.as_str()?.to_owned();
                let label = device
                    .get("label")
                    .and_then(Value::as_str)
                    .unwrap_or(&id)
                    .to_owned();
                let connected = Some(
                    device
                        .get("connected")
                        .and_then(Value::as_bool)
                        .unwrap_or(true),
                );
                Some(Input {
                    id,
                    label,
                    connected,
                })
            })
            .collect())
    }

    pub async fn switch_input(&self, id: &str) -> Result<(), Error> {
        self.request("ssap://tv/switchInput", json!({ "inputId": id }))
            .await
            .map(drop)
    }

    /// Types `text` into the text field the TV's system keyboard is open
    /// for.
    pub async fn insert_text(&self, text: &str) -> Result<(), Error> {
        self.request(
            "ssap://com.webos.service.ime/insertText",
            json!({ "text": text, "replace": 0 }),
        )
        .await
        .map(drop)
    }

    /// Deletes `count` characters before the cursor of the text field the
    /// TV's system keyboard is open for.
    pub async fn delete_characters(&self, count: u32) -> Result<(), Error> {
        self.request(
            "ssap://com.webos.service.ime/deleteCharacters",
            json!({ "count": count }),
        )
        .await
        .map(drop)
    }

    /// Presses Enter on the TV's system keyboard.
    pub async fn send_enter(&self) -> Result<(), Error> {
        self.request("ssap://com.webos.service.ime/sendEnterKey", json!({}))
            .await
            .map(drop)
    }

    /// Turns the TV off, and ends the connection, which the TV may
    /// otherwise keep a while.
    pub async fn turn_off(&self) -> Result<(), Error> {
        self.turning_off.store(true, Ordering::SeqCst);
        let answer = self.request("ssap://system/turnOff", json!({})).await;
        match answer {
            Ok(_) | Err(Error::Closed(_)) => {
                self.close(TURNED_OFF);
                Ok(())
            }
            Err(error) => {
                self.turning_off.store(false, Ordering::SeqCst);
                Err(error)
            }
        }
    }

    /// Presses the button the TV calls `name`, such as `ENTER`. The TV
    /// doesn't acknowledge presses, so one sent as the pointer socket drops
    /// is lost; a press that can't be sent is sent once more on a new
    /// pointer socket. One that the socket doesn't take within
    /// [`REQUEST_TIMEOUT`] closes the connection, as an unanswered request
    /// does.
    pub async fn press(&self, name: &str) -> Result<(), Error> {
        if let Some(why) = self.ended.borrow().clone() {
            return Err(Error::Closed(why));
        }
        let frame = format!("type:button\nname:{name}\n\n");
        let mut pointer = self.pointer.lock().await;
        if let Some(open) = pointer.as_mut().filter(|open| !open.is_closed())
            && self.send_on(open, &frame).await.is_ok()
        {
            return Ok(());
        }
        *pointer = None;
        let mut open = self.open_pointer().await?;
        self.send_on(&mut open, &frame).await?;
        *pointer = Some(open);
        Ok(())
    }

    async fn send_on(&self, pointer: &mut Pointer, frame: &str) -> Result<(), Error> {
        match tokio::time::timeout(REQUEST_TIMEOUT, pointer.sink.send(Message::text(frame))).await {
            Ok(sent) => sent.map_err(Error::Websocket),
            Err(_) => {
                self.close("the TV stopped answering");
                Err(Error::Timeout("to a button press"))
            }
        }
    }

    async fn open_pointer(&self) -> Result<Pointer, Error> {
        let answer = self
            .request(
                "ssap://com.webos.service.networkinput/getPointerInputSocket",
                json!({}),
            )
            .await?;
        let url = answer
            .get("socketPath")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::Unexpected("no pointer socket's path".to_owned()))?;
        // Only its path is used: whatever scheme and port the TV names, the
        // socket is reached as SSAP is (ADR-0009).
        let path = url
            .parse::<Uri>()
            .ok()
            .and_then(|uri| Some(uri.path_and_query()?.as_str().to_owned()))
            .ok_or_else(|| Error::Unexpected(format!("the pointer socket's path {url:?}")))?;
        let (sink, mut stream) = self.transport.open(self.ip, &path).await?.split();
        let (closing, closed) = watch::channel(false);
        // Reading answers the TV's pings and notices it closing.
        let reader = tokio::spawn(async move {
            while let Some(Ok(_)) = stream.next().await {}
            closing.send_replace(true);
        });
        Ok(Pointer {
            sink,
            closed,
            _reader: Task(reader),
        })
    }
}

/// The pointer socket, for buttons.
struct Pointer {
    sink: SplitSink<Ws, Message>,
    closed: watch::Receiver<bool>,
    _reader: Task,
}

impl Pointer {
    fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }
}

#[cfg(test)]
mod tests {
    use openssl::{
        asn1::Asn1Time,
        hash::MessageDigest,
        pkey::PKey,
        rsa::Rsa,
        x509::{X509, X509Name},
    };
    use tokio::net::TcpListener;
    use tokio_native_tls::TlsAcceptor;

    use super::*;

    #[tokio::test]
    async fn a_stalled_tls_handshake_is_a_tls_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let transport = Transport::tls_on(addr.port());
        // The TCP backlog accepts the connection but no server answers the ClientHello.
        let result = transport.open(addr.ip(), "/").await;
        assert!(matches!(result, Err(Error::Tls { why, .. }) if why == "timed out"));
    }

    #[tokio::test]
    async fn pairs_with_a_self_signed_v1_certificate_over_tls12() {
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut name = X509Name::builder().unwrap();
        name.append_entry_by_text("CN", "lgwebostv").unwrap();
        let name = name.build();
        let mut cert = X509::builder().unwrap();
        cert.set_version(0).unwrap();
        cert.set_subject_name(&name).unwrap();
        cert.set_issuer_name(&name).unwrap();
        cert.set_pubkey(&key).unwrap();
        cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
            .unwrap();
        cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
            .unwrap();
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        let identity = native_tls::Identity::from_pkcs8(
            &cert.build().to_pem().unwrap(),
            &key.private_key_to_pem_pkcs8().unwrap(),
        )
        .unwrap();
        let acceptor = TlsAcceptor::from(
            native_tls::TlsAcceptor::builder(identity)
                .max_protocol_version(Some(native_tls::Protocol::Tlsv12))
                .build()
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(tcp).await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tls).await.unwrap();
            let register = next_frame_any(&mut ws).await;
            assert_eq!(register["type"], "register");
            assert_eq!(register["payload"]["client-key"], "old");
            let registered = json!({ "type": "registered", "id": register["id"], "payload": { "client-key": "new" } });
            ws.send(Message::text(registered.to_string()))
                .await
                .unwrap();
            // Held open until the client is done.
            while ws.next().await.is_some() {}
        });
        let paired = connect(
            &Transport::tls_on(addr.port()),
            addr.ip(),
            Some("old"),
            || panic!("no prompt for a known key"),
        )
        .await
        .unwrap();
        assert_eq!(paired.key, "new");
        assert!(!paired.client.is_closed());
    }

    async fn next_frame_any<S>(ws: &mut WebSocketStream<S>) -> Value
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        loop {
            if let Message::Text(text) = ws.next().await.unwrap().unwrap() {
                return serde_json::from_str(text.as_str()).unwrap();
            }
        }
    }
}

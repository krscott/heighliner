//! A fake LG webOS TV for tests, serving SSAP and a pointer socket over
//! plain websockets on one port, as a TV serves them over TLS.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

/// What the fake TV knows and has been sent.
#[derive(Debug, Default)]
pub(crate) struct Screen {
    /// The key a client pairs with without a prompt.
    pub key: Option<String>,
    /// How many times it showed its pairing prompt.
    pub prompts: usize,
    /// Whether it turns down the next prompt.
    pub deny: bool,
    /// Off, it takes no connections.
    pub off: bool,
    /// Whether it says it's in standby.
    pub standby: bool,
    /// Silent, it answers nothing, as when it loses power.
    pub silent: bool,
    pub input: String,
    pub app: Option<String>,
    pub refuse_apps: bool,
    pub ignore_apps: bool,
    pub refuse_inputs: bool,
    /// The text in the field its system keyboard is open for, if open.
    pub text: Option<String>,
    pub presses: Vec<String>,
    /// How many connections it took on its SSAP socket.
    pub connections: usize,
}

pub(crate) struct FakeTv {
    pub addr: SocketAddr,
    pub screen: Arc<Mutex<Screen>>,
    /// Notified to accept a pairing prompt.
    accept: Arc<Notify>,
    /// Notified to drop every connection.
    drop_all: Arc<Notify>,
    server: JoinHandle<()>,
}

impl Drop for FakeTv {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl FakeTv {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let screen = Arc::new(Mutex::new(Screen {
            input: "HDMI_1".to_owned(),
            ..Screen::default()
        }));
        let accept = Arc::new(Notify::new());
        let drop_all = Arc::new(Notify::new());
        let server = {
            let (screen, accept, drop_all) = (screen.clone(), accept.clone(), drop_all.clone());
            tokio::spawn(async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    if screen.lock().unwrap().off {
                        continue;
                    }
                    let (screen, accept, drop_all) =
                        (screen.clone(), accept.clone(), drop_all.clone());
                    tokio::spawn(async move {
                        tokio::select! {
                            () = serve(stream, addr, screen, accept) => {}
                            () = drop_all.notified() => {}
                        }
                    });
                }
            })
        };
        Self {
            addr,
            screen,
            accept,
            drop_all,
            server,
        }
    }

    /// Accepts the pairing prompt on show, or the next one.
    pub fn accept(&self) {
        self.accept.notify_one();
    }

    /// Turns off, dropping its connections.
    pub fn turn_off(&self) {
        self.screen.lock().unwrap().off = true;
        self.drop_all.notify_waiters();
    }

    pub fn screen(&self) -> std::sync::MutexGuard<'_, Screen> {
        self.screen.lock().unwrap()
    }
}

async fn serve(
    stream: TcpStream,
    addr: SocketAddr,
    screen: Arc<Mutex<Screen>>,
    accept: Arc<Notify>,
) {
    let mut path = String::new();
    // The callback's signature is tungstenite's.
    #[allow(clippy::result_large_err)]
    let callback = |request: &Request, response: Response| {
        path = request.uri().path().to_owned();
        Ok(response)
    };
    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
        return;
    };
    if path == "/pointer" {
        while let Some(Ok(message)) = ws.next().await {
            if let Message::Text(text) = message
                && let Some(name) = text.lines().find_map(|line| line.strip_prefix("name:"))
            {
                screen.lock().unwrap().presses.push(name.to_owned());
            }
        }
        return;
    }
    screen.lock().unwrap().connections += 1;
    while let Some(Ok(message)) = ws.next().await {
        let Message::Text(text) = message else {
            continue;
        };
        let request: Value = serde_json::from_str(text.as_str()).unwrap();
        let id = request["id"].clone();
        if request["type"] == "register" {
            let sent = request["payload"]["client-key"].as_str().map(str::to_owned);
            let known = screen.lock().unwrap().key.clone();
            if sent.is_none() || sent != known {
                let deny = {
                    let mut screen = screen.lock().unwrap();
                    screen.prompts += 1;
                    std::mem::take(&mut screen.deny)
                };
                let prompt = json!({ "type": "response", "id": id, "payload": { "pairingType": "PROMPT", "returnValue": true } });
                if ws.send(Message::text(prompt.to_string())).await.is_err() {
                    return;
                }
                if deny {
                    let error = json!({ "type": "error", "id": id, "error": "403 User denied access", "payload": {} });
                    let _ = ws.send(Message::text(error.to_string())).await;
                    return;
                }
                accept.notified().await;
                let mut screen = screen.lock().unwrap();
                let key = format!("key-{}", screen.prompts);
                screen.key = Some(key);
            }
            let key = screen.lock().unwrap().key.clone();
            let registered =
                json!({ "type": "registered", "id": id, "payload": { "client-key": key } });
            if ws
                .send(Message::text(registered.to_string()))
                .await
                .is_err()
            {
                return;
            }
            continue;
        }
        if screen.lock().unwrap().silent {
            continue;
        }
        let payload = &request["payload"];
        let answer = {
            let mut screen = screen.lock().unwrap();
            match request["uri"].as_str().unwrap_or_default() {
                "ssap://com.webos.service.connectionmanager/getinfo" => Ok(json!({
                    "wiredInfo": { "macAddress": "a0:b1:c2:d3:e4:f5" },
                    "wifiInfo": { "macAddress": "a0:b1:c2:d3:e4:f6" },
                })),
                "ssap://com.webos.service.tvpower/power/getPowerState" => Ok(json!({
                    "state": if screen.standby { "Active Standby" } else { "Active" },
                })),
                "ssap://com.webos.applicationManager/listLaunchPoints" if screen.ignore_apps => {
                    continue;
                }
                "ssap://com.webos.applicationManager/listLaunchPoints" if screen.refuse_apps => {
                    Err("not supported")
                }
                "ssap://com.webos.applicationManager/listLaunchPoints" => {
                    Ok(json!({ "launchPoints": [
                    { "id": "netflix", "title": "Netflix" },
                    { "id": "hidden", "visible": false },
                    { "id": "hulu", "title": "Hulu" },
                    { "id": "netflix", "title": "Netflix again" },
                    { "title": "Missing ID" },
                ] }))
                }
                "ssap://system.launcher/launch" => match payload["id"].as_str() {
                    Some(id @ ("netflix" | "hulu")) if !screen.refuse_apps => {
                        screen.app = Some(id.to_owned());
                        Ok(json!({}))
                    }
                    _ => Err("can't launch app"),
                },
                "ssap://tv/getExternalInputList" if screen.refuse_inputs => Err("not supported"),
                "ssap://tv/getExternalInputList" => Ok(json!({ "devices": [
                    { "id": "HDMI_1", "label": "HDMI 1", "connected": true },
                    { "id": "HDMI_2", "label": "Console", "connected": false },
                ] })),
                "ssap://tv/switchInput" => {
                    screen.input = payload["inputId"].as_str().unwrap().to_owned();
                    Ok(json!({}))
                }
                "ssap://com.webos.service.ime/insertText" => match &mut screen.text {
                    Some(text) => {
                        text.push_str(payload["text"].as_str().unwrap());
                        Ok(json!({}))
                    }
                    None => Err("Keyboard is not open"),
                },
                "ssap://com.webos.service.ime/deleteCharacters" => match &mut screen.text {
                    Some(text) => {
                        for _ in 0..payload["count"].as_u64().unwrap() {
                            text.pop();
                        }
                        Ok(json!({}))
                    }
                    None => Err("Keyboard is not open"),
                },
                "ssap://com.webos.service.ime/sendEnterKey" => match &mut screen.text {
                    Some(text) => {
                        text.push('\n');
                        Ok(json!({}))
                    }
                    None => Err("Keyboard is not open"),
                },
                "ssap://com.webos.service.networkinput/getPointerInputSocket" => Ok(json!({
                    "socketPath": format!("ws://{addr}/pointer"),
                })),
                "ssap://system/turnOff" => {
                    screen.off = true;
                    Ok(json!({}))
                }
                _ => Err("404 no such service or method"),
            }
        };
        let off = screen.lock().unwrap().off;
        let frame = match answer {
            Ok(mut payload) => {
                payload["returnValue"] = json!(true);
                json!({ "type": "response", "id": id, "payload": payload })
            }
            Err(error) => json!({ "type": "error", "id": id, "error": error, "payload": {} }),
        };
        if ws.send(Message::text(frame.to_string())).await.is_err() || off {
            return;
        }
    }
}

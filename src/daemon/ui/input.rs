//! The KB/M app's page, for Remote Input. Its controls, a touchpad,
//! buttons and keys that `ui/input.js` sends to this Node's virtual
//! keyboard and pointer over a WebSocket, fill the screen under the bar.
//! A Node without them says why and links to the other Nodes' KB/M pages.
//! Each Node serves its own.

use std::sync::Arc;
use std::time::Duration;

use super::local;
use axum::Router;
use axum::extract::ws::{self, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, State};
use axum::http::{StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::SinkExt;
use maud::{Markup, html};
use tokio::time::Instant;

use super::actions::same_origin;
use super::{Kind, any_page, node_name, other_nodes};
use crate::api::Status;
use crate::auth::Recheck;
use crate::daemon::api::Api;
use crate::input::{MAX_TEXT, RemoteInput, Session, VirtualInput};
use crate::tailscale::LocalApi;

/// The KB/M app's page.
pub(super) const PAGE: &str = "/input";

/// The page's WebSocket.
const SOCKET: &str = "/ui/input";

/// How often the daemon pings a page, so that a page that went away, such
/// as on a phone that slept, is noticed.
pub(super) const PING_EVERY: Duration = Duration::from_secs(2);

/// How long a page may go without a message or an answer to a ping before
/// its connection is closed, releasing what it held.
pub(super) const SILENCE: Duration = Duration::from_secs(6);

/// How often a page's caller is authorized again while it is connected.
pub(in crate::daemon) const RECHECK_EVERY: Duration = Duration::from_secs(30);

/// The largest message a page may send: text up to [`MAX_TEXT`]
/// characters, each at most 12 bytes once escaped.
const MAX_MESSAGE: usize = 64 * 1024;

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(PAGE, get(page::<T>))
        .route("/ui/input.js", get(script))
        .route(
            SOCKET,
            get(socket::<T>).layer(middleware::from_fn(same_origin)),
        )
        .with_state(api)
}

async fn script() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        include_str!("input.js"),
    )
}

/// A button that presses `keys`, names of [`crate::input::Key`] separated
/// by spaces, in order, then releases them in reverse.
fn key(keys: &str, label: &str, title: &str) -> Markup {
    html! { button type="button" data-keys=(keys) title=(title) { (label) } }
}

/// A button that adds a modifier to the next key or character.
fn modifier(key: &str, label: &str) -> Markup {
    html! {
        button.modifier type="button" data-modifier=(key) aria-pressed="false"
            title={ (label) " with the next key or character" } { (label) "+" }
    }
}

/// The controls: the touchpad, buttons and keys, sized to fill the
/// screen under the bar, or what of it the phone's keyboard leaves, without
/// scrolling.
fn controls() -> Markup {
    html! {
        section.remote data-socket=(local(SOCKET)) data-max-text=(MAX_TEXT) {
            noscript { p.callout { "Remote Input needs JavaScript." } }
            // Two views take turns: the touchpad with the keys used
            // most alongside it, and every key with room to spare.
            div.view {
                div.touchpad role="application" aria-label="Touchpad" {
                    span.note {
                        "Drag to move · tap to click · two-finger tap to right-click · "
                        "two fingers to scroll · double-tap and drag to drag"
                    }
                }
                div.keys.mouse {
                    button type="button" data-button="left" { "Left" }
                    button type="button" data-button="middle" { "Middle" }
                    button type="button" data-button="right" { "Right" }
                }
                div.keys {
                    (key("escape", "Esc", "Escape"))
                    (key("super", "Super", "Super"))
                    (key("alt tab", "Alt+Tab", "Alt+Tab"))
                    (key("tab", "Tab", "Tab"))
                    button.swap type="button" title="Every key, without the touchpad" { "Keys" }
                }
            }
            div.view.all-keys hidden {
                // The arrows in an inverted T.
                div.keys {
                    (key("escape", "Esc", "Escape"))
                    (key("tab", "Tab", "Tab"))
                    (key("up", "↑", "Up"))
                    (key("backspace", "⌫", "Backspace"))
                }
                div.keys {
                    (key("enter", "Enter", "Enter"))
                    (key("left", "←", "Left"))
                    (key("down", "↓", "Down"))
                    (key("right", "→", "Right"))
                }
                div.keys {
                    (key("super", "Super", "Super"))
                    (key("alt tab", "Alt+Tab", "Alt+Tab"))
                    (key("f11", "F11", "F11"))
                }
                div.keys {
                    (key("mute", "Mute", "Mute"))
                    (key("volume_down", "Vol −", "Volume down"))
                    (key("volume_up", "Vol +", "Volume up"))
                }
                div.keys {
                    (modifier("ctrl", "Ctrl"))
                    (modifier("alt", "Alt"))
                    (modifier("shift", "Shift"))
                    (modifier("super", "Super"))
                    button.swap type="button" title="The touchpad" { "Mouse" }
                }
            }
            textarea.typing rows="1" placeholder="Type here" aria-label="Type"
                autocomplete="off" autocorrect="off" autocapitalize="off" spellcheck="false" {}
        }
    }
}

/// Links to the other Nodes' KB/M pages.
fn other_pages(status: &Status, port: u16) -> Markup {
    let others = other_nodes(status, port);
    html! {
        @if !others.is_empty() {
            h2 { "Other Nodes" }
            ul.inline-list {
                @for (node, url) in &others {
                    li { a href={ (url) "input" } { (node_name(status, &node.node)) } }
                }
            }
        }
    }
}

async fn page<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = &api.status().await;
    let place = super::place(status, PAGE);
    let why = match &api.remote_input {
        RemoteInput::Ready(_) => {
            return any_page(
                status,
                &api.here(),
                place,
                "KB/M",
                StatusCode::OK,
                Kind::Controls,
                controls(),
            );
        }
        RemoteInput::Off => html! {
            "Remote Input is off on this Node. Turn it on with "
            code { "services.heighliner.remoteInput.enable = true" }
            " in its NixOS configuration."
        },
        RemoteInput::Failed(error) => html! { (error) ". Restart heighliner to try again." },
    };
    // With no controls here, the other Nodes' pages may have them.
    let main = html! {
        h1 { "Remote Input on " (node_name(status, &status.node)) }
        p.callout { (why) }
        (other_pages(status, api.port))
    };
    super::page(status, &api.here(), place, "KB/M", StatusCode::OK, main)
}

async fn socket<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Extension(recheck): Extension<Recheck<T>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let virtual_input = match &api.remote_input {
        RemoteInput::Ready(virtual_input) => virtual_input.clone(),
        RemoteInput::Off => {
            return (StatusCode::NOT_FOUND, "Remote Input is off on this Node").into_response();
        }
        RemoteInput::Failed(error) => {
            return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
        }
    };
    upgrade
        .max_message_size(MAX_MESSAGE)
        .on_upgrade(move |socket| serve(socket, virtual_input, recheck))
}

/// Carries out each message a page sends, answering one it can't with
/// `{"refused": "why"}`, until the page goes away or its caller may no
/// longer send them.
async fn serve<T: LocalApi>(
    mut socket: WebSocket,
    virtual_input: Arc<VirtualInput>,
    recheck: Recheck<T>,
) {
    let mut session = Session::new(virtual_input);
    let mut pings = tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY);
    pings.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Checked alongside the page's messages, since asking tailscaled can
    // take seconds.
    let revoked = async {
        let mut rechecks = tokio::time::interval_at(Instant::now() + RECHECK_EVERY, RECHECK_EVERY);
        loop {
            rechecks.tick().await;
            if let Err(denied) = recheck.authorize().await {
                break denied;
            }
        }
    };
    tokio::pin!(revoked);
    let mut deadline = Instant::now() + SILENCE;
    loop {
        let message = tokio::select! {
            received = socket.recv() => match received {
                Some(Ok(message)) => message,
                Some(Err(_)) | None => break,
            },
            _ = pings.tick() => {
                if socket.send(ws::Message::Ping(Default::default())).await.is_err() {
                    break;
                }
                continue;
            }
            denied = &mut revoked => {
                tracing::warn!(%denied, "closing a Remote Input page whose caller is no longer authorized");
                break;
            }
            () = tokio::time::sleep_until(deadline) => {
                tracing::info!("a Remote Input page went quiet; releasing what it held");
                break;
            }
        };
        let refused = match message {
            ws::Message::Text(text) => match serde_json::from_str(text.as_str()) {
                Ok(message) => session
                    .apply(message)
                    .await
                    .err()
                    .map(|refused| refused.to_string()),
                Err(error) => Some(format!("can't read the message: {error}")),
            },
            ws::Message::Binary(_) => Some("messages must be text".to_owned()),
            ws::Message::Close(_) => {
                // Release held buttons before finishing the close handshake so
                // a client waiting on Close sees them already up, and flush the
                // queued Close reply instead of dropping the socket abruptly.
                drop(session);
                let _ = tokio::time::timeout(Duration::from_secs(1), socket.close()).await;
                return;
            }
            ws::Message::Ping(_) | ws::Message::Pong(_) => None,
        };
        // Typing a long text takes a while, during which nothing is read.
        deadline = Instant::now() + SILENCE;
        if let Some(refused) = refused {
            let answer = serde_json::json!({ "refused": refused }).to_string();
            if socket.send(ws::Message::Text(answer.into())).await.is_err() {
                break;
            }
        }
    }
}

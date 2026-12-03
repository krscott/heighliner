//! Remote Input's two pages. The controls, a touchpad, buttons and keys
//! that `ui/input.js` sends to this Node's virtual keyboard and pointer
//! over a WebSocket, fill the screen and nothing else but a bar, whose
//! menus switch to another Node's controls and connect Peripherals to this
//! one. The Input page opens them, or says why there are none, with links
//! to the other Nodes' Input pages. Each Node serves its own.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{self, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, State};
use axum::http::{StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use maud::{DOCTYPE, Markup, html};
use tokio::time::Instant;

use super::actions::{self, same_origin};
use super::{PERIPHERALS, button, node_name, other_nodes, respond};
use crate::api::{Peripherals, Reach, Status};
use crate::auth::Recheck;
use crate::daemon::api::Api;
use crate::input::{MAX_TEXT, RemoteInput, Session, VirtualInput};
use crate::model::NodeId;
use crate::tailscale::LocalApi;

/// The Input page.
pub(super) const PAGE: &str = "/input";

/// The page of controls.
const CONTROLS: &str = "/input/controls";

/// The Peripherals menu's contents, fetched each time it opens, since
/// asking the other Nodes for theirs can take seconds.
const PERIPHERAL_MENU: &str = "/input/peripherals";

/// The page's WebSocket.
const SOCKET: &str = "/ui/input";

/// How often the daemon pings a page, so that a page that went away, such
/// as on a phone that slept, is noticed.
const PING_EVERY: Duration = Duration::from_secs(2);

/// How long a page may go without a message or an answer to a ping before
/// its connection is closed, releasing what it held.
const SILENCE: Duration = Duration::from_secs(6);

/// How often a page's caller is authorized again while it is connected.
const RECHECK_EVERY: Duration = Duration::from_secs(30);

/// The largest message a page may send: text up to [`MAX_TEXT`]
/// characters, each at most 12 bytes once escaped.
const MAX_MESSAGE: usize = 64 * 1024;

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(PAGE, get(page::<T>))
        .route(CONTROLS, get(controls::<T>))
        .route(PERIPHERAL_MENU, get(peripheral_menu::<T>))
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

/// A button that adds a modifier to the next key, character or click.
fn modifier(key: &str, label: &str) -> Markup {
    html! {
        button.modifier type="button" data-modifier=(key) aria-pressed="false"
            title={ (label) " with the next key, character or click" } { (label) "+" }
    }
}

/// Icons, as the lines they draw on a 24-pixel square.
const BACK: &[&str] = &["M15 18l-6-6 6-6"];
const MENU: &[&str] = &["M6 9l6 6 6-6"];
const BLUETOOTH: &[&str] = &["M7 7l10 10-5 5V2l5 5L7 17"];
const ENTER_FULLSCREEN: &[&str] = &[
    "M8 3H5a2 2 0 0 0-2 2v3",
    "M21 8V5a2 2 0 0 0-2-2h-3",
    "M3 16v3a2 2 0 0 0 2 2h3",
    "M16 21h3a2 2 0 0 0 2-2v-3",
];
const EXIT_FULLSCREEN: &[&str] = &[
    "M8 3v3a2 2 0 0 1-2 2H3",
    "M21 8h-3a2 2 0 0 1-2-2V3",
    "M3 16h3a2 2 0 0 1 2 2v3",
    "M16 21v-3a2 2 0 0 1 2-2h3",
];

/// An icon of `paths`, for a control its title names.
fn icon(paths: &[&str]) -> Markup {
    html! {
        svg.icon viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor"
            stroke-width="2" stroke-linecap="round" stroke-linejoin="round" {
            @for d in paths { path d=(d) {} }
        }
    }
}

/// The menu of Nodes, this one and the others whose controls it opens,
/// each with whether it can be reached.
fn node_menu(status: &Status, port: u16) -> Markup {
    let others = other_nodes(status, port);
    html! {
        ul {
            li {
                span aria-current="page" { (node_name(status, &status.node)) }
                span.badge.good { "this Node" }
            }
            @for (node, url) in &others {
                li {
                    a href={ (url) "input/controls" } { (node_name(status, &node.node)) }
                    @match &node.reach {
                        Reach::Here | Reach::Live { .. } => {}
                        Reach::Unreachable { .. } => span.badge.warn { "unreachable" },
                        Reach::Incompatible { .. } => span.badge.bad { "can't talk" },
                    }
                }
            }
        }
        @if others.is_empty() { p.note { "No other Node is on the tailnet." } }
    }
}

/// The page of controls: the touchpad, buttons and keys, sized to fill the
/// screen, or what of it the phone's keyboard leaves, without scrolling.
fn controls_page(status: &Status, port: u16) -> Markup {
    let me = node_name(status, &status.node);
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                // The phone's keyboard shrinks the page rather than covering
                // it, so the touchpad shrinks and the keys stay in view.
                meta name="viewport"
                    content="width=device-width, initial-scale=1, interactive-widget=resizes-content";
                title { "Remote Input · heighliner on " (me) }
                link rel="stylesheet" href="/ui/style.css";
                script src="/ui/input.js" defer {}
            }
            body.remote-page {
                section.remote data-socket=(SOCKET) data-max-text=(MAX_TEXT) {
                    div.remote-bar {
                        a.icon-button href=(PAGE) title="Back to Remote Input" { (icon(BACK)) }
                        h1 {
                            button.host type="button" popovertarget="nodes" title="Switch Node" {
                                span { (me) }
                                (icon(MENU))
                            }
                        }
                        span.badge.unknown.remote-state { "connecting" }
                        button.icon-button.peripherals type="button" popovertarget="peripherals"
                            title="Peripherals" { (icon(BLUETOOTH)) }
                        // Shown where the browser can make the page fullscreen.
                        button.icon-button.fullscreen type="button" hidden title="Fullscreen"
                            aria-pressed="false" {
                            span.enter { (icon(ENTER_FULLSCREEN)) }
                            span.exit { (icon(EXIT_FULLSCREEN)) }
                        }
                        p.note.remote-note role="status" {}
                    }
                    div #nodes .menu popover { (node_menu(status, port)) }
                    div #peripherals .menu popover data-src=(PERIPHERAL_MENU) {}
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
                            (modifier("super", "Super"))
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
    }
}

async fn controls<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    match &api.remote_input {
        RemoteInput::Ready(_) => {
            let status = api.status().await;
            respond(StatusCode::OK, controls_page(&status, api.port))
        }
        // The Input page says why.
        RemoteInput::Off | RemoteInput::Failed(_) => Redirect::to(PAGE).into_response(),
    }
}

/// Links to the other Nodes' Remote Input pages.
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

/// The Peripherals paired with this Node, `me`, each with a button to
/// connect it here unless it is, which disconnects it from the others.
fn peripheral_menu_contents(view: &Peripherals, me: &NodeId) -> Markup {
    let here: Vec<_> = view
        .peripherals
        .iter()
        .filter_map(|peripheral| {
            let on = peripheral.paired.iter().find(|on| on.node == *me)?;
            Some((peripheral, on))
        })
        .collect();
    let problem = view
        .nodes
        .iter()
        .find(|node| node.node == *me)
        .and_then(|node| node.bluetooth.problem());
    html! {
        @if let Some(problem) = problem {
            p.note { "This Node " (problem) "." }
        } @else if here.is_empty() {
            p.note { "No Peripheral is paired with this Node." }
        }
        ul {
            @for (peripheral, on) in &here {
                li {
                    span { (on.alias) }
                    @if on.connected {
                        span.badge.good { "connected" }
                    } @else {
                        @let elsewhere: Vec<&str> = peripheral.paired.iter()
                            .filter(|other| other.connected)
                            .map(|other| view.node_name(&other.node))
                            .collect();
                        @if !elsewhere.is_empty() {
                            span.note { "on " (elsewhere.join(", ")) }
                        }
                        (button(actions::PERIPHERAL, &[
                            ("peripheral", peripheral.address.as_str()),
                            ("action", "handoff"),
                            ("node", me.as_str()),
                            ("back", PERIPHERAL_MENU),
                        ], "Connect"))
                    }
                }
            }
        }
        p.note { a href=(PERIPHERALS) { "Pair, forget or rename them" } }
    }
}

async fn peripheral_menu<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = api.status().await;
    let me = status.node.clone();
    let view = api.peripherals(status).await;
    respond(StatusCode::OK, peripheral_menu_contents(&view, &me))
}

async fn page<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = api.status().await;
    let me = node_name(&status, &status.node);
    // With no controls here, the other Nodes' pages may have them.
    let main = match &api.remote_input {
        RemoteInput::Ready(_) => html! {
            h1 { "Remote Input on " (me) }
            a.big-button href=(CONTROLS) { "Open the touchpad and keys" }
        },
        RemoteInput::Off => html! {
            h1 { "Remote Input on " (me) }
            p.callout {
                "Remote Input is off on this Node. Turn it on with "
                code { "services.heighliner.remoteInput.enable = true" }
                " in its NixOS configuration."
            }
            (other_pages(&status, api.port))
        },
        RemoteInput::Failed(error) => html! {
            h1 { "Remote Input on " (me) }
            p.callout { (error) ". Restart heighliner to try again." }
            (other_pages(&status, api.port))
        },
    };
    super::page(&status, "Remote Input", StatusCode::OK, main)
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
    let mut pings = tokio::time::interval(PING_EVERY);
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
            ws::Message::Close(_) => break,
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

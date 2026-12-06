//! The TV Remote app: a page listing the Fleet's TVs, each linking to its
//! remote, served by the Node that declares the TV (ADR-0009). The remote's
//! buttons and typing go over a WebSocket, which `ui/tv.js` keeps, and
//! which tells the page how the TV's connection stands.

use axum::Router;
use axum::extract::ws::{self, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, Path, State};
use axum::http::{StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use maud::{Markup, html};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::actions::same_origin;
use super::bar::{App, Place};
use super::input::{PING_EVERY, RECHECK_EVERY, SILENCE};
use super::{Kind, any_page, node_name, node_url, page};
use crate::api::Status;
use crate::auth::Recheck;
use crate::daemon::api::Api;
use crate::model::NodeId;
use crate::tailscale::LocalApi;
use crate::tv::{Button, MAX_TEXT, Tv, TvName, Tvs};

/// The TV Remote app's page, of the Fleet's TVs.
pub(super) const PAGE: &str = "/tv";

/// The largest message a page may send: text up to [`MAX_TEXT`]
/// characters, each at most 12 bytes once escaped.
const MAX_MESSAGE: usize = 16 * 1024;

/// How many of a page's messages may wait for the TV.
const QUEUE: usize = 64;

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(PAGE, get(list::<T>))
        .route("/tv/{tv}", get(remote::<T>))
        .route("/ui/tv.js", get(script))
        .route(
            "/ui/tv/{tv}",
            get(socket::<T>).layer(middleware::from_fn(same_origin)),
        )
        .with_state(api)
}

async fn script() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        include_str!("tv.js"),
    )
}

/// The path of the remote of this Node's TV `name`.
fn remote_path(name: &TvName) -> String {
    format!("{PAGE}/{name}")
}

/// Where the remote of `node`'s TV `name` is: on that Node's own UI.
fn remote_href(status: &Status, port: u16, node: &NodeId, name: &TvName) -> Option<String> {
    if *node == status.node {
        return Some(remote_path(name));
    }
    let known = status.nodes.iter().find(|known| known.node == *node)?;
    Some(format!("{}tv/{name}", node_url(known, port)?))
}

async fn list<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = api.status().await;
    let view = api.fleet_tvs(status.clone()).await;
    let unknown: Vec<(&str, &str)> = view
        .nodes
        .iter()
        .filter_map(|node| Some((view.node_name(&node.node), node.problem.as_deref()?)))
        .collect();
    let main = html! {
        h1 { "TVs" }
        p.note {
            "Smart TVs on the Nodes' LANs. Each is controlled through the Node whose "
            "config file declares it."
        }
        @if view.tvs.is_empty() {
            p.note {
                "No Node that could be asked declares a TV. Declare one in its config file:"
            }
            pre { "[tvs.living-room]\naddress = \"192.168.1.50\"" }
        }
        ul.cards {
            @for tv in &view.tvs {
                li.card {
                    @match remote_href(&status, api.port, &tv.node, &tv.name) {
                        Some(href) => a href=(href) { (tv.name) },
                        None => span { (tv.name) },
                    }
                    " "
                    span.note { "on " (view.node_name(&tv.node)) " · " (tv.tv.address) }
                }
            }
        }
        @if !unknown.is_empty() {
            h2 { "Nodes not shown" }
            ul {
                @for (name, problem) in &unknown { li { (name) " " (problem) } }
            }
        }
    };
    page(
        &status,
        api.port,
        Place::app(App::Tv),
        "TV Remote",
        StatusCode::OK,
        main,
    )
}

/// A button that presses `button` on the TV.
fn press(button: &str, label: &str, title: &str) -> Markup {
    html! { button type="button" data-press=(button) title=(title) aria-label=(title) { (label) } }
}

/// The remote: the TV's state, power, the arrows around OK, the other
/// buttons, its inputs, and a field to type into the TV's.
fn controls(name: &TvName) -> Markup {
    html! {
        section.tv-remote data-socket={ "/ui/tv/" (name) } data-max-text=(MAX_TEXT) {
            noscript { p.callout { "The TV Remote needs JavaScript." } }
            p.tv-state role="status" { "Connecting to the TV…" }
            div.keys {
                button type="button" data-power="on" { "On" }
                button type="button" data-power="off" { "Off" }
            }
            div.dpad {
                (press("up", "↑", "Up"))
                (press("left", "←", "Left"))
                (press("ok", "OK", "OK"))
                (press("right", "→", "Right"))
                (press("down", "↓", "Down"))
            }
            div.keys {
                (press("back", "Back", "Back"))
                (press("home", "Home", "Home"))
                (press("menu", "Settings", "Settings"))
            }
            div.keys {
                (press("volume-down", "Vol −", "Volume down"))
                (press("mute", "Mute", "Mute"))
                (press("volume-up", "Vol +", "Volume up"))
            }
            div.keys {
                (press("rewind", "⏪", "Rewind"))
                (press("play", "▶", "Play"))
                (press("pause", "⏸", "Pause"))
                (press("fast-forward", "⏩", "Fast-forward"))
            }
            div.keys.inputs aria-label="Inputs" {}
            input.typing type="text" enterkeyhint="send" placeholder="Type into the TV's text field"
                aria-label="Type into the TV's text field"
                autocomplete="off" autocorrect="off" autocapitalize="off" spellcheck="false";
        }
    }
}

async fn remote<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(tv): Path<String>,
) -> Response {
    let status = api.status().await;
    let path = format!("{PAGE}/{tv}");
    let place = Place::within(&path, PAGE);
    match api.own_tv(&tv).await {
        Ok((name, _)) => any_page(
            &status,
            api.port,
            place,
            &format!("{name} · TV Remote"),
            StatusCode::OK,
            Kind::Remote,
            controls(&name),
        ),
        Err(refusal) => {
            let main = html! {
                h1 { "No TV " (tv) " on " (node_name(&status, &status.node)) }
                p.callout { (refusal.1) }
                p { a href=(PAGE) { "The Fleet's TVs" } }
            };
            page(&status, api.port, place, "TV Remote", refusal.0, main)
        }
    }
}

async fn socket<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Extension(recheck): Extension<Recheck<T>>,
    Path(tv): Path<String>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let (name, tv) = match api.own_tv(&tv).await {
        Ok(found) => found,
        Err(refusal) => return refusal.into_response(),
    };
    let tvs = api.tvs.clone();
    upgrade
        .max_message_size(MAX_MESSAGE)
        .on_upgrade(move |socket| serve(socket, tvs, name, tv, recheck))
}

/// What a page sends, one JSON object per WebSocket message.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum Message {
    Press {
        button: Button,
    },
    Input {
        id: String,
    },
    /// Deletes `delete` characters before the cursor, types `text`, then
    /// presses Enter if `enter`.
    Text {
        #[serde(default)]
        delete: u32,
        #[serde(default)]
        text: String,
        #[serde(default)]
        enter: bool,
    },
    Power {
        on: bool,
    },
}

/// Carries out `message` on the TV.
async fn carry_out(tvs: &Tvs, name: &TvName, tv: &Tv, message: Message) -> Result<(), String> {
    let done = match message {
        Message::Press { button } => tvs.press(name, tv, &[button]).await,
        Message::Input { id } => tvs.switch_input(name, tv, &id).await,
        Message::Text {
            delete,
            text,
            enter,
        } => tvs.edit_text(name, tv, delete, &text, enter).await,
        Message::Power { on: true } => tvs.turn_on(name, tv).await,
        Message::Power { on: false } => tvs.turn_off(name, tv).await,
    };
    done.map_err(|error| error.to_string())
}

/// Keeps the TV connected while the page is, telling the page how its
/// connection stands, and carries out each message the page sends in turn,
/// answering one it can't with `{"refused": "why"}`, until the page goes
/// away or its caller may no longer send them.
async fn serve<T: LocalApi>(
    mut socket: WebSocket,
    tvs: std::sync::Arc<Tvs>,
    name: TvName,
    tv: Tv,
    recheck: Recheck<T>,
) {
    let mut watcher = tvs.watch(&name, &tv);
    // Messages are carried out in order, apart from the socket, so that it
    // keeps answering while the TV takes its time, as when coming on.
    let (queue, mut queued) = mpsc::channel::<Message>(QUEUE);
    let (refuse, mut refusals) = mpsc::unbounded_channel::<String>();
    let worker = {
        let (tvs, name, tv) = (tvs.clone(), name.clone(), tv.clone());
        tokio::spawn(async move {
            while let Some(message) = queued.recv().await {
                if let Err(refused) = carry_out(&tvs, &name, &tv, message).await {
                    let _ = refuse.send(refused);
                }
            }
        })
    };
    let mut pings = tokio::time::interval(PING_EVERY);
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
    let mut state = Some(serde_json::to_string(watcher.state()).expect("states serialize"));
    loop {
        if let Some(said) = state.take()
            && socket.send(ws::Message::Text(said.into())).await.is_err()
        {
            break;
        }
        let message = tokio::select! {
            received = socket.recv() => match received {
                Some(Ok(message)) => message,
                Some(Err(_)) | None => break,
            },
            changed = watcher.changed() => {
                state = Some(serde_json::to_string(changed).expect("states serialize"));
                continue;
            }
            Some(refused) = refusals.recv() => {
                let answer = serde_json::json!({ "refused": refused }).to_string();
                if socket.send(ws::Message::Text(answer.into())).await.is_err() {
                    break;
                }
                continue;
            }
            _ = pings.tick() => {
                if socket.send(ws::Message::Ping(Default::default())).await.is_err() {
                    break;
                }
                continue;
            }
            denied = &mut revoked => {
                tracing::warn!(%denied, "closing a TV page whose caller is no longer authorized");
                break;
            }
            () = tokio::time::sleep_until(deadline) => break,
        };
        deadline = Instant::now() + SILENCE;
        let refused = match message {
            ws::Message::Text(text) => match serde_json::from_str(text.as_str()) {
                Ok(message) => queue
                    .try_send(message)
                    .err()
                    .map(|_| "the TV is busy; try again in a moment".to_owned()),
                Err(error) => Some(format!("can't read the message: {error}")),
            },
            ws::Message::Binary(_) => Some("messages must be text".to_owned()),
            ws::Message::Close(_) => break,
            ws::Message::Ping(_) | ws::Message::Pong(_) => None,
        };
        if let Some(refused) = refused {
            let answer = serde_json::json!({ "refused": refused }).to_string();
            if socket.send(ws::Message::Text(answer.into())).await.is_err() {
                break;
            }
        }
    }
    worker.abort();
}

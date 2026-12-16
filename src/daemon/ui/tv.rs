//! Over HTTPS the selected Node serves the controls, while the browser
//! connects through the entry Node to the Node that declares the TV.
//! Direct HTTP links to that Node's own remote (ADR-0009).

use std::collections::BTreeMap;
use std::time::Duration;

use super::{https, local, percent_encode};
use axum::Router;
use axum::extract::ws::{self, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, Path, State};
use axum::http::{StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::SinkExt;
use maud::{Markup, html};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::actions::same_origin;
use super::bar::{MENU, icon, sheet_heading};
use super::input::{PING_EVERY, SILENCE};
use super::{Kind, any_page, node_name, node_url, page, respond};
use crate::api::{FleetTvs, Status};
use crate::auth::RECHECK_EVERY;
use crate::auth::Recheck;
use crate::daemon::api::Api;
use crate::model::NodeId;
use crate::tailscale::LocalApi;
use crate::tv::{Action, MAX_TEXT, Tv, TvName};

const OTHER_TVS: &str = "/ui/other-tvs";
pub(super) const PAGE: &str = "/tv";

/// The largest message a page may send: text up to [`MAX_TEXT`]
/// characters, each at most 12 bytes once escaped.
const MAX_MESSAGE: usize = 16 * 1024;

/// How many of a page's messages may wait for the TV.
const QUEUE: usize = 64;

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(PAGE, get(remote::<T>))
        .route(OTHER_TVS, get(other_tvs::<T>))
        .route("/tv/{tv}", get(remote::<T>))
        .route("/tv/{owner}/{tv}", get(fleet_remote::<T>))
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

fn fleet_path(owner: &NodeId, name: &TvName) -> String {
    local(format!("{PAGE}/{}/{name}", percent_encode(owner.as_str())))
}

fn remote_href(status: &Status, port: u16, node: &NodeId, name: &TvName) -> Option<String> {
    if https::installable() {
        return Some(fleet_path(node, name));
    }
    let known = status.nodes.iter().find(|known| known.node == *node)?;
    Some(format!("{}tv/{name}", node_url(known, port)?))
}

async fn other_tvs<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = api.status().await;
    let view = api.fleet_tvs(status.clone()).await;
    respond(StatusCode::OK, choices(&view, &status, api.port))
}

fn choices(view: &FleetTvs, status: &Status, port: u16) -> Markup {
    html! {
        @for node in &view.nodes {
            @if https::installable() || node.node != status.node {
                @let mut tvs = view.tvs.iter().filter(|tv| tv.node == node.node).peekable();
                @if tvs.peek().is_some() || node.problem.is_some() {
                    h2 { (view.node_name(&node.node)) }
                    @if let Some(problem) = &node.problem {
                        p.note { (problem) }
                    } @else {
                        ul {
                            @for tv in tvs {
                                li {
                                    @match remote_href(status, port, &tv.node, &tv.name) {
                                        Some(href) => a href=(href) { (tv.name) },
                                        None => span { (tv.name) },
                                    }
                                    span.note { (tv.tv.address) }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A button that presses `button` on the TV, labelled `label`.
fn press(button: &str, label: Markup, title: &str) -> Markup {
    html! { button type="button" data-press=(button) title=(title) aria-label=(title) { (label) } }
}

/// The paths of the buttons' icons, on a 24-unit square, drawn by
/// [`icon`] the same in every font.
const UP: &[&str] = &["M12 19V5", "M5 12l7-7 7 7"];
const DOWN: &[&str] = &["M12 5v14", "M19 12l-7 7-7-7"];
const LEFT: &[&str] = &["M19 12H5", "M12 19l-7-7 7-7"];
const RIGHT: &[&str] = &["M5 12h14", "M12 5l7 7-7 7"];
const REWIND: &[&str] = &["M11 19l-9-7 9-7z", "M22 19l-9-7 9-7z"];
const PLAY: &[&str] = &["M6 3l14 9-14 9z"];
const PAUSE: &[&str] = &["M6 4h4v16H6z", "M14 4h4v16h-4z"];
const FAST_FORWARD: &[&str] = &["M13 19l9-7-9-7z", "M2 19l9-7-9-7z"];

/// The remote: the TV's state, power, the arrows around OK, the other
/// buttons, apps, inputs, and a field to type into the TV's.
fn controls(tvs: &BTreeMap<TvName, Tv>, status: &Status, requested: Option<&str>) -> Markup {
    let entry = https::entry_id(&status.node);
    html! {
        section.tv-remote data-max-text=(MAX_TEXT)
            data-entry=[entry.as_deref()] {
            noscript { p.callout { "The TV Remote needs JavaScript." } }
            button.tv-picker type="button" popovertarget="tvs" title="Switch TV" {
                span { (requested.unwrap_or("Choose a TV")) } (icon(MENU))
            }
            div #tvs .menu popover {
                (sheet_heading("tvs", "Switch TV"))
                @if entry.is_none() {
                    h2 { (node_name(status, &status.node)) }
                    ul {
                        @for (name, tv) in tvs {
                            li {
                                a href={ (PAGE) "/" (name) }
                                    aria-current=[(requested == Some(name.as_str())).then_some("page")]
                                    data-socket={ "/ui/tv/" (name) } { (name) }
                                span.note { (tv.address) }
                            }
                        }
                    }
                }
                div #other-tvs data-src=(OTHER_TVS) {}
            }
            div.tv-status {
                p.tv-state role="status" { "Connecting to the TV…" }
                details.tv-off hidden {
                    summary { "Connection details" }
                    p { "Still off after a minute? " (crate::tv::WAKE_HELP) }
                    div {}
                }
            }
            div.keys {
                button type="button" data-power="on" aria-pressed="false" { "On" }
                button type="button" data-power="off" aria-pressed="false" { "Off" }
                button type="button" popovertarget="tv-apps" disabled { "Apps" (icon(MENU)) }
                button type="button" popovertarget="inputs" disabled { "Input" (icon(MENU)) }
            }
            @for (id, title) in [("tv-apps", "TV apps"), ("inputs", "Inputs")] {
                div #(id) .menu.tv-menu popover aria-label=(title) {
                    (sheet_heading(id, title))
                    div.tv-choices {}
                }
            }
            div.dpad {
                (press("up", icon(UP), "Up"))
                (press("left", icon(LEFT), "Left"))
                (press("ok", html! { "OK" }, "OK"))
                (press("right", icon(RIGHT), "Right"))
                (press("down", icon(DOWN), "Down"))
            }
            div.keys {
                (press("back", html! { "Back" }, "Back"))
                (press("home", html! { "Home" }, "Home"))
                (press("volume-up", html! { "Vol +" }, "Volume up"))
            }
            div.keys {
                (press("menu", html! { "Settings" }, "Settings"))
                (press("mute", html! { "Mute" }, "Mute"))
                (press("volume-down", html! { "Vol −" }, "Volume down"))
            }
            div.keys {
                (press("rewind", icon(REWIND), "Rewind"))
                (press("play", icon(PLAY), "Play"))
                (press("pause", icon(PAUSE), "Pause"))
                (press("fast-forward", icon(FAST_FORWARD), "Fast-forward"))
            }
            input.typing type="text" enterkeyhint="send" placeholder="Type into the TV's text field"
                aria-label="Type into the TV's text field"
                autocomplete="off" autocorrect="off" autocapitalize="off" spellcheck="false";
        }
    }
}

async fn fleet_remote<T: LocalApi + Clone>(
    state: State<Api<T>>,
    Path((_, _)): Path<(NodeId, TvName)>,
) -> Response {
    if !https::installable() {
        return StatusCode::NOT_FOUND.into_response();
    }
    remote(state, None).await
}

async fn remote<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    requested: Option<Path<String>>,
) -> Response {
    let status = api.status().await;
    let place = super::place(&status, PAGE);
    let host = node_name(&status, &status.node);
    let tvs = api.own_tvs();
    let requested = requested.as_ref().map(|Path(tv)| tv.as_str());
    if let Some(tv) = requested
        && !tvs.keys().any(|name| name.as_str() == tv)
    {
        let view = api.fleet_tvs(status.clone()).await;
        let main = html! {
            h1 { "No TV " (tv) " on " (host) }
            @for found in view.tvs.iter().filter(|found| found.name.as_str() == tv) {
                @if let Some(href) = remote_href(&status, api.port, &found.node, &found.name) {
                    p { a href=(href) { "Open " (tv) " on " (view.node_name(&found.node)) } }
                }
            }
            p { a href=(local(PAGE)) { "Open TV Remote" } }
        };
        return page(
            &status,
            &api.here(),
            place,
            "TV Remote",
            StatusCode::NOT_FOUND,
            main,
        );
    }
    let main = if tvs.is_empty() && !https::installable() {
        let view = api.fleet_tvs(status.clone()).await;
        html! {
            section #available-tvs {
                h1 { "Choose a TV" }
                (choices(&view, &status, api.port))
                @if view.tvs.is_empty() {
                    p.note { "No Node that could be asked declares a TV. Declare one in its config file:" }
                    pre { "[tvs.living-room]\naddress = \"192.168.1.50\"" }
                }
            }
        }
    } else {
        controls(&tvs, &status, requested)
    };
    any_page(
        &status,
        &api.here(),
        place,
        "TV Remote",
        StatusCode::OK,
        Kind::Remote,
        main,
    )
}

async fn socket<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Extension(recheck): Extension<Recheck<T>>,
    Path(name): Path<TvName>,
    upgrade: WebSocketUpgrade,
) -> Response {
    // A socket refusal carries no diagnostic. The picker lists alternatives.
    let Some(tv) = api.own_tvs().remove(&name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    upgrade
        .max_message_size(MAX_MESSAGE)
        .on_upgrade(move |socket| serve(socket, api, name, tv, recheck))
}

/// Keeps the TV connected while the page is, telling the page how its
/// connection stands, and carries out each [`Action`] the page sends, one
/// JSON object per message, in turn, answering one it can't with
/// `{"refused": "why"}`, until the page goes away, its caller may no
/// longer send them, or this Node's config file no longer declares the TV
/// as it did.
async fn serve<T: LocalApi + Clone>(
    mut socket: WebSocket,
    api: Api<T>,
    name: TvName,
    tv: Tv,
    recheck: Recheck<T>,
) {
    let mut watcher = api.tvs.watch(&name, &tv);
    let declared = || api.own_tvs().get(&name) == Some(&tv);
    // Actions are carried out in order, apart from the socket, so that it
    // keeps answering while the TV takes its time, as when coming on.
    let (queue, mut queued) = mpsc::channel::<Action>(QUEUE);
    let (refuse, mut refusals) = mpsc::unbounded_channel::<String>();
    let worker = {
        let (api, name, tv) = (api.clone(), name.clone(), tv.clone());
        tokio::spawn(async move {
            let declared = || api.own_tvs().get(&name) == Some(&tv);
            while let Some(action) = queued.recv().await {
                // One queued before the declaration changed is dropped,
                // and the socket closes at its next check.
                if !declared() {
                    continue;
                }
                // A phone can sleep immediately after a selection. Finish it,
                // but cancel other commands as soon as the page leaves.
                let selection = matches!(action, Action::App { .. } | Action::Input { .. });
                let result = tokio::select! {
                    biased;
                    () = refuse.closed(), if !selection => continue,
                    result = api.tvs.act_if_declared(&name, &tv, action, declared) => result,
                };
                if let Err(refused) = result {
                    let message = match refused {
                        crate::tv::Error::DidNotWake(_) => {
                            "the TV didn't respond within a minute. Check its network and mobile wake settings."
                                .to_owned()
                        }
                        error => error.to_string(),
                    };
                    let _ = refuse.send(message);
                }
            }
        })
    };
    let mut pings = tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY);
    pings.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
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
                // The page reconnects, and is told if the TV is gone.
                if !declared() || socket.send(ws::Message::Ping(Default::default())).await.is_err() {
                    break;
                }
                continue;
            }
            denied = &mut revoked => {
                worker.abort();
                tracing::warn!(%denied, "closing a TV page whose caller is no longer authorized");
                break;
            }
            () = tokio::time::sleep_until(deadline) => break,
        };
        deadline = Instant::now() + SILENCE;
        let refused = match message {
            ws::Message::Text(_) if !declared() => break,
            ws::Message::Text(text) => match serde_json::from_str(text.as_str()) {
                Ok(action) => queue
                    .try_send(action)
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
    if !declared() {
        worker.abort();
    }
    drop(refusals);
    let _ = tokio::time::timeout(Duration::from_secs(1), socket.close()).await;
}

//! The web UI: pages the daemon renders from its API's answers (see
//! [`crate::api`]), so they show what the CLI does. A small script has a
//! page fetched again whenever the daemon signals a change over
//! Server-Sent Events; without it, pages refresh on a timer.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{StatusCode, Uri, header};
use axum::response::sse::{Event, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use futures_util::{Stream, StreamExt, stream};
use maud::{DOCTYPE, Markup, html};

use self::bar::{Here, Place, Section};
use super::api::Api;
use crate::api::{
    self, BackupStatus, CloudStatus, DatabaseStatus, DestinationStatus, DocumentConflicts,
    ItemStatus, NodeStatus, Peripheral, Peripherals, Placement, PullState, PullStatus, Reach,
    ReplicaStatus, Replication, Status,
};
use crate::backup::BackupName;
use crate::bluetooth;
use crate::cloud::{CloudName, Remedy, TroubleKind, remedy};
use crate::config::Config;
use crate::database::{DatabaseId, DatabaseName};
use crate::hlc::Timestamp;
use crate::http::percent_encode;
use crate::model::{Direction, ItemId, ReplicaState, Role};
use crate::protocol;
use crate::tailscale::LocalApi;

/// The Data section's own page, its Items tab.
const ITEMS: &str = "/items";
/// The Data section's other tabs.
const BACKUPS: &str = "/backups";
const CLOUDS: &str = "/clouds";
const DATABASES: &str = "/databases";

/// This Node's Data Conflicts, in the Data section.
const CONFLICTS: &str = "/conflicts";

/// The Peripherals section's page.
const PERIPHERALS: &str = "/peripherals";

/// Where pages listen for changes; `ui/live.js` names it too.
const EVENTS: &str = "/ui/events";

/// How long to wait after a change for the rest of a burst, so that it
/// updates pages once.
const SETTLE: Duration = Duration::from_millis(500);

/// How often pages are told to update even with no change, so that the
/// ages they show stay right.
const TICK: Duration = Duration::from_secs(30);

/// The logo, which is also every page's icon.
const LOGO: &str = "/ui/logo.svg";

/// Pages load only the daemon's own script, style and images, can't be
/// framed, and send forms only to it.
const POLICY: &str = "default-src 'none'; script-src 'self' \
    'sha256-tpOSFwOX6CmwRwBOltg6YXcgib4GVxEt0d8kvBsUhQc='; style-src 'self'; \
    manifest-src 'self'; connect-src 'self'; img-src 'self'; form-action 'self'; base-uri 'none'; \
    frame-ancestors 'none'";

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    let tabs = DataTab::ALL.into_iter().fold(Router::new(), |router, tab| {
        router.route(tab.href(), get(move |state| data::<T>(state, tab)))
    });
    tabs.route("/", get(home::<T>))
        .route("/items/{item}", get(item::<T>))
        .route("/items/{item}/replicas/{node}", get(replica::<T>))
        .route(CONFLICTS, get(conflicts::<T>))
        .route(PERIPHERALS, get(peripherals::<T>))
        .route(EVENTS, get(events::<T>))
        .route("/ui/style.css", get(style))
        .route("/ui/live.js", get(script))
        .route("/ui/navigate.js", get(navigate))
        .route(LOGO, get(logo))
        .with_state(api.clone())
        .merge(bar::router(api.clone()))
        .merge(input::router(api.clone()))
        .merge(tv::router(api.clone()))
        .merge(actions::router(api))
}

/// The Data section's tabs, each a page of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DataTab {
    Items,
    Backups,
    Clouds,
    Databases,
}

impl DataTab {
    const ALL: [DataTab; 4] = [
        DataTab::Items,
        DataTab::Backups,
        DataTab::Clouds,
        DataTab::Databases,
    ];

    fn name(self) -> &'static str {
        match self {
            DataTab::Items => "Items",
            DataTab::Backups => "Backups",
            DataTab::Clouds => "Cloud Folders",
            DataTab::Databases => "Databases",
        }
    }

    fn href(self) -> &'static str {
        match self {
            DataTab::Items => ITEMS,
            DataTab::Backups => BACKUPS,
            DataTab::Clouds => CLOUDS,
            DataTab::Databases => DATABASES,
        }
    }

    /// The tab whose own page is at `path`, if one's is.
    fn at(path: &str) -> Option<DataTab> {
        DataTab::ALL.into_iter().find(|tab| tab.href() == path)
    }

    /// The tab the page at `path` is under, if it is in the Data section.
    /// Data Conflicts are between an Item's Replicas.
    fn of(path: &str) -> Option<DataTab> {
        if bar::within(path, CONFLICTS) {
            return Some(DataTab::Items);
        }
        DataTab::ALL
            .into_iter()
            .find(|tab| bar::within(path, tab.href()))
    }
}

/// The path of `item`'s page.
fn item_href(item: ItemId) -> String {
    format!("/items/{item}")
}

/// The path of the page of `replica` of `item`.
fn replica_href(item: ItemId, replica: &ReplicaStatus) -> String {
    format!(
        "/items/{item}/replicas/{}",
        percent_encode(replica.node.as_str())
    )
}

async fn style() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        include_str!("ui/style.css"),
    )
}

async fn logo() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "image/svg+xml")],
        include_str!("ui/logo.svg"),
    )
}

async fn script() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        include_str!("ui/live.js"),
    )
}

async fn navigate() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        include_str!("ui/navigate.js"),
    )
}

/// Says `changed` after each change, once its burst settles, and every
/// [`TICK`] regardless. The event carries no data: pages fetch themselves
/// again, so that each read is authorized as it happens.
async fn events<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let changes = api.changes.subscribe();
    let updates = stream::unfold(changes, |mut changes| async move {
        tokio::select! {
            changed = changes.changed() => {
                // The daemon is stopping.
                changed.ok()?;
                tokio::time::sleep(SETTLE).await;
                changes.mark_unchanged();
            }
            () = tokio::time::sleep(TICK) => {}
        }
        // An event with no data isn't delivered.
        let event = Event::default().event("changed").data("changed");
        Some((Ok(event), changes))
    });
    // Some browsers wait for body bytes before reporting the stream open.
    // A comment starts it without asking the page to fetch itself again.
    let opening = stream::once(async { Ok(Event::default().comment("connected")) });
    Sse::new(opening.chain(updates))
}

/// What a page is, which decides what its head loads and how its
/// content sits under the bar. Its body names it, so that a page's script
/// can tell when the page at its address has become another kind.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// It keeps itself current.
    Live,
    /// A form's post answers with it, and it stays as it is: fetching its
    /// address again would ask for a form's action.
    Outcome,
    /// Remote Input's controls, which fill the screen.
    Controls,
    /// A TV's remote.
    Remote,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Live => "live",
            Kind::Outcome => "outcome",
            Kind::Controls => "controls",
            Kind::Remote => "remote",
        }
    }
}

impl<T> Api<T> {
    /// What the bar shows of this daemon besides its status.
    fn here(&self) -> Here {
        let connected = self
            .bluetooth
            .as_ref()
            .and_then(bluetooth::Bluetooth::connected);
        Here {
            port: self.port,
            connected: connected.map_or_else(bar::Connected::unknown, bar::Connected::new),
        }
    }
}

/// Where the page at `path` is: under the pages above it.
fn place<'a>(status: &Status, path: &'a str) -> Place<'a> {
    let trail = above(path)
        .iter()
        .filter_map(|above| crumb(status, above))
        .collect();
    Place { path, trail }
}

/// The paths of the pages above the page at `path`, from its section's own
/// page down: a section's own page and Data's tabs have none, any other page
/// in it has the section's, and a Replica's also has its Item's.
fn above(path: &str) -> Vec<String> {
    let section = Section::of(path).href();
    if path == section || DataTab::at(path).is_some() {
        return Vec::new();
    }
    let item = path
        .strip_prefix(ITEMS)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.split_once('/'))
        .and_then(|(item, _)| item.parse().ok());
    [section.to_owned()]
        .into_iter()
        .chain(item.map(item_href))
        .collect()
}

/// A breadcrumb to the page at `path`, if it is there, named as the
/// sidebar names a section, its tab names it, or its heading does.
fn crumb(status: &Status, path: &str) -> Option<bar::Crumb> {
    let label = if let Some(section) = Section::at(path) {
        section.name().to_owned()
    } else if let Some(tab) = DataTab::at(path) {
        tab.name().to_owned()
    } else if path == CONFLICTS {
        "Data conflicts".to_owned()
    } else {
        status.items.iter().find_map(|item| {
            if item_href(item.id) == path {
                return Some(item.name.clone());
            }
            let replica = item
                .replicas
                .iter()
                .find(|replica| replica_href(item.id, replica) == path)?;
            Some(format!(
                "{} on {}",
                item.name,
                node_name(status, &replica.node)
            ))
        })?
    };
    Some(bar::Crumb {
        href: path.to_owned(),
        label,
    })
}

/// A page titled `title`, at `place`, which keeps itself current.
fn page(
    status: &Status,
    here: &Here,
    place: Place,
    title: &str,
    code: StatusCode,
    main: Markup,
) -> Response {
    any_page(status, here, place, title, code, Kind::Live, main)
}

/// The page a form's post answers with, under the form's page, `back`, and
/// the pages above that.
fn outcome_page(
    status: &Status,
    here: &Here,
    back: &str,
    title: &str,
    code: StatusCode,
    main: Markup,
) -> Response {
    let mut place = place(status, back);
    place.trail.extend(crumb(status, back));
    any_page(status, here, place, title, code, Kind::Outcome, main)
}

/// A page of `kind` showing `content` under the bar, served by
/// `status.node`.
fn any_page(
    status: &Status,
    here: &Here,
    place: Place,
    title: &str,
    code: StatusCode,
    kind: Kind,
    content: Markup,
) -> Response {
    let me = node_name(status, &status.node);
    let markup = html! {
        (DOCTYPE)
        html lang="en" data-node=(status.node) {
            head {
                meta charset="utf-8";
                // Keep controls above the phone keyboard when the browser can resize the page.
                meta name="viewport"
                    content="width=device-width, initial-scale=1, viewport-fit=cover, interactive-widget=resizes-content";
                title { (title) " · heighliner on " (me) }
                @if https::installable() {
                    link rel="manifest" href="/manifest.webmanifest";
                    link rel="apple-touch-icon" href="/icon-192.png";
                }
                link rel="icon" type="image/svg+xml" href=(local(LOGO));
                link rel="stylesheet" href=(local("/ui/style.css"));
                script data-audio[crate::daemon::audio::enabled()] {
                    (maud::PreEscaped(include_str!("ui/icons.js")))
                }
                script type="module" src=(local("/ui/navigate.js")) {}
                @if kind == Kind::Live {
                    noscript { meta http-equiv="refresh" content=(TICK.as_secs()); }
                }
            }
            body data-kind=(kind.name()) {
                header { (bar::bar(status, here, &place)) }
                div.page {
                    (bar::sidebar(status, place.path))
                    main {
                        (bar::crumbs(&place))
                        (content)
                    }
                }
            }
        }
    };
    respond(code, markup)
}

/// A rendered page, held to [`POLICY`] and never cached.
fn respond(code: StatusCode, markup: Markup) -> Response {
    (
        code,
        [
            (header::CONTENT_SECURITY_POLICY, POLICY),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Html(markup.into_string()),
    )
        .into_response()
}

fn not_found(status: &Status, here: &Here, place: Place, what: &str) -> Response {
    let main = html! {
        h1 { "Not found" }
        p { (what) }
    };
    page(
        status,
        here,
        place,
        "Not found",
        StatusCode::NOT_FOUND,
        main,
    )
}

/// A Node's machine name, or its node ID if it isn't on the tailnet.
fn node_name(status: &Status, node: &crate::model::NodeId) -> String {
    status
        .nodes
        .iter()
        .find(|known| known.node == *node)
        .and_then(|known| known.name.clone())
        .or_else(|| {
            status
                .items
                .iter()
                .flat_map(|item| &item.replicas)
                .find(|replica| replica.node == *node)
                .and_then(|replica| replica.node_name.clone())
        })
        .unwrap_or_else(|| node.to_string())
}

/// The web UI of `node`, if it is on the tailnet.
fn node_url(node: &NodeStatus, port: u16) -> Option<String> {
    node.ip
        .map(|ip| https::node_url(&node.node, SocketAddr::new(ip, port)))
}

/// The Nodes other than this one that haven't left the Fleet, with the
/// address of each one's UI.
fn other_nodes(status: &Status, port: u16) -> Vec<(&NodeStatus, String)> {
    status
        .nodes
        .iter()
        .filter(|node| node.reach != Reach::Here && !node.departed)
        .filter_map(|node| Some((node, node_url(node, port)?)))
        .collect()
}

/// How long ago `then` was, as of `now`, at a glance.
fn ago(now: Timestamp, then: Timestamp) -> String {
    let secs = now.as_millis().saturating_sub(then.as_millis()) / 1000;
    match secs {
        0..60 => "just now".to_owned(),
        60..3600 => format!("{} min ago", secs / 60),
        3600..86_400 => format!("{} h ago", secs / 3600),
        86_400..172_800 => "1 day ago".to_owned(),
        _ => format!("{} days ago", secs / 86_400),
    }
}

/// How long until `then`, as of `now`, at a glance.
fn until(now: Timestamp, then: Timestamp) -> String {
    let secs = then.as_millis().saturating_sub(now.as_millis()) / 1000;
    match secs {
        0..3600 => "within the hour".to_owned(),
        3600..86_400 => format!("in {} h", secs / 3600),
        _ => format!("in {} days", secs / 86_400),
    }
}

/// `then`, as an age with its exact time on hover.
fn time_ago(now: Timestamp, then: Timestamp) -> Markup {
    html! { time datetime=(then) title=(then) { (ago(now, then)) } }
}

/// `bytes` in binary units, to three figures.
fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    let digits = if value < 10.0 { 1 } else { 0 };
    format!("{value:.digits$} {}", UNITS[unit])
}

fn role(role: Role) -> &'static str {
    match role {
        Role::Source => "source",
        Role::Mirror => "mirror",
        Role::Peer => "peer",
    }
}

/// Whether `replica`'s state is as last read from a Node that can't be
/// reached now.
fn is_stale(status: &Status, replica: &ReplicaStatus) -> bool {
    replica.node != status.node
        && !status
            .nodes
            .iter()
            .any(|node| node.node == replica.node && matches!(node.reach, Reach::Live { .. }))
}

/// A Replica's state, as a badge with what it means.
fn state(now: Timestamp, status: &Status, replica: &ReplicaStatus) -> Markup {
    let offline = status.offline(&replica.node);
    let stale = is_stale(status, replica);
    html! {
        span.state {
            @match &replica.state {
                None if offline => span.badge.idle { "waiting" },
                None => span.badge.unknown { "unknown" },
                Some(ReplicaState::Current) => {
                    span.badge.good { "current" }
                    @if !replica.every_sender {
                        " " span.note { "with the senders it reaches; not every one is connected" }
                    }
                },
                Some(ReplicaState::Syncing { files_left, bytes_left }) => {
                    span.badge.busy { "syncing" }
                    " " (files_left) " items, " (size(*bytes_left)) " left"
                }
                Some(ReplicaState::Behind { last_current, cause }) => {
                    span.badge.warn { "behind" }
                    " " (cause) "; "
                    @match last_current {
                        Some(at) => { "last current " (time_ago(now, *at)) }
                        None => "never confirmed current",
                    }
                }
                Some(ReplicaState::Error { message }) => {
                    span.badge.bad { "error" } " " (message)
                }
                Some(ReplicaState::Paused) => span.badge.idle { "paused" },
            }
            @if offline {
                " " span.note {
                    "Node offline"
                    @if let Some(at) = replica.state_read_at { ", as of " (time_ago(now, at)) }
                }
            } @else if stale {
                " "
                span.stale {
                    @match replica.state_read_at {
                        Some(at) => { "as of " (time_ago(now, at)) "; its Node is unreachable" }
                        None => "its Node hasn't been reached",
                    }
                }
            }
        }
    }
}

/// How a Backup last went at a destination, as a badge with what it means.
fn destination_state(
    now: Timestamp,
    reported: bool,
    source_offline: bool,
    shown: &DestinationStatus,
) -> Markup {
    html! {
        @match &shown.run {
            run if shown.waiting(source_offline) => {
                span.badge.idle { "waiting" }
                @if shown.receiver_offline { " " span.note { "receiver offline" } }
                @else if !source_offline { " " span.note { "retry pending" } }
                @if let Some(at) = run.as_ref().and_then(|run| run.snapshot_at) {
                    "; last snapshot " (time_ago(now, at))
                }
                @if run.as_ref().is_some_and(|run| run.missing.is_some()) {
                    " " span.badge.warn { "missing files" }
                }
            },
            None if !reported => span.badge.unknown { "unknown" },
            None => span.badge.unknown { "not tried yet" },
            Some(run) => {
                @match (&run.error, &run.missing) {
                    (Some(_), _) => {
                        span.badge.bad { "failed" } " " (time_ago(now, run.at))
                        @if run.failures > 1 { ", " (run.failures) " tries in a row" }
                        @if let Some(at) = run.snapshot_at { "; last snapshot " (time_ago(now, at)) }
                    }
                    (None, Some(_)) => {
                        span.badge.warn { "missing files" } " snapshot " (time_ago(now, run.at))
                    }
                    (None, None) => { span.badge.good { "snapshot" } " " (time_ago(now, run.at)) }
                }
            }
        }
        @if shown.retention.as_ref().is_some_and(|run| run.error.is_some()) {
            " " span.badge.bad { "retention failed" }
        }
    }
}

/// `all` by the name each Node gives its own, in order of the names.
fn by_name<'a, T, N: Ord>(
    all: &'a [T],
    name: impl Fn(&'a T) -> &'a N,
) -> BTreeMap<&'a N, Vec<&'a T>> {
    let mut named: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for one in all {
        named.entry(name(one)).or_default().push(one);
    }
    named
}

/// What all of `values` are, if they are alike.
fn common<T: PartialEq>(values: impl IntoIterator<Item = T>) -> Option<T> {
    let mut values = values.into_iter();
    let first = values.next()?;
    values.all(|value| value == first).then_some(first)
}

/// Whether what `node` says of itself is current.
fn is_live(status: &Status, node: &crate::model::NodeId) -> bool {
    *node == status.node
        || status
            .nodes
            .iter()
            .any(|known| known.node == *node && matches!(known.reach, Reach::Live { .. }))
}

/// The Backups named `name`, one for each Node that declares it, with how
/// each last went at each destination. What they have in common is said
/// once.
fn backup_card(
    now: Timestamp,
    status: &Status,
    name: &BackupName,
    backups: &[&BackupStatus],
) -> Markup {
    let taken = |backup: &BackupStatus| backup.taken(", ");
    let kept = |backup: &BackupStatus| format!("{}; keeps {}", backup.schedule, backup.keep);
    let sent = |backup: &BackupStatus| {
        let to: Vec<_> = backup
            .destinations
            .iter()
            .map(|to| to.destination.as_str())
            .collect();
        format!("to {}", to.join(", "))
    };
    let facts: [&dyn Fn(&BackupStatus) -> String; 3] = [&taken, &kept, &sent];
    let (shared, own): (Vec<_>, Vec<_>) = facts
        .into_iter()
        .partition(|fact| common(backups.iter().map(|backup| fact(backup))).is_some());
    html! {
        li.card {
            p.title { (name) }
            @if let Some(first) = backups.first() {
                @for fact in &shared { p.note { (fact(first)) } }
            }
            ul.by-node {
                @for backup in backups {
                    li {
                        p {
                            (backup.node_name.as_deref().unwrap_or(backup.node.as_str()))
                            @if backup.departed { " " span.badge.idle { "departed" } }
                            @if backup.unscheduled.is_some() { " " span.badge.bad { "can't run" } }
                        }
                        div {
                            @for fact in &own { p.note { (fact(backup)) } }
                            (backup_state(now, status, backup))
                        }
                    }
                }
            }
        }
    }
}

/// How `backup` last went at each destination.
fn backup_state(now: Timestamp, status: &Status, backup: &BackupStatus) -> Markup {
    let offline = status.offline(&backup.node);
    // Only the Node, unless the Backup has another destination there.
    let label = |to: &str| {
        let node = to.split_once(':').map_or(to, |(node, _)| node);
        let there = |other: &&DestinationStatus| {
            other
                .destination
                .split_once(':')
                .is_some_and(|(other, _)| other == node)
        };
        let count = backup.destinations.iter().filter(there).count();
        if count > 1 {
            to.to_owned()
        } else {
            node.to_owned()
        }
    };
    html! {
        ul.replicas {
            @for shown in &backup.destinations {
                li { (label(&shown.destination)) " " (destination_state(now, backup.reported, offline, shown)) }
            }
        }
        @if offline {
            p.note {
                "Node offline"
                @if let Some(at) = backup.read_at { "; last read " (time_ago(now, at)) }
            }
        } @else if !is_live(status, &backup.node) {
            (unreachable(now, backup.read_at))
        } @else if !backup.reported {
            p.stale { "Its Node doesn't say how its Backups go; it may run an older version" }
        }
    }
}

/// How old what is shown of a Node that can't be reached is.
fn unreachable(now: Timestamp, read_at: Option<Timestamp>) -> Markup {
    html! {
        p.stale {
            @match read_at {
                Some(at) => { "As of " (time_ago(now, at)) "; its Node is unreachable" }
                None => "Its Node hasn't been reached",
            }
        }
    }
}

/// The Cloud Folders named `name`, one for each Node that declares it:
/// where each is on both sides and how it goes. What they have in common
/// is said once.
fn cloud_card(
    now: Timestamp,
    status: &Status,
    name: &CloudName,
    clouds: &[&CloudStatus],
) -> Markup {
    let place = |shown: &CloudStatus| format!("{} and {}", shown.cloud.place(), shown.cloud.path);
    let shared_place = common(clouds.iter().map(|shown| place(shown)));
    let displaced = |shown: &CloudStatus| shown.state.as_ref()?.displaced.clone();
    let shared_displaced = common(clouds.iter().filter_map(|shown| displaced(shown)));
    let displaced_note = |path: &str| {
        html! {
            p.note { "Files that syncing replaced or deleted: " code { (path) } }
        }
    };
    html! {
        li.card {
            p.title { (name) }
            @if let Some(place) = &shared_place { p.note { (place) } }
            @if let Some(path) = &shared_displaced { (displaced_note(path)) }
            ul.by-node {
                @for shown in clouds {
                    li {
                        p {
                            (shown.node_name())
                            @if shown.departed { " " span.badge.idle { "departed" } }
                        }
                        div {
                            @if shared_place.is_none() { p.note { (place(shown)) } }
                            (cloud_state(now, status, shown))
                            @if shared_displaced.is_none() && let Some(path) = displaced(shown) {
                                (displaced_note(&path))
                            }
                        }
                    }
                }
            }
        }
    }
}

/// How a Cloud Folder goes and, on its own Node's page, a button to sync it
/// now.
fn cloud_state(now: Timestamp, status: &Status, shown: &CloudStatus) -> Markup {
    let (name, cloud) = (&shown.name, &shown.cloud);
    let here = shown.node == status.node;
    let syncing = shown.state.as_ref().and_then(|state| state.syncing_since);
    let trouble = shown
        .state
        .as_ref()
        .and_then(|state| state.trouble.as_ref())
        .filter(|_| !cloud.paused);
    let set_up = trouble.is_none_or(|trouble| trouble.kind != TroubleKind::Disabled);
    html! {
        p {
            @if cloud.paused {
                span.badge.idle { "paused" }
            } @else if let Some(since) = syncing {
                span.badge.busy { "syncing" } " " span.note { "started " (time_ago(now, since)) }
            } @else if let Some(trouble) = trouble {
                @match trouble.kind {
                    TroubleKind::Login => span.badge.bad { "not logged in" },
                    TroubleKind::Approval => span.badge.warn { "waiting for you" },
                    TroubleKind::Files => span.badge.warn { "some files not synced" },
                    TroubleKind::Disabled | TroubleKind::Failed => span.badge.bad { "not syncing" },
                }
            } @else if shown.state.as_ref().is_some_and(|state| state.synced_at.is_some()) {
                span.badge.good { "in sync" }
            } @else {
                span.badge.unknown { "not synced yet" }
            }
            @if let Some(at) = shown.state.as_ref().and_then(|state| state.synced_at) {
                " " span.note { "last synced " (time_ago(now, at)) }
            }
        }
        @if let Some(trouble) = trouble {
            p.note { (trouble.message) }
            @if let Some(Remedy { lead, command }) = remedy(trouble.kind, name) {
                p.note { "To go on, " (lead) " " code { (command) } " on " (shown.node_name()) }
            }
        }
        @if let Some(state) = &shown.state {
            @if state.conflicts > 0 {
                p {
                    span.badge.warn { (count(state.conflicts as u64, "conflicting file", "conflicting files")) }
                    " " span.note { "changed on both sides; delete or rename each once you've kept what you need" }
                }
                ul.replicas {
                    @for path in &state.conflicting { li { code { (crate::cli::quoted(path)) } } }
                }
                @if state.conflicts > state.conflicting.len() {
                    p.note { "and " (state.conflicts - state.conflicting.len()) " more" }
                }
            }
            @if let Some(documents) = state.documents.filter(|documents| *documents > 0) {
                p.note {
                    (count(documents, "Google document", "Google documents"))
                    " not synced, as only files are"
                }
            }
        }
        @if !is_live(status, &shown.node) && !shown.departed {
            (unreachable(now, shown.read_at))
        } @else if shown.state.is_none() && !shown.departed {
            p.stale { "Its Node hasn't said how it goes" }
        }
        @if here && set_up && !cloud.paused && syncing.is_none() {
            div.actions {
                form.inline method="post" action=(local(actions::sync_cloud(name))) {
                    button aria-label=(format!("Sync {name} now")) { "Sync now" }
                }
            }
        }
    }
}

/// `n` things, as `one` or `many` of them.
fn count(n: u64, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// A pull's state, as a badge with what it means, and whether its source
/// is offline. A pull caught up says nothing of the Database's other
/// copies.
fn pull_state(status: &Status, pull: &PullStatus) -> Markup {
    html! {
        @match pull.state {
            state if state.caught_up() => span.badge.good { "caught up" },
            PullState::Running { pending, write_failures } => {
                span.badge.busy { "running" } " "
                @match pending {
                    Some(0) => "every change read",
                    Some(pending) => { (count(pending, "change", "changes")) " to read" }
                    None => span.note { "progress unknown" },
                }
                @if write_failures > 0 {
                    " " span.badge.bad { (count(write_failures, "document", "documents")) " not written" }
                    " " span.note { "since the pull began" }
                }
            }
            PullState::Paused => span.badge.idle { "paused" },
            PullState::Missing => span.badge.warn { "no job" },
            PullState::Starting => span.badge.busy { "starting" },
            PullState::Retrying { errors } => {
                span.badge.bad { "failing" }
                @if errors > 0 { " " (count(errors, "error", "errors")) " in a row" }
            }
            PullState::Stopped => { span.badge.bad { "stopped" } " " span.note { "by CouchDB" } }
            PullState::Unknown => span.badge.unknown { "unknown" },
        }
        @if status.offline(&pull.source) { " " span.note { "source offline" } }
    }
}

/// A Database's documents with unresolved conflicts, which its
/// applications resolve, naming only their IDs. When each was first seen
/// isn't shown, since that restarts with the daemon.
fn document_conflicts(conflicts: Option<&DocumentConflicts>) -> Markup {
    html! {
        @match conflicts {
            None => p { span.badge.unknown { "conflicts unknown" } },
            Some(conflicts) if conflicts.count == 0 => {},
            Some(conflicts) => {
                p {
                    span.badge.warn {
                        (count(conflicts.count as u64, "document", "documents")) " with conflicts"
                    }
                    " " span.note { "for its applications to resolve" }
                }
                ul.replicas {
                    @for doc in conflicts.documents.iter().take(DocumentConflicts::SHOWN) {
                        li {
                            code { (crate::cli::quoted(&doc.id)) } " "
                            span.note { (doc.revisions) " revisions" }
                        }
                    }
                }
                @let shown = conflicts.documents.len().min(DocumentConflicts::SHOWN);
                @if conflicts.count > shown {
                    p.note { "and " (conflicts.count - shown) " more" }
                }
            }
        }
    }
}

/// A Database this Node declares: how its local name holds it, each pull
/// into it and its conflicts, as last checked, then `actions`.
fn database_card(
    now: Timestamp,
    status: &Status,
    database: &DatabaseStatus,
    actions: Markup,
) -> Markup {
    html! {
        li.card {
            p.title {
                (database.name)
                @if database.paused { " " span.badge.idle { "paused" } }
            }
            p.note { "UUID " code { (database.id) } }
            @match &database.checked {
                None => p { span.badge.unknown { "not checked yet" } },
                Some(checked) => {
                    @match checked.placement {
                        Placement::Placed => {},
                        Placement::HoldsOther { id } => p {
                            span.badge.bad { "not placed" } " "
                            (database.name) " holds Database " code { (id) }
                        },
                        Placement::Unmarked => p {
                            span.badge.bad { "not placed" } " "
                            (database.name) " holds documents heighliner didn't place there"
                        },
                        Placement::Unknown => p { span.badge.unknown { "placement unknown" } },
                    }
                    @if checked.pulls.is_empty() {
                        p.note { "No other Node declares it" }
                    } @else {
                        ul.replicas {
                            @for pull in &checked.pulls {
                                li {
                                    "from "
                                    (pull.source_name.clone().unwrap_or_else(|| node_name(status, &pull.source)))
                                    @if status.departed(&pull.source) { " " span.badge.idle { "departed" } }
                                    " " (pull_state(status, pull))
                                }
                            }
                        }
                    }
                    (document_conflicts(checked.conflicts.as_ref()))
                    p.note { "Checked " (time_ago(now, checked.at)) }
                }
            }
            (actions)
        }
    }
}

/// Pausing, resuming and removing `database` on this Node, `here`, which
/// the forms name by UUID. `shared` is whether a Node still in the Fleet
/// declares it too, so it could be joined again once removed.
fn database_actions(
    status: &Status,
    here: &str,
    database: &DatabaseStatus,
    shared: bool,
) -> Markup {
    let name = database.name.as_str();
    let (paused, label) = if database.paused {
        ("false", "Resume replication")
    } else {
        ("true", "Pause replication")
    };
    // A Backup names Databases by their local names on its own Node.
    let backups: Vec<&BackupStatus> = status
        .backups
        .iter()
        .filter(|backup| {
            backup.node == status.node && backup.databases.iter().any(|named| named == name)
        })
        .collect();
    html! {
        @if database.paused {
            p.note { "Replication is paused here. That alone doesn't change local access to it." }
        }
        // Each card has these controls, so their names say which Database.
        div.actions {
            form.inline method="post" action=(local(actions::database_paused(database.id))) {
                input type="hidden" name="paused" value=(paused);
                button aria-label=(format!("{label} of {name}")) { (label) }
            }
            details.confirm {
                summary.danger aria-label=(format!("Remove {name}")) { "Remove" }
                p.note {
                    (here) " stops replicating it, and once its Database Clients' accounts there are next updated, they can't make new requests to it. Nothing is deleted: whatever "
                    code { (name) } " holds on " (here) " stays there."
                }
                @for backup in &backups {
                    p.callout {
                        "Backup " (backup.name) " on " (here) " dumps " (name) ". Once "
                        (name) " is removed, every run of " (backup.name) " fails"
                        @if !backup.paths.is_empty() { ", its paths included," }
                        " until "
                        // A Backup must take something.
                        @if backup.paths.is_empty() && backup.databases.len() == 1 {
                            (backup.name) " is removed from "
                        } @else {
                            (name) " is taken out of its " code { "databases" } " in "
                        }
                        (here) "'s config file."
                    }
                }
                @if !shared {
                    p.note {
                        "No other Node in the Fleet declares it, so the Databases tab can't join it again. Keep its UUID, "
                        code { (database.id) } ". Once no Node declares it, "
                        code { "heighliner db create " (name) " " (here) " --id " (database.id) }
                        " declares it again."
                    }
                }
                (button(&actions::remove_database(database.id), &[], &format!("Remove {name} from {here}")))
            }
        }
    }
}

fn replication(now: Timestamp, replication: &Replication) -> Markup {
    html! {
        @match replication {
            Replication::Full => span.badge.good { "fully replicated" },
            Replication::Unconfirmed { oldest } => {
                span.badge.warn { "not confirmed fully replicated" }
                " "
                span.note {
                    @match oldest {
                        Some(at) => { "oldest confirmation " (time_ago(now, *at)) }
                        None => "a replica was never confirmed current",
                    }
                }
            }
        }
    }
}

/// An Item's flags, as badges.
fn flags(item: &ItemStatus) -> Markup {
    html! {
        @if item.paused { " " span.badge.idle { "paused" } }
        @if item.inconsistent { " " span.badge.warn { "replicas disagree" } }
        @if item.duplicate_name { " " span.badge.warn { "name shared" } }
    }
}

fn direction(status: &Status, item: &ItemStatus) -> String {
    match &item.direction {
        Some(Direction::OneWay { source }) => format!("one-way from {}", node_name(status, source)),
        Some(Direction::TwoWay) => "two-way".to_owned(),
        None => item.no_direction().to_owned(),
    }
}

/// The Fleet badge and Node switcher dot share a color and label.
fn reach_label(node: &NodeStatus) -> (&'static str, &'static str) {
    match node.reach {
        _ if node.offline && !node.departed => ("idle", "offline"),
        Reach::Here => ("good", "this Node"),
        Reach::Live { .. } => ("good", "reachable"),
        Reach::Unreachable { .. } => ("warn", "unreachable"),
        Reach::Incompatible { .. } => ("bad", "can't talk"),
    }
}

fn reach(now: Timestamp, node: &NodeStatus) -> Markup {
    let (color, label) = reach_label(node);
    html! {
        span.badge.(color) { (label) }
        @match &node.reach {
            _ if node.offline && !node.departed => {},
            Reach::Here | Reach::Live { .. } => {},
            Reach::Unreachable { read_at } => {
                " "
                span.note {
                    @match read_at {
                        Some(at) => { "last read " (time_ago(now, *at)) }
                        None => "never reached",
                    }
                }
            }
            Reach::Incompatible { protocol } => {
                " "
                span.note {
                    "speaks protocol " (protocol) ", not " (protocol::MAJOR) "; "
                    @if *protocol < protocol::MAJOR { "upgrade it" } @else { "upgrade this Node" }
                }
            }
        }
        @if node.departed { " " span.badge.idle { "departed" } }
    }
}

/// A button that posts `fields` to `action`, one of [`actions`]' paths.
fn button(action: &str, fields: &[(&str, &str)], label: &str) -> Markup {
    html! {
        form.inline method="post" action=(local(action)) {
            @for (name, value) in fields { input type="hidden" name=(name) value=(value); }
            button { (label) }
        }
    }
}

/// An action that takes a second step: opening `summary` shows what it
/// does and its button.
fn confirmed(summary: Markup, explanation: &str, button: Markup) -> Markup {
    html! {
        details.confirm {
            (summary)
            p.note { (explanation) }
            (button)
        }
    }
}

/// A choice of the Nodes something can be placed on, this one first.
fn node_select(status: &Status) -> Markup {
    html! {
        select name="node" {
            @for node in &status.nodes {
                @if !node.departed && !matches!(node.reach, Reach::Incompatible { .. }) {
                    option value=(node.node) selected[node.reach == Reach::Here] {
                        (node_name(status, &node.node))
                    }
                }
            }
        }
    }
}

/// Pausing or resuming, posted to `action`, and coming `back`.
fn pause_button(action: &str, paused: bool, back: &str) -> Markup {
    let (value, label) = if paused {
        ("false", "Resume")
    } else {
        ("true", "Pause")
    };
    button(action, &[("paused", value), ("back", back)], label)
}

fn track_form(status: &Status) -> Markup {
    html! {
        details.form {
            summary { "Track a directory" }
            form.stack method="post" action=(local(actions::TRACK)) {
                label { "Node " (node_select(status)) }
                label {
                    "Path "
                    input name="path" required placeholder="/srv/photos or ~/docs";
                }
                label { "Name " input name="name" placeholder="the path's last part"; }
                label.check { input type="checkbox" name="one_way"; " One-way, from this replica" }
                label {
                    "Excludes, one per line "
                    textarea name="excludes" rows="2" {}
                }
                label {
                    "Keep displaced versions for "
                    input name="retention_days" type="number" min="1" placeholder="the Retention Window";
                    " days"
                }
                p.note { "The files already at the path become the item's." }
                button { "Track" }
            }
        }
    }
}

async fn home<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let (status, conflicts) = tokio::join!(api.status(), api.list_conflicts());
    let status = &status;
    let alerts = bar::alerts(status, &conflicts);
    let now = Timestamp::now();
    let main = html! {
        h1 { "Fleet" }
        @if !alerts.is_empty() {
            section.alerts {
                h2 { "Alerts" }
                ul { @for alert in &alerts { li { (bar::alert(alert)) } } }
            }
        }
        section {
            h2 { "Nodes" }
            ul.cards.nodes {
                @for node in &status.nodes {
                    li.card {
                        p.title {
                            @match (&node.reach, node_url(node, api.port)) {
                                (Reach::Here, _) | (_, None) => { (node_name(status, &node.node)) }
                                (_, Some(url)) => a href=(url) { (node_name(status, &node.node)) },
                            }
                        }
                        p { (reach(now, node)) }
                        @if node.departed {
                            details.confirm {
                                summary.danger { "Forget Node" }
                                p.note {
                                    "Remove all this Node's Replicas, Database Declarations, Backups, Apps, links and Cloud Folders from the Fleet. Local data and snapshots stay. If the Node returns, its configuration applies again."
                                }
                                form method="post" action=(local(actions::FORGET)) {
                                    input type="hidden" name="node" value=(node.node);
                                    label.check {
                                        input type="checkbox" name="confirm" required;
                                        " Remove all declarations on this Node"
                                    }
                                    button { "Forget Node" }
                                }
                            }
                        }
                    }
                }
            }
        }
    };
    let place = place(status, "/");
    page(status, &api.here(), place, "Fleet", StatusCode::OK, main)
}

/// A tab of the Data section, with the alerts about what it shows. The other
/// tabs count theirs.
async fn data<T: LocalApi + Clone>(State(api): State<Api<T>>, tab: DataTab) -> Response {
    let (status, conflicts) = tokio::join!(api.status(), api.list_conflicts());
    let status = &status;
    let now = Timestamp::now();
    let alerts = bar::alerts(status, &conflicts);
    let about = |tab| {
        alerts
            .iter()
            .filter(move |alert| alert.href.and_then(DataTab::of) == Some(tab))
    };
    let main = html! {
        h1 { "Data" }
        nav.tabs aria-label="Data" {
            @for other in DataTab::ALL {
                @let count = about(other).count();
                a href=(local(other.href())) aria-current=[(other == tab).then_some("page")]
                    aria-label=[bar::alert_label(other.name(), count)] {
                    (other.name())
                    @if count > 0 { " " span.badge.warn { (count) } }
                }
            }
        }
        @for alert in about(tab) {
            p.callout.alert {
                @if alert.href == Some(tab.href()) { (alert.text) } @else { (bar::alert(alert)) }
            }
        }
        @match tab {
            DataTab::Items => (items(now, status)),
            DataTab::Backups => {
                @if status.backups.is_empty() { p.note { "No Node declares a Backup." } }
                ul.cards {
                    @for (name, backups) in by_name(&status.backups, |backup| &backup.name) {
                        (backup_card(now, status, name, &backups))
                    }
                }
            }
            DataTab::Clouds => {
                @if status.clouds.is_empty() { p.note { "No Node declares a Cloud Folder." } }
                ul.cards {
                    @for (name, clouds) in by_name(&status.clouds, |cloud| &cloud.name) {
                        (cloud_card(now, status, name, &clouds))
                    }
                }
            }
            DataTab::Databases => (databases(now, status, &api)),
        }
    };
    let place = place(status, tab.href());
    page(status, &api.here(), place, tab.name(), StatusCode::OK, main)
}

fn items(now: Timestamp, status: &Status) -> Markup {
    html! {
        @if status.items.is_empty() {
            p.note { "No items are tracked." }
        }
        (track_form(status))
        ul.cards {
            @for item in &status.items {
                li.card {
                    p.title {
                        a href=(local(item_href(item.id))) { (item.name) }
                        (flags(item))
                    }
                    p.note { (direction(status, item)) }
                    p { (replication(now, &item.replication)) }
                    ul.replicas {
                        @for replica in &item.replicas {
                            li {
                                a href=(local(replica_href(item.id, replica))) {
                                    (node_name(status, &replica.node))
                                }
                                " " (state(now, status, replica))
                            }
                        }
                    }
                }
            }
        }
    }
}

/// This Node's Databases, which it holds only if it runs its local CouchDB.
fn databases<T: LocalApi + Clone>(now: Timestamp, status: &Status, api: &Api<T>) -> Markup {
    let here = node_name(status, &status.node);
    if api.database_health.is_none() {
        return html! {
            p.note {
                (here) " doesn't run its local CouchDB, so it can't hold Databases. To have it, "
                (super::api::ENABLE_DATABASES) "."
            }
        };
    }
    let config = api.db.lock().unwrap().config();
    let elsewhere = declared_elsewhere(&config, status);
    html! {
        h2 { "Databases on " (here) }
        @if status.databases.is_empty() {
            p.note { "This Node declares no Databases." }
        }
        (database_forms(&here, &joinable(&config, status, &elsewhere)))
        ul.cards {
            @for database in &status.databases {
                @let actions = database_actions(status, &here, database, elsewhere.contains(&database.id));
                (database_card(now, status, database, actions))
            }
        }
    }
}

/// The Databases that Nodes still in the Fleet, other than the one
/// answering `status`, declare.
fn declared_elsewhere(config: &Config, status: &Status) -> BTreeSet<DatabaseId> {
    config
        .databases
        .iter()
        .filter(|(node, _)| **node != status.node && !status.departed(node))
        .flat_map(|(_, declared)| declared.values().map(|declaration| declaration.id))
        .collect()
}

/// The Databases the Node answering `status` can join: those `elsewhere`
/// that it doesn't declare, each with the name most Nodes give it.
fn joinable(
    config: &Config,
    status: &Status,
    elsewhere: &BTreeSet<DatabaseId>,
) -> BTreeSet<(DatabaseName, DatabaseId)> {
    let mine: BTreeSet<DatabaseId> = config
        .databases
        .get(&status.node)
        .into_iter()
        .flat_map(|declared| declared.values().map(|declaration| declaration.id))
        .collect();
    elsewhere
        .iter()
        .filter(|id| !mine.contains(id))
        .filter_map(|&id| Some((config.database_name(id)?.clone(), id)))
        .collect()
}

/// Declaring a Database on this Node, `here`: a new one, or one of
/// `joinable`, which the form names by UUID.
fn database_forms(here: &str, joinable: &BTreeSet<(DatabaseName, DatabaseId)>) -> Markup {
    html! {
        details.form {
            summary { "Create a Database" }
            form.stack method="post" action=(local(actions::CREATE_DATABASE)) {
                p.note { "A new, empty Database on " (here) ". Other Nodes join it from their own Databases tab." }
                label {
                    "Local name "
                    input name="name" required autocapitalize="none" spellcheck="false" placeholder="notes";
                }
                button { "Create" }
            }
        }
        @if !joinable.is_empty() {
            details.form {
                summary { "Join a Database" }
                form.stack method="post" action=(local(actions::JOIN_DATABASE)) {
                    p.note { "Declare on " (here) " a Database other Nodes declare. " (here) " then pulls its documents from them." }
                    label {
                        "Database "
                        select name="database" required {
                            option value="" { "Choose one" }
                            @for (name, id) in joinable { option value=(id) { (name) " · " (id) } }
                        }
                    }
                    label {
                        "Local name "
                        input name="name" autocapitalize="none" spellcheck="false" placeholder="the name most Nodes give it";
                    }
                    button { "Join" }
                }
            }
        }
    }
}

/// Pausing, resuming and removing `replica` of `item`, coming `back`.
fn replica_actions(item: &ItemStatus, replica: &ReplicaStatus, back: &str) -> Markup {
    let node = replica.node.as_str();
    html! {
        div.actions {
            // A Departed Node's can only be removed.
            @if !replica.departed {
                (pause_button(&actions::replica_paused(item.id, node), replica.paused, back))
            }
            (confirmed(
                html! { summary.danger { "Remove" } },
                "It stops syncing. Its files stay where they are.",
                button(&actions::remove(item.id, node), &[], "Remove this replica"),
            ))
        }
    }
}

/// The Item `id` names in `status`.
fn find_item<'a>(status: &'a Status, id: &str) -> Option<&'a ItemStatus> {
    let id: ItemId = id.parse().ok()?;
    status.items.iter().find(|item| item.id == id)
}

async fn item<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(id): Path<String>,
    uri: Uri,
) -> Response {
    let status = &api.status().await;
    let place = place(status, uri.path());
    let Some(item) = find_item(status, &id) else {
        let what = "No item has that ID; it may have been untracked.";
        return not_found(status, &api.here(), place, what);
    };
    let href = item_href(item.id);
    let now = Timestamp::now();
    let main = html! {
        h1 { (item.name) (flags(item)) }
        @if item.inconsistent {
            p.callout {
                "Its replicas give it different settings, or roles that don't fit together; "
                a href=(local(ITEMS)) { "the Items tab's alerts" } " say how. Each Node uses its own settings."
            }
        }
        @if item.duplicate_name {
            p.callout {
                "Another item is also named " q { (item.name) } ". They are separate items; "
                "name them by ID on the command line."
            }
        }
        p { (replication(now, &item.replication)) }
        div.actions {
            // Only Replicas on Nodes that haven't departed can be paused or
            // resumed: Pause if any of them is running, Resume if any is
            // paused.
            @for paused in [false, true] {
                @if item.replicas.iter().any(|replica| !replica.departed && replica.paused == paused) {
                    (pause_button(&actions::item_paused(item.id), paused, &href))
                }
            }
            (confirmed(
                html! { summary.danger { "Untrack" } },
                "Every replica stops syncing. Their files stay where they are.",
                button(&actions::untrack(item.id), &[], &format!("Untrack {}", item.name)),
            ))
        }
        dl {
            dt { "ID" } dd { code { (item.id) } }
            dt { "Direction" } dd { (direction(status, item)) }
            dt { "Excludes" }
            dd {
                @if item.excludes.is_empty() { "none" }
                @for pattern in &item.excludes { code { (pattern) } " " }
            }
            dt { "Displaced versions kept" }
            dd {
                @match item.retention_days {
                    Some(days) => { (days) " days" }
                    None => "for the Retention Window",
                }
            }
        }
        h2 { "Replicas" }
        @if item.replicas.is_empty() { p.note { "It has no replicas." } }
        ul.cards {
            @for replica in &item.replicas {
                li.card {
                    p.title {
                        a href=(local(replica_href(item.id, replica))) { (node_name(status, &replica.node)) }
                        " " span.note { (role(replica.role)) }
                        @if replica.paused { " " span.badge.idle { "paused" } }
                        @if replica.departed { " " span.badge.idle { "departed" } }
                    }
                    p.path { code { (replica.path) } }
                    p { (state(now, status, replica)) }
                    (replica_actions(item, replica, &href))
                }
            }
        }
        details.form {
            summary { "Add a replica" }
            form.stack method="post" action=(local(actions::replicas(item.id))) {
                label { "Node " (node_select(status)) }
                label {
                    "Path "
                    input name="path" required placeholder="/srv/photos or ~/docs";
                }
                label.check { input type="checkbox" name="mirror"; " Mirror: receives only" }
                label.check {
                    input type="checkbox" name="adopt";
                    " Adopt the files already at the path, merging them with the item's"
                }
                p.note { "Without adopting, the path must be empty or not exist yet." }
                button { "Add" }
            }
        }
    };
    page(status, &api.here(), place, &item.name, StatusCode::OK, main)
}

async fn replica<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path((id, node)): Path<(String, String)>,
    uri: Uri,
) -> Response {
    let status = &api.status().await;
    let place = place(status, uri.path());
    let Some(item) = find_item(status, &id) else {
        let what = "No item has that ID; it may have been untracked.";
        return not_found(status, &api.here(), place, what);
    };
    let Some(replica) = item
        .replicas
        .iter()
        .find(|replica| replica.node.as_str() == node)
    else {
        let what = "That item has no replica there; it may have been removed.";
        return not_found(status, &api.here(), place, what);
    };
    let conflicts = if replica.node == status.node {
        let mut listed = api.list_conflicts().await;
        listed.conflicts.retain(|conflict| conflict.item == item.id);
        Some(listed)
    } else {
        None
    };
    let href = replica_href(item.id, replica);
    let now = Timestamp::now();
    let node = status.nodes.iter().find(|known| known.node == replica.node);
    let name = node_name(status, &replica.node);
    let main = html! {
        h1 { a href=(local(item_href(item.id))) { (item.name) } " on " (name) }
        p { (state(now, status, replica)) }
        (replica_actions(item, replica, &href))
        dl {
            dt { "Node" }
            dd {
                (name) " " code { (replica.node) }
                @if let Some(node) = node { " " (reach(now, node)) }
            }
            dt { "Path" } dd { code { (replica.path) } }
            dt { "Role" } dd { (role(replica.role)) }
            dt { "Paused" } dd { @if replica.paused { "yes" } @else { "no" } }
            dt { "Last confirmed current" }
            dd {
                @match replica.confirmed_at {
                    Some(at) => (time_ago(now, at)),
                    None => "never",
                }
            }
            @if let Some(at) = replica.state_read_at {
                dt { "State read" } dd { (time_ago(now, at)) }
            }
        }
        h2 { "Data conflicts" }
        @match &conflicts {
            Some(listed) => (conflict_list(now, listed, &href)),
            None => p.note {
                "Its data conflicts are kept on its Node. "
                @if let Some(url) = node.and_then(|node| node_url(node, api.port)) {
                    a href={ (url) "conflicts" } { "Review them there" } "."
                }
            },
        }
    };
    let title = format!("{} on {name}", item.name);
    page(status, &api.here(), place, &title, StatusCode::OK, main)
}

/// This Node's Data Conflicts, to keep or swap, coming `back`.
fn conflict_list(now: Timestamp, listed: &api::Conflicts, back: &str) -> Markup {
    html! {
        @if listed.conflicts.is_empty() && listed.errors.is_empty() {
            p.note { "None." }
        }
        ul.cards {
            @for conflict in &listed.conflicts {
                li.card {
                    p.title {
                        a href=(local(item_href(conflict.item))) { (conflict.item_name) }
                        " " code { (conflict.path) }
                    }
                    p {
                        "Device " code { (conflict.winner) } "'s change won at " (conflict.local_time()) ", its local time. "
                        "The other change is kept until "
                        time datetime=(conflict.expires_at) title=(conflict.expires_at) {
                            (until(now, conflict.expires_at))
                        }
                        "."
                    }
                    p.note { "Version " code { (conflict.version) } }
                    @let item = conflict.item.to_string();
                    @let fields = [("item", item.as_str()), ("version", conflict.version.as_str()), ("back", back)];
                    div.actions {
                        (button(actions::KEEP, &fields, "Keep the file"))
                        (button(actions::SWAP, &fields, "Swap in the other change"))
                    }
                }
            }
        }
        @for error in &listed.errors {
            p.callout { "Can't read the conflicts of " (error) }
        }
    }
}

async fn conflicts<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let (status, listed) = tokio::join!(api.status(), api.list_conflicts());
    let status = &status;
    let now = Timestamp::now();
    let main = html! {
        h1 { "Data conflicts on " (node_name(status, &status.node)) }
        p.note {
            "When two replicas change a file at once, Syncthing keeps one change as the file. "
            "The other is kept here, out of the item, until it expires."
        }
        p.note {
            "Keeping leaves the file as it is. Swapping makes the other change the file's "
            "content again, and Syncthing sends it to the other replicas. Either way, the "
            "side that isn't the file is kept until it expires."
        }
        (conflict_list(now, &listed, CONFLICTS))
    };
    let place = place(status, CONFLICTS);
    page(
        status,
        &api.here(),
        place,
        "Data conflicts",
        StatusCode::OK,
        main,
    )
}

/// `peripheral`'s card: each Node it is paired with, with connecting,
/// disconnecting and forgetting it there, the Nodes it can be paired
/// with, and a choice of name when its Nodes name it differently.
fn peripheral_card(view: &Peripherals, peripheral: &Peripheral) -> Markup {
    let aliases = peripheral.aliases();
    let address = peripheral.address.as_str();
    html! {
        p.title { (peripheral.alias) " " span.note { code { (peripheral.address) } } }
        @if aliases.len() > 1 {
            div.callout {
                p { "Its Nodes name it differently. Pick one name for all of them:" }
                ul.replicas {
                    @for (alias, nodes) in &aliases {
                        @let fields = [("peripheral", address), ("action", "name"), ("alias", *alias)];
                        @let names: Vec<&str> = nodes.iter().map(|node| view.node_name(node)).collect();
                        li {
                            q { (alias) } " " span.note { "on " (names.join(", ")) } " "
                            (button(actions::PERIPHERAL, &fields, "Use this name"))
                        }
                    }
                }
            }
        }
        ul.paired {
            @for on in &peripheral.paired {
                @let name = view.node_name(&on.node);
                @let node = ("node", on.node.as_str());
                li {
                    (name) " "
                    @if on.connected {
                        span.badge.good { "connected" }
                    } @else {
                        span.badge.idle { "not connected" }
                    }
                    div.actions {
                        @if on.connected {
                            (button(actions::PERIPHERAL, &[("peripheral", address), ("action", "disconnect"), node], "Disconnect"))
                        } @else {
                            (button(actions::PERIPHERAL, &[("peripheral", address), ("action", "handoff"), node], "Connect"))
                        }
                        (confirmed(
                            html! { summary.danger { "Forget" } },
                            &match (peripheral.paired.len(), view.not_shown().next()) {
                                (2.., _) => format!("It is unpaired from {name}. Pairing it again there needs it in pairing mode."),
                                (_, None) => format!("It is unpaired from {name}, the only Node it is paired with, so heighliner can't pair it again."),
                                (_, Some(_)) => format!("It is unpaired from {name}. No other Node that could be asked has it paired, so heighliner may not be able to pair it again."),
                            },
                            button(actions::PERIPHERAL, &[("peripheral", address), ("action", "forget"), node], &format!("Forget it on {name}")),
                        ))
                    }
                }
            }
            @for node in peripheral.pairable(&view.nodes) {
                @let name = view.node_name(&node.node);
                @let fields = [("peripheral", address), ("action", "pair"), ("node", node.node.as_str())];
                li {
                    (name) " " span.badge.unknown { "not paired" }
                    div.actions {
                        (confirmed(
                            html! { summary { "Pair" } },
                            &format!(
                                "Put it in pairing mode first. It is disconnected from the other Nodes, then {name} looks for it for {} seconds, pairs it and connects it.",
                                bluetooth::SCAN.as_secs()
                            ),
                            button(actions::PERIPHERAL, &fields, &format!("Pair it with {name}")),
                        ))
                    }
                }
            }
        }
    }
}

async fn peripherals<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = api.peripheral_status().await;
    let view = api.peripherals(status.clone()).await;
    let without: Vec<&str> = view
        .without_bluetooth()
        .map(|node| view.node_name(&node.node))
        .collect();
    let unknown: Vec<(&str, String)> = view
        .not_shown()
        .map(|(node, problem)| (view.node_name(&node.node), problem))
        .collect();
    let main = html! {
        h1 { "Peripherals" }
        p.note {
            "Bluetooth devices paired with the Fleet's Nodes. "
            "Connecting one on a Node disconnects it from the others."
        }
        @if view.peripherals.is_empty() {
            p.note { "No Node that could be asked has a Peripheral paired." }
        }
        ul.cards {
            @for peripheral in &view.peripherals {
                li.card { (peripheral_card(&view, peripheral)) }
            }
        }
        @if !without.is_empty() {
            p.note { "Without Bluetooth: " (without.join(", ")) }
        }
        @if !unknown.is_empty() {
            h2 { "Nodes not shown" }
            ul {
                @for (name, problem) in &unknown { li { (name) " " (problem) } }
            }
        }
    };
    let place = place(&status, PERIPHERALS);
    page(
        &status,
        &api.here(),
        place,
        "Peripherals",
        StatusCode::OK,
        main,
    )
}

pub(super) mod https;
use https::local;
mod actions;
mod bar;
mod input;
mod tv;

#[cfg(test)]
mod tests;

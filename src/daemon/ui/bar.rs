//! Shared navigation. A narrow screen keeps Apps, KB/M, TV and the
//! Bluetooth and Audio menus at the bottom. A wide screen keeps Apps
//! open beside the page and the menus in the top bar. Breadcrumbs
//! replace Back on wide screens.

use super::local;
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use maud::{Markup, html};

use super::actions;
use super::{
    BACKUPS, CONFLICTS, ITEMS, LOGO, PERIPHERALS, input, node_name, other_nodes, respond, tv,
};
use crate::api::{self, Peripherals, Status, Subject};
use crate::daemon::api::Api;
use crate::model::NodeId;
use crate::tailscale::LocalApi;

/// The Peripherals menu's contents, fetched each time it opens, since
/// asking the other Nodes for theirs can take seconds.
pub(super) const PERIPHERAL_MENU: &str = "/ui/peripheral-menu";

/// The Apps sidebar's contents with each app's alerts counted, fetched
/// each time it opens, or, where a wide screen keeps it open, as the page
/// loads or the screen widens, since reading the Data Conflicts can take
/// seconds.
pub(super) const APP_MENU: &str = "/ui/app-menu";

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(PERIPHERAL_MENU, get(peripheral_menu::<T>))
        .route(APP_MENU, get(app_menu_contents::<T>))
        .route("/ui/bar.js", get(script))
        .with_state(api)
}

async fn script() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        if crate::daemon::audio::enabled() {
            concat!(include_str!("bar.js"), "\n", include_str!("audio.js"))
        } else {
            include_str!("bar.js")
        },
    )
}

/// The UI's apps, in the sidebar's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum App {
    Home,
    Data,
    Peripherals,
    Kbm,
    Tv,
}

impl App {
    const ALL: [App; 5] = [App::Home, App::Data, App::Peripherals, App::Kbm, App::Tv];

    pub(super) fn name(self) -> &'static str {
        match self {
            App::Home => "Home",
            App::Data => "Data",
            App::Peripherals => "Peripherals",
            App::Kbm => "KB/M",
            App::Tv => "TV Remote",
        }
    }

    fn icon(self) -> Markup {
        icon(match self {
            App::Home => &["M3 10l9-7 9 7v11h-7v-7h-4v7H3z"],
            App::Data => &["M3 5h7l2 3h9v12H3z"],
            App::Peripherals => BLUETOOTH,
            App::Kbm => {
                &["M2 5h20v14H2zM6 9h.1m4 0h.1m4 0h.1m4 0h.1M6 12h.1m4 0h.1m4 0h.1m4 0h.1M8 15h8"]
            }
            App::Tv => &["M2 4h20v13H2zM8 21h8"],
        })
    }

    /// The app's own page.
    pub(super) fn href(self) -> &'static str {
        match self {
            App::Home => "/",
            App::Data => ITEMS,
            App::Peripherals => PERIPHERALS,
            App::Kbm => input::PAGE,
            App::Tv => tv::PAGE,
        }
    }

    /// The app whose own page is at `path`, if one's is.
    pub(super) fn at(path: &str) -> Option<App> {
        App::ALL.into_iter().find(|app| app.href() == path)
    }

    /// The app the page at `path` is in.
    pub(super) fn of(path: &str) -> App {
        let within = |root: &str| {
            path.strip_prefix(root)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        };
        if within(ITEMS) || within(CONFLICTS) {
            App::Data
        } else if within(PERIPHERALS) {
            App::Peripherals
        } else if within(input::PAGE) {
            App::Kbm
        } else if within(tv::PAGE) {
            App::Tv
        } else {
            App::Home
        }
    }
}

/// Where a page is: its path, and the pages above it, from its app's own
/// page down, which its breadcrumbs lead to. An app's own page has none
/// above it; any other's Back leads to the last.
#[derive(Clone, Debug)]
pub(super) struct Place<'a> {
    pub path: &'a str,
    pub trail: Vec<Crumb>,
}

/// A page a breadcrumb leads to, and what it calls it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Crumb {
    pub href: String,
    pub label: String,
}

impl Place<'_> {
    /// The page Back leads to, unless this is an app's own page.
    fn back(&self) -> Option<&Crumb> {
        self.trail.last()
    }
}

/// What the bar needs of the daemon serving it besides its status.
pub(super) struct Here {
    /// The port its UI is served on, as every Node's is.
    pub port: u16,
    pub connected: Connected,
    pub links: Vec<(String, String)>,
}

/// The aliases of the Peripherals connected to this Node, as the bar
/// names them: `None` if unknown, such as when it has no adapter.
pub(super) struct Connected(Option<Vec<String>>);

impl Connected {
    pub fn new(aliases: impl IntoIterator<Item = String>) -> Self {
        let mut aliases: Vec<String> = aliases.into_iter().collect();
        aliases.sort_by_cached_key(|alias| (alias.to_lowercase(), alias.clone()));
        Self(Some(aliases))
    }

    pub fn unknown() -> Self {
        Self(None)
    }

    /// Whether this Node's Bluetooth is unavailable, which the button
    /// shows muted, though its menu still says why.
    fn unavailable(&self) -> bool {
        self.0.is_none()
    }

    /// The Peripherals button's title, naming every one connected.
    fn title(&self) -> String {
        match self.0.as_deref() {
            None => "Peripherals: unavailable on this Node".to_owned(),
            Some([]) => "Peripherals: none connected".to_owned(),
            Some(aliases) => format!("Peripherals: {} connected", aliases.join(", ")),
        }
    }
}

/// Something that wants the user's attention, shown on Home, and counted
/// against its app, if it has one, in the Apps sidebar.
pub(super) struct Alert {
    pub app: Option<App>,
    pub text: String,
    pub href: Option<&'static str>,
}

/// Everything wanting the user's attention on this Node: the Fleet's
/// problems, each counted against the app it is about, and this Node's
/// Data Conflicts.
pub(super) fn alerts(status: &Status, conflicts: &api::Conflicts) -> Vec<Alert> {
    let problems = status.problems.iter().map(|problem| {
        let (app, href) = match problem.about {
            Subject::Fleet => (None, None),
            Subject::Item => (Some(App::Data), Some(ITEMS)),
            Subject::Backup => (Some(App::Data), Some(BACKUPS)),
        };
        Alert {
            app,
            text: problem.text.clone(),
            href,
        }
    });
    problems.chain(conflict_alerts(conflicts)).collect()
}

/// This Node's Data Conflicts to review, or that can't be read.
fn conflict_alerts(conflicts: &api::Conflicts) -> Vec<Alert> {
    let count = match conflicts.conflicts.len() {
        0 => None,
        1 => Some("1 data conflict on this Node to review".to_owned()),
        count => Some(format!("{count} data conflicts on this Node to review")),
    };
    let unreadable = (!conflicts.errors.is_empty())
        .then(|| "Some of this Node's data conflicts can't be read".to_owned());
    count
        .into_iter()
        .chain(unreadable)
        .map(|text| Alert {
            app: Some(App::Data),
            text,
            href: Some(CONFLICTS),
        })
        .collect()
}

/// `alert`, linked to where it can be dealt with.
pub(super) fn alert(alert: &Alert) -> Markup {
    html! {
        @match alert.href {
            Some(href) => a href=(local(href)) { (alert.text) },
            None => (alert.text),
        }
    }
}

/// Icons, as the lines they draw on a 24-pixel square.
const EXTERNAL: &[&str] = &["M14 4h6v6M20 4l-10 10", "M10 5H4v15h15v-6"];
const APPS: &[&str] = &["M4 4h6v6H4zM14 4h6v6h-6zM4 14h6v6H4zM14 14h6v6h-6z"];
const BACK: &[&str] = &["M15 18l-6-6 6-6"];
pub(super) const MENU: &[&str] = &["M6 9l6 6 6-6"];
const SPEAKER_MUTED: &[&str] = &["M3 9h4l5-4v14l-5-4H3z", "M16 9l6 6m0-6-6 6"];
const SPEAKER: &[&str] = &["M3 9h4l5-4v14l-5-4H3z", "M16 9q3 3 0 6", "M19 5q7 7 0 14"];
const MIC: &[&str] = &[
    "M9 5a3 3 0 0 1 6 0v6a3 3 0 0 1-6 0z",
    "M5 10v1a7 7 0 0 0 14 0v-1M12 18v4",
];
const MIC_MUTED: &[&str] = &[
    "M9 5a3 3 0 0 1 6 0v5M9 9v2a3 3 0 0 0 4 3",
    "M5 10v1a7 7 0 0 0 12 5M19 12v-2M12 18v4M2 2l20 20",
];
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
/// The connection's states: connecting, a ring; connected, a dot, drawn by
/// a line with no length; lost, a cross.
const RING: &[&str] = &["M17 12a5 5 0 1 1-10 0a5 5 0 1 1 10 0"];
const DOT: &[&str] = &["M12 12h0"];
const CROSS: &[&str] = &["M8 8l8 8", "M16 8l-8 8"];

/// An icon of `paths`, for a control its title names.
pub(super) fn icon(paths: &[&str]) -> Markup {
    html! {
        svg.icon viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor"
            stroke-width="2" stroke-linecap="round" stroke-linejoin="round" {
            @for d in paths { path d=(d) {} }
        }
    }
}

/// The heading and dismiss button of a menu shown as a bottom sheet.
pub(super) fn sheet_heading(id: &str, title: &str) -> Markup {
    html! {
        div.sheet-heading {
            (title)
            button type="button" popovertarget=(id) popovertargetaction="hide" aria-label="Close" {
                (icon(&["M6 6l12 12M6 18L18 6"]))
            }
        }
    }
}

/// The bar of the page at `place`, served by `status.node`, and its menus.
pub(super) fn bar(status: &Status, here: &Here, place: &Place) -> Markup {
    html! {
        div.bar {
            @if let Some(back) = place.back() {
                a #up .icon-button href=(local(&back.href)) title="Back" {
                    (icon(BACK)) span.label { "Back" }
                }
            }
            // On narrow screens Back takes the logo's place within an app.
            a.logo.icon-button href=(local(App::Home.href())) title=(App::Home.name()) {
                img src=(local(LOGO)) alt="";
            }
            button.host type="button" popovertarget="nodes" title="Switch Node" {
                span { (node_name(status, &status.node)) }
                @if super::https::forwarded() {
                    span role="img" title="Forwarded" aria-label="Forwarded" { "⇄" }
                }
                (icon(MENU))
            }
            // Shown once the page's script starts keeping its connection.
            span.connection hidden role="img" data-state="connecting" title="Connecting"
                aria-label="Connecting" {
                span.connecting { (icon(RING)) span.label { "Connecting" } }
                span.connected { (icon(DOT)) span.label { "Connected" } }
                span.lost { (icon(CROSS)) span.label { "Lost" } }
            }
            nav.quick aria-label="Quick access" {
                button.icon-button type="button" popovertarget="apps" title="Apps" {
                    (icon(APPS)) span.caption { "Apps" }
                }
                @for (app, label) in [(App::Kbm, "KB/M"), (App::Tv, "TV")] {
                    a.icon-button href=(local(app.href())) title=(app.name())
                        aria-current=[(App::of(place.path) == app).then_some("page")] {
                        (app.icon()) span.caption { (label) }
                    }
                }
                button #peripherals-button .icon-button.peripherals type="button"
                    data-unavailable[here.connected.unavailable()]
                    popovertarget="peripherals" title=(here.connected.title()) {
                    span.available { (icon(BLUETOOTH)) }
                    span.unavailable { (icon(&["M12 8V2l5 5-2 2M7 17l3-3M12 12l5 5-5 5V12M3 3l18 18"])) }
                    span.caption { "Bluetooth" }
                }
                button #audio-button .icon-button type="button" disabled popovertarget="audio" title="Audio" {
                    span.silent { (icon(SPEAKER_MUTED)) }
                    span.low { (icon(&["M3 9h4l5-4v14l-5-4H3z", "M16 9q3 3 0 6"])) }
                    span.high { (icon(SPEAKER)) }
                    span.caption { "Audio" }
                }
            }
            // Shown where the browser can make the page fullscreen.
            button.icon-button.fullscreen type="button" disabled title="Fullscreen"
                aria-pressed="false" {
                span.enter { (icon(ENTER_FULLSCREEN)) }
                span.exit { (icon(EXIT_FULLSCREEN)) }
            }
            // Notices from the page's script.
            p.note.bar-note role="status" {}
        }
        div #nodes .menu popover {
            (sheet_heading("nodes", "Switch Node"))
            (super::https::connection(place.path))
            (node_menu(status, here.port, place.path))
        }
        div #audio .menu popover data-src=(local(api::AUDIO)) {
            (sheet_heading("audio", "Audio"))
            @for (kind, label, on, off) in [
                ("output", "Output", SPEAKER, SPEAKER_MUTED),
                ("input", "Input", MIC, MIC_MUTED),
            ] {
                fieldset data-kind=(kind) {
                    legend { (label) }
                    ul aria-label=(label) {}
                    p.note { "None available" }
                    div.controls {
                        input type="range" min="0" max="100" aria-label=(format!("{label} volume"));
                        output {}
                        button type="button" disabled title=(format!("Mute {kind}")) {
                            span.on { (icon(on)) }
                            span.off { (icon(off)) }
                        }
                    }
                }
            }
            p.failed role="alert" {}
        }
        div #peripherals .menu popover data-src=(local(PERIPHERAL_MENU)) {
            (sheet_heading("peripherals", "Bluetooth"))
            div.peripheral-list {
                p.note { a href=(local(PERIPHERALS)) { "Peripherals" } }
            }
        }
    }
}

/// The breadcrumbs above the content of a page within an app, which a
/// wide screen shows in place of the bar's Back.
pub(super) fn crumbs(place: &Place) -> Markup {
    html! {
        @if !place.trail.is_empty() {
            nav.crumbs aria-label="Breadcrumbs" {
                ol { @for crumb in &place.trail { li { a href=(local(&crumb.href)) { (crumb.label) } } } }
            }
        }
    }
}

/// The Apps sidebar of the page at `path`, which Apps opens, or which a
/// wide screen keeps open beside the page.
pub(super) fn sidebar(path: &str, links: &[(String, String)]) -> Markup {
    html! {
        div #apps .menu popover data-src=(local(APP_MENU)) {
            (sheet_heading("apps", "Apps"))
            (app_menu(Some(App::of(path)), &[], links))
        }
    }
}

/// The apps, `here` marked, each with how many alerts it has.
fn app_menu(here: Option<App>, alerts: &[Alert], links: &[(String, String)]) -> Markup {
    html! {
        ul {
            @for app in App::ALL {
                @let count = alerts.iter().filter(|alert| alert.app == Some(app)).count();
                @let alerts = match count {
                    0 => None,
                    1 => Some(format!("{}, 1 alert", app.name())),
                    count => Some(format!("{}, {count} alerts", app.name())),
                };
                li {
                    a href=(local(app.href())) aria-current=[(Some(app) == here).then_some("page")]
                        aria-label=[alerts] {
                        (app.icon()) (app.name())
                        @if count > 0 { " " span.badge.warn { (count) } }
                    }
                }
            }
            @for (name, url) in links {
                li { a href=(url) { (name) (icon(EXTERNAL)) } }
            }
        }
    }
}

/// The sidebar's apps with their alerts counted, marking none: bar.js
/// takes only the counts.
async fn app_menu_contents<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let (status, conflicts) = tokio::join!(api.status(), api.list_conflicts());
    respond(
        StatusCode::OK,
        app_menu(None, &alerts(&status, &conflicts), &[]),
    )
}

fn reach_dot(color: &str, label: &str) -> Markup {
    html! { span.reach.(color) role="img" aria-label=(label) title=(label) {} }
}

/// The menu of Nodes: this one, and the others, each linking to the page at
/// `path` on its own UI.
fn node_menu(status: &Status, port: u16, path: &str) -> Markup {
    let others = other_nodes(status, port);
    // Keep an explicit Node switch on that Node even if all its TVs are elsewhere.
    let path = if path == tv::PAGE {
        "tv#available-tvs"
    } else {
        path.trim_start_matches('/')
    };
    html! {
        ul {
            li {
                span aria-current="page" {
                    (reach_dot("good", "reachable"))
                    (node_name(status, &status.node))
                }
                span.badge.good { "this Node" }
            }
            @for (node, url) in &others {
                @let (color, label) = super::reach_label(node);
                li {
                    a href={ (url) (path) } {
                        (reach_dot(color, label))
                        (node_name(status, &node.node))
                    }
                }
            }
        }
        @if others.is_empty() { p.note { "No other Node is on the tailnet." } }
    }
}

/// The Peripherals paired with this Node, `me`, each with a button to
/// connect it here unless it is, which disconnects it from the others,
/// and a hidden copy of the button title and availability for bar.js.
pub(super) fn peripheral_menu_contents(view: &Peripherals, me: &NodeId) -> Markup {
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
    let connected = if problem.is_some() {
        Connected::unknown()
    } else {
        Connected::new(
            here.iter()
                .filter(|(_, on)| on.connected)
                .map(|(_, on)| on.alias.clone()),
        )
    };
    html! {
        span #connected-here hidden data-unavailable[connected.unavailable()]
            title=(connected.title()) {}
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
                        (super::button(actions::PERIPHERAL, &[
                            ("peripheral", peripheral.address.as_str()),
                            ("action", "handoff"),
                            ("node", me.as_str()),
                        ], "Connect"))
                    }
                }
            }
        }
        p.note { a href=(local(PERIPHERALS)) { "Manage" } }
    }
}

async fn peripheral_menu<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Response {
    let status = api.peripheral_status().await;
    let me = status.node.clone();
    let view = api.peripherals(status).await;
    respond(StatusCode::OK, peripheral_menu_contents(&view, &me))
}

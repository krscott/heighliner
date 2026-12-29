use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use tower::ServiceExt;

use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::app::AppState;
use crate::config::{Change, ConfigDb};
use crate::config_file::Edits;
use crate::daemon::Daemon;
use crate::input::{RemoteInput, VirtualInput};
use crate::model::{AbsPath, Direction, Replica, Role};
use crate::tailscale::UserId;
use crate::tailscale::fake::{Fake, device};

const ITEM: ItemId = ItemId::from_u128(1);

async fn daemon(dir: &std::path::Path) -> Daemon<Fake> {
    let fake = Fake::new(device("laptop", UserId::new(1), "127.0.0.1"));
    Daemon::open(fake, dir, 1).await.unwrap()
}

fn track(daemon: &Daemon<Fake>, name: &str) {
    let mut replica = Replica::new(AbsPath::new("/srv/docs").unwrap(), name, Role::Peer);
    replica.adopt = true;
    daemon
        .api()
        .edit_for_another(&Edits::Replicas(vec![(ITEM, Change::Add(replica))]))
        .unwrap();
}

/// The breadcrumbs of a page under `trail`'s pages, each its path and
/// name.
fn crumbs(trail: &[(&str, &str)]) -> String {
    let crumbs: String = trail
        .iter()
        .map(|(href, label)| format!("<li><a href=\"{href}\">{label}</a></li>"))
        .collect();
    format!("<nav class=\"crumbs\" aria-label=\"Breadcrumbs\"><ol>{crumbs}</ol></nav>")
}

/// The status, headers and body of the page at `path`.
async fn get_page(daemon: &Daemon<Fake>, path: &str) -> (StatusCode, header::HeaderMap, String) {
    let request = Request::get(path).body(Body::empty()).unwrap();
    let response = router(daemon.api()).oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    (
        parts.status,
        parts.headers,
        String::from_utf8(body.to_vec()).unwrap(),
    )
}

#[tokio::test]
async fn navigation_can_load_every_page_module() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (code, _, script) = get_page(&daemon, "/ui/navigate.js").await;
    assert_eq!(code, StatusCode::OK);
    for name in ["bar", "live", "input", "tv"] {
        assert!(script.contains(&format!(r#"from "./{name}.js""#)));
        let (code, headers, _) = get_page(&daemon, &format!("/ui/{name}.js")).await;
        assert_eq!(code, StatusCode::OK, "{name}");
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "text/javascript; charset=utf-8"
        );
    }
}

#[tokio::test]
async fn home_shows_the_nodes_and_data_the_items() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    track(&daemon, "<b>docs</b>");
    let (code, headers, home) = get_page(&daemon, "/").await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_SECURITY_POLICY], POLICY);
    let icons = include_str!("icons.js");
    let hash = openssl::base64::encode_block(&openssl::sha::sha256(icons.as_bytes()));
    assert!(
        POLICY.contains(&format!("'sha256-{hash}'")),
        "Allow icons.js with 'sha256-{hash}'"
    );
    assert!(home.contains(&format!(
        ">{icons}</script><script type=\"module\" src=\"/ui/navigate.js\">"
    )));
    assert!(home.contains("this Node"), "{home}");
    assert!(home.contains("<noscript><meta http-equiv=\"refresh\""));
    assert!(home.contains("<body data-kind=\"live\">"), "{home}");
    assert!(home.contains(r#"disabled popovertarget="audio""#));
    assert!(home.contains(api::AUDIO));
    for (kind, label) in [("input", "Input"), ("output", "Output")] {
        assert!(home.contains(&format!(
            r#"<fieldset data-kind="{kind}"><legend>{label}</legend><ul aria-label="{label}">"#
        )));
    }
    assert!(!home.contains("docs"), "{home}");

    let (code, _, data) = get_page(&daemon, ITEMS).await;
    assert_eq!(code, StatusCode::OK);
    // Names are escaped.
    assert!(data.contains("&lt;b&gt;docs&lt;/b&gt;"), "{data}");
    assert!(data.contains(&format!("href=\"/items/{ITEM}\"")));
    assert!(data.contains("not confirmed fully replicated"));
    assert!(data.contains("<noscript><meta http-equiv=\"refresh\""));
}

#[test]
fn each_page_is_in_a_section() {
    for (path, app) in [
        ("/", Section::Home),
        ("/items", Section::Data),
        ("/items/x/replicas/n-a", Section::Data),
        ("/conflicts", Section::Data),
        ("/backups", Section::Data),
        ("/clouds", Section::Data),
        ("/databases", Section::Data),
        ("/databases-old", Section::Home),
        ("/peripherals", Section::Peripherals),
        ("/input", Section::Kbm),
        ("/tv/living-room", Section::Tv),
        ("/tvs", Section::Home),
        ("/inputs", Section::Home),
        ("/nowhere", Section::Home),
    ] {
        assert_eq!(Section::of(path), app, "{path}");
    }
}

#[test]
fn the_bar_switches_to_the_same_page_on_another_node() {
    let node = |id: &str, name: &str, ip: Option<&str>, reach| crate::api::NodeStatus {
        node: crate::model::NodeId::new(id).unwrap(),
        name: Some(name.to_owned()),
        ip: ip.map(|ip| ip.parse().unwrap()),
        departed: false,
        offline: false,
        reach,
    };
    let mut status = Status {
        node: crate::model::NodeId::new("n-laptop").unwrap(),
        nodes: vec![
            node("n-laptop", "laptop", Some("100.64.0.1"), Reach::Here),
            node(
                "n-nas",
                "nas",
                Some("100.64.0.2"),
                Reach::Unreachable { read_at: None },
            ),
        ],
        items: Vec::new(),
        backups: Vec::new(),
        databases: Vec::new(),
        menus: Vec::new(),
        clouds: Vec::new(),
        problems: Vec::new(),
    };
    let item = format!("/items/{ITEM}");
    let here = bar::Here {
        port: 7130,
        connected: bar::Connected::new([]),
    };
    let place = Place {
        path: &item,
        trail: vec![bar::Crumb {
            href: ITEMS.to_owned(),
            label: "Data".to_owned(),
        }],
    };
    let bar = bar::bar(&status, &here, &place).into_string();
    assert!(
        bar.contains(&format!("href=\"http://100.64.0.2:7130/items/{ITEM}\"")),
        "{bar}"
    );
    // Detail pages keep quick access alongside Back.
    assert!(bar.contains("href=\"/items\" title=\"Back\""), "{bar}");
    assert!(bar.contains("popovertarget=\"apps\""), "{bar}");
    for app in [Section::Kbm, Section::Tv] {
        assert!(
            bar.contains(&format!("href=\"{}\" title=\"{}\"", app.href(), app.name())),
            "{bar}"
        );
    }

    let home = Place {
        path: "/",
        trail: Vec::new(),
    };
    let bar = bar::bar(&status, &here, &home).into_string();
    assert!(bar.contains("href=\"http://100.64.0.2:7130/\""), "{bar}");
    assert!(bar.contains("popovertarget=\"apps\""), "{bar}");
    assert!(bar.contains(r#"title="reachable"></span>laptop"#), "{bar}");

    let live = Reach::Live {
        read_at: Timestamp::now(),
    };
    for (reach, offline, color, label) in [
        (
            Reach::Unreachable { read_at: None },
            false,
            "warn",
            "unreachable",
        ),
        (
            Reach::Incompatible { protocol: 0 },
            false,
            "bad",
            "can't talk",
        ),
        (live.clone(), false, "good", "reachable"),
        (live, true, "idle", "offline"),
    ] {
        status.nodes[1].reach = reach;
        status.nodes[1].offline = offline;
        let bar = bar::bar(&status, &here, &home).into_string();
        assert!(bar.contains(&format!(
            r#"class="reach {color}" role="img" aria-label="{label}" title="{label}"></span>nas"#
        )), "{bar}");
    }
}

/// The part of `html` with each Node's Apps and links.
fn node_menus(html: &str) -> &str {
    let (_, menus) = html.split_once(r#"<div class="node-menus">"#).unwrap();
    menus.split_once("</div>").unwrap().0
}

#[tokio::test]
async fn the_sidebar_follows_the_nodes_config() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(crate::config_file::DEFAULT_NAME);
    std::fs::write(
        &file,
        r#"[links]
Jellyfin = "http://media:8096/web/#/home"
"a & b" = "https://example.org/?a=1&b=2"

[apps.gallery]
port = 7241
local_port = 1
"#,
    )
    .unwrap();
    let daemon = daemon(dir.path()).await;
    let (_, _, body) = get_page(&daemon, "/").await;
    assert!(!body.contains(":7241/"), "it isn't served yet: {body}");
    let served = daemon.declarations.lock().unwrap().apps();
    let served = served.into_iter().map(|(name, app)| (name, (app, Ok(()))));
    daemon.app_outcomes.send_replace(served.collect());
    for path in ["/", bar::APP_MENU] {
        let (_, _, body) = get_page(&daemon, path).await;
        let menus = node_menus(&body);
        let entries = [
            r#"<a href="https://example.org/?a=1&amp;b=2"><span>a &amp; b</span>"#,
            r#"<span>gallery</span><span class="note">not running</span>"#,
            r#"<a href="http://media:8096/web/#/home"><span>Jellyfin</span>"#,
        ]
        .map(|entry| {
            menus
                .find(entry)
                .unwrap_or_else(|| panic!("{entry}: {menus}"))
        });
        assert!(entries.is_sorted(), "{menus}");
        assert!(menus.contains(":7241/\""), "{menus}");
    }

    std::fs::write(file, "").unwrap();
    daemon.reload().unwrap();
    daemon.reload().unwrap();
    let (_, _, body) = get_page(&daemon, "/").await;
    assert_eq!(node_menus(&body), "");
}

#[test]
fn the_sidebar_groups_apps_by_node() {
    let app = |name: &str, state| crate::api::AppStatus {
        name: name.parse().unwrap(),
        url: Some(format!("https://{name}.example/")),
        local_port: 8000.try_into().unwrap(),
        state,
    };
    let menu = |node: &str, live, state| crate::api::MenuStatus {
        node: crate::model::NodeId::new(format!("n-{node}")).unwrap(),
        node_name: Some(node.to_owned()),
        live,
        apps: vec![app(&format!("on-{node}"), state)],
        links: BTreeMap::new(),
    };
    let error = AppState::Error {
        message: "port taken".to_owned(),
    };
    let status = status_with_menus(vec![
        menu("desk", true, Some(AppState::Running)),
        menu("nas", true, Some(error)),
        menu("away", false, Some(AppState::NotRunning)),
        menu("old", true, None),
    ]);
    let sidebar = bar::sidebar(&status, "/").into_string();
    let sections: Vec<&str> = node_menus(&sidebar).split_inclusive("</section>").collect();
    let [desk, nas, away, old] = sections[..] else {
        panic!("{sidebar}");
    };
    assert!(desk.contains("<h3>desk</h3>"), "{desk}");
    assert!(!desk.contains("note"), "{desk}");
    assert!(nas.contains(r#"title="port taken""#), "{nas}");
    assert!(nas.contains(r#"<span class="note">error</span>"#), "{nas}");
    assert!(
        away.starts_with("<section data-unreachable>") && away.contains("offline"),
        "{away}"
    );
    // What it last said may no longer be so.
    assert!(!away.contains("not running"), "{away}");
    assert!(!old.contains("note"), "{old}");
}

fn status_with_menus(menus: Vec<crate::api::MenuStatus>) -> Status {
    Status {
        node: crate::model::NodeId::new("n-laptop").unwrap(),
        nodes: Vec::new(),
        items: Vec::new(),
        backups: Vec::new(),
        databases: Vec::new(),
        menus,
        clouds: Vec::new(),
        problems: Vec::new(),
    }
}

fn assert_current_section(html: &str, href: &str, name: &str) {
    let start = format!(r#"<a href="{href}" aria-current="page">"#);
    let link = html
        .split_once(&start)
        .and_then(|(_, rest)| rest.split_once("</a>"));
    assert!(
        link.is_some_and(|(label, _)| label.ends_with(&format!("</svg>{name}"))),
        "{html}"
    );
}

#[test]
fn the_sidebar_marks_the_pages_section() {
    let status = status_with_menus(Vec::new());
    let sidebar = bar::sidebar(&status, "/").into_string();
    assert_current_section(&sidebar, "/", "Home");
    assert!(
        sidebar.contains(&format!("data-src=\"{}\"", bar::APP_MENU)),
        "{sidebar}"
    );
    // Detail pages still mark their section.
    let sidebar = bar::sidebar(&status, &format!("/items/{ITEM}")).into_string();
    assert_current_section(&sidebar, "/items", "Data");
}

#[test]
fn the_bar_names_the_peripherals_connected() {
    let status = status_with_menus(Vec::new());
    let render = |connected| {
        let here = bar::Here {
            port: 7130,
            connected,
        };
        let place = Place {
            path: ITEMS,
            trail: vec![bar::Crumb {
                href: "/".to_owned(),
                label: "Home".to_owned(),
            }],
        };
        bar::bar(&status, &here, &place).into_string()
    };
    let bar = |connected: &[&str]| {
        render(bar::Connected::new(
            connected.iter().map(|alias| (*alias).to_owned()),
        ))
    };

    // Wide screens show the Back label beside its icon.
    let unknown = render(bar::Connected::unknown());
    assert!(
        unknown.contains("<span class=\"label\">Back</span>"),
        "{unknown}"
    );
    // Unknown, as when this Node has no adapter: muted, still opening the
    // menu, which says why.
    assert!(
        unknown.contains("data-unavailable popovertarget=\"peripherals\""),
        "{unknown}"
    );
    assert!(
        unknown.contains("title=\"Peripherals: unavailable on this Node\""),
        "{unknown}"
    );

    let none = bar(&[]);
    assert!(
        none.contains("title=\"Peripherals: none connected\""),
        "{none}"
    );

    let three = bar(&["Pad", "Mouse", "keyboard"]);
    assert!(
        three.contains("title=\"Peripherals: keyboard, Mouse, Pad connected\""),
        "{three}"
    );
}

#[test]
fn the_peripheral_menu_names_those_connected_here_only_as_read() {
    use crate::api::{BluetoothNode, BluetoothState, PairedOn, Peripheral, Peripherals};
    let me = crate::model::NodeId::new("n-laptop").unwrap();
    let view = |bluetooth, peripherals| Peripherals {
        nodes: vec![BluetoothNode {
            node: me.clone(),
            name: Some("laptop".to_owned()),
            bluetooth,
        }],
        peripherals,
    };
    let keyboard = Peripheral {
        address: "98:47:44:A6:21:19".parse().unwrap(),
        alias: "Q20 Work".to_owned(),
        paired: vec![PairedOn {
            node: me.clone(),
            alias: "Q20 Work".to_owned(),
            connected: true,
        }],
    };
    let menu = bar::peripheral_menu_contents(&view(BluetoothState::Ready, vec![keyboard]), &me)
        .into_string();
    assert!(
        menu.contains("title=\"Peripherals: Q20 Work connected\""),
        "{menu}"
    );

    let menu =
        bar::peripheral_menu_contents(&view(BluetoothState::Ready, Vec::new()), &me).into_string();
    assert!(
        menu.contains("<span id=\"connected-here\" hidden title=\"Peripherals: none connected\">"),
        "{menu}"
    );

    // Unknown, unlike when nothing is connected.
    let failed = BluetoothState::Failed {
        error: "BlueZ didn't answer in time".to_owned(),
    };
    let menu = bar::peripheral_menu_contents(&view(failed, Vec::new()), &me).into_string();
    assert!(
        menu.contains(
            "<span id=\"connected-here\" hidden data-unavailable \
             title=\"Peripherals: unavailable on this Node\">"
        ),
        "{menu}"
    );
    assert!(menu.contains("didn't answer in time"), "{menu}");
}

#[test]
fn offline_backups_wait_only_for_unanswered_attempts() {
    let now = Timestamp::now();
    let mut shown = DestinationStatus {
        destination: "nas:/b".into(),
        receiver_offline: true,
        off_node: true,
        run: Some(crate::backup::run::DestinationRun {
            at: now,
            error: Some("timeout".into()),
            miss: Some(crate::backup::run::Miss::Offline { tries: 33 }),
            missing: None,
            failures: 0,
            snapshot_at: Some(now),
            next_due: None,
        }),
        retention: None,
    };
    let render =
        |shown: &DestinationStatus| destination_state(now, true, false, shown).into_string();
    let waiting = render(&shown);
    assert!(
        waiting.contains(">waiting<")
            && waiting.contains("receiver offline")
            && waiting.contains("last snapshot"),
        "{waiting}"
    );
    assert!(!waiting.contains("failed") && !waiting.contains("tries"));
    shown.receiver_offline = false;
    assert!(render(&shown).contains("retry pending"));
    shown.run.as_mut().unwrap().miss = Some(crate::backup::run::Miss::Unreachable);
    assert!(render(&shown).contains(">failed<"));
    shown.receiver_offline = true;
    shown.run.as_mut().unwrap().miss = Some(crate::backup::run::Miss::Other);
    assert!(render(&shown).contains(">failed<"));
    shown.run = None;
    shown.receiver_offline = false;
    assert!(
        destination_state(now, false, true, &shown)
            .into_string()
            .contains(">waiting<")
    );
}

#[tokio::test]
async fn data_shows_the_backups() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (_, _, body) = get_page(&daemon, BACKUPS).await;
    assert!(body.contains("No Node declares a Backup."), "{body}");
    let backup = crate::backup::Backup::new(
        vec![AbsPath::new("/srv/docs").unwrap()],
        vec!["nas:/srv/backups".parse().unwrap()],
    );
    let declared = crate::config_file::Declared {
        replicas: Default::default(),
        backups: [(crate::backup::BackupName::new("docs").unwrap(), backup)].into(),
        ..Default::default()
    };
    daemon
        .db()
        .lock()
        .unwrap()
        .declare(Timestamp::now(), &declared);
    let (_, _, body) = get_page(&daemon, BACKUPS).await;
    assert!(!body.contains("No Node declares a Backup."), "{body}");
    assert!(body.contains("<li><p>laptop</p>"), "{body}");
    assert!(body.contains("daily; keeps 30 daily, 12 monthly"), "{body}");
    assert!(body.contains("to nas:/srv/backups"), "{body}");
    // This Node runs no Backups, so can't say how they went.
    assert!(body.contains(">unknown<"), "{body}");
    assert!(body.contains("doesn't say how its Backups go"), "{body}");
}

#[test]
fn backups_of_one_name_share_a_card() {
    let now = Timestamp::now();
    let status = status_with_menus(Vec::new());
    let backup = |node: &str, paths: &[&str], destinations: &[&str]| BackupStatus {
        node: crate::model::NodeId::new(format!("n-{node}")).unwrap(),
        node_name: Some(node.to_owned()),
        name: BackupName::new("docs").unwrap(),
        paths: paths.iter().map(|path| (*path).to_owned()).collect(),
        databases: Vec::new(),
        schedule: "daily".to_owned(),
        keep: "30 daily".to_owned(),
        departed: false,
        read_at: None,
        reported: true,
        unscheduled: None,
        destinations: destinations
            .iter()
            .map(|to| DestinationStatus {
                destination: (*to).to_owned(),
                off_node: true,
                receiver_offline: false,
                run: None,
                retention: None,
            })
            .collect(),
    };
    let laptop = backup("laptop", &["/srv/docs"], &["nas:/b"]);
    let render = |other: &BackupStatus| {
        backup_card(now, &status, &laptop.name, &[&laptop, other]).into_string()
    };
    // What they share is said once.
    let html = render(&backup("desktop", &["/srv/docs"], &["nas:/b"]));
    for once in ["/srv/docs", "daily; keeps 30 daily", "to nas:/b"] {
        assert_eq!(html.matches(once).count(), 1, "{once}: {html}");
    }
    assert!(html.contains("<p>laptop</p>") && html.contains("<p>desktop</p>"));
    assert_eq!(html.matches("<li>nas ").count(), 2, "{html}");
    // Destinations on one Node are told apart.
    let both = backup("laptop", &["/srv/docs"], &["nas:/b", "nas:/c"]);
    let html = backup_card(now, &status, &both.name, &[&both]).into_string();
    assert!(html.contains("to nas:/b, nas:/c"), "{html}");
    assert!(
        html.contains("<li>nas:/b ") && html.contains("<li>nas:/c "),
        "{html}"
    );
    // What differs is said of each.
    let html = render(&backup("desktop", &["/home/docs"], &["nas:/b", "nas:/c"]));
    for (said, times) in [
        ("/srv/docs", 1),
        ("/home/docs", 1),
        ("<li>nas:/b ", 2),
        ("<li>nas:/c ", 1),
    ] {
        assert_eq!(html.matches(said).count(), times, "{said}: {html}");
    }
}

#[tokio::test]
async fn item_and_replica_pages_show_their_details() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    track(&daemon, "docs");
    let (code, _, body) = get_page(&daemon, &format!("/items/{ITEM}")).await;
    assert_eq!(code, StatusCode::OK);
    assert!(body.contains("<code>/srv/docs</code>"), "{body}");
    assert!(body.contains("two-way"));
    // A page within a section has the Apps sidebar, marking the section, for a wide
    // screen to keep open beside it.
    assert_current_section(&body, "/items", "Data");
    // A wide screen's breadcrumbs, above the content, lead to the pages
    // above it.
    assert!(body.contains(&crumbs(&[(ITEMS, "Data")])), "{body}");

    let path = format!("/items/{ITEM}/replicas/n-laptop");
    let (code, _, body) = get_page(&daemon, &path).await;
    assert_eq!(code, StatusCode::OK);
    assert!(body.contains("docs on laptop"), "{body}");
    let item = format!("/items/{ITEM}");
    assert!(
        body.contains(&crumbs(&[(ITEMS, "Data"), (&item, "docs")])),
        "{body}"
    );
    assert!(body.contains("Last confirmed current</dt><dd>never"));

    // Gone, or never there: Back in the bar, and the breadcrumbs, lead to
    // what is still there.
    let data = [(ITEMS, "Data")];
    let docs = [(ITEMS, "Data"), (item.as_str(), "docs")];
    for (path, trail) in [
        ("/items/nonsense".to_owned(), &data[..]),
        (format!("/items/{}", ItemId::from_u128(2)), &data[..]),
        (
            format!("/items/{}/replicas/n-laptop", ItemId::from_u128(2)),
            &data[..],
        ),
        (format!("/items/{ITEM}/replicas/n-elsewhere"), &docs[..]),
    ] {
        let (code, _, body) = get_page(&daemon, &path).await;
        assert_eq!(code, StatusCode::NOT_FOUND, "{path}");
        let (back, _) = trail[trail.len() - 1];
        assert!(
            body.contains(&format!("id=\"up\" href=\"{back}\" title=\"Back\"")),
            "{path}: {body}"
        );
        assert!(body.contains(&crumbs(trail)), "{path}: {body}");
    }

    // A form's result page is under the form's page, which it names as
    // that page's heading does.
    let status = daemon.api().status().await;
    let replica = format!("/items/{ITEM}/replicas/n-laptop");
    let crumb = super::crumb(&status, &replica).unwrap();
    assert_eq!(crumb.label, "docs on laptop");
    assert_eq!(
        super::crumb(&status, CONFLICTS).unwrap().label,
        "Data conflicts"
    );
    assert_eq!(super::crumb(&status, "/nonsense"), None);

    // However the page's address spells its Item's ID.
    let upper = format!(
        "/items/{}/replicas/n-laptop",
        ITEM.to_string().to_uppercase()
    );
    let (_, _, body) = get_page(&daemon, &upper).await;
    assert!(body.contains(&crumbs(&docs)), "{body}");

    // A form's result page is under the form's page: here, docs's.
    let form = format!("paused=maybe&back={item}");
    let (code, _, body) = post_form(&daemon, &actions::item_paused(ITEM), &form, OURS).await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains(&crumbs(&docs)), "{body}");
    assert!(
        body.contains(&format!("id=\"up\" href=\"{item}\" title=\"Back\"")),
        "{body}"
    );
}

#[tokio::test]
async fn the_conflicts_page_says_when_there_are_none() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (code, _, body) = get_page(&daemon, "/conflicts").await;
    assert_eq!(code, StatusCode::OK);
    assert!(body.contains("Data conflicts on laptop"), "{body}");
    assert!(body.contains("None."));
    assert!(body.contains(&crumbs(&[(ITEMS, "Data")])), "{body}");
}

#[tokio::test]
async fn pages_show_the_logo_the_daemon_serves() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (_, _, home) = get_page(&daemon, "/").await;
    assert!(
        home.contains("<link rel=\"icon\" type=\"image/svg+xml\" href=\"/ui/logo.svg\">"),
        "{home}"
    );
    assert!(
        home.contains(
            "<a class=\"logo icon-button\" href=\"/\" title=\"Home\"><img src=\"/ui/logo.svg\""
        ),
        "{home}"
    );

    let (code, headers, logo) = get_page(&daemon, LOGO).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "image/svg+xml");
    assert!(logo.starts_with("<svg"), "{logo}");
}

#[tokio::test]
async fn pages_hear_of_changes() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let request = Request::get(EVENTS).body(Body::empty()).unwrap();
    let response = router(daemon.api()).oneshot(request).await.unwrap();
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut body = response.into_body();
    let opening = tokio::time::timeout(Duration::from_secs(1), body.frame())
        .await
        .expect("the stream opens without waiting for a change")
        .unwrap()
        .unwrap();
    assert_eq!(opening.into_data().unwrap(), ": connected\n\n");
    track(&daemon, "docs");
    crate::daemon::signal(&daemon.changes);
    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("a change is sent before the tick")
        .unwrap()
        .unwrap();
    let text = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
    assert_eq!(text, "event: changed\ndata: changed\n\n");
}

#[test]
fn ages_and_sizes_read_at_a_glance() {
    let now = Timestamp::from_millis(10 * 86_400_000);
    let before = |secs: u64| Timestamp::from_millis(now.as_millis() - secs * 1000);
    assert_eq!(ago(now, before(5)), "just now");
    assert_eq!(ago(now, before(125)), "2 min ago");
    assert_eq!(ago(now, before(3 * 3600)), "3 h ago");
    assert_eq!(ago(now, before(2 * 86_400)), "2 days ago");
    // A clock ahead of this one's.
    assert_eq!(
        ago(now, now.saturating_add(Duration::from_secs(60))),
        "just now"
    );
    assert_eq!(
        until(now, now.saturating_add(Duration::from_secs(3 * 86_400))),
        "in 3 days"
    );
    assert_eq!(size(512), "512 B");
    assert_eq!(size(1536), "1.5 KiB");
    assert_eq!(size(300 * 1024 * 1024), "300 MiB");
}

#[tokio::test]
async fn alerts_say_when_conflicts_cant_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    track(&daemon, "docs");
    // Configured, but its path isn't there, so its conflicts can't be read.
    let config = daemon.db().lock().unwrap().config();
    let outcomes = [(ITEM, crate::syncthing::Outcome::Configured)].into();
    daemon.replicas.lock().unwrap().reconciled =
        Some(std::sync::Arc::new(crate::daemon::Reconciled {
            config,
            outcomes: Ok(outcomes),
        }));
    // Home's alerts say so, and Data's.
    for path in ["/", ITEMS] {
        let (_, _, body) = get_page(&daemon, path).await;
        assert!(
            body.contains("Some of this Node's data conflicts can't be read"),
            "{body}"
        );
        // The sidebar counts them only when it is fetched.
        assert!(!body.contains("Data, 1 alert"), "{body}");
    }
    let (code, _, menu) = get_page(&daemon, bar::APP_MENU).await;
    assert_eq!(code, StatusCode::OK);
    assert!(
        menu.contains(r#"<a href="/items" aria-label="Data, 1 alert">"#),
        "{menu}"
    );
    assert!(
        menu.contains(r#"Data <span class="badge warn">1</span></a>"#),
        "{menu}"
    );
    assert!(!menu.contains("<html"), "{menu}");
}

#[tokio::test]
async fn data_problems_are_the_data_sections_alerts() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    // An Item whose only Replica is a mirror has no sender.
    let replica = Replica::new(AbsPath::new("/srv/docs").unwrap(), "docs", Role::Mirror);
    daemon
        .api()
        .edit_for_another(&Edits::Replicas(vec![(ITEM, Change::Add(replica))]))
        .unwrap();
    let alert = format!("no replica of item {ITEM} sends changes");
    let (_, _, home) = get_page(&daemon, "/").await;
    assert!(
        home.contains(&format!("<a href=\"/items\">{alert}</a>")),
        "{home}"
    );
    // Every tab counts it, and its own says it.
    for tab in DataTab::ALL {
        let (_, _, body) = get_page(&daemon, tab.href()).await;
        assert!(body.contains("aria-label=\"Items, 1 alert\""), "{body}");
        let said = body.contains(&format!("<p class=\"callout alert\">{alert}</p>"));
        assert_eq!(said, tab == DataTab::Items, "{body}");
        let current = format!("<a href=\"{}\" aria-current=\"page\"", tab.href());
        assert!(body.contains(&current), "{body}");
        assert!(!body.contains("id=\"up\""), "{body}");
    }
    let (_, _, menu) = get_page(&daemon, bar::APP_MENU).await;
    assert!(menu.contains("aria-label=\"Data, 1 alert\""), "{menu}");
}

#[test]
fn problems_count_against_the_section_they_are_about() {
    let problem = |text: &str, about| crate::api::Problem {
        text: text.to_owned(),
        about,
    };
    let status = Status {
        node: crate::model::NodeId::new("n-laptop").unwrap(),
        nodes: Vec::new(),
        items: Vec::new(),
        backups: Vec::new(),
        databases: Vec::new(),
        menus: Vec::new(),
        clouds: Vec::new(),
        problems: vec![
            problem("config", crate::api::Subject::Fleet),
            problem("item", crate::api::Subject::Item),
            problem("backup", crate::api::Subject::Backup),
            problem("cloud", crate::api::Subject::Cloud),
            problem("database", crate::api::Subject::Database),
        ],
    };
    let conflicts = crate::api::Conflicts {
        conflicts: Vec::new(),
        errors: Vec::new(),
    };
    let alerts: Vec<_> = bar::alerts(&status, &conflicts)
        .into_iter()
        .map(|alert| (alert.text, alert.section, alert.href))
        .collect();
    assert_eq!(
        alerts,
        [
            ("config".to_owned(), None, None),
            ("item".to_owned(), Some(Section::Data), Some(ITEMS)),
            ("backup".to_owned(), Some(Section::Data), Some(BACKUPS)),
            ("cloud".to_owned(), Some(Section::Data), Some(CLOUDS)),
            ("database".to_owned(), Some(Section::Data), Some(DATABASES)),
        ]
    );
}

fn cloud(node: &str, state: crate::cloud::CloudState) -> CloudStatus {
    CloudStatus {
        node: crate::model::NodeId::new(format!("n-{node}")).unwrap(),
        node_name: Some(node.to_owned()),
        name: "gdrive".parse().unwrap(),
        cloud: crate::cloud::CloudFolder::new(
            crate::cloud::Service::new("drive").unwrap(),
            AbsPath::new("/home/alice/gdrive").unwrap(),
        ),
        departed: false,
        read_at: None,
        state: Some(state),
    }
}

#[test]
fn a_cloud_folders_card_says_what_it_needs() {
    let now = Timestamp::now();
    let status = status_with_menus(Vec::new());
    let render =
        |shown: &CloudStatus| cloud_card(now, &status, &shown.name, &[shown]).into_string();
    let mut shown = cloud(
        "laptop",
        crate::cloud::CloudState {
            synced_at: Some(now),
            conflicts: 2,
            conflicting: vec!["a.conflict1.txt".into()],
            documents: Some(1),
            ..Default::default()
        },
    );
    let html = render(&shown);
    for expected in [
        "Google Drive and /home/alice/gdrive",
        ">in sync<",
        "2 conflicting files",
        "a.conflict1.txt",
        "and 1 more",
        "1 Google document not synced",
        "action=\"/ui/clouds/gdrive/sync\"",
        "Sync gdrive now",
    ] {
        assert!(html.contains(expected), "{expected}: {html}");
    }

    shown.state.as_mut().unwrap().trouble = Some(crate::cloud::Trouble {
        kind: TroubleKind::Approval,
        message: "10 of 30 files are gone here".into(),
        since: now,
    });
    let html = render(&shown);
    assert!(html.contains(">waiting for you<"), "{html}");
    assert!(html.contains("10 of 30 files are gone here"), "{html}");
    let command = "<code>heighliner cloud sync gdrive --approve</code>";
    assert!(html.contains(command), "{html}");

    // It can't be synced while paused, or from another Node's page.
    shown.cloud.paused = true;
    let paused = render(&shown);
    assert!(!paused.contains("Sync now") && !paused.contains(command));
    // Displaced files are said of the Node that has them, not of all.
    let nas = cloud("nas", Default::default());
    shown.state.as_mut().unwrap().displaced = Some("/state/displaced".into());
    let both = cloud_card(now, &status, &shown.name, &[&nas, &shown]).into_string();
    assert_eq!(both.matches("Google Drive and").count(), 1, "{both}");
    let (_, laptop) = both.split_once("<p>laptop</p>").unwrap();
    assert!(laptop.contains("/state/displaced"), "{both}");
    let elsewhere = render(&cloud("nas", Default::default()));
    assert!(!elsewhere.contains("Sync now"), "{elsewhere}");
    assert!(elsewhere.contains("hasn't been reached"), "{elsewhere}");
}

#[tokio::test]
async fn only_a_declared_cloud_folder_can_be_synced_from_the_page() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path())
        .await
        .with_clouds(dir.path(), None)
        .unwrap();
    let path = "/ui/clouds/gdrive/sync";
    let (code, _, body) = post_form(&daemon, path, "", OURS).await;
    assert_eq!(code, StatusCode::NOT_FOUND, "{body}");
    let declared = crate::config_file::Declared {
        clouds: crate::cloud::NodeClouds {
            folders: [(
                "gdrive".parse().unwrap(),
                cloud("laptop", Default::default()).cloud,
            )]
            .into(),
        },
        ..Default::default()
    };
    daemon
        .db()
        .lock()
        .unwrap()
        .declare(Timestamp::now(), &declared);
    // This Node isn't set up to, though, so the page doesn't offer it.
    let (code, _, body) = post_form(&daemon, path, "", OURS).await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
    let (_, _, body) = get_page(&daemon, CLOUDS).await;
    assert!(
        body.contains("Google Drive and /home/alice/gdrive"),
        "{body}"
    );
    assert!(body.contains("isn't set up to sync"), "{body}");
    assert!(!body.contains("Sync gdrive now"), "{body}");

    let socket = Some(dir.path().join("rc.sock"));
    let daemon = daemon.with_clouds(dir.path(), socket).unwrap();
    let (code, to, body) = post_form(&daemon, path, "", OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    assert_eq!(to.as_deref(), Some(CLOUDS));
}

/// Posts `form` to `path` from `origin`, if any, as a browser would, and
/// returns the status, `Location` and body.
async fn post_form(
    daemon: &Daemon<Fake>,
    path: &str,
    form: &str,
    origin: Option<&str>,
) -> (StatusCode, Option<String>, String) {
    let mut request = Request::post(path)
        .header(header::HOST, "127.0.0.1:7130")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    if let Some(origin) = origin {
        request = request.header(header::ORIGIN, origin);
    }
    let request = request.body(Body::from(form.to_owned())).unwrap();
    let response = router(daemon.api()).oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let location = parts
        .headers
        .get(header::LOCATION)
        .map(|value| value.to_str().unwrap().to_owned());
    let body = body.collect().await.unwrap().to_bytes();
    (
        parts.status,
        location,
        String::from_utf8(body.to_vec()).unwrap(),
    )
}

const OURS: Option<&str> = Some("http://127.0.0.1:7130");

#[tokio::test]
async fn only_the_daemons_own_pages_can_post() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    track(&daemon, "docs");
    let path = format!("/ui/items/{ITEM}/paused");
    for origin in [None, Some("http://evil.example"), Some("null")] {
        let (code, _, _) = post_form(&daemon, &path, "paused=true", origin).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{origin:?}");
    }
    assert!(!daemon.db().lock().unwrap().config().paused(ITEM));

    let (code, location, _) = post_form(&daemon, &path, "paused=true", OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER);
    assert_eq!(location.as_deref(), Some(format!("/items/{ITEM}").as_str()));
    assert!(daemon.db().lock().unwrap().config().paused(ITEM));
}

#[tokio::test]
async fn a_directory_is_tracked_and_edited_through_forms() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let form = "node=n-laptop&path=%2Fsrv%2Fphotos&name=&one_way=on&excludes=*.tmp%0D%0A%0D%0Acache&retention_days=7";
    let (code, location, body) = post_form(&daemon, actions::TRACK, form, OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    let config = daemon.db().lock().unwrap().config();
    let (id, entry) = config.items.iter().next().unwrap();
    assert_eq!(location, Some(item_href(*id)));
    assert_eq!(entry.name(), "photos");
    assert!(matches!(entry.direction(), Some(Direction::OneWay { .. })));
    let excludes: Vec<&str> = entry.excludes().iter().map(|p| p.as_str()).collect();
    assert_eq!(excludes, ["*.tmp", "cache"]);
    assert_eq!(entry.retention_days().map(|days| days.get()), Some(7));
    let id = *id;
    let nas = config
        .new_replica(id, AbsPath::new("/srv/nas").unwrap(), false)
        .unwrap();

    // This Node's replica, paused, coming back to the page the button was
    // on.
    let back = format!("/items/{id}/replicas/n-laptop");
    let (code, location, _) = post_form(
        &daemon,
        &actions::replica_paused(id, "n-laptop"),
        &format!("paused=true&back={}", percent_encode(&back)),
        OURS,
    )
    .await;
    assert_eq!(
        (code, location.as_deref()),
        (StatusCode::SEE_OTHER, Some(back.as_str()))
    );
    assert!(daemon.db().lock().unwrap().config().paused(id));

    // A replica on a Node that has left the Fleet can only be removed.
    let nas_node = crate::model::NodeId::new("n-nas").unwrap();
    let mut nas_db = ConfigDb::new(nas_node.clone(), crate::record::Store::default());
    nas_db.merge(daemon.db().lock().unwrap().store(), Timestamp::now());
    nas_db
        .publish(
            Timestamp::now(),
            crate::model::DeviceId::new(
                "MFZWI3D-BONSGYC-YLTMRWG-C43ENR5-QXGZDMM-FZWI3DP-BONSGYY-LTMRWAD",
            )
            .unwrap(),
            None,
        )
        .unwrap();
    nas_db
        .add_replica(Timestamp::now(), id, &nas_node, nas)
        .unwrap();
    daemon
        .db()
        .lock()
        .unwrap()
        .merge(nas_db.store(), Timestamp::now());
    let on_nas = |daemon: &Daemon<Fake>| {
        let config = daemon.db().lock().unwrap().config();
        config.items[&id].replicas.contains_key(&nas_node)
    };
    assert!(on_nas(&daemon));
    let (code, _, body) = post_form(
        &daemon,
        &actions::replica_paused(id, "n-nas"),
        "paused=true",
        OURS,
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
    assert!(body.contains("has left the Fleet"), "{body}");
    // The item can still be resumed, leaving it out.
    let (code, _, body) = post_form(
        &daemon,
        &format!("/ui/items/{id}/paused"),
        "paused=false",
        OURS,
    )
    .await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    let (code, _, _) = post_form(&daemon, &actions::remove(id, "n-nas"), "", OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER);
    assert!(!on_nas(&daemon));

    let (code, location, _) = post_form(&daemon, &actions::untrack(id), "", OURS).await;
    assert_eq!(
        (code, location.as_deref()),
        (StatusCode::SEE_OTHER, Some(ITEMS))
    );
    assert!(daemon.db().lock().unwrap().config().items.is_empty());
}

#[tokio::test]
async fn a_refused_action_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (code, _, body) =
        post_form(&daemon, actions::TRACK, "node=n-laptop&path=relative", OURS).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(body.contains("Couldn't track it"), "{body}");
    assert!(
        body.contains("isn&#39;t absolute") || body.contains("isn't absolute"),
        "{body}"
    );
    // The breadcrumbs lead to the form's page.
    assert!(body.contains(&crumbs(&[(ITEMS, "Data")])), "{body}");

    let (code, _, body) = post_form(&daemon, actions::TRACK, "node=n-laptop", OURS).await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");

    // Forgetting needs its box checked.
    let (code, _, body) = post_form(&daemon, actions::FORGET, "node=n-gone", OURS).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(body.contains("confirm removal"), "{body}");
}

#[tokio::test]
async fn coming_back_stays_on_the_daemons_pages() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    track(&daemon, "docs");
    let path = format!("/ui/items/{ITEM}/paused");
    for back in [
        "%2F%2Fevil.example",
        "https%3A%2F%2Fevil.example",
        "%2F%5Cevil.example",
        "%2F%09%2Fevil.example",
        "%2F%0D%0A%2Fevil.example",
    ] {
        let form = format!("paused=false&back={back}");
        let (_, location, _) = post_form(&daemon, &path, &form, OURS).await;
        assert_eq!(location, Some(format!("/items/{ITEM}")), "{back}");
    }
}

#[tokio::test]
async fn pages_offer_their_actions() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::new(device("laptop", UserId::new(1), "127.0.0.1"));
    fake.add_device(device("nas", UserId::new(1), "127.0.0.2"));
    let daemon = Daemon::open(fake.clone(), dir.path(), 1).await.unwrap();
    track(&daemon, "docs");
    let (_, _, data) = get_page(&daemon, ITEMS).await;
    assert!(
        data.contains(&format!("action=\"{}\"", actions::TRACK)),
        "{data}"
    );
    let (_, _, home) = get_page(&daemon, "/").await;
    assert!(!home.contains(actions::FORGET));
    let (_, _, item) = get_page(&daemon, &format!("/items/{ITEM}")).await;
    for action in [
        actions::item_paused(ITEM),
        actions::untrack(ITEM),
        actions::replicas(ITEM),
        actions::remove(ITEM, "n-laptop"),
    ] {
        assert!(
            item.contains(&format!("action=\"{action}\"")),
            "{action}: {item}"
        );
    }

    /// The labels of the Item page's pause buttons.
    async fn item_buttons(daemon: &Daemon<Fake>) -> Vec<String> {
        let (_, _, page) = get_page(daemon, &format!("/items/{ITEM}")).await;
        let form = format!("action=\"{}\"", actions::item_paused(ITEM));
        page.split(&form)
            .skip(1)
            .map(|rest| {
                let label = &rest[rest.find("<button>").unwrap() + "<button>".len()..];
                label[..label.find("</button>").unwrap()].to_owned()
            })
            .collect()
    }
    assert_eq!(item_buttons(&daemon).await, ["Pause"]);

    // Partly paused, it can be paused or resumed.
    let nas = crate::model::NodeId::new("n-nas").unwrap();
    let mut nas_db = ConfigDb::new(nas.clone(), crate::record::Store::default());
    nas_db.merge(daemon.db().lock().unwrap().store(), Timestamp::now());
    let replica = nas_db
        .config()
        .new_replica(ITEM, AbsPath::new("/srv/nas").unwrap(), false)
        .unwrap();
    nas_db
        .add_replica(Timestamp::now(), ITEM, &nas, replica)
        .unwrap();
    let merge = |nas_db: &ConfigDb| {
        daemon
            .db()
            .lock()
            .unwrap()
            .merge(nas_db.store(), Timestamp::now());
    };
    merge(&nas_db);
    daemon
        .api()
        .pause_replica("docs", "n-laptop", true)
        .await
        .unwrap();
    assert_eq!(item_buttons(&daemon).await, ["Pause", "Resume"]);

    // Wholly paused, only resumed.
    let pause = crate::config::Edit {
        item: ITEM,
        node: nas.clone(),
        change: Change::Pause(true),
    };
    nas_db.apply(Timestamp::now(), &[pause]).unwrap();
    merge(&nas_db);
    assert_eq!(item_buttons(&daemon).await, ["Resume"]);

    // A departed Node's paused Replica doesn't count.
    fake.remove_device(&nas);
    daemon.api().pause_item("docs", false).await.unwrap();
    assert_eq!(item_buttons(&daemon).await, ["Pause"]);

    // Held only by a departed Node, it can be neither paused nor resumed.
    daemon
        .api()
        .remove_replica("docs", "n-laptop")
        .await
        .unwrap();
    assert!(item_buttons(&daemon).await.is_empty());
    let (_, _, home) = get_page(&daemon, "/").await;
    assert!(home.contains(actions::FORGET));
    let (code, _, body) = post_form(&daemon, actions::FORGET, "node=n-nas&confirm=on", OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    assert!(daemon.api().status().await.items.is_empty());
}

#[tokio::test]
async fn the_peripherals_page_moves_and_names_them() {
    use crate::bluetooth::fake::{Fake as FakeBluetooth, paired};
    const HOME: &str = "98:47:44:A6:21:19";
    const WORK: &str = "98:47:44:A5:A9:3B";
    let dir = tempfile::tempdir().unwrap();
    let bluetooth = FakeBluetooth::with([
        paired(HOME, "<i>Q20 Home</i>", true),
        paired(WORK, "Q20 Work", false),
    ]);
    let daemon = daemon(dir.path())
        .await
        .with_bluetooth(bluetooth.bluetooth());
    let (code, _, body) = get_page(&daemon, PERIPHERALS).await;
    assert_eq!(code, StatusCode::OK);
    assert!(body.contains("href=\"/peripherals\""), "{body}");
    // Names are escaped.
    assert!(body.contains("&lt;i&gt;Q20 Home&lt;/i&gt;"), "{body}");
    assert!(body.contains(&format!("action=\"{}\"", actions::PERIPHERAL)));
    for label in [">Disconnect<", ">Connect<", "Forget it on laptop"] {
        assert!(body.contains(label), "{label}: {body}");
    }

    let form = format!(
        "peripheral={}&action=handoff&node=n-laptop",
        percent_encode(WORK)
    );
    let (code, location, body) = post_form(&daemon, actions::PERIPHERAL, &form, OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    assert_eq!(location.as_deref(), Some(PERIPHERALS));
    assert!(bluetooth.get(WORK).unwrap().connected);

    let form = format!("peripheral={}&action=fly", percent_encode(WORK));
    let (code, _, body) = post_form(&daemon, actions::PERIPHERAL, &form, OURS).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("Couldn&#39;t do that") || body.contains("Couldn't do that"),
        "{body}"
    );

    let form = format!(
        "peripheral={}&action=name&alias={}",
        percent_encode(WORK),
        percent_encode("Q20 Work")
    );
    let (code, location, body) = post_form(&daemon, actions::PERIPHERAL, &form, OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    assert_eq!(location.as_deref(), Some(PERIPHERALS));

    // A refusal says why.
    let form = format!(
        "peripheral={}&action=pair&node=n-laptop",
        percent_encode(WORK)
    );
    let (code, _, body) = post_form(&daemon, actions::PERIPHERAL, &form, OURS).await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert!(
        body.contains("Couldn&#39;t pair it") || body.contains("Couldn't pair it"),
        "{body}"
    );
    assert!(body.contains("already paired with laptop"), "{body}");
    // It stays as it is, rather than fetching the form's address again.
    assert!(body.contains(r#"<body data-kind="outcome">"#), "{body}");
}

#[tokio::test]
async fn the_kbm_page_says_why_a_node_takes_none() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (code, _, body) = get_page(&daemon, input::PAGE).await;
    assert_eq!(code, StatusCode::OK);
    assert!(!body.contains("<span class=\"app\">"), "{body}");
    assert!(body.contains("Remote Input is off on this Node"), "{body}");
    assert!(body.contains("services.heighliner.remoteInput.enable"));
    assert!(body.contains(r#"<body data-kind="live">"#), "{body}");

    let daemon = daemon.with_remote_input(RemoteInput::Failed("can't open /dev/uinput".into()));
    let (_, _, body) = get_page(&daemon, input::PAGE).await;
    assert!(body.contains("can't open /dev/uinput"), "{body}");
    assert!(body.contains(r#"<body data-kind="live">"#), "{body}");
    assert!(!body.contains("touchpad"), "{body}");
}

#[tokio::test]
async fn the_kbm_page_opens_on_the_controls_whose_bar_has_peripherals() {
    use crate::bluetooth::fake::{Fake as FakeBluetooth, paired};
    const WORK: &str = "98:47:44:A5:A9:3B";
    let dir = tempfile::tempdir().unwrap();
    let bluetooth = FakeBluetooth::with([paired(WORK, "Q20 Work", false)]);
    let daemon = daemon(dir.path())
        .await
        .with_bluetooth(bluetooth.bluetooth())
        .with_remote_input(RemoteInput::Ready(Arc::new(VirtualInput::recorded())));

    // The controls have the page to themselves, with nothing else on it but
    // the bar and, on a wide screen, the Apps sidebar.
    let (code, headers, controls) = get_page(&daemon, input::PAGE).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_SECURITY_POLICY], POLICY);
    assert!(controls.contains("data-socket=\"/ui/input\""), "{controls}");
    assert!(controls.contains("<script type=\"module\" src=\"/ui/navigate.js\">"));
    assert!(controls.contains("class=\"touchpad\""), "{controls}");
    assert!(controls.contains("interactive-widget=resizes-content"));
    assert!(controls.contains(r#"title="KB/M" aria-current="page""#));
    for id in ["apps", "nodes", "peripherals", "audio"] {
        assert!(controls.contains(&format!(
            r#"popovertarget="{id}" popovertargetaction="hide""#
        )));
    }
    // Its kind, which tells live.js to load it afresh in place of the page
    // saying Remote Input is off.
    assert!(
        controls.contains("<body data-kind=\"controls\">"),
        "{controls}"
    );
    assert!(controls.contains("popovertarget=\"apps\""), "{controls}");
    assert!(controls.contains("popovertarget=\"nodes\""), "{controls}");
    assert!(
        controls.contains(&format!("data-src=\"{}\"", bar::PERIPHERAL_MENU)),
        "{controls}"
    );
    for cruft in ["http-equiv=\"refresh\"", "Q20 Work"] {
        assert!(!controls.contains(cruft), "{cruft}: {controls}");
    }

    // The Peripherals menu, fetched when it opens, connects one here.
    let (code, headers, menu) = get_page(&daemon, bar::PERIPHERAL_MENU).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_SECURITY_POLICY], POLICY);
    assert!(menu.contains("Q20 Work"), "{menu}");
    assert!(!menu.contains("<html"), "{menu}");
    assert!(menu.contains("name=\"node\" value=\"n-laptop\""), "{menu}");

    let form = format!(
        "peripheral={}&action=handoff&node=n-laptop",
        percent_encode(WORK)
    );
    let (code, _, body) = post_form(&daemon, actions::PERIPHERAL, &form, OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER, "{body}");
    assert!(bluetooth.get(WORK).unwrap().connected);
    let (_, _, menu) = get_page(&daemon, bar::PERIPHERAL_MENU).await;
    assert!(menu.contains("connected"), "{menu}");
    assert!(!menu.contains("Connect<"), "{menu}");
    // The menu, fetched again once connected, has the bar name it, as
    // do the pages.
    assert!(
        menu.contains(
            "<span id=\"connected-here\" hidden title=\"Peripherals: Q20 Work connected\">"
        ),
        "{menu}"
    );
    let (_, _, controls) = get_page(&daemon, input::PAGE).await;
    assert!(
        controls.contains("title=\"Peripherals: Q20 Work connected\""),
        "{controls}"
    );
}

#[tokio::test]
async fn remote_input_goes_from_the_page_to_the_virtual_keyboard_and_pointer() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{self, client::IntoClientRequest};

    use crate::auth::{self, Authorizer};
    use crate::input::Event;

    let dir = tempfile::tempdir().unwrap();
    let virtual_input = Arc::new(VirtualInput::recorded());
    let daemon = daemon(dir.path())
        .await
        .with_remote_input(RemoteInput::Ready(virtual_input.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let authorizer = Arc::new(Authorizer::new(daemon.api.clone()).await.unwrap());
    tokio::spawn(auth::serve(listener, router(daemon.api()), authorizer));
    let url = format!("ws://{addr}/ui/input");

    // From another site, which a browser says in `Origin`.
    let mut request = url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, "http://evil.example".parse().unwrap());
    match tokio_tungstenite::connect_async(request).await {
        Err(tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), StatusCode::FORBIDDEN)
        }
        other => panic!("connected from another site: {other:?}"),
    }

    let mut request = url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, format!("http://{addr}").parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    for message in [
        r#"{"type":"button","button":"left","down":true}"#,
        r#"{"type":"text","text":"é"}"#,
    ] {
        socket
            .send(tungstenite::Message::text(message))
            .await
            .unwrap();
    }
    let answer = loop {
        match socket.next().await.unwrap().unwrap() {
            tungstenite::Message::Text(text) => break text,
            _ => continue,
        }
    };
    assert!(answer.contains("US keyboard layout"), "{answer}");
    assert_eq!(
        virtual_input.take(),
        [vec![Event::Press(evdev::KeyCode::BTN_LEFT)]]
    );

    // Going away releases what the page held.
    drop(socket);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let released = virtual_input.take();
            if !released.is_empty() {
                assert_eq!(released, [vec![Event::Release(evdev::KeyCode::BTN_LEFT)]]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the button is released");
}

#[tokio::test]
async fn remote_input_defers_first_ping_and_completes_close_handshake() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{self, client::IntoClientRequest};

    use crate::auth::{self, Authorizer};
    use crate::input::Event;

    let dir = tempfile::tempdir().unwrap();
    let virtual_input = Arc::new(VirtualInput::recorded());
    let daemon = daemon(dir.path())
        .await
        .with_remote_input(RemoteInput::Ready(virtual_input.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let authorizer = Arc::new(Authorizer::new(daemon.api.clone()).await.unwrap());
    tokio::spawn(auth::serve(listener, router(daemon.api()), authorizer));
    let url = format!("ws://{addr}/ui/input");

    let mut request = url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, format!("http://{addr}").parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    // No unsolicited Ping on connect: a client that sends a burst and exits
    // without reading would otherwise close with unread bytes in its receive
    // buffer, sending a TCP RST and discarding unsent frames on the client.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), socket.next())
            .await
            .is_err(),
        "the server sent a frame before the first ping interval elapsed"
    );

    for message in [
        r#"{"type":"text","text":"Hi"}"#,
        r#"{"type":"keys","keys":["ctrl","escape"]}"#,
        r#"{"type":"move","x":5,"y":-3}"#,
        r#"{"type":"button","button":"left","down":true}"#,
    ] {
        socket
            .send(tungstenite::Message::text(message))
            .await
            .unwrap();
    }
    socket
        .send(tungstenite::Message::Close(None))
        .await
        .unwrap();

    // The server processes every queued message, releases held buttons, and
    // flushes its Close reply before shutting down the connection.
    let reply = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("the server answered Close")
        .expect("stream yielded a frame")
        .expect("Close frame read cleanly");
    assert!(
        matches!(reply, tungstenite::Message::Close(_)),
        "expected Close reply, got {reply:?}"
    );

    let all = virtual_input.take();
    for expected in [
        Event::Press(evdev::KeyCode::KEY_LEFTSHIFT),
        Event::Press(evdev::KeyCode::KEY_H),
        Event::Release(evdev::KeyCode::KEY_I),
        Event::Press(evdev::KeyCode::KEY_ESC),
        Event::Move(evdev::RelativeAxisCode::REL_X, 5),
        Event::Move(evdev::RelativeAxisCode::REL_Y, -3),
        Event::Press(evdev::KeyCode::BTN_LEFT),
        Event::Release(evdev::KeyCode::BTN_LEFT),
    ] {
        assert!(
            all.iter().flatten().any(|e| *e == expected),
            "missing {expected:?} in {all:?}"
        );
    }
}

/// A daemon whose config file declares the fake `tv` as living-room.
async fn daemon_with_tv(dir: &std::path::Path, tv: &crate::tv::fake::FakeTv) -> Daemon<Fake> {
    std::fs::write(
        dir.join(crate::config_file::DEFAULT_NAME),
        format!("[tvs.living-room]\naddress = \"{}\"\n", tv.addr.ip()),
    )
    .unwrap();
    daemon(dir)
        .await
        .with_tvs(crate::tv::Tvs::plain(dir, tv.addr.port()))
}

#[tokio::test]
async fn the_tv_remote_opens_with_a_picker_or_says_how_to_declare_a_tv() {
    let dir = tempfile::tempdir().unwrap();
    let (_, _, empty) = get_page(&daemon(dir.path()).await, tv::PAGE).await;
    assert!(
        empty.contains("No Node that could be asked declares a TV"),
        "{empty}"
    );
    assert!(empty.contains("[tvs.living-room]"), "{empty}");
    assert_current_section(&empty, "/tv", "TV Remote");

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join(crate::config_file::DEFAULT_NAME),
        "[tvs.living-room]\naddress = \"192.168.1.50\"\n[tvs.bedroom]\naddress = \"192.168.1.51\"\n",
    ).unwrap();
    let fake = Fake::new(device("laptop", UserId::new(1), "127.0.0.1"));
    fake.add_device(device("nas", UserId::new(1), "127.0.0.2"));
    let port = crate::syncthing::test_instance::free_port();
    let daemon = Daemon::open(fake, dir.path(), port).await.unwrap();
    let peer = Fake::new(device("nas", UserId::new(1), "127.0.0.2"));
    peer.add_device(device("laptop", UserId::new(1), "127.0.0.1"));
    let peer_dir = tempfile::tempdir().unwrap();
    std::fs::write(
        peer_dir.path().join(crate::config_file::DEFAULT_NAME),
        "[tvs.office]\naddress = \"192.168.1.52\"\n",
    )
    .unwrap();
    let nas = Daemon::open(peer, peer_dir.path(), port).await.unwrap();
    let _servers = nas.listen().await.unwrap();
    daemon.pull_round().await.unwrap();
    let (code, _, app) = get_page(&daemon, tv::PAGE).await;
    assert_eq!(code, StatusCode::OK);
    assert!(app.contains(r#"class="tv-remote""#), "{app}");
    assert!(
        app.contains(r#"href="/tv/bedroom" data-socket="/ui/tv/bedroom""#),
        "{app}"
    );
    assert!(
        app.contains(r#"href="/tv/living-room" data-socket="/ui/tv/living-room""#),
        "{app}"
    );

    let (code, _, remote) = get_page(&daemon, "/tv/living-room").await;
    assert_eq!(code, StatusCode::OK);
    assert!(remote.contains("<summary>Connection details</summary>"));
    assert!(remote.contains(r#"title="TV Remote" aria-current="page""#));
    for id in ["tvs", "inputs", "tv-apps"] {
        assert!(remote.contains(&format!(
            r#"popovertarget="{id}" popovertargetaction="hide""#
        )));
    }
    assert!(remote.contains("Mobile TV On"));
    assert!(remote.contains(r#"popovertarget="inputs""#));
    let menu = remote
        .split('<')
        .find(|tag| tag.contains(r#"id="inputs""#))
        .unwrap();
    assert!(menu.contains("popover"), "{menu}");
    assert!(remote.contains("<body data-kind=\"remote\">"), "{remote}");
    assert!(
        remote.contains("<script type=\"module\" src=\"/ui/navigate.js\">"),
        "{remote}"
    );
    assert!(
        remote.contains("data-socket=\"/ui/tv/living-room\""),
        "{remote}"
    );
    assert!(
        remote.contains(r#"popovertarget="apps" title="Apps""#),
        "{remote}"
    );
    assert!(
        remote.contains(r#"href="/tv/living-room" aria-current="page""#),
        "{remote}"
    );

    assert!(
        remote.contains(&format!(r#"href="http://127.0.0.2:{port}/tv""#)),
        "{remote}"
    );
    let (code, _, others) = get_page(&daemon, "/ui/other-tvs").await;
    assert_eq!(code, StatusCode::OK);
    assert!(!others.contains("living-room"), "{others}");
    assert!(
        others.contains(&format!(r#"href="http://127.0.0.2:{port}/tv/office""#)),
        "{others}"
    );

    let (code, _, moved) = get_page(&daemon, "/tv/office").await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert!(
        moved.contains(&format!(
            r#"href="http://127.0.0.2:{port}/tv/office">Open office on nas"#
        )),
        "{moved}"
    );

    let (code, _, missing) = get_page(&daemon, "/tv/den").await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert!(missing.contains("No TV den on"), "{missing}");
}

/// The next JSON message on a page's WebSocket.
async fn next_said<S>(socket: &mut S) -> serde_json::Value
where
    S: futures_util::Stream<
            Item = Result<
                tokio_tungstenite::tungstenite::Message,
                tokio_tungstenite::tungstenite::Error,
            >,
        > + Unpin,
{
    use futures_util::StreamExt;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let tokio_tungstenite::tungstenite::Message::Text(text) =
                socket.next().await.unwrap().unwrap()
            {
                return serde_json::from_str(text.as_str()).unwrap();
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn the_tv_remote_page_pairs_presses_and_types() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::{self, client::IntoClientRequest};

    use crate::auth::{self, Authorizer};

    let dir = tempfile::tempdir().unwrap();
    let fake = crate::tv::fake::FakeTv::start().await;
    let daemon = daemon_with_tv(dir.path(), &fake).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let authorizer = Arc::new(Authorizer::new(daemon.api.clone()).await.unwrap());
    tokio::spawn(auth::serve(listener, router(daemon.api()), authorizer));
    let url = format!("ws://{addr}/ui/tv/living-room");

    let mut request = url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, "http://evil.example".parse().unwrap());
    assert!(tokio_tungstenite::connect_async(request).await.is_err());

    let mut request = url.as_str().into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, format!("http://{addr}").parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    // Told how the TV stands until it is on.
    loop {
        let said = next_said(&mut socket).await;
        match said["state"].as_str() {
            Some("connecting") => {}
            Some("pairing") => fake.accept(),
            Some("on") => {
                assert_eq!(said["inputs"][1]["label"], "Console");
                if said["apps"] == serde_json::json!([]) {
                    continue;
                }
                assert_eq!(said["apps"][0]["title"], "Hulu");
                break;
            }
            _ => panic!("{said}"),
        }
    }
    for message in [
        r#"{"action":"press","buttons":["volume-up"]}"#,
        r#"{"action":"input","id":"HDMI_2"}"#,
        r#"{"action":"text","text":"hi"}"#,
    ] {
        socket
            .send(tungstenite::Message::text(message))
            .await
            .unwrap();
    }
    let said = next_said(&mut socket).await;
    assert!(
        said["refused"]
            .as_str()
            .unwrap()
            .contains("Keyboard is not open"),
        "{said}"
    );
    assert_eq!(fake.screen().presses, ["VOLUMEUP"]);
    assert_eq!(fake.screen().input, "HDMI_2");

    socket
        .send(tungstenite::Message::text(
            r#"{"action":"app","id":"netflix"}"#,
        ))
        .await
        .unwrap();
    let said = next_said(&mut socket).await;
    assert_eq!(said["apps"][0]["title"], "Netflix");
    assert_eq!(fake.screen().app.as_deref(), Some("netflix"));
    fake.turn_off();
    let said = next_said(&mut socket).await;
    assert_eq!(said["state"], "off", "{said}");
    assert_eq!(said["apps"][0]["id"], "netflix");
    assert_eq!(said["inputs"][1]["id"], "HDMI_2");
    assert!(said["inputs"][1]["connected"].is_null());

    // Declared elsewhere now, the TV's page is closed.
    std::fs::write(
        dir.path().join(crate::config_file::DEFAULT_NAME),
        "[tvs.living-room]\naddress = \"127.0.0.2\"\n",
    )
    .unwrap();
    daemon.reload().unwrap();
    daemon.reload().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(_)) = futures_util::StreamExt::next(&mut socket).await {}
    })
    .await
    .expect("the page's socket closes");
}

#[tokio::test]
async fn a_tv_selection_finishes_after_the_page_closes() {
    use crate::auth::{self, Authorizer};
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

    let dir = tempfile::tempdir().unwrap();
    let fake = crate::tv::fake::FakeTv::start().await;
    let daemon = daemon_with_tv(dir.path(), &fake).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let authorizer = Arc::new(Authorizer::new(daemon.api.clone()).await.unwrap());
    tokio::spawn(auth::serve(listener, router(daemon.api()), authorizer));
    let mut request = format!("ws://{addr}/ui/tv/living-room")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, format!("http://{addr}").parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    // Hold the TV at its prompt until the server has processed the close.
    while next_said(&mut socket).await["state"] != "pairing" {}
    fake.screen().text = Some(String::new());
    socket
        .send(Message::text(r#"{"action":"text","text":"cancel me"}"#))
        .await
        .unwrap();
    socket
        .send(Message::text(r#"{"action":"app","id":"netflix"}"#))
        .await
        .unwrap();
    socket.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(_)) = socket.next().await {}
        fake.accept();
        while fake.screen().app.as_deref() != Some("netflix") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fake.screen().text.as_deref(), Some(""));
}

#[tokio::test]
async fn tvs_are_controlled_through_the_api() {
    use crate::api::FleetTvs;
    use crate::tv::Action as TvAction;

    let dir = tempfile::tempdir().unwrap();
    let fake = crate::tv::fake::FakeTv::start().await;
    // Paired before, so no prompt waits to be accepted.
    fake.screen().key = Some("known".to_owned());
    std::fs::write(
        dir.path().join("tvs.json"),
        r#"{"living-room":{"key":"known","macs":[]}}"#,
    )
    .unwrap();
    let daemon = daemon_with_tv(dir.path(), &fake).await;
    let call = async |method: &str, path: &str, body: Option<String>| {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.map_or_else(Body::empty, Body::from))
            .unwrap();
        let router = crate::daemon::tvs::router(daemon.api());
        let response = router.oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    };

    let (code, body) = call("GET", crate::api::TVS, None).await;
    assert_eq!(code, StatusCode::OK);
    let view: FleetTvs = serde_json::from_str(&body).unwrap();
    assert_eq!(view.tvs.len(), 1);
    assert_eq!(view.tvs[0].name.as_str(), "living-room");
    let (code, body) = call("GET", crate::protocol::TVS_PATH, None).await;
    assert_eq!(code, StatusCode::OK);
    assert!(body.contains("living-room"), "{body}");

    let press = TvAction::Press {
        buttons: vec![crate::tv::Button::Home],
    };
    let press = serde_json::to_string(&press).unwrap();
    let (code, body) = call("POST", "/api/v1/tvs/living-room", Some(press.clone())).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(fake.screen().prompts, 0);
    let (code, body) = call("GET", "/api/v1/tvs/living-room/inputs", None).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert!(body.contains("HDMI_2"), "{body}");
    let (code, body) = call(
        "POST",
        "/api/v1/tvs/living-room",
        Some(r#"{"action":"app","id":"netflix"}"#.into()),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let (code, body) = call("GET", "/api/v1/tvs/living-room/apps", None).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let apps: Vec<crate::tv::App> = serde_json::from_str(&body).unwrap();
    assert_eq!(apps[0].id, "netflix");

    let (code, body) = call("POST", "/api/v1/tvs/den", Some(press)).await;
    assert_eq!(code, StatusCode::NOT_FOUND, "{body}");
    let (code, body) = call(
        "POST",
        "/api/v1/tvs/living-room",
        Some(r#"{"action":"on"}"#.into()),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "already on: {body}");
    let (code, body) = call(
        "POST",
        "/api/v1/tvs/living-room",
        Some(r#"{"action":"dance"}"#.into()),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn installed_app_keeps_navigation_and_input_on_the_selected_node() {
    use crate::syncthing::test_instance::free_port;
    use futures_util::SinkExt;
    use openssl::{asn1::Asn1Time, pkey::PKey};
    use tokio::net::TcpStream;
    use tokio_native_tls::{TlsConnector, native_tls};
    use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let tls_port = free_port();
    let laptop = device("laptop", UserId::new(1), "127.0.0.1");
    let desktop = device("desktop", laptop.user, "127.0.0.2");
    let fake = Fake::new(laptop.clone());
    let peer = Fake::new(desktop.clone());
    fake.add_device(desktop.clone());
    peer.add_device(laptop.clone());
    let input = Arc::new(VirtualInput::recorded());
    let tv = crate::tv::fake::FakeTv::start().await;
    std::fs::write(
        peer_dir.path().join(crate::config_file::DEFAULT_NAME),
        format!("[tvs.den]\naddress = \"{}\"\n", tv.addr.ip()),
    )
    .unwrap();
    let destination = Daemon::open(peer, peer_dir.path(), port)
        .await
        .unwrap()
        .with_tvs(crate::tv::Tvs::plain(peer_dir.path(), tv.addr.port()))
        .with_remote_input(RemoteInput::Ready(input.clone()))
        .with_databases(crate::couchdb::Client::at(
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
            crate::couchdb::test_instance::PASSWORD,
        ));
    let _peer = destination.listen().await.unwrap();
    let mut entry = Daemon::open(fake.clone(), dir.path(), port).await.unwrap();
    let (key, leaf) = crate::daemon::tests::self_signed(&laptop.dns_name);
    let pem = dir.path().join("server.pem");
    let wrong_key = PKey::generate_ed25519()
        .unwrap()
        .private_key_to_pem_pkcs8()
        .unwrap();
    let mismatched = [wrong_key, leaf.clone()].concat();
    let bytes = [key, leaf].concat();
    let now = Asn1Time::days_from_now(0).unwrap();
    let expired = Asn1Time::days_from_now(2).unwrap();
    assert!(https::certificate(&mismatched, &laptop.dns_name, &now).is_err());
    assert!(https::certificate(&bytes, "renamed.tail.ts.net", &now).is_err());
    assert!(https::certificate(&bytes, &laptop.dns_name, &expired).is_err());
    std::fs::write(&pem, bytes).unwrap();
    entry.https = Some((tls_port, pem));
    let _entry = entry.listen().await.unwrap();
    entry.pull_round().await.unwrap();
    let host = format!("{}:{tls_port}", laptop.dns_name);
    let client = crate::cli::Client::connect(&fake, port, None)
        .await
        .unwrap();
    assert_eq!(client.url().await, format!("https://{host}/"));
    let connector = TlsConnector::from(
        native_tls::TlsConnector::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap(),
    );
    let connect = || async {
        let tcp = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
        connector.connect(&laptop.dns_name, tcp).await.unwrap()
    };
    let get = async |path: &str| {
        let (status, body) = crate::http::get(connect().await, &host, path)
            .await
            .unwrap();
        assert_eq!(status, StatusCode::OK, "{path}: {body:?}");
        String::from_utf8(body.to_vec()).unwrap()
    };
    // The desktop need not have discovered the entry Node to address its TV.
    let cold = get("/via/n-desktop/tv/n-laptop/office").await;
    assert!(cold.contains(r#"data-entry="n-laptop""#));
    assert!(cold.contains(r#"data-src="/ui/other-tvs""#));
    destination.pull_round().await.unwrap();
    assert_eq!(
        crate::http::get(connect().await, "127.0.0.1:7132", "/")
            .await
            .unwrap()
            .0,
        StatusCode::MISDIRECTED_REQUEST
    );
    assert!(get("/").await.contains(r#"href="/via/n-desktop/""#));
    assert!(get("/manifest.webmanifest").await.contains("standalone"));
    assert!(
        get("/via/n-desktop/")
            .await
            .contains("Connected via laptop")
    );
    let controls = get("/via/n-desktop/input").await;
    for expected in [
        r#"data-socket="/via/n-desktop/ui/input""#,
        r#"href="/input""#,
        r#"src="/via/n-desktop/ui/navigate.js""#,
        "Open directly over HTTP",
    ] {
        assert!(controls.contains(expected), "{expected} missing");
    }
    // The TV belongs to the desktop even when the laptop stays selected.
    let picker = get("/ui/other-tvs").await;
    assert!(picker.contains(r#"href="/tv/n-desktop/den""#), "{picker}");
    let remote = get("/tv/n-desktop/den").await;
    assert!(remote.contains(r#"data-node="n-laptop""#));
    assert!(remote.contains(r#"href="/via/n-desktop/tv" data-owner="n-desktop""#));
    assert!(remote.contains(r#"href="/input""#));
    assert!(
        get("/via/n-desktop/tv/den")
            .await
            .contains(r#"data-entry="n-laptop""#)
    );
    let (_, _, http) = get_page(&entry, "/tv").await;
    assert!(http.contains("Choose a TV"));
    assert!(http.contains(&format!(r#"href="http://127.0.0.2:{port}/tv/den""#)));
    assert_eq!(
        get_page(&entry, "/tv/n-desktop/den").await.0,
        StatusCode::NOT_FOUND
    );
    let mut request = format!("wss://{host}/via/n-desktop/ui/tv/den")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, format!("https://{host}").parse().unwrap());
    let (mut remote, _) = tokio_tungstenite::client_async(request, connect().await)
        .await
        .unwrap();
    loop {
        let message = next_said(&mut remote).await;
        match message["state"].as_str() {
            Some("connecting") => {}
            Some("pairing") => tv.accept(),
            Some("on") => break,
            _ => panic!("{message}"),
        }
    }
    remote.close(None).await.unwrap();
    // Forwarding falls back to the next address if the first is unreachable.
    fake.remove_device(&desktop.id);
    let mut reported = desktop;
    reported.ips.insert(0, "127.0.0.9".parse().unwrap());
    fake.add_device(reported);
    let items = get("/via/n-desktop/items").await;
    assert!(items.contains(r#"action="/via/n-desktop/ui/track""#));
    // Only links back to the entry Node, TV discovery and installation
    // assets may escape the selected Node's prefix. Never submit there.
    for page in [
        "",
        "input",
        "items",
        "backups",
        "clouds",
        "databases",
        "peripherals",
        "conflicts",
        "tv",
    ] {
        let html = get(&format!("/via/n-desktop/{page}")).await;
        let back = format!("/{page}");
        for attribute in ["href", "action", "src", "data-src", "data-socket"] {
            let prefix = format!(" {attribute}=\"/");
            for value in html.split(&prefix).skip(1) {
                let path = format!("/{}", value.split('"').next().unwrap());
                let shared = attribute == "href"
                    && (path == back
                        || matches!(path.as_str(), "/manifest.webmanifest" | "/icon-192.png"));
                assert!(
                    shared
                        || (page == "tv" && attribute == "data-src" && path == "/ui/other-tvs")
                        || path.starts_with("/via/n-desktop/"),
                    "on {page}: {attribute}={path}"
                );
            }
        }
    }
    let post = async |path: &str, form: &'static str| {
        let post = Request::post(path)
            .header(header::HOST, &host)
            .header(header::ORIGIN, format!("https://{host}"))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(form))
            .unwrap();
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(connect().await))
                .await
                .unwrap();
        tokio::spawn(connection);
        sender.send_request(post).await.unwrap()
    };
    let response = post(
        "/via/n-desktop/ui/track",
        "node=n-desktop&path=%2Fsrv%2Fphotos",
    )
    .await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert!(
        response.headers()[header::LOCATION]
            .to_str()
            .unwrap()
            .starts_with("/via/n-desktop/items/")
    );
    assert_eq!(destination.db().lock().unwrap().config().items.len(), 1);
    assert!(entry.db().lock().unwrap().config().items.is_empty());
    let databases = get("/via/n-desktop/databases").await;
    assert!(databases.contains(r#"action="/via/n-desktop/ui/databases""#));
    let response = post("/via/n-desktop/ui/databases", "name=notes").await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers()[header::LOCATION],
        "/via/n-desktop/databases"
    );
    let declares = |daemon: &Daemon<Fake>, node: &str| {
        let node = crate::model::NodeId::new(node).unwrap();
        daemon
            .db()
            .lock()
            .unwrap()
            .config()
            .databases
            .contains_key(&node)
    };
    assert!(declares(&destination, "n-desktop"));
    assert!(!declares(&entry, "n-laptop"));
    // Pausing and removing it there go to the selected Node too.
    let notes = destination
        .db()
        .lock()
        .unwrap()
        .config()
        .databases
        .values()
        .flat_map(|declared| declared.values())
        .next()
        .unwrap()
        .id;
    let paused = format!("/via/n-desktop/ui/databases/{notes}/paused");
    let remove = format!("/via/n-desktop/ui/databases/{notes}/remove");
    let databases = get("/via/n-desktop/databases").await;
    for (action, form, after) in [(&paused, "paused=true", Some(true)), (&remove, "", None)] {
        assert!(
            databases.contains(&format!(r#"action="{action}""#)),
            "{action}"
        );
        let response = post(action, form).await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER, "{action}");
        assert_eq!(
            response.headers()[header::LOCATION],
            "/via/n-desktop/databases"
        );
        assert_eq!(paused_on(&destination, "n-desktop", notes), after);
    }
    for path in [
        "/via/n-desktop/node/hello",
        "/via/n-desktop/api/v1/status",
        "/via/n-missing/",
    ] {
        assert_eq!(
            crate::http::get(connect().await, &host, path)
                .await
                .unwrap()
                .0,
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
    let peer_id = destination.tailnet.me().id.clone();
    entry
        .remote
        .lock()
        .unwrap()
        .incompatible
        .insert(peer_id.clone(), protocol::MAJOR + 1);
    let (status, body) = crate::http::get(connect().await, &host, "/via/n-desktop/input")
        .await
        .unwrap();
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(String::from_utf8_lossy(&body).contains(&format!("http://127.0.0.2:{port}/input")));
    entry.remote.lock().unwrap().incompatible.remove(&peer_id);
    let socket = async |origin: &str| {
        let mut request = format!("wss://{host}/via/n-desktop/ui/input")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert(header::ORIGIN, origin.parse().unwrap());
        tokio_tungstenite::client_async(request, connect().await).await
    };
    assert!(socket(&format!("http://{host}")).await.is_err());
    let (mut ws, _) = socket(&format!("https://{host}")).await.unwrap();
    ws.send(Message::text(
        r#"{"type":"button","button":"left","down":true}"#,
    ))
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while input.take().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn data_shows_databases_only_when_this_node_runs_couchdb() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon(dir.path()).await;
    let (_, _, body) = get_page(&daemon, DATABASES).await;
    assert!(
        body.contains("laptop doesn't run its local CouchDB"),
        "{body}"
    );
    // Without its local CouchDB, a Node that declares Databases says so on
    // Home rather than list them as if known.
    let notes = crate::database::DatabaseId::generate();
    let declared = crate::config_file::Declared {
        databases: [(
            crate::database::DatabaseName::new("notes".to_owned()).unwrap(),
            crate::database::DatabaseDeclaration {
                id: notes,
                paused: false,
            },
        )]
        .into(),
        ..Default::default()
    };
    daemon
        .db()
        .lock()
        .unwrap()
        .declare(Timestamp::now(), &declared);
    let (_, _, body) = get_page(&daemon, DATABASES).await;
    assert!(
        body.contains("laptop doesn't run its local CouchDB"),
        "{body}"
    );
    assert!(!body.contains(actions::CREATE_DATABASE), "{body}");
    assert!(
        body.contains("aria-label=\"Databases, 1 alert\"")
            && body.contains("<p class=\"callout alert\">this Node declares Databases, but"),
        "{body}"
    );
    let (_, _, home) = get_page(&daemon, "/").await;
    assert!(home.contains("doesn't run its local CouchDB"), "{home}");
    // A page left open from before can't declare, pause or remove one
    // either.
    for (path, form) in [
        (
            actions::CREATE_DATABASE.to_owned(),
            "name=journal".to_owned(),
        ),
        (
            actions::JOIN_DATABASE.to_owned(),
            format!("database={}", crate::database::DatabaseId::generate()),
        ),
        (actions::database_paused(notes), "paused=true".to_owned()),
        (actions::remove_database(notes), String::new()),
    ] {
        let path = path.as_str();
        let (code, _, body) = post_form(&daemon, path, &form, OURS).await;
        assert_eq!(code, StatusCode::CONFLICT, "{body}");
        assert!(
            body.contains("can&#39;t hold Databases") || body.contains("can't hold Databases"),
            "{body}"
        );
    }
    assert_eq!(declared_here(&daemon), [("notes".to_owned(), notes)]);
    assert_eq!(paused_on(&daemon, "n-laptop", notes), Some(false));
    // With it, the page lists them from the last check without asking
    // CouchDB, here one that can't be reached.
    let couchdb = crate::couchdb::Client::at(
        std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        crate::couchdb::test_instance::PASSWORD,
    );
    let daemon = daemon.with_databases(couchdb);
    let (code, _, body) = get_page(&daemon, DATABASES).await;
    assert_eq!(code, StatusCode::OK);
    assert!(body.contains("<h2>Databases on laptop</h2>"), "{body}");
    assert!(body.contains(">not checked yet<"), "{body}");
}

/// This Node's Database Declarations, as (local name, UUID).
fn declared_here(daemon: &Daemon<Fake>) -> Vec<(String, crate::database::DatabaseId)> {
    let config = daemon.db().lock().unwrap().config();
    let me = crate::model::NodeId::new("n-laptop").unwrap();
    config
        .databases
        .get(&me)
        .into_iter()
        .flatten()
        .map(|(name, declaration)| (name.to_string(), declaration.id))
        .collect()
}

#[tokio::test]
async fn databases_are_created_and_joined_on_their_tab() {
    use crate::database::{DatabaseDeclaration, DatabaseId, DatabaseName};

    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::new(device("laptop", UserId::new(1), "127.0.0.1"));
    fake.add_device(device("nas", UserId::new(1), "127.0.0.2"));
    let couchdb = crate::couchdb::Client::at(
        std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        crate::couchdb::test_instance::PASSWORD,
    );
    let daemon = Daemon::open(fake, dir.path(), 1)
        .await
        .unwrap()
        .with_databases(couchdb);
    // The first Database can be created; there is none to join.
    let (_, _, body) = get_page(&daemon, DATABASES).await;
    assert!(body.contains("This Node declares no Databases."), "{body}");
    assert!(
        body.contains(&format!(r#"action="{}""#, actions::CREATE_DATABASE)),
        "{body}"
    );
    assert!(!body.contains(actions::JOIN_DATABASE), "{body}");

    // The NAS declares notes, and another Database as notes-old. A Node
    // that has left the Fleet declares one only it held.
    let notes: DatabaseId = "4f0c2b1e-8a3d-4c5e-9f6a-7b8c9d0e1f2a".parse().unwrap();
    let old: DatabaseId = "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b".parse().unwrap();
    let gone: DatabaseId = "1b2c3d4e-5f60-4718-9a2b-3c4d5e6f7081".parse().unwrap();
    for (node, databases) in [
        ("n-nas", &[("notes", notes), ("notes-old", old)][..]),
        ("n-gone", &[("gone", gone)]),
    ] {
        let node = crate::model::NodeId::new(node).unwrap();
        let mut db = ConfigDb::new(node, crate::record::Store::default());
        let declared = crate::config_file::Declared {
            databases: databases
                .iter()
                .map(|(name, id)| {
                    let name = DatabaseName::new((*name).to_owned()).unwrap();
                    (
                        name,
                        DatabaseDeclaration {
                            id: *id,
                            paused: false,
                        },
                    )
                })
                .collect(),
            ..Default::default()
        };
        db.declare(Timestamp::now(), &declared);
        daemon
            .db()
            .lock()
            .unwrap()
            .merge(db.store(), Timestamp::now());
    }
    let (_, _, body) = get_page(&daemon, DATABASES).await;
    let option =
        |id: DatabaseId, name: &str| format!(r#"<option value="{id}">{name} · {id}</option>"#);
    // Each is offered by name and UUID, after a choice that joins none.
    let choices = format!(
        r#"<select name="database" required><option value="">Choose one</option>{}{}</select>"#,
        option(notes, "notes"),
        option(old, "notes-old"),
    );
    assert!(body.contains(&choices), "{choices} in {body}");

    // Only the daemon's own pages can declare one.
    for path in [actions::CREATE_DATABASE, actions::JOIN_DATABASE] {
        let form = format!("name=mine&database={notes}");
        let (code, _, _) = post_form(&daemon, path, &form, Some("http://evil.example")).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{path}");
    }
    assert_eq!(declared_here(&daemon), []);

    // A name that is invalid or another Database's is refused, and
    // creating never joins.
    for (name, code, says) in [
        ("Notes", StatusCode::BAD_REQUEST, "start with a-z"),
        ("notes", StatusCode::CONFLICT, "already uses the name notes"),
    ] {
        let form = format!("name={name}");
        let (got, _, body) = post_form(&daemon, actions::CREATE_DATABASE, &form, OURS).await;
        assert_eq!(got, code, "{body}");
        assert!(body.contains("Couldn't create the Database"), "{body}");
        assert!(body.contains(says), "{body}");
        assert!(
            body.contains(&crumbs(&[(DATABASES, "Databases")])),
            "{body}"
        );
    }
    assert_eq!(declared_here(&daemon), []);

    let (code, location, _) =
        post_form(&daemon, actions::CREATE_DATABASE, "name=+journal+", OURS).await;
    assert_eq!(
        (code, location.as_deref()),
        (StatusCode::SEE_OTHER, Some(DATABASES))
    );
    let journal = match &declared_here(&daemon)[..] {
        [(name, id)] if name == "journal" && ![notes, old].contains(id) => *id,
        other => panic!("{other:?}"),
    };

    // Joining names a Database by UUID only, never by its name.
    for (database, name, code, says) in [
        (
            "notes",
            "",
            StatusCode::BAD_REQUEST,
            "choose a Database to join",
        ),
        (
            "00000000-0000-4000-8000-000000000000",
            "",
            StatusCode::NOT_FOUND,
            "any more; reload the Databases tab",
        ),
        (
            &notes.to_string(),
            "journal",
            StatusCode::CONFLICT,
            "already uses the name journal",
        ),
        (
            &notes.to_string(),
            "Bad",
            StatusCode::BAD_REQUEST,
            "start with a-z",
        ),
    ] {
        let form = format!("database={database}&name={name}");
        let (got, _, body) = post_form(&daemon, actions::JOIN_DATABASE, &form, OURS).await;
        assert_eq!(got, code, "{database}: {body}");
        assert!(body.contains("Couldn't join the Database"), "{body}");
        assert!(body.contains(says), "{body}");
    }
    assert_eq!(declared_here(&daemon), [("journal".to_owned(), journal)]);

    // Without a local name, it takes the one most Nodes give it.
    let form = format!("database={notes}&name=");
    let (code, location, _) = post_form(&daemon, actions::JOIN_DATABASE, &form, OURS).await;
    assert_eq!(
        (code, location.as_deref()),
        (StatusCode::SEE_OTHER, Some(DATABASES))
    );
    assert_eq!(
        declared_here(&daemon),
        [("journal".to_owned(), journal), ("notes".to_owned(), notes)]
    );
    // A stale page can't declare it twice.
    let form = format!("database={notes}&name=again");
    let (code, _, body) = post_form(&daemon, actions::JOIN_DATABASE, &form, OURS).await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
    assert!(body.contains("already declares database"), "{body}");

    // What this Node declares is no longer offered to join.
    let (_, _, body) = get_page(&daemon, DATABASES).await;
    assert!(!body.contains(&option(notes, "notes")), "{body}");
    assert!(body.contains(&option(old, "notes-old")), "{body}");
    assert!(!body.contains("This Node declares no Databases."), "{body}");
}

/// Whether Node `node` declares Database `id` paused, if it declares it.
fn paused_on(daemon: &Daemon<Fake>, node: &str, id: crate::database::DatabaseId) -> Option<bool> {
    let node = crate::model::NodeId::new(node).unwrap();
    let config = daemon.db().lock().unwrap().config();
    let declared = config.databases.get(&node)?;
    let declaration = declared.values().find(|declaration| declaration.id == id)?;
    Some(declaration.paused)
}

#[tokio::test]
async fn databases_are_paused_and_removed_here_by_uuid() {
    use crate::database::{DatabaseDeclaration, DatabaseId, DatabaseName};

    let dir = tempfile::tempdir().unwrap();
    let notes: DatabaseId = "4f0c2b1e-8a3d-4c5e-9f6a-7b8c9d0e1f2a".parse().unwrap();
    let journal: DatabaseId = "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b".parse().unwrap();
    let tasks: DatabaseId = "1b2c3d4e-5f60-4718-9a2b-3c4d5e6f7081".parse().unwrap();
    // This Node backs up journal, which only it declares.
    let file = format!(
        "[databases.notes]\nid = \"{notes}\"\n\n[databases.journal]\nid = \"{journal}\"\n\n\
         [backups.nightly]\npaths = [\"/srv/docs\"]\ndatabases = [\"journal\"]\ndestinations = [\"nas:/srv/backups\"]\n\n\
         [backups.solo]\ndatabases = [\"journal\"]\ndestinations = [\"nas:/srv/backups\"]\n"
    );
    let path = dir.path().join(crate::config_file::DEFAULT_NAME);
    std::fs::write(&path, file).unwrap();
    let fake = Fake::new(device("laptop", UserId::new(1), "127.0.0.1"));
    fake.add_device(device("nas", UserId::new(1), "127.0.0.2"));
    let daemon = Daemon::open(fake, dir.path(), 1)
        .await
        .unwrap()
        .with_databases(crate::couchdb::Client::at(
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
            crate::couchdb::test_instance::PASSWORD,
        ));
    // The NAS declares notes too, and tasks, and backs up its own notes.
    let nas = crate::model::NodeId::new("n-nas").unwrap();
    let mut db = ConfigDb::new(nas, crate::record::Store::default());
    let declaration = |id| DatabaseDeclaration { id, paused: false };
    let name = |name: &str| DatabaseName::new(name.to_owned()).unwrap();
    let mut backup =
        crate::backup::Backup::new(Vec::new(), vec!["laptop:/srv/backups".parse().unwrap()]);
    backup.databases = vec![name("notes")];
    db.declare(
        Timestamp::now(),
        &crate::config_file::Declared {
            databases: [
                (name("notes"), declaration(notes)),
                (name("tasks"), declaration(tasks)),
            ]
            .into(),
            backups: [(crate::backup::BackupName::new("nas-copy").unwrap(), backup)].into(),
            ..Default::default()
        },
    );
    daemon
        .db()
        .lock()
        .unwrap()
        .merge(db.store(), Timestamp::now());

    let (_, _, body) = get_page(&daemon, DATABASES).await;
    for (id, name) in [(notes, "notes"), (journal, "journal")] {
        let pause = format!(
            r#"action="/ui/databases/{id}/paused"><input type="hidden" name="paused" value="true"><button aria-label="Pause replication of {name}">Pause replication</button>"#
        );
        assert!(body.contains(&pause), "{pause} in {body}");
        let remove =
            format!(r#"<summary class="danger" aria-label="Remove {name}">Remove</summary>"#);
        assert!(body.contains(&remove), "{remove} in {body}");
        assert!(
            body.contains(&format!(r#"action="/ui/databases/{id}/remove""#)),
            "{body}"
        );
    }
    // Removing costs local applications their access, but no documents.
    assert_eq!(
        body.matches("stops replicating it, and once its Database Clients' accounts there are next updated, they can't make new requests to it. Nothing is deleted").count(),
        2,
        "{body}"
    );
    // Only journal, which no other Node declares, needs its UUID kept, and
    // only this Node's Backup of it fails once it's removed.
    assert_eq!(
        body.matches("No other Node in the Fleet declares it")
            .count(),
        1
    );
    assert!(
        body.contains(&format!(
            "<code>heighliner db create journal laptop --id {journal}</code>"
        )),
        "{body}"
    );
    assert_eq!(
        body.matches("<p class=\"callout\">Backup ").count(),
        2,
        "{body}"
    );
    assert!(
        body.contains("Backup nightly on laptop dumps journal. Once journal is removed, every run of nightly fails, its paths included, until journal is taken out of its <code>databases</code> in laptop's config file."),
        "{body}"
    );
    // A Backup of journal alone would take nothing without it.
    assert!(
        body.contains("every run of solo fails until solo is removed from laptop's config file."),
        "{body}"
    );
    assert!(!body.contains("Backup nas-copy"), "{body}");

    // Only the daemon's own pages can edit them.
    for path in [
        actions::database_paused(notes),
        actions::remove_database(notes),
    ] {
        let (code, _, _) =
            post_form(&daemon, &path, "paused=true", Some("http://evil.example")).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{path}");
    }
    assert_eq!(paused_on(&daemon, "n-laptop", notes), Some(false));

    // Pausing sets the state posted, here only.
    for paused in [true, true, false] {
        let form = format!("paused={paused}");
        let (code, location, body) =
            post_form(&daemon, &actions::database_paused(notes), &form, OURS).await;
        assert_eq!(
            (code, location.as_deref()),
            (StatusCode::SEE_OTHER, Some(DATABASES)),
            "{body}"
        );
        assert_eq!(paused_on(&daemon, "n-laptop", notes), Some(paused));
        if paused {
            let (_, _, page) = get_page(&daemon, DATABASES).await;
            assert!(
                page.contains("That alone doesn't change local access to it."),
                "{page}"
            );
            assert!(
                page.contains(r#"aria-label="Resume replication of notes">Resume replication<"#),
                "{page}"
            );
        }
    }
    assert_eq!(paused_on(&daemon, "n-nas", notes), Some(false));
    assert_eq!(paused_on(&daemon, "n-laptop", journal), Some(false));

    // A Database is named by UUID only, and must be declared here.
    for (database, code, says) in [
        (
            "notes".to_owned(),
            StatusCode::BAD_REQUEST,
            "isn't a Database's UUID".to_owned(),
        ),
        (
            tasks.to_string(),
            StatusCode::CONFLICT,
            format!("doesn't declare database {tasks}"),
        ),
    ] {
        for path in [
            format!("/ui/databases/{database}/paused"),
            format!("/ui/databases/{database}/remove"),
        ] {
            let (got, _, body) = post_form(&daemon, &path, "paused=true", OURS).await;
            assert_eq!(got, code, "{path}: {body}");
            assert!(body.contains(&says), "{body}");
            assert!(
                body.contains(&crumbs(&[(DATABASES, "Databases")])),
                "{body}"
            );
        }
    }
    assert_eq!(paused_on(&daemon, "n-nas", tasks), Some(false));

    // Removing keeps the Backup as it was.
    let (code, location, _) =
        post_form(&daemon, &actions::remove_database(journal), "", OURS).await;
    assert_eq!(
        (code, location.as_deref()),
        (StatusCode::SEE_OTHER, Some(DATABASES))
    );
    assert_eq!(declared_here(&daemon), [("notes".to_owned(), notes)]);
    let file = std::fs::read_to_string(&path).unwrap();
    assert!(file.contains("databases = [\"journal\"]"), "{file}");
    assert_eq!(paused_on(&daemon, "n-nas", notes), Some(false));

    // A page left open can't reach another Database given the same name.
    let (code, _, _) = post_form(&daemon, actions::CREATE_DATABASE, "name=journal", OURS).await;
    assert_eq!(code, StatusCode::SEE_OTHER);
    let again = match &declared_here(&daemon)[..] {
        [(name, id), _] if name == "journal" => *id,
        other => panic!("{other:?}"),
    };
    for (path, what) in [
        (actions::database_paused(journal), "pause or resume"),
        (actions::remove_database(journal), "remove"),
    ] {
        let (code, _, body) = post_form(&daemon, &path, "paused=true", OURS).await;
        assert_eq!(code, StatusCode::NOT_FOUND, "{body}");
        assert!(
            body.contains(&format!("Couldn't {what} the Database")),
            "{body}"
        );
        assert!(
            body.contains(&format!("no Node declares database {journal}")),
            "{body}"
        );
    }
    assert_eq!(paused_on(&daemon, "n-laptop", again), Some(false));
}

#[test]
fn database_cards_say_how_each_pull_and_conflict_stands() {
    use crate::api::{ConflictedDocument, DatabaseCheck};
    let now = Timestamp::from_millis(10 * 86_400_000);
    let node = |id: &str, name: &str, offline, departed, reach| crate::api::NodeStatus {
        node: crate::model::NodeId::new(id).unwrap(),
        name: Some(name.to_owned()),
        ip: None,
        departed,
        offline,
        reach,
    };
    let live = Reach::Live { read_at: now };
    let status = Status {
        node: crate::model::NodeId::new("n-laptop").unwrap(),
        nodes: vec![
            node("n-laptop", "laptop", false, false, Reach::Here),
            node("n-nas", "nas", false, false, live.clone()),
            node("n-phone", "phone", true, false, live.clone()),
            node("n-old", "old", false, true, live),
        ],
        items: Vec::new(),
        backups: Vec::new(),
        databases: Vec::new(),
        menus: Vec::new(),
        clouds: Vec::new(),
        problems: Vec::new(),
    };
    let pull = |source: &str, state| PullStatus {
        source: crate::model::NodeId::new(source).unwrap(),
        source_name: None,
        state,
    };
    let id: crate::database::DatabaseId = "4f0c2b1e-8a3d-4c5e-9f6a-7b8c9d0e1f2a".parse().unwrap();
    let other: crate::database::DatabaseId =
        "11111111-2222-4333-8444-555555555555".parse().unwrap();
    let card =
        |database: &DatabaseStatus| database_card(now, &status, database, html! {}).into_string();
    let doc = |id: &str| ConflictedDocument {
        id: id.to_owned(),
        revisions: 2,
        first_seen: Timestamp::from_millis(now.as_millis() - 120_000),
    };
    let mut documents = vec![doc("<b>x</b>"), doc("rtl\u{202e}gpj.exe"), doc("two words")];
    documents.extend((0..8).map(|n| doc(&format!("doc-{n}"))));
    let mut database = DatabaseStatus {
        name: crate::database::DatabaseName::new("notes".to_owned()).unwrap(),
        id,
        paused: false,
        checked: Some(DatabaseCheck {
            at: Timestamp::from_millis(now.as_millis() - 180_000),
            placement: Placement::Placed,
            pulls: vec![
                pull(
                    "n-nas",
                    PullState::Running {
                        pending: Some(0),
                        write_failures: 0,
                    },
                ),
                pull(
                    "n-phone",
                    PullState::Running {
                        pending: Some(3),
                        write_failures: 0,
                    },
                ),
                pull(
                    "n-old",
                    PullState::Running {
                        pending: Some(0),
                        write_failures: 2,
                    },
                ),
                pull("n-gone", PullState::Retrying { errors: 4 }),
            ],
            conflicts: Some(DocumentConflicts {
                count: 12,
                documents,
            }),
        }),
    };
    let html = card(&database);
    assert!(html.contains("<p class=\"title\">notes</p>"), "{html}");
    assert!(html.contains(&format!("<code>{id}</code>")), "{html}");
    assert!(html.contains("Checked <time"), "{html}");
    assert!(html.contains("3 min ago"), "{html}");
    // One pull caught up says so of that pull only.
    assert_eq!(html.matches(">caught up<").count(), 1, "{html}");
    assert!(
        html.contains("from nas <span class=\"badge good\">caught up</span>"),
        "{html}"
    );
    assert!(
        html.contains("3 changes to read <span class=\"note\">source offline</span>"),
        "{html}"
    );
    // A pull that read every change but failed to write isn't caught up.
    assert!(html.contains("from old <span class=\"badge idle\">departed</span> <span class=\"badge busy\">running</span> every change read <span class=\"badge bad\">2 documents not written</span> <span class=\"note\">since the pull began</span></li>"), "{html}");
    // A source no longer on the tailnet goes by its node ID.
    assert!(
        html.contains("from n-gone <span class=\"badge bad\">failing</span> 4 errors in a row"),
        "{html}"
    );
    // Conflicted IDs are escaped, quoted when they could mislead, and bounded.
    assert!(html.contains("12 documents with conflicts"), "{html}");
    assert!(html.contains("<code>&lt;b&gt;x&lt;/b&gt;</code>"), "{html}");
    assert!(
        html.contains("<code>&quot;rtl\\u{202e}gpj.exe&quot;</code>"),
        "{html}"
    );
    assert!(
        html.contains("<code>&quot;two words&quot;</code>"),
        "{html}"
    );
    assert!(!html.contains('\u{202e}'), "{html}");
    assert!(
        html.contains("<code>doc-6</code>") && !html.contains("doc-7"),
        "{html}"
    );
    // When each was first seen restarts with the daemon, so isn't shown.
    assert!(
        html.contains("<code>doc-0</code> <span class=\"note\">2 revisions</span></li>"),
        "{html}"
    );
    assert!(html.contains("and 2 more"), "{html}");
    assert!(
        !html.contains("paused") && !html.contains("unknown"),
        "{html}"
    );

    let checked = database.checked.as_mut().unwrap();
    checked.placement = Placement::HoldsOther { id: other };
    checked.pulls = vec![
        pull(
            "n-nas",
            PullState::Running {
                pending: None,
                write_failures: 0,
            },
        ),
        pull("n-phone", PullState::Unknown),
        pull("n-old", PullState::Missing),
    ];
    checked.conflicts = None;
    let html = card(&database);
    assert!(
        html.contains(&format!(
            "<span class=\"badge bad\">not placed</span> notes holds Database <code>{other}</code>"
        )),
        "{html}"
    );
    assert!(
        html.contains("running</span> <span class=\"note\">progress unknown</span>"),
        "{html}"
    );
    assert!(
        html.contains("from phone <span class=\"badge unknown\">unknown</span>"),
        "{html}"
    );
    assert!(html.contains("from old <span class=\"badge idle\">departed</span> <span class=\"badge warn\">no job</span></li>"), "{html}");
    assert!(html.contains(">conflicts unknown<"), "{html}");
    assert!(!html.contains("caught up"), "{html}");

    let checked = database.checked.as_mut().unwrap();
    checked.placement = Placement::Unknown;
    checked.pulls.clear();
    checked.conflicts = Some(DocumentConflicts {
        count: 0,
        documents: Vec::new(),
    });
    let html = card(&database);
    assert!(html.contains(">placement unknown<"), "{html}");
    assert!(html.contains("No other Node declares it"), "{html}");
    assert!(!html.contains("conflicts"), "{html}");

    let checked = database.checked.as_mut().unwrap();
    checked.placement = Placement::Unmarked;
    checked.pulls = vec![
        pull("n-nas", PullState::Paused),
        pull("n-phone", PullState::Starting),
        pull("n-old", PullState::Stopped),
        pull("n-gone", PullState::Retrying { errors: 0 }),
    ];
    let html = card(&database);
    assert!(html.contains("<span class=\"badge bad\">not placed</span> notes holds documents heighliner didn't place there"), "{html}");
    assert!(
        html.contains("from nas <span class=\"badge idle\">paused</span></li>"),
        "{html}"
    );
    assert!(html.contains("from phone <span class=\"badge busy\">starting</span> <span class=\"note\">source offline</span></li>"), "{html}");
    assert!(
        html.contains(
            "<span class=\"badge bad\">stopped</span> <span class=\"note\">by CouchDB</span></li>"
        ),
        "{html}"
    );
    // Failures after running a while aren't counted in a row.
    assert!(
        html.contains("from n-gone <span class=\"badge bad\">failing</span></li>"),
        "{html}"
    );

    database.paused = true;
    database.checked = None;
    let html = card(&database);
    assert!(
        html.contains("<span class=\"badge idle\">paused</span>"),
        "{html}"
    );
    assert!(html.contains(">not checked yet<"), "{html}");
    assert!(
        !html.contains("Checked") && !html.contains("from "),
        "{html}"
    );
}

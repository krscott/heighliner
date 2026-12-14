//! Route each request to the audio service for seat0's active desktop.
use std::time::Duration;

use axum::Json;
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use http_body_util::Full;
use tokio::net::UnixStream;
use zbus::{Connection, OwnedObjectPath, Proxy};

use super::{AUDIO, AudioAction, Refusal, unavailable};
use crate::http;

const SESSION: &str = "x-heighliner-session";

struct Desktop {
    id: String,
    name: String,
    uid: u32,
}

async fn active() -> Result<Desktop, Refusal> {
    tokio::time::timeout(Duration::from_secs(3), lookup())
        .await
        .map_err(|_| unavailable("logind timed out"))?
        .map_err(|e| unavailable(format!("Can't find the active desktop: {e}")))?
        .ok_or_else(|| unavailable("No active Wayland or X11 desktop on seat0."))
}

async fn lookup() -> zbus::Result<Option<Desktop>> {
    let bus = Connection::system().await?;
    let login = "org.freedesktop.login1";
    let seat = Proxy::new(
        &bus,
        login,
        "/org/freedesktop/login1/seat/seat0",
        "org.freedesktop.login1.Seat",
    )
    .await?;
    let (id, path): (String, OwnedObjectPath) = seat.get_property("ActiveSession").await?;
    if id.is_empty() {
        return Ok(None);
    }
    let session = Proxy::new(&bus, login, path, "org.freedesktop.login1.Session").await?;
    let kind: String = session.get_property("Type").await?;
    let class: String = session.get_property("Class").await?;
    if !graphical(&kind, &class, session.get_property("Active").await?) {
        return Ok(None);
    }
    let (uid, _): (u32, OwnedObjectPath) = session.get_property("User").await?;
    let name = session.get_property("Name").await?;
    Ok(Some(Desktop { id, name, uid }))
}

fn graphical(kind: &str, class: &str, active: bool) -> bool {
    active && class == "user" && matches!(kind, "wayland" | "x11")
}

fn check(headers: &HeaderMap, id: &str) -> Result<(), Refusal> {
    if headers.get(SESSION).is_some_and(|expected| expected != id) {
        return Err(Refusal(
            StatusCode::CONFLICT,
            "The desktop changed. Check the current audio settings.".into(),
        ));
    }
    Ok(())
}

pub(super) async fn verify(headers: &HeaderMap) -> Result<(), Refusal> {
    let desktop = active().await?;
    if desktop.uid != rustix::process::getuid().as_raw() {
        return Err(Refusal(
            StatusCode::CONFLICT,
            "This desktop is no longer active.".into(),
        ));
    }
    check(headers, &desktop.id)
}

pub(super) async fn list() -> Result<Response, Refusal> {
    forward(&HeaderMap::new(), None).await
}

pub(super) async fn change(
    headers: HeaderMap,
    body: Result<Json<AudioAction>, axum::extract::rejection::JsonRejection>,
) -> Result<Response, Refusal> {
    forward(&headers, Some(body.map_err(super::rejected)?.0)).await
}

async fn forward(headers: &HeaderMap, action: Option<AudioAction>) -> Result<Response, Refusal> {
    let desktop = active().await?;
    check(headers, &desktop.id)?;
    let socket = format!("/run/heighliner-audio/{}.sock", desktop.name);
    send(&socket, &desktop.id, action).await
}

async fn send(
    socket: &str,
    session: &str,
    action: Option<AudioAction>,
) -> Result<Response, Refusal> {
    let request = match action {
        Some(action) => Request::post(AUDIO)
            .header(header::CONTENT_TYPE, "application/json")
            .header(SESSION, session)
            .body(Full::from(
                serde_json::to_vec(&action).map_err(unavailable)?,
            )),
        None => Request::get(AUDIO)
            .header(SESSION, session)
            .body(Full::default()),
    }
    .map_err(unavailable)?;
    let (status, body) = tokio::time::timeout(Duration::from_secs(20), async {
        http::send(UnixStream::connect(socket).await?, "localhost", request).await
    })
    .await
    .map_err(|_| unavailable("Audio service timed out"))?
    .map_err(|e| unavailable(format!("Can't reach the desktop audio service: {e}")))?;
    Ok((
        status,
        [
            (header::CONTENT_TYPE.as_str(), "application/json"),
            (SESSION, session),
        ],
        body,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn forwards_to_the_private_socket_and_preserves_session_and_errors() {
        use axum::{Router, routing::get};
        use tokio::net::UnixListener;

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("audio.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let service = Router::new().route(
            AUDIO,
            get(|headers: HeaderMap| async move {
                assert_eq!(headers[SESSION], "42");
                Json(Vec::<crate::api::AudioDevice>::new())
            })
            .post(
                |headers: HeaderMap, Json(action): Json<AudioAction>| async move {
                    assert_eq!(headers[SESSION], "42");
                    assert!(
                        matches!(action, AudioAction::Select { name, .. } if name == "speaker")
                    );
                    super::super::conflict()
                },
            ),
        );
        tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
        let socket = socket.to_str().unwrap();
        let response = send(socket, "42", None).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[SESSION], "42");
        let action = AudioAction::Select {
            kind: crate::api::AudioKind::Output,
            name: "speaker".into(),
        };
        let response = send(socket, "42", Some(action)).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[test]
    fn only_active_user_desktops() {
        assert!(graphical("wayland", "user", true));
        assert!(graphical("x11", "user", true));
        assert!(!graphical("wayland", "greeter", true));
        assert!(!graphical("tty", "user", true));
        assert!(!graphical("wayland", "user", false));
    }

    #[test]
    fn menu_edits_are_bound_to_the_displayed_session() {
        let mut headers = HeaderMap::new();
        check(&headers, "2").unwrap();
        headers.insert(SESSION, "2".parse().unwrap());
        check(&headers, "2").unwrap();
        assert_eq!(check(&headers, "3").unwrap_err().0, StatusCode::CONFLICT);
    }
}

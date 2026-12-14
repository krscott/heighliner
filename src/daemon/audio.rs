//! The active desktop's PipeWire session. WirePlumber owns routing, including
//! moving streams that follow a default and leaving pinned streams alone.

mod desktop;

use std::os::fd::AsFd;
use std::time::Duration;

use axum::extract::rejection::JsonRejection;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::Mutex;

use super::api::{Answer, Refusal, invalid, rejected};
use crate::api::{AUDIO, AudioAction, AudioDevice, AudioKind};

pub(super) fn enabled() -> bool {
    std::env::var("HEIGHLINER_AUDIO").as_deref() == Ok("1")
}

pub(super) fn router() -> Router {
    if enabled() {
        Router::new().route(AUDIO, get(desktop::list).post(desktop::change))
    } else {
        Router::new().route(
            AUDIO,
            axum::routing::any(|| async {
                Refusal(
                    StatusCode::FORBIDDEN,
                    "Audio is disabled. Enable services.heighliner.audio.enable on this Node."
                        .into(),
                )
            }),
        )
    }
}

/// Serve only the audio API on the listening socket supplied by systemd.
pub async fn serve_audio() -> std::io::Result<()> {
    let fd = std::io::stdin().as_fd().try_clone_to_owned()?;
    let listener = std::os::unix::net::UnixListener::from(fd);
    listener.set_nonblocking(true)?;
    let listener = tokio::net::UnixListener::from_std(listener)?;
    axum::serve(listener, Router::new().route(AUDIO, get(list).post(change))).await
}

fn unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("Can't access this Node's audio: {error}"),
    )
}

async fn run(tool: &str, args: &[&str]) -> Result<Vec<u8>, Refusal> {
    let mut cmd = Command::new(tool);
    // The system service runs as the desktop user outside their login session.
    if std::env::var_os("XDG_RUNTIME_DIR").is_none() {
        cmd.env(
            "XDG_RUNTIME_DIR",
            format!("/run/user/{}", rustix::process::getuid().as_raw()),
        );
    }
    let output = tokio::time::timeout(
        Duration::from_secs(3),
        cmd.args(args).kill_on_drop(true).output(),
    )
    .await
    .map_err(|_| unavailable(format!("{tool} timed out")))?
    .map_err(|e| unavailable(format!("{tool}: {e}")))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(unavailable(format!(
            "{tool} failed. Check that PipeWire and WirePlumber are running. {}",
            error.trim()
        )));
    }
    Ok(output.stdout)
}

struct Device {
    id: u32,
    view: AudioDevice,
}

fn devices(objects: &[Value]) -> Vec<Device> {
    let defaults = objects
        .iter()
        .find(|o| o["props"]["metadata.name"] == "default")
        .and_then(|o| o["metadata"].as_array());
    objects
        .iter()
        .filter_map(|o| {
            if o["type"] != "PipeWire:Interface:Node" {
                return None;
            }
            let props = &o["info"]["props"];
            let (kind, key) = match props["media.class"].as_str()? {
                "Audio/Sink" => (AudioKind::Output, "default.audio.sink"),
                "Audio/Source" | "Audio/Source/Virtual" => {
                    (AudioKind::Input, "default.audio.source")
                }
                _ => return None,
            };
            let name = props["node.name"].as_str()?;
            let selected = defaults.is_some_and(|entries| {
                entries
                    .iter()
                    .any(|e| e["subject"] == 0 && e["key"] == key && e["value"]["name"] == name)
            });
            let params = &o["info"]["params"]["Props"][0];
            // PipeWire reports linear gain. WirePlumber shows its cube root.
            let volume = params["channelVolumes"]
                .as_array()
                .and_then(|channels| channels.iter().filter_map(Value::as_f64).reduce(f64::max))
                .or_else(|| params["volume"].as_f64())
                .map(|v| (v.cbrt() * 100.0).round() as u32);
            Some(Device {
                id: o["id"].as_u64()?.try_into().ok()?,
                view: AudioDevice {
                    kind,
                    name: name.into(),
                    selected,
                    volume,
                    muted: params["mute"].as_bool(),
                    description: props["node.description"].as_str().unwrap_or(name).into(),
                },
            })
        })
        .collect()
}

async fn snapshot() -> Result<Vec<Device>, Refusal> {
    let dump = run("pw-dump", &["-N", "-i", "0"]).await?;
    let objects: Vec<Value> = serde_json::from_slice(&dump).map_err(unavailable)?;
    Ok(devices(&objects))
}

async fn list(headers: HeaderMap) -> Answer<Vec<AudioDevice>> {
    desktop::verify(&headers).await?;
    Ok(Json(
        snapshot().await?.into_iter().map(|d| d.view).collect(),
    ))
}

fn conflict() -> Refusal {
    Refusal(
        StatusCode::CONFLICT,
        "Audio device changed or unavailable. Refresh the list and try again.".into(),
    )
}

async fn change(headers: HeaderMap, body: Result<Json<AudioAction>, JsonRejection>) -> Answer<()> {
    let Json(action) = body.map_err(rejected)?;
    // Include time spent waiting for other edits. Leave the daemon time to
    // receive the result before its 20-second forwarding timeout.
    tokio::time::timeout(Duration::from_secs(15), edit(&headers, action))
        .await
        .map_err(|_| unavailable("Audio change timed out. Check the current settings."))?
}

async fn edit(headers: &HeaderMap, action: AudioAction) -> Answer<()> {
    // Serialize edits so two clients can't interleave a mute and switch.
    static EDIT: Mutex<()> = Mutex::const_new(());
    let _guard = EDIT.lock().await;
    let devices = snapshot().await?;
    let current = |kind| {
        devices
            .iter()
            .find(|d| d.view.kind == kind && d.view.selected)
    };
    let default_id = |kind, expected: Option<String>| {
        let d = current(kind).ok_or_else(conflict)?;
        if expected.is_some_and(|name| name != d.view.name) {
            return Err(conflict());
        }
        Ok(d.id.to_string())
    };
    desktop::verify(headers).await?;
    match action {
        AudioAction::Select { kind, name } => {
            let target = devices
                .iter()
                .find(|d| d.view.kind == kind && d.view.name == name)
                .ok_or_else(conflict)?;
            let id = target.id.to_string();
            if kind == AudioKind::Input && current(kind).is_some_and(|d| d.view.muted == Some(true))
            {
                run("wpctl", &["set-mute", &id, "1"]).await?;
                if !snapshot()
                    .await?
                    .iter()
                    .any(|d| d.id == target.id && d.view.name == name && d.view.muted == Some(true))
                {
                    return Err(unavailable(
                        "Couldn't confirm the new microphone is muted. The default wasn't changed.",
                    ));
                }
                desktop::verify(headers).await?;
            }
            run("wpctl", &["set-default", &id]).await?;
        }
        AudioAction::Volume {
            kind,
            percent,
            device,
        } => {
            if percent > 100 {
                return Err(invalid("Volume must be between 0 and 100%."));
            }
            run(
                "wpctl",
                &[
                    "set-volume",
                    &default_id(kind, device)?,
                    &format!("{percent}%"),
                ],
            )
            .await?;
        }
        AudioAction::Mute {
            kind,
            muted,
            device,
        } => {
            run(
                "wpctl",
                &[
                    "set-mute",
                    &default_id(kind, device)?,
                    if muted { "1" } else { "0" },
                ],
            )
            .await?;
        }
    }
    Ok(Json(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn uses_effective_defaults_and_perceptual_volume() {
        let devices = devices(&[
            json!({"props":{"metadata.name":"default"}, "metadata":[
                {"subject":0, "key":"default.audio.sink", "value":{"name":"speaker"}},
                {"subject":0, "key":"default.configured.audio.source", "value":{"name":"mic"}}
            ]}),
            json!({"type":"PipeWire:Interface:Node", "id":42, "info":{
                "props":{"media.class":"Audio/Sink", "node.name":"speaker", "node.description":"Desk"},
                "params":{"Props":[{"channelVolumes":[0.125,0.064],"mute":false}]}
            }}),
            json!({"type":"PipeWire:Interface:Node", "id":43, "info":{
                "props":{"media.class":"Audio/Source/Virtual","node.name":"mic"},
                "params":{"Props":[{"volume":1.728,"mute":true}]}
            }}),
            json!({"type":"PipeWire:Interface:Node", "id":44, "info":{
                "props":{"media.class":"Stream/Output/Audio","node.name":"player"}
            }}),
        ]);
        assert_eq!(devices.len(), 2);
        let speaker = &devices[0].view;
        assert!(speaker.selected);
        assert_eq!(speaker.description, "Desk");
        assert_eq!(speaker.volume, Some(50));
        let mic = &devices[1].view;
        assert!(!mic.selected);
        assert_eq!(mic.description, "mic");
        assert_eq!(mic.muted, Some(true));
        assert_eq!(mic.volume, Some(120));
    }
}

//! Logging in to a storage service, on the command line: rclone asks the
//! user, usually in their browser, and what it obtains goes to the daemon.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use tokio::signal::unix::{SignalKind, signal};

use super::{CloudFolder, CloudName};

/// rclone's options for a login, its credentials among them.
pub type Options = BTreeMap<String, String>;

/// Has rclone log in to `cloud`'s service, and returns the login. With
/// `ask_all`, it asks for every option the service has, as those without a
/// browser login need.
pub fn login(name: &CloudName, cloud: &CloudFolder, ask_all: bool) -> Result<Options, String> {
    // Ctrl-C ends rclone, which leaves this to clean up.
    let _interrupts = signal(SignalKind::interrupt())
        .map_err(|error| format!("can't handle signals: {error}"))?;
    // Holds the login until the daemon has it, for this user alone.
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
    let dir = runtime
        .filter(|dir| dir.is_absolute())
        .unwrap_or_else(std::env::temp_dir);
    let dir = dir.join(format!("heighliner-login-{}", std::process::id()));
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&dir)
        .map_err(|error| format!("can't make {}: {error}", dir.display()))?;
    let login = login_in(&dir, name, cloud, ask_all);
    if let Err(error) = fs::remove_dir_all(&dir) {
        eprintln!(
            "can't delete {}, which may hold the login: {error}",
            dir.display()
        );
    }
    login
}

fn login_in(
    dir: &Path,
    name: &CloudName,
    cloud: &CloudFolder,
    ask_all: bool,
) -> Result<Options, String> {
    let file = dir.join("rclone.conf");
    let mut options = vec![("type", cloud.service.as_str().to_owned())];
    for (option, value) in cloud.service.login_options() {
        options.push((option, (*value).to_owned()));
    }
    if let Some(client) = &cloud.client {
        for (option, path) in [("client_id", &client.id), ("client_secret", &client.secret)] {
            let value = fs::read_to_string(path.as_str())
                .map_err(|error| format!("can't read {path}, the {option}: {error}"))?;
            let value = value.trim();
            if value.is_empty() || value.contains(char::is_control) {
                return Err(format!("{path} doesn't hold a {option}"));
            }
            options.push((option, value.to_owned()));
        }
    }
    let mut section = format!("[{name}]\n");
    for (option, value) in options {
        section.push_str(&format!("{option} = {value}\n"));
    }
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&file)
        .and_then(|mut file| file.write_all(section.as_bytes()))
        .map_err(|error| format!("can't write {}: {error}", file.display()))?;

    let rclone = |args: &[&str]| {
        let mut command = Command::new("rclone");
        command.arg("--config").arg(&file).args(args);
        command
    };
    let failed = |error: std::io::Error| format!("can't run rclone: {error}");
    // It would print the login it made, secrets included.
    let mut update = rclone(&["config", "update", name.as_str(), "--no-output"]);
    if ask_all {
        update.arg("--all");
    } else {
        update.stdin(Stdio::null());
    }
    let status = update.status().map_err(failed)?;
    if !status.success() {
        return Err(format!("rclone couldn't log in ({status})"));
    }
    let dump = rclone(&["config", "dump"])
        .stderr(Stdio::inherit())
        .output()
        .map_err(failed)?;
    let mut logins: BTreeMap<String, Options> = serde_json::from_slice(&dump.stdout)
        .map_err(|error| format!("can't read the login rclone made: {error}"))?;
    logins
        .remove(name.as_str())
        .ok_or_else(|| "rclone made no login".to_owned())
}

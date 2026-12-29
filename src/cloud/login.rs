//! Logging in to a storage service, on the command line: rclone asks the
//! user, usually in their browser, and what it obtains goes to the daemon.
//!
//! The service sends the browser back to rclone at a loopback address with a
//! code, which only a browser on this Node reaches. From any other, the user
//! pastes that address here instead.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::LOCATION;
use hyper::{Request, Response};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;

use super::{CloudFolder, CloudName};
use crate::http::{self, BoxError};

#[cfg(test)]
mod tests;

/// rclone's options for a login, its credentials among them.
pub type Options = BTreeMap<String, String>;

/// Has rclone log in to `cloud`'s service, and returns the login. With
/// `ask_all`, it asks for every option the service has, as those without a
/// browser login need.
pub async fn login(
    name: &CloudName,
    cloud: &CloudFolder,
    ask_all: bool,
) -> Result<Options, String> {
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
    let login = login_in(&dir, name, cloud, ask_all).await;
    if let Err(error) = fs::remove_dir_all(&dir) {
        eprintln!(
            "can't delete {}, which may hold the login: {error}",
            dir.display()
        );
    }
    login
}

async fn login_in(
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
    let status = if ask_all {
        update.arg("--all").status()
    } else {
        in_browser(update).await
    }
    .map_err(failed)?;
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

/// Runs `rclone`, which waits for the user to log in in a browser, and has
/// them do so in one on another device if they like.
async fn in_browser(rclone: Command) -> std::io::Result<ExitStatus> {
    let mut rclone = tokio::process::Command::from(rclone)
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let stderr = rclone.stderr.take().expect("stderr is piped");
    let mut log = BufReader::new(stderr).lines();
    let mut waiting: Option<(SignIn, mpsc::Receiver<String>)> = None;
    loop {
        let pasted = async {
            match &mut waiting {
                Some((_, pasted)) => pasted.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            line = log.next_line() => {
                let Some(line) = line? else { break };
                eprintln!("{line}");
                if waiting.is_none()
                    && let Some(sign_in) = SignIn::in_log(&line)
                {
                    match sign_in.link().await {
                        Ok(link) => {
                            println!("\nTo log in on another device, open this link there instead:\n\n{link}\n\nYou end up at a page that doesn't load. Paste its whole address here:\n");
                            waiting = Some((sign_in, stdin_lines()));
                        }
                        Err(error) => eprintln!("can't get a link for other devices: {error}"),
                    }
                }
            }
            line = pasted => match (line, &waiting) {
                (Some(line), Some((sign_in, _))) => {
                    if !line.trim().is_empty()
                        && let Err(error) = sign_in.finish(&line).await
                    {
                        eprintln!("{error}");
                    }
                }
                // Nobody can paste any more, but a browser here still can
                // finish the login.
                _ => waiting = None,
            },
        }
    }
    rclone.wait().await
}

/// The lines of stdin. A thread of its own reads them, since one of tokio's
/// would keep the runtime from ending.
fn stdin_lines() -> mpsc::Receiver<String> {
    let (sender, lines) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            if sender.blocking_send(line).is_err() {
                break;
            }
        }
    });
    lines
}

/// A login that rclone waits for, on a server of its own.
#[derive(Debug, PartialEq, Eq)]
struct SignIn {
    /// The server's address and port.
    server: String,
    /// What tells this login from others.
    state: String,
}

impl SignIn {
    /// The one that a line of rclone's log links to, if it does.
    fn in_log(line: &str) -> Option<Self> {
        let (_, link) = line.split_once("http://")?;
        let (server, state) = link.split_once("/auth?state=")?;
        Some(Self {
            server: server.to_owned(),
            state: state.split_whitespace().next()?.to_owned(),
        })
    }

    /// The service's page to log in at, where rclone's own link leads.
    async fn link(&self) -> Result<String, BoxError> {
        let response = self.get(&format!("/auth?state={}", self.state)).await?;
        let link = response
            .headers()
            .get(LOCATION)
            .ok_or_else(|| format!("rclone answered {} without one", response.status()))?;
        Ok(link.to_str()?.to_owned())
    }

    /// Gives rclone the address that the service sent the browser to.
    async fn finish(&self, address: &str) -> Result<(), String> {
        let query = self.answer(address)?;
        self.get(&format!("/?{query}"))
            .await
            .map(drop)
            .map_err(|error| format!("can't pass the address to rclone: {error}"))
    }

    /// The service's answer in `address`. rclone gives up on the login if it
    /// gets anything else.
    fn answer<'a>(&self, address: &'a str) -> Result<&'a str, String> {
        let (_, query) = address
            .trim()
            .split_once(&format!("{}/?", self.server))
            .ok_or_else(|| {
                format!(
                    "That isn't the address; it starts with http://{}/?",
                    self.server
                )
            })?;
        let value = |name: &str| {
            query
                .split('&')
                .filter_map(|pair| pair.split_once('='))
                .find_map(|(key, value)| (key == name).then_some(value))
        };
        if value("code").or(value("error")).is_none_or(str::is_empty) {
            return Err("That address is incomplete; copy all of it".to_owned());
        }
        if value("state") != Some(&self.state) {
            return Err("That address is from another login; open the link above".to_owned());
        }
        Ok(query)
    }

    async fn get(&self, path: &str) -> Result<Response<Bytes>, BoxError> {
        let stream = TcpStream::connect(&self.server).await?;
        let request = Request::get(path).body(Full::default())?;
        http::exchange(stream, &self.server, request).await
    }
}

//! A client for rclone's remote control API on its unix socket.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::CONTENT_TYPE;
use hyper::{Request, StatusCode};
use serde_json::{Value, json};
use tokio::net::UnixStream;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::http;

/// How long a call that starts, checks or stops something may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// How long rclone may take to open its socket, as when both start at boot.
const START_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_EVERY: Duration = Duration::from_millis(100);

/// How long stopped jobs may take to end.
const STOP_TIMEOUT: Duration = Duration::from_secs(60);

/// How soon a job is first checked, and how long the wait between checks
/// grows to.
const FIRST_CHECK: Duration = Duration::from_millis(50);
const CHECK_EVERY: Duration = Duration::from_secs(1);

/// Why a call to rclone failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// rclone can't be asked.
    Unreachable(String),
    /// rclone did what it was asked, and this went wrong.
    Rclone {
        message: String,
        /// The files it couldn't sync, and why.
        files: BTreeMap<String, String>,
    },
    /// The job was stopped, as asked.
    Stopped,
}

impl Error {
    fn rclone(message: &str) -> Self {
        Self::Rclone {
            message: message.to_owned(),
            files: BTreeMap::new(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable(error) => write!(
                f,
                "can't reach rclone: {error}; is heighliner-rclone.service running?"
            ),
            Self::Rclone { message, .. } => f.write_str(message),
            Self::Stopped => f.write_str("stopped"),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Debug)]
pub struct Client {
    socket: PathBuf,
}

impl Client {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    /// Calls `command` with `parameters`, and returns its answer.
    pub async fn call(&self, command: &str, parameters: &Value) -> Result<Value, Error> {
        let unreachable = |error: String| Error::Unreachable(error);
        let exchange = async {
            let stream = self.connect().await?;
            let request = Request::post(format!("/{command}"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(parameters.to_string())))
                .expect("a valid request");
            http::send(stream, "localhost", request)
                .await
                .map_err(|error| unreachable(format!("{command}: {error}")))
        };
        let (status, body) = tokio::time::timeout(TIMEOUT, exchange)
            .await
            .map_err(|_| {
                unreachable(format!(
                    "it didn't answer {command} within {}s",
                    TIMEOUT.as_secs()
                ))
            })??;
        let answer: Value = serde_json::from_slice(&body)
            .map_err(|error| unreachable(format!("can't read its answer to {command}: {error}")))?;
        if status == StatusCode::OK {
            return Ok(answer);
        }
        let error = answer["error"].as_str().unwrap_or("it gave no reason");
        Err(Error::rclone(error))
    }

    async fn connect(&self) -> Result<UnixStream, Error> {
        let give_up = Instant::now() + START_TIMEOUT;
        loop {
            match UnixStream::connect(&self.socket).await {
                Ok(stream) => return Ok(stream),
                Err(error) if Instant::now() >= give_up => {
                    let socket = self.socket.display();
                    return Err(Error::Unreachable(format!("{socket}: {error}")));
                }
                Err(_) => tokio::time::sleep(CONNECT_EVERY).await,
            }
        }
    }

    /// Runs `command` as a job, until it ends or `stop` says so, and
    /// returns its output. A stopped job has ended once this returns, unless
    /// rclone can't be reached.
    pub async fn run(
        &self,
        command: &str,
        mut parameters: Value,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Value, Error> {
        parameters["_async"] = json!(true);
        let started = self.call(command, &parameters).await?;
        let id = json!({ "jobid": started["jobid"] });
        let mut wait = FIRST_CHECK;
        let mut stopped = false;
        loop {
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                true = async { stop.wait_for(|stop| *stop).await.is_ok() }, if !stopped => {
                    stopped = true;
                    wait = FIRST_CHECK;
                    self.stop(&id).await?;
                }
            }
            wait = (wait * 2).min(CHECK_EVERY);
            let job = self.call("job/status", &id).await?;
            if job["finished"] != true {
                continue;
            }
            if stopped {
                return Err(Error::Stopped);
            }
            if job["success"] == true {
                return Ok(job["output"].clone());
            }
            return Err(failure(&job));
        }
    }

    /// Tells a job to stop, unless it has ended meanwhile.
    async fn stop(&self, id: &Value) -> Result<(), Error> {
        match self.call("job/stop", id).await {
            Ok(_) | Err(Error::Rclone { .. }) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Stops every job, such as those a daemon that stopped left behind, and
    /// returns once they have ended.
    pub async fn stop_all(&self) -> Result<(), Error> {
        let give_up = Instant::now() + STOP_TIMEOUT;
        loop {
            let jobs = self.call("job/list", &json!({})).await?;
            // This call is a job too.
            let running = jobs["runningIds"].as_array().cloned().unwrap_or_default();
            if running.len() <= 1 {
                return Ok(());
            }
            if Instant::now() >= give_up {
                return Err(Error::rclone(
                    "an earlier sync doesn't stop; restart heighliner-rclone.service",
                ));
            }
            for id in running {
                self.stop(&json!({ "jobid": id })).await?;
            }
            tokio::time::sleep(CONNECT_EVERY).await;
        }
    }
}

/// Why `job` failed. bisync's own error often says only that it aborted,
/// and its log, one JSON object a line, says why and for which file.
fn failure(job: &Value) -> Error {
    let error = job["error"].as_str().unwrap_or_default().trim();
    let error = error.lines().next().unwrap_or_default();
    let log = job["output"]["output"].as_str().unwrap_or_default();
    let mut reasons: Vec<String> = Vec::new();
    let mut files = BTreeMap::new();
    for entry in log
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| matches!(entry["level"].as_str(), Some("error" | "critical")))
    {
        // What follows the first line is advice on running rclone by hand.
        let message = entry["msg"].as_str().unwrap_or_default().trim();
        let message = message.lines().next().unwrap_or_default();
        // Such as "*drive.Object", rather than a file system.
        let is_file = |kind: &str| kind.ends_with("Object");
        if let Some(file) = entry["object"].as_str()
            && entry["objectType"].as_str().is_some_and(is_file)
        {
            let why = message.trim_start_matches("Failed to copy: ");
            files.entry(file.to_owned()).or_insert(why.to_owned());
        }
        let reason = match entry["object"].as_str() {
            Some(file) if !message.contains(file) => format!("{file}: {message}"),
            _ => message.to_owned(),
        };
        // The first errors are the cause; the rest follow from them, or
        // repeat them, since rclone tries again.
        if reasons.len() < 3
            && !message.starts_with("Bisync aborted")
            && !message.starts_with("Bisync critical error")
            && !message.starts_with("not deleting")
            && !reasons.contains(&reason)
        {
            reasons.push(reason);
        }
    }
    if reasons.is_empty()
        || (error != "bisync aborted" && !reasons.iter().any(|reason| reason.contains(error)))
    {
        reasons.insert(0, error.to_owned());
    }
    Error::Rclone {
        message: reasons.join("; "),
        files,
    }
}

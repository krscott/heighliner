//! Administrative requests to the dedicated local CouchDB.
//!
//! The caller chooses which replication documents to manage. Saving a job
//! doesn't mean either endpoint is accessible to the scheduler. In particular,
//! the scheduler never inherits this client's administrator credentials.

use std::fmt;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, StatusCode, Uri};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::net::TcpStream;

use crate::database::DatabaseName;
use crate::http;

const LOCAL: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 15984);

#[derive(Debug)]
pub enum Error {
    Credential,
    InvalidJobId,
    InvalidSource,
    Connect(std::io::Error),
    Timeout,
    Transport,
    Status(StatusCode),
    InvalidResponse,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Credential => {
                f.write_str("missing or invalid systemd credential couchdb-password")
            }
            Self::InvalidJobId => f.write_str("invalid CouchDB replication document ID"),
            Self::InvalidSource => {
                f.write_str("expected an HTTP(S) source without user information or a query")
            }
            Self::Connect(e) => write!(f, "can't connect to CouchDB at {LOCAL}: {e}"),
            Self::Timeout => f.write_str("local CouchDB request timed out"),
            Self::Transport => f.write_str("local CouchDB HTTP exchange failed"),
            Self::Status(status) => write!(f, "local CouchDB returned {status}"),
            Self::InvalidResponse => f.write_str("unexpected local CouchDB response"),
        }
    }
}

impl std::error::Error for Error {}

/// A snapshot of one replication document. Writes use its original ID and
/// revision together. On HTTP 409, read it again before deciding what to do.
#[derive(Deserialize)]
pub struct Job {
    _id: String,
    _rev: String,
    pub source: String,
    pub target: String,
    pub continuous: bool,
}

/// State of one document in CouchDB's replication scheduler.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Initializing,
    Pending,
    Running,
    Completed,
    Failed,
    Crashing,
    Error,
}

#[derive(Debug, Deserialize)]
pub struct SchedulerStatus {
    /// None until the scheduler has processed the document.
    pub state: Option<State>,
    pub error_count: u64,
}

#[derive(Clone, Debug)]
pub struct Client {
    address: SocketAddrV4,
    authorization: HeaderValue,
}

impl Client {
    /// Load only when local CouchDB support is enabled.
    pub fn from_systemd() -> Result<Self, Error> {
        let dir = std::env::var_os("CREDENTIALS_DIRECTORY").ok_or(Error::Credential)?;
        Self::from_directory(PathBuf::from(dir))
    }

    fn from_directory(dir: PathBuf) -> Result<Self, Error> {
        let password =
            std::fs::read_to_string(dir.join("couchdb-password")).map_err(|_| Error::Credential)?;
        if password.len() != 64 || !password.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Credential);
        }
        let basic = openssl::base64::encode_block(format!("heighliner:{password}").as_bytes());
        let mut authorization =
            HeaderValue::from_str(&format!("Basic {basic}")).map_err(|_| Error::Credential)?;
        authorization.set_sensitive(true);
        Ok(Self {
            address: LOCAL,
            authorization,
        })
    }

    // Never include response bodies or parser diagnostics in errors. Either
    // can contain credentials or arbitrary text from a replication endpoint.
    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Bytes, Error> {
        let exchange = async {
            let stream = TcpStream::connect(self.address)
                .await
                .map_err(Error::Connect)?;
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(AUTHORIZATION, self.authorization.clone())
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    body.map_or_else(String::new, |v| v.to_string()),
                )))
                .map_err(|_| Error::Transport)?;
            http::send(stream, &self.address.to_string(), request)
                .await
                .map_err(|_| Error::Transport)
        };
        let (status, bytes) = tokio::time::timeout(Duration::from_secs(30), exchange)
            .await
            .map_err(|_| Error::Timeout)??;
        if !status.is_success() {
            return Err(Error::Status(status));
        }
        Ok(bytes)
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, Error> {
        let body = self.request(Method::GET, path, None).await?;
        serde_json::from_slice(&body).map_err(|_| Error::InvalidResponse)
    }

    pub async fn database_exists(&self, name: &DatabaseName) -> Result<bool, Error> {
        match self.request(Method::HEAD, &format!("/{name}"), None).await {
            Ok(_) => Ok(true),
            Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// PUT is atomic even if another caller creates the Database first.
    pub async fn ensure_database(&self, name: &DatabaseName) -> Result<(), Error> {
        match self.request(Method::PUT, &format!("/{name}"), None).await {
            Ok(_) | Err(Error::Status(StatusCode::PRECONDITION_FAILED)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// List IDs without fetching other jobs' endpoint credentials.
    pub async fn document_ids(&self) -> Result<Vec<String>, Error> {
        #[derive(Deserialize)]
        struct Rows {
            rows: Vec<Row>,
        }
        #[derive(Deserialize)]
        struct Row {
            id: String,
        }
        let docs: Rows = self.get("/_replicator/_all_docs").await?;
        Ok(docs.rows.into_iter().map(|row| row.id).collect())
    }

    pub async fn job(&self, id: &str) -> Result<Option<Job>, Error> {
        match self.get::<Job>(&job_path(id)?).await {
            Ok(job) if job._id == id && !job._rev.is_empty() => Ok(Some(job)),
            Ok(_) => Err(Error::InvalidResponse),
            Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn create(&self, id: &str, source: &Uri, target: &DatabaseName) -> Result<(), Error> {
        self.write(id, None, source, target).await
    }

    pub async fn update(
        &self,
        job: &Job,
        source: &Uri,
        target: &DatabaseName,
    ) -> Result<(), Error> {
        self.write(&job._id, Some(&job._rev), source, target).await
    }

    async fn write(
        &self,
        id: &str,
        rev: Option<&str>,
        source: &Uri,
        target: &DatabaseName,
    ) -> Result<(), Error> {
        // CouchDB appends paths such as _changes directly to the source URL.
        if !matches!(source.scheme_str(), Some("http" | "https"))
            || source.query().is_some()
            || source.authority().is_none_or(|a| a.as_str().contains('@'))
        {
            return Err(Error::InvalidSource);
        }
        let mut doc = json!({
            "source": source.to_string(),
            "target": format!("http://{}/{target}", self.address),
            "continuous": true,
        });
        if let Some(rev) = rev {
            doc["_rev"] = json!(rev);
        }
        self.request(Method::PUT, &job_path(id)?, Some(doc)).await?;
        Ok(())
    }

    /// Removes only this revision of the job. Neither Database is touched.
    pub async fn remove(&self, job: &Job) -> Result<(), Error> {
        let path = format!(
            "{}?rev={}",
            job_path(&job._id)?,
            http::percent_encode(&job._rev)
        );
        self.request(Method::DELETE, &path, None).await?;
        Ok(())
    }

    pub async fn scheduler_status(&self, id: &str) -> Result<Option<SchedulerStatus>, Error> {
        match self
            .get(&format!("/_scheduler/docs{}", job_path(id)?))
            .await
        {
            Ok(status) => Ok(Some(status)),
            Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

fn job_path(id: &str) -> Result<String, Error> {
    // An empty ID would address the database itself on DELETE. Underscore
    // names are reserved for CouchDB's own documents and API endpoints.
    if matches!(id, "" | "." | "..") || id.starts_with('_') {
        return Err(Error::InvalidJobId);
    }
    Ok(format!("/_replicator/{}", http::percent_encode(id)))
}

#[cfg(test)]
mod tests;

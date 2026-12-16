//! Administrative requests to the dedicated local CouchDB.
//!
//! The caller chooses which replication documents to manage. Saving a job
//! doesn't mean either endpoint is accessible to the scheduler. Jobs never
//! carry this client's administrator credentials, only those of the
//! replication account, which administers just the Databases granted to it.

use std::fmt;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, StatusCode};
use openssl::hash::MessageDigest;
use openssl::pkey::PKey;
use openssl::sign::Signer;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::net::TcpStream;

use crate::database::{DatabaseId, DatabaseName};
use crate::http;
use crate::model::NodeId;

const LOCAL: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 15984);

/// Where the daemon relays CouchDB's pulls to other Nodes.
pub const FORWARDER: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 15985);

/// The local CouchDB account that replication jobs and the transport use.
pub const REPLICATOR: &str = "heighliner-replicator";

#[derive(Debug)]
pub enum Error {
    Credential,
    InvalidJobId,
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
            Self::Connect(e) => write!(f, "can't connect to CouchDB at {LOCAL}: {e}"),
            Self::Timeout => f.write_str("local CouchDB request timed out"),
            Self::Transport => f.write_str("local CouchDB HTTP exchange failed"),
            Self::Status(status) => write!(f, "local CouchDB returned {status}"),
            Self::InvalidResponse => f.write_str("unexpected local CouchDB response"),
        }
    }
}

impl std::error::Error for Error {}

/// A continuous pull of Database `id` from Node `source` into the local
/// Database `target`, through the daemons' transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pull {
    pub source: NodeId,
    pub id: DatabaseId,
    pub target: DatabaseName,
}

/// A snapshot of one replication document. Writes use its original ID and
/// revision together. On HTTP 409, read it again before deciding what to do.
pub struct Job {
    id: String,
    rev: String,
    /// None unless the document is a [`Pull`] exactly as this client would
    /// write it now, including the replication account's current password.
    pub pull: Option<Pull>,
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
    replicator: Replicator,
}

/// The replication account's credential, for the local CouchDB at `couchdb`.
#[derive(Clone)]
pub struct Replicator {
    couchdb: SocketAddrV4,
    password: String,
    authorization: HeaderValue,
}

impl fmt::Debug for Replicator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Replicator")
            .field("couchdb", &self.couchdb)
            .finish_non_exhaustive()
    }
}

impl Replicator {
    pub fn couchdb(&self) -> SocketAddrV4 {
        self.couchdb
    }

    pub fn authorization(&self) -> HeaderValue {
        self.authorization.clone()
    }

    /// Whether `authorization` is this account's, compared in constant time.
    pub fn accepts(&self, authorization: Option<&HeaderValue>) -> bool {
        authorization.is_some_and(|value| {
            let (given, expected) = (value.as_bytes(), self.authorization.as_bytes());
            given.len() == expected.len() && openssl::memcmp::eq(given, expected)
        })
    }

    fn endpoint(&self, url: String) -> Value {
        json!({
            "url": url,
            "auth": {"basic": {"username": REPLICATOR, "password": self.password}},
        })
    }
}

fn basic(user: &str, password: &str) -> Result<HeaderValue, Error> {
    let basic = openssl::base64::encode_block(format!("{user}:{password}").as_bytes());
    let mut value =
        HeaderValue::from_str(&format!("Basic {basic}")).map_err(|_| Error::Credential)?;
    value.set_sensitive(true);
    Ok(value)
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
        Self::from_password(&password)
    }

    fn from_password(password: &str) -> Result<Self, Error> {
        if password.len() != 64 || !password.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Credential);
        }
        // Derived, so it needs no state of its own and changes with the
        // administrator password, without revealing it.
        let derive = || {
            let key = PKey::hmac(password.as_bytes())?;
            Signer::new(MessageDigest::sha256(), &key)?.sign_oneshot_to_vec(REPLICATOR.as_bytes())
        };
        let replicator: String = derive()
            .map_err(|_| Error::Credential)?
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Ok(Self {
            address: LOCAL,
            authorization: basic("heighliner", password)?,
            replicator: Replicator {
                couchdb: LOCAL,
                authorization: basic(REPLICATOR, &replicator)?,
                password: replicator,
            },
        })
    }

    /// A client of a test CouchDB at `address`.
    #[cfg(test)]
    pub(crate) fn at(address: SocketAddrV4, password: &str) -> Self {
        let mut client = Self::from_password(password).unwrap();
        client.address = address;
        client.replicator.couchdb = address;
        client
    }

    pub fn replicator(&self) -> Replicator {
        self.replicator.clone()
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
        let doc: Value = match self.get(&job_path(id)?).await {
            Ok(doc) => doc,
            Err(Error::Status(StatusCode::NOT_FOUND)) => return Ok(None),
            Err(e) => return Err(e),
        };
        match (doc["_id"].as_str(), doc["_rev"].as_str()) {
            (Some(doc_id), Some(rev)) if doc_id == id && !rev.is_empty() => Ok(Some(Job {
                id: id.to_owned(),
                rev: rev.to_owned(),
                pull: self.read_pull(&doc),
            })),
            _ => Err(Error::InvalidResponse),
        }
    }

    fn read_pull(&self, doc: &Value) -> Option<Pull> {
        let source = doc["source"]["url"]
            .as_str()?
            .strip_prefix(&format!("http://{FORWARDER}/"))?;
        let (node, id) = source.split_once('/')?;
        let target = doc["target"]["url"]
            .as_str()?
            .strip_prefix(&format!("http://{}/", self.address))?;
        let pull = Pull {
            source: NodeId::new(http::percent_decode(node)?).ok()?,
            id: id.parse().ok()?,
            target: DatabaseName::new(target).ok()?,
        };
        let expected = self.pull_document(&pull);
        ["source", "target", "continuous"]
            .iter()
            .all(|field| doc[field] == expected[field])
            .then_some(pull)
    }

    fn pull_document(&self, pull: &Pull) -> Value {
        let source = format!(
            "http://{FORWARDER}/{}/{}",
            http::percent_encode(pull.source.as_str()),
            pull.id
        );
        let target = format!("http://{}/{}", self.address, pull.target);
        json!({
            "source": self.replicator.endpoint(source),
            "target": self.replicator.endpoint(target),
            "continuous": true,
        })
    }

    pub async fn create(&self, id: &str, pull: &Pull) -> Result<(), Error> {
        self.write(id, None, pull).await
    }

    pub async fn update(&self, job: &Job, pull: &Pull) -> Result<(), Error> {
        self.write(&job.id, Some(&job.rev), pull).await
    }

    async fn write(&self, id: &str, rev: Option<&str>, pull: &Pull) -> Result<(), Error> {
        let mut doc = self.pull_document(pull);
        if let Some(rev) = rev {
            doc["_rev"] = json!(rev);
        }
        self.request(Method::PUT, &job_path(id)?, Some(doc)).await?;
        Ok(())
    }

    /// Creates the replication account, or resets its password.
    pub async fn ensure_replicator(&self) -> Result<(), Error> {
        #[derive(Deserialize)]
        struct User {
            _rev: String,
        }
        let path = format!("/_users/org.couchdb.user:{REPLICATOR}");
        let mut user = json!({
            "name": REPLICATOR,
            "password": self.replicator.password,
            "roles": [],
            "type": "user",
        });
        match self.get::<User>(&path).await {
            Ok(existing) => user["_rev"] = json!(existing._rev),
            Err(Error::Status(StatusCode::NOT_FOUND)) => {}
            Err(e) => return Err(e),
        }
        self.request(Method::PUT, &path, Some(user)).await?;
        Ok(())
    }

    /// Makes the replication account an administrator of `name`, which it
    /// needs to write design documents, keeping the other security rules.
    pub async fn grant_replicator(&self, name: &DatabaseName) -> Result<(), Error> {
        let path = format!("/{name}/_security");
        let mut security: Value = self.get(&path).await?;
        let names = security
            .as_object_mut()
            .and_then(|security| {
                security
                    .entry("admins")
                    .or_insert(json!({}))
                    .as_object_mut()
            })
            .and_then(|admins| admins.entry("names").or_insert(json!([])).as_array_mut())
            .ok_or(Error::InvalidResponse)?;
        if names.contains(&json!(REPLICATOR)) {
            return Ok(());
        }
        names.push(json!(REPLICATOR));
        self.request(Method::PUT, &path, Some(security)).await?;
        Ok(())
    }

    /// Removes only this revision of the job. Neither Database is touched.
    pub async fn remove(&self, job: &Job) -> Result<(), Error> {
        let path = format!(
            "{}?rev={}",
            job_path(&job.id)?,
            http::percent_encode(&job.rev)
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

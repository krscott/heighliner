//! Administrative requests to the dedicated local CouchDB.
//!
//! The caller chooses which replication documents to manage. Saving a job
//! doesn't mean either endpoint is accessible to the scheduler. Jobs never
//! carry this client's administrator credentials, only those of the
//! replication account, which administers just the Databases granted to it.
//! Database Clients' accounts are members, never administrators, of the
//! Databases they reach.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::time::Duration;

use http_body_util::{Full, LengthLimitError};
use hyper::body::Bytes;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, StatusCode};
use openssl::hash::MessageDigest;
use openssl::pkey::PKey;
use openssl::sign::Signer;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use serde_json::{Map, Value, json};
use tokio::net::TcpStream;

use crate::database::{ClientName, DatabaseClient, DatabaseId, DatabaseName};
use crate::http;
use crate::model::NodeId;

pub(crate) const LOCAL: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 15984);

/// Where the daemon relays CouchDB's pulls to other Nodes.
pub const FORWARDER: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 15985);

/// The local CouchDB account that replication jobs and the transport use.
pub const REPLICATOR: &str = "heighliner-replicator";

/// What each Database Client's local CouchDB account name starts with.
const CLIENT_PREFIX: &str = "heighliner-client-";

/// The member role that reaches Database `id` only where it's held as `name`.
pub(crate) fn member_role(name: &DatabaseName, id: DatabaseId) -> String {
    format!("{}{id}", member_role_prefix(name))
}

/// What the member roles of every Database held as `name` start with.
pub(crate) fn member_role_prefix(name: &DatabaseName) -> String {
    format!("heighliner-database:{name}:")
}

/// The roles an account is given.
#[derive(Debug, PartialEq, Eq)]
pub enum Roles {
    Exactly(Vec<String>),
    /// Only the roles it has that start with this, while which of them
    /// it should have is unknown, and none if its password no longer
    /// works. A missing account isn't created.
    Within(String),
}

#[derive(Debug)]
pub enum Error {
    Credential,
    InvalidJobId,
    Connect(std::io::Error),
    Timeout,
    Transport,
    Status(StatusCode),
    /// The response is larger than [`http::MAX_BODY`].
    TooLarge,
    /// CouchDB couldn't read this document.
    Unread(String),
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
            Self::TooLarge => write!(
                f,
                "local CouchDB response is over {} MiB",
                http::MAX_BODY / 1024 / 1024
            ),
            Self::Unread(id) => write!(f, "local CouchDB couldn't read the document {id:?}"),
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

/// Where in a Database's `_security` heighliner marks which Database it holds.
const MARK: &str = "heighliner";

/// Why a local name can't hold a Database.
#[derive(Debug, PartialEq, Eq)]
pub enum Collision {
    /// It holds another Database, which heighliner placed there.
    Holds(DatabaseId),
    /// It holds documents, or a mark, that heighliner didn't place there.
    Unmarked,
}

/// What [`Client::ensure_pull`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum Saved {
    Unchanged,
    Written,
    /// Saved again because CouchDB had marked it failed, which it never
    /// retries, for example because another job has the same source and
    /// target.
    Failed,
}

/// A snapshot of one replication document: its ID, revision and target.
/// Removing it uses its original ID and revision together. On HTTP 409,
/// read it again before deciding what to do.
#[derive(Deserialize)]
pub struct Job {
    _id: String,
    _rev: String,
    #[serde(default)]
    target: Value,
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
    /// Crashes in a row, each soon after the job started. A job running
    /// again keeps its count until it next stops.
    pub error_count: u64,
    /// When the job last started, stopped or crashed, as `2026-11-21T07:39:10Z`.
    #[serde(default)]
    pub last_updated: Option<String>,
    /// None unless it reports progress, as a running job does once it
    /// has some. A failing job's error text isn't read: it can quote
    /// either endpoint.
    #[serde(default, deserialize_with = "progress")]
    pub info: Option<Progress>,
}

/// Anything other than progress, such as an error, reads as none.
fn progress<'de, D: serde::Deserializer<'de>>(info: D) -> Result<Option<Progress>, D::Error> {
    Ok(serde_json::from_value(Value::deserialize(info)?).unwrap_or(None))
}

#[derive(Debug, Deserialize)]
pub struct Progress {
    /// None while CouchDB doesn't know.
    pub changes_pending: Option<u64>,
    /// Since the replication began: each run starts from the counts in
    /// its checkpoints, so it never goes down. CouchDB doesn't retry a
    /// document until it changes again.
    pub doc_write_failures: u64,
}

/// A page of a Database's changes feed.
pub struct Changes {
    pub ids: Vec<String>,
    /// Where the next page starts, unless this one was the last.
    pub next: Option<Value>,
}

#[derive(Clone, Debug)]
pub struct Client {
    address: SocketAddrV4,
    authorization: HeaderValue,
    replicator: Replicator,
    accounts: Vec<Account>,
}

/// A Database Client's local CouchDB account and its password.
#[derive(Clone)]
pub struct Account {
    pub client: DatabaseClient,
    password: String,
}

impl fmt::Debug for Account {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Account")
            .field("client", &self.client)
            .finish_non_exhaustive()
    }
}

impl Account {
    pub fn user(&self) -> String {
        format!("{CLIENT_PREFIX}{}", self.client.name)
    }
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

/// Whether `password` looks like one the NixOS module generates.
fn generated(password: &str) -> bool {
    password.len() == 64 && password.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The systemd credential that holds Database Client `name`'s password.
fn client_credential(name: &ClientName) -> String {
    format!("couchdb-client-{name}")
}

impl Client {
    /// Load only when local CouchDB support is enabled.
    pub fn from_systemd(clients: &[DatabaseClient]) -> Result<Self, Error> {
        let dir = std::env::var_os("CREDENTIALS_DIRECTORY").ok_or(Error::Credential)?;
        Self::from_directory(PathBuf::from(dir), clients)
    }

    /// A client whose credential is missing or malformed gets no account,
    /// so whatever it had is removed.
    fn from_directory(dir: PathBuf, clients: &[DatabaseClient]) -> Result<Self, Error> {
        let password =
            std::fs::read_to_string(dir.join("couchdb-password")).map_err(|_| Error::Credential)?;
        let mut client = Self::from_password(&password)?;
        for database_client in clients {
            let credential = client_credential(&database_client.name);
            match std::fs::read_to_string(dir.join(&credential)) {
                Ok(password) if generated(&password) => client.accounts.push(Account {
                    client: database_client.clone(),
                    password,
                }),
                _ => tracing::error!(
                    "the systemd credential {credential} is missing or invalid, so Database Client {} gets no local CouchDB account",
                    database_client.name
                ),
            }
        }
        Ok(client)
    }

    fn from_password(password: &str) -> Result<Self, Error> {
        if !generated(password) {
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
            accounts: Vec::new(),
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

    /// Gives Database Client `client` an account with `password`.
    #[cfg(test)]
    pub(crate) fn with_account(mut self, client: &str, password: &str) -> Self {
        let client = client.parse().unwrap();
        let password = password.into();
        self.accounts.push(Account { client, password });
        self
    }

    pub fn replicator(&self) -> Replicator {
        self.replicator.clone()
    }

    pub fn accounts(&self) -> &[Account] {
        &self.accounts
    }

    // Never include response bodies or parser diagnostics in errors. Either
    // can contain credentials or arbitrary text from a replication endpoint.
    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Bytes, Error> {
        let body = body.map_or_else(String::new, |v| v.to_string());
        self.request_as(self.authorization.clone(), method, path, body)
            .await
    }

    /// Sends `body`, JSON as it is, so that no number in it is rounded.
    pub(crate) async fn send(
        &self,
        method: Method,
        path: &str,
        body: String,
    ) -> Result<Bytes, Error> {
        self.request_as(self.authorization.clone(), method, path, body)
            .await
    }

    async fn request_as(
        &self,
        authorization: HeaderValue,
        method: Method,
        path: &str,
        body: String,
    ) -> Result<Bytes, Error> {
        let exchange = async {
            let stream = TcpStream::connect(self.address)
                .await
                .map_err(Error::Connect)?;
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(AUTHORIZATION, authorization)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body)))
                .map_err(|_| Error::Transport)?;
            http::send(stream, &self.address.to_string(), request)
                .await
                .map_err(|error| match error.is::<LengthLimitError>() {
                    true => Error::TooLarge,
                    false => Error::Transport,
                })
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

    /// Creates database `name`, any name CouchDB takes, and returns
    /// whether this call created it. PUT is atomic even if another caller
    /// creates it first.
    pub(crate) async fn create_database(&self, name: &str) -> Result<bool, Error> {
        let path = format!("/{}", http::percent_encode(name));
        match self.request(Method::PUT, &path, None).await {
            Ok(_) => Ok(true),
            Err(Error::Status(StatusCode::PRECONDITION_FAILED)) => Ok(false),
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

    fn target_url(&self, name: &DatabaseName) -> String {
        format!("http://{}/{name}", self.address)
    }

    /// Whether `job` writes into the local Database `name`.
    pub fn targets(&self, job: &Job, name: &DatabaseName) -> bool {
        job.target.get("url").and_then(Value::as_str) == Some(&self.target_url(name))
    }

    fn pull_document(&self, pull: &Pull) -> Value {
        let source = format!(
            "http://{FORWARDER}/{}/{}",
            http::percent_encode(pull.source.as_str()),
            pull.id
        );
        let target = self.target_url(&pull.target);
        json!({
            "source": self.replicator.endpoint(source),
            "target": self.replicator.endpoint(target),
            "continuous": true,
        })
    }

    /// Saves job `id` as `pull`, unless it already is. It reads the saved
    /// job's credentials to compare them, so call it only for jobs the
    /// caller owns.
    pub async fn ensure_pull(&self, id: &str, pull: &Pull) -> Result<Saved, Error> {
        let path = job_path(id)?;
        let mut doc = self.pull_document(pull);
        let mut saved_as = Saved::Written;
        match self.get::<Value>(&path).await {
            Ok(saved) => {
                // CouchDB adds fields of its own, such as the owner.
                let same = |field| saved.get(field) == doc.get(field);
                if saved.get("_replication_state") == Some(&json!("failed")) {
                    saved_as = Saved::Failed;
                } else if ["source", "target", "continuous"].into_iter().all(same) {
                    return Ok(Saved::Unchanged);
                }
                let rev = saved.get("_rev").and_then(Value::as_str);
                doc["_rev"] = json!(
                    rev.filter(|rev| !rev.is_empty())
                        .ok_or(Error::InvalidResponse)?
                );
            }
            Err(Error::Status(StatusCode::NOT_FOUND)) => {}
            Err(e) => return Err(e),
        }
        self.request(Method::PUT, &path, Some(doc)).await?;
        Ok(saved_as)
    }

    /// Creates the replication account, or gives it its password and no
    /// roles.
    pub async fn ensure_replicator(&self) -> Result<(), Error> {
        let password = &self.replicator.password;
        self.ensure_user(REPLICATOR, password, Roles::Exactly(Vec::new()))
            .await
            .map(drop)
    }

    /// Gives `account` its password and `roles`, creating it unless they're
    /// [`Roles::Within`]. Returns whether anything was written.
    pub async fn ensure_account(&self, account: &Account, roles: Roles) -> Result<bool, Error> {
        self.ensure_user(&account.user(), &account.password, roles)
            .await
    }

    /// Sets the password only if it no longer works, since setting it
    /// again ends the account's sessions.
    async fn ensure_user(&self, name: &str, password: &str, roles: Roles) -> Result<bool, Error> {
        let path = user_path(name);
        let mut user = match self.get::<Value>(&path).await {
            // Kept whole, its password hash included.
            Ok(Value::Object(user)) => user,
            Ok(_) => return Err(Error::InvalidResponse),
            Err(Error::Status(StatusCode::NOT_FOUND)) => {
                let Roles::Exactly(roles) = roles else {
                    return Ok(false);
                };
                let user =
                    json!({"name": name, "password": password, "roles": roles, "type": "user"});
                self.request(Method::PUT, &path, Some(user)).await?;
                return Ok(true);
            }
            Err(e) => return Err(e),
        };
        let reset = !self.authenticates(name, password).await?;
        let roles = match roles {
            Roles::Exactly(roles) => roles,
            // A new password goes to a new holder, such as another Unix
            // user, which mustn't inherit the old holder's roles.
            Roles::Within(_) if reset => vec![],
            Roles::Within(prefix) => {
                let held = user
                    .get("roles")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten();
                let held = held.filter_map(Value::as_str);
                held.filter(|role| role.starts_with(&prefix))
                    .map(str::to_owned)
                    .collect()
            }
        };
        let mut changed = user.get("roles") != Some(&json!(roles));
        if changed {
            user.insert("roles".into(), json!(roles));
        }
        if reset {
            user.insert("password".into(), json!(password));
            changed = true;
        }
        if changed {
            self.request(Method::PUT, &path, Some(Value::Object(user)))
                .await?;
        }
        Ok(changed)
    }

    /// Whether CouchDB accepts `password` for account `name`. It caches
    /// what it verified, so asking again costs little. An account locked
    /// after failed logins doesn't count, since setting its password again
    /// unlocks it.
    async fn authenticates(&self, name: &str, password: &str) -> Result<bool, Error> {
        #[derive(Deserialize)]
        struct Session {
            #[serde(rename = "userCtx")]
            user: UserContext,
        }
        #[derive(Deserialize)]
        struct UserContext {
            name: Option<String>,
        }
        let as_user = basic(name, password)?;
        match self
            .request_as(as_user, Method::GET, "/_session", String::new())
            .await
        {
            Ok(body) => {
                let session: Session =
                    serde_json::from_slice(&body).map_err(|_| Error::InvalidResponse)?;
                Ok(session.user.name.as_deref() == Some(name))
            }
            Err(Error::Status(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// The names of the Database Clients' accounts, whether or not any is
    /// still configured.
    pub async fn account_users(&self) -> Result<Vec<String>, Error> {
        #[derive(Deserialize)]
        struct Rows {
            rows: Vec<Row>,
        }
        #[derive(Deserialize)]
        struct Row {
            id: String,
        }
        let docs: Rows = self.get("/_users/_all_docs").await?;
        let users = docs.rows.into_iter().filter_map(|row| {
            let user = row.id.strip_prefix("org.couchdb.user:")?;
            user.starts_with(CLIENT_PREFIX).then(|| user.to_owned())
        });
        Ok(users.collect())
    }

    /// Deletes account `name`, if it still exists. CouchDB rejects its
    /// password and session cookies from then on.
    pub async fn remove_user(&self, name: &str) -> Result<(), Error> {
        #[derive(Deserialize)]
        struct User {
            _rev: String,
        }
        let path = user_path(name);
        let user: User = match self.get(&path).await {
            Ok(user) => user,
            Err(Error::Status(StatusCode::NOT_FOUND)) => return Ok(()),
            Err(e) => return Err(e),
        };
        let rev = http::percent_encode(&user._rev);
        self.request(Method::DELETE, &format!("{path}?rev={rev}"), None)
            .await?;
        Ok(())
    }

    /// Makes [`member_role`] a member of Database `name`, if it's marked
    /// as holding `id`, keeping the other security rules. Doesn't restrict
    /// a Database that lists no members, which every account can reach.
    pub async fn admit(&self, name: &DatabaseName, id: DatabaseId) -> Result<(), Error> {
        let path = format!("/{name}/_security");
        let mut security: Value = match self.get(&path).await {
            Err(Error::Status(StatusCode::NOT_FOUND)) => return Ok(()),
            security => security?,
        };
        let security_object = security.as_object_mut().ok_or(Error::InvalidResponse)?;
        if Mark::of(security_object) != Mark::Holds(id) {
            return Ok(());
        }
        let members = security_object
            .entry("members")
            .or_insert(json!({}))
            .as_object_mut()
            .ok_or(Error::InvalidResponse)?;
        let listed = |key| {
            members
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|list| !list.is_empty())
        };
        if !listed("names") && !listed("roles") {
            return Ok(());
        }
        let roles = members
            .entry("roles")
            .or_insert(json!([]))
            .as_array_mut()
            .ok_or(Error::InvalidResponse)?;
        let role = json!(member_role(name, id));
        if !roles.contains(&role) {
            roles.push(role);
            self.request(Method::PUT, &path, Some(security)).await?;
        }
        Ok(())
    }

    /// Creates Database `name` for `id` if needed, marks it as holding `id`
    /// if it holds nothing yet, and makes the replication account its
    /// administrator, which it needs to write design documents, keeping the
    /// other security rules. The mark lives in `_security`, which neither
    /// replicates nor crosses the transport.
    pub async fn claim(
        &self,
        name: &DatabaseName,
        id: DatabaseId,
    ) -> Result<Result<(), Collision>, Error> {
        #[derive(Deserialize)]
        struct Info {
            doc_count: u64,
            doc_del_count: u64,
        }
        let path = format!("/{name}/_security");
        let (created, mut security): (_, Value) = match self.get(&path).await {
            Err(Error::Status(StatusCode::NOT_FOUND)) => (
                self.create_database(name.as_str()).await?,
                self.get(&path).await?,
            ),
            security => (false, security?),
        };
        let security_object = security.as_object_mut().ok_or(Error::InvalidResponse)?;
        let mark = Mark::of(security_object);
        let mut changed = false;
        match mark {
            Mark::Holds(held) if held == id => {}
            Mark::Holds(held) => return Ok(Err(Collision::Holds(held))),
            Mark::Foreign => return Ok(Err(Collision::Unmarked)),
            Mark::Absent => {
                // Whatever reached one this call created was written under
                // its declared name.
                if !created {
                    let info: Info = self.get(&format!("/{name}")).await?;
                    if info.doc_count > 0 || info.doc_del_count > 0 {
                        return Ok(Err(Collision::Unmarked));
                    }
                }
                security_object.insert(MARK.into(), json!({"database": id.to_string()}));
                changed = true;
            }
        }
        let names = security_object
            .entry("admins")
            .or_insert(json!({}))
            .as_object_mut()
            .and_then(|admins| admins.entry("names").or_insert(json!([])).as_array_mut())
            .ok_or(Error::InvalidResponse)?;
        if !names.contains(&json!(REPLICATOR)) {
            names.push(json!(REPLICATOR));
            changed = true;
        }
        if changed {
            self.request(Method::PUT, &path, Some(security)).await?;
        }
        Ok(Ok(()))
    }

    /// Whether Database `name` exists and is marked as holding `id`. A
    /// missing one isn't.
    pub async fn holds(&self, name: &DatabaseName, id: DatabaseId) -> Result<bool, Error> {
        match self.get(&format!("/{name}/_security")).await {
            Ok(Value::Object(security)) => Ok(Mark::of(&security) == Mark::Holds(id)),
            Ok(_) => Err(Error::InvalidResponse),
            Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(false),
            Err(e) => Err(e),
        }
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

    /// Database `name`'s update sequence, which changes with each write,
    /// or None if it doesn't exist.
    pub async fn update_seq(&self, name: &DatabaseName) -> Result<Option<Value>, Error> {
        #[derive(Deserialize)]
        struct Info {
            update_seq: Value,
        }
        match self.get::<Info>(&format!("/{name}")).await {
            Ok(info) => Ok(Some(info.update_seq)),
            Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Which instance of Database `name` the local CouchDB holds, which
    /// changes when it's deleted and made again, or none if it's missing.
    pub async fn instance(&self, name: &DatabaseName) -> Result<Option<String>, Error> {
        #[derive(Deserialize)]
        struct ShardMap {
            _rev: String,
        }
        match self.get(&format!("/_node/_local/_dbs/{name}")).await {
            Ok(ShardMap { _rev }) => Ok(Some(_rev)),
            Err(Error::Status(StatusCode::NOT_FOUND)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The IDs of Database `name`'s documents with unresolved conflicts,
    /// each with how many leaf revisions conflict, the winner included.
    /// Mango returns only those fields. It leaves design documents out, so
    /// they are read whole, and all but those fields dropped. No body
    /// reaches the caller.
    pub async fn conflicts(&self, name: &DatabaseName) -> Result<BTreeMap<String, usize>, Error> {
        #[derive(Deserialize)]
        struct Doc {
            _id: String,
            #[serde(default)]
            _conflicts: Vec<String>,
        }
        #[derive(Deserialize)]
        struct Found {
            docs: Vec<Doc>,
            bookmark: Option<String>,
        }
        #[derive(Deserialize)]
        struct Rows {
            rows: Vec<Row>,
        }
        #[derive(Deserialize)]
        struct Row {
            doc: Option<Doc>,
        }
        const PAGE: usize = 1000;
        let mut found = BTreeMap::new();
        let mut add = |doc: Doc| {
            if !doc._conflicts.is_empty() {
                found.insert(doc._id, doc._conflicts.len() + 1);
            }
        };
        let mut bookmark = None;
        loop {
            let mut query = json!({
                "selector": {"_conflicts": {"$exists": true}},
                "conflicts": true,
                "fields": ["_id", "_conflicts"],
                "limit": PAGE,
            });
            if let Some(bookmark) = &bookmark {
                query["bookmark"] = json!(bookmark);
            }
            let body = self
                .request(Method::POST, &format!("/{name}/_find"), Some(query))
                .await?;
            let page: Found = serde_json::from_slice(&body).map_err(|_| Error::InvalidResponse)?;
            let full = page.docs.len() == PAGE;
            page.docs.into_iter().for_each(&mut add);
            if !full {
                break;
            }
            // A full page without a new bookmark would end the listing
            // short, or never end it.
            match page.bookmark {
                Some(next) if bookmark.as_ref() != Some(&next) => bookmark = Some(next),
                _ => return Err(Error::InvalidResponse),
            }
        }
        let design: Rows = self
            .get(&format!(
                "/{name}/_design_docs?include_docs=true&conflicts=true"
            ))
            .await?;
        design
            .rows
            .into_iter()
            .filter_map(|row| row.doc)
            .for_each(add);
        Ok(found)
    }

    /// The number of revisions Database `name` keeps of each document's
    /// history.
    pub async fn revs_limit(&self, name: &DatabaseName) -> Result<u64, Error> {
        self.get(&format!("/{name}/_revs_limit")).await
    }

    /// Up to `limit` IDs of documents in Database `name` changed after
    /// `since`, deleted ones and design documents included, from the
    /// start if it's none.
    pub async fn changes(
        &self,
        name: &DatabaseName,
        since: Option<&Value>,
        limit: usize,
    ) -> Result<Changes, Error> {
        #[derive(Deserialize)]
        struct Feed {
            results: Vec<Change>,
            last_seq: Value,
        }
        #[derive(Deserialize)]
        struct Change {
            id: String,
        }
        let mut path = format!("/{name}/_changes?limit={limit}");
        if let Some(since) = since {
            let since = match since {
                Value::String(since) => since.clone(),
                since => since.to_string(),
            };
            path.push_str(&format!("&since={}", http::percent_encode(&since)));
        }
        let feed: Feed = self.get(&path).await?;
        // A short page is one that found every shard's feed at its end.
        let next = (feed.results.len() >= limit).then_some(feed.last_seq);
        Ok(Changes {
            ids: feed.results.into_iter().map(|change| change.id).collect(),
            next,
        })
    }

    /// Every leaf revision of each of the documents `ids` in Database
    /// `name`, deleted ones and conflicts included, each with its revision
    /// history and its attachments inline, as one read of the document
    /// finds them. A document missing, as when it was purged, has none.
    pub async fn leaves(
        &self,
        name: &DatabaseName,
        ids: &[String],
    ) -> Result<Vec<Box<RawValue>>, Error> {
        #[derive(Deserialize)]
        struct Response {
            results: Vec<Result>,
        }
        #[derive(Deserialize)]
        struct Result {
            docs: Vec<Leaf>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "lowercase")]
        enum Leaf {
            Ok(Box<RawValue>),
            Error(Failure),
        }
        #[derive(Deserialize)]
        struct Failure {
            id: String,
            error: String,
        }
        // Without a rev, CouchDB opens all of a document's leaves.
        let docs: Vec<Value> = ids.iter().map(|id| json!({"id": id})).collect();
        let path = format!("/{name}/_bulk_get?revs=true&attachments=true");
        let body = self
            .request(Method::POST, &path, Some(json!({"docs": docs})))
            .await?;
        let response: Response =
            serde_json::from_slice(&body).map_err(|_| Error::InvalidResponse)?;
        if response.results.len() != ids.len() {
            return Err(Error::InvalidResponse);
        }
        let mut leaves = Vec::new();
        for leaf in response.results.into_iter().flat_map(|result| result.docs) {
            match leaf {
                Leaf::Ok(doc) => leaves.push(doc),
                Leaf::Error(failure) if failure.error == "not_found" => {}
                Leaf::Error(failure) => return Err(Error::Unread(failure.id)),
            }
        }
        Ok(leaves)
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

/// What a Database's `_security` says it holds.
#[derive(PartialEq, Eq)]
enum Mark {
    Absent,
    Holds(DatabaseId),
    /// A mark heighliner didn't write.
    Foreign,
}

impl Mark {
    fn of(security: &Map<String, Value>) -> Self {
        let Some(mark) = security.get(MARK) else {
            return Self::Absent;
        };
        let held = mark.get("database").and_then(Value::as_str);
        held.and_then(|held| held.parse().ok())
            .map_or(Self::Foreign, Self::Holds)
    }
}

fn user_path(name: &str) -> String {
    format!("/_users/org.couchdb.user:{}", http::percent_encode(name))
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
pub(crate) mod test_instance;
#[cfg(test)]
mod tests;

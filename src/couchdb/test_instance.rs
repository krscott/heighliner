//! A real, standalone CouchDB for tests, configured as the NixOS module
//! configures heighliner's.

use std::fs;
use std::net::SocketAddrV4;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use hyper::{Method, StatusCode};
use serde_json::Value;
use tempfile::TempDir;

use super::Client;

pub(crate) const PASSWORD: &str =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

/// A CouchDB in a temporary directory, stopped when dropped.
pub(crate) struct CouchDb {
    _dir: TempDir,
    child: Child,
    pub(crate) client: Client,
}

impl CouchDb {
    pub(crate) async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let couchdb = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join("couchdb"))
            .find(|path| path.is_file())
            .expect("couchdb is on PATH; run the tests in `nix develop`");
        let release = fs::canonicalize(couchdb).unwrap();
        let release = release.parent().unwrap().parent().unwrap();
        // Standalone, as the module runs it, with no Erlang distribution.
        let mut vm_args: String = fs::read_to_string(release.join("etc/vm.args"))
            .unwrap()
            .lines()
            .filter(|line| !line.trim_start().starts_with("-name"))
            .map(|line| format!("{line}\n"))
            .collect();
        // Its replicator won't start without CA certificates, which the Nix
        // build sandbox has only where its cacert input says.
        if let Some(bundle) = std::env::var_os("NIX_SSL_CERT_FILE") {
            let bundle = bundle.to_str().unwrap();
            vm_args.push_str(&format!("-public_key cacerts_path '\"{bundle}\"'\n"));
        }
        let path = |name: &str| dir.path().join(name);
        fs::write(path("vm.args"), vm_args).unwrap();
        let (data, uri_file) = (path("data"), path("couchdb.uri"));
        fs::write(
            path("test.ini"),
            format!(
                "[couchdb]\nsingle_node = true\ndatabase_dir = {data}\nview_index_dir = {data}\nuri_file = {uri}\n\
                 [smoosh]\nstate_dir = {data}\n\
                 [cluster]\nn = 1\n\
                 [chttpd]\nbind_address = 127.0.0.1\nport = 0\nrequire_valid_user = true\n\
                 [log]\nlevel = warning\n\
                 [admins]\nheighliner = {PASSWORD}\n",
                data = data.display(),
                uri = uri_file.display(),
            ),
        )
        .unwrap();
        let ini: Vec<PathBuf> = vec![release.join("etc/default.ini"), path("test.ini")];
        let ini: Vec<String> = ini.iter().map(|ini| ini.display().to_string()).collect();
        let child = Command::new(release.join("bin/couchdb"))
            .env("COUCHDB_ARGS_FILE", path("vm.args"))
            .env("COUCHDB_INI_FILES", ini.join(" "))
            .env("HOME", dir.path())
            // Erlang runs helpers; a process group of their own lets Drop
            // stop them all.
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(fs::File::create(path("couchdb.log")).unwrap())
            .stderr(fs::File::create(path("couchdb.err")).unwrap())
            .spawn()
            .unwrap();
        let mut couchdb = None;
        for _ in 0..300 {
            let uri = fs::read_to_string(&uri_file).unwrap_or_default();
            let address = uri
                .trim()
                .trim_start_matches("http://")
                .trim_end_matches('/');
            if let Ok(address) = address.parse::<SocketAddrV4>() {
                let client = Client::at(address, PASSWORD);
                // It creates its system databases after it starts serving.
                let users = client.request(Method::GET, "/_users", None).await;
                let jobs = client.request(Method::GET, "/_replicator", None).await;
                if users.is_ok() && jobs.is_ok() {
                    couchdb = Some(client);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let Some(client) = couchdb else {
            let mut child = child;
            kill_group(&child);
            let _ = child.wait();
            let log = |name| fs::read_to_string(path(name)).unwrap_or_default();
            panic!(
                "CouchDB didn't start:\n{}\n{}",
                log("couchdb.log"),
                log("couchdb.err")
            );
        };
        Self {
            _dir: dir,
            child,
            client,
        }
    }

    /// An administrator's request, as an application would make it.
    pub(crate) async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, super::Error> {
        let bytes = self.client.request(method, path, body).await?;
        serde_json::from_slice(&bytes).map_err(|_| super::Error::InvalidResponse)
    }

    /// This instance's URL for local Database `name`, with an
    /// administrator's credentials, for replication documents.
    pub(crate) fn endpoint(&self, name: &str) -> Value {
        serde_json::json!({
            "url": format!("http://{}/{name}", self.client.address),
            "auth": {"basic": {"username": "heighliner", "password": PASSWORD}},
        })
    }

    /// Sends `body`, JSON, to `path` by `method`, as the administrator,
    /// and returns the reply's JSON.
    pub(crate) async fn send(&self, method: Method, path: &str, body: &str) -> Value {
        let stream = tokio::net::TcpStream::connect(self.client.address)
            .await
            .unwrap();
        let request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(AUTHORIZATION, self.client.authorization.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body.to_owned())))
            .unwrap();
        let address = self.client.address.to_string();
        let (status, reply) = crate::http::send(stream, &address, request).await.unwrap();
        let reply = String::from_utf8(reply.to_vec()).unwrap();
        assert!(status.is_success(), "{path}: {status}: {reply}");
        serde_json::from_str(&reply).unwrap()
    }

    /// The status of a GET of `path` with `authorization`.
    pub(crate) async fn status_as(&self, authorization: HeaderValue, path: &str) -> StatusCode {
        let read = self
            .client
            .request_as(authorization, Method::GET, path, String::new());
        match read.await {
            Ok(_) => StatusCode::OK,
            Err(super::Error::Status(status)) => status,
            Err(error) => panic!("{path}: {error}"),
        }
    }

    /// The text of the reply to a GET of `path`.
    pub(crate) async fn text(&self, path: &str) -> String {
        let reply = self.client.request(Method::GET, path, None).await.unwrap();
        String::from_utf8(reply.to_vec()).unwrap()
    }
}

impl Drop for CouchDb {
    fn drop(&mut self) {
        kill_group(&self.child);
        let _ = self.child.wait();
    }
}

fn kill_group(child: &Child) {
    let group = i32::try_from(child.id())
        .ok()
        .and_then(rustix::process::Pid::from_raw);
    if let Some(group) = group {
        let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
    }
}

//! A real, standalone CouchDB for tests, configured as the NixOS module
//! configures heighliner's.

use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use hyper::Method;
use serde_json::Value;
use tempfile::TempDir;

use super::Client;
use crate::syncthing::test_instance::{free_port, kill_group};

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
        let bin = which("couchdb");
        let prefix = bin.parent().unwrap().parent().unwrap();
        // Without a node name Erlang runs standalone, as in the module.
        let args = fs::read_to_string(prefix.join("etc/vm.args")).unwrap();
        let args: String = args
            .lines()
            .filter(|line| {
                !line.trim_start().starts_with("-name") && !line.trim_start().starts_with("-sname")
            })
            .map(|line| format!("{line}\n"))
            .collect();
        fs::write(dir.path().join("vm.args"), args).unwrap();
        let port = free_port();
        let data = dir.path().join("data");
        fs::create_dir(&data).unwrap();
        let ini = format!(
            "[couchdb]\nsingle_node = true\ndatabase_dir = {data}\nview_index_dir = {data}\n\
             uuid = 0123456789abcdef0123456789abcdef\n\
             [smoosh]\nstate_dir = {data}\n[cluster]\nn = 1\n\
             [chttpd]\nbind_address = 127.0.0.1\nport = {port}\nrequire_valid_user = true\n\
             [chttpd_auth]\nsecret = 0123456789abcdef\n\
             [log]\nlevel = warning\n\
             [admins]\nheighliner = {PASSWORD}\n",
            data = data.display(),
        );
        fs::write(dir.path().join("local.ini"), ini).unwrap();
        let log_path = dir.path().join("log");
        let log = fs::File::create(&log_path).unwrap();
        let child = Command::new(&bin)
            .env("COUCHDB_ARGS_FILE", dir.path().join("vm.args"))
            .env(
                "COUCHDB_INI_FILES",
                format!(
                    "{} {}",
                    prefix.join("etc/default.ini").display(),
                    dir.path().join("local.ini").display()
                ),
            )
            .env("HOME", dir.path())
            .current_dir(dir.path())
            // CouchDB runs Erlang and JavaScript helpers; a process group
            // of their own lets Drop stop them all.
            .process_group(0)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        let client = Client::at(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port), PASSWORD);
        let couchdb = Self {
            _dir: dir,
            child,
            client,
        };
        for _ in 0..300 {
            // CouchDB creates its system databases after it starts serving.
            let users = couchdb.request(Method::GET, "/_users", None).await;
            let jobs = couchdb.request(Method::GET, "/_replicator", None).await;
            if users.is_ok() && jobs.is_ok() {
                return couchdb;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let log = fs::read_to_string(&log_path).unwrap_or_default();
        let tail: Vec<&str> = log.lines().rev().take(40).collect();
        let tail: Vec<&str> = tail.into_iter().rev().collect();
        panic!("CouchDB didn't start:\n{}", tail.join("\n"));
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
}

impl Drop for CouchDb {
    fn drop(&mut self) {
        kill_group(&self.child);
        let _ = self.child.wait();
    }
}

fn which(program: &str) -> PathBuf {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        .map(|dir| dir.join(program))
        .find(|candidate| candidate.is_file())
        .map(|found| fs::canonicalize(found).unwrap())
        .unwrap_or_else(|| panic!("{program} is on PATH; run the tests in `nix develop`"))
}

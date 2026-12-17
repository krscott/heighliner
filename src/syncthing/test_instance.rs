//! A real Syncthing instance for tests.

use std::fs;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::Value;
use tempfile::TempDir;

use super::{Client, Driver, Report};
use crate::config::Config;
use crate::daemon::RETENTION_WINDOW;
use crate::model::{AbsPath, ItemId};
use crate::tailscale::Tailnet;

const API_KEY: &str = "test-api-key";

/// A Syncthing instance in a temporary home, stopped when dropped.
pub(crate) struct Syncthing {
    pub(crate) home: TempDir,
    child: Child,
    pub(crate) driver: Driver,
}

impl Syncthing {
    /// Starts Syncthing listening on `ip`:`port`. Its first configuration
    /// is hardened before it starts, so it never contacts the internet.
    pub(crate) async fn start(ip: &str, port: u16) -> Self {
        let home = tempfile::tempdir().unwrap();
        let generate = Command::new("syncthing")
            .arg("generate")
            .arg(format!("--home={}", home.path().display()))
            .arg("--no-port-probing")
            .env("STNODEFAULTFOLDER", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("syncthing is on PATH; run the tests in `nix develop`");
        assert!(generate.success());
        let config_file = home.path().join("config.xml");
        let mut config = fs::read_to_string(&config_file).unwrap();
        for (from, to) in [
            (
                "<globalAnnounceEnabled>true",
                "<globalAnnounceEnabled>false",
            ),
            ("<localAnnounceEnabled>true", "<localAnnounceEnabled>false"),
            ("<relaysEnabled>true", "<relaysEnabled>false"),
            ("<natEnabled>true", "<natEnabled>false"),
            (
                "<crashReportingEnabled>true",
                "<crashReportingEnabled>false",
            ),
            ("<urAccepted>0", "<urAccepted>-1"),
            ("<stunKeepaliveStartS>180", "<stunKeepaliveStartS>0"),
            (
                "<listenAddress>default",
                &format!("<listenAddress>tcp://{ip}:{port}"),
            ),
        ] {
            assert!(config.contains(from), "{from}");
            config = config.replace(from, to);
        }
        fs::write(&config_file, config).unwrap();

        let socket = home.path().join("gui.sock");
        let child = Command::new("syncthing")
            .arg("serve")
            .arg(format!("--home={}", home.path().display()))
            .arg(format!("--gui-address=unix://{}", socket.display()))
            .arg(format!("--gui-apikey={API_KEY}"))
            .arg(format!("--log-file={}", home.path().join("log").display()))
            .args(["--no-browser", "--no-upgrade"])
            // Syncthing runs a monitor process and a child; a process
            // group of their own lets Drop stop both.
            .process_group(0)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let driver = Driver::with_port(
            Client::new(&socket, API_KEY).unwrap(),
            port,
            RETENTION_WINDOW,
        );
        for _ in 0..100 {
            if driver.client().device_id().await.is_ok() {
                return Self {
                    home,
                    child,
                    driver,
                };
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        kill_group(&child);
        let mut child = child;
        let _ = child.wait();
        panic!("Syncthing didn't start");
    }

    /// Reconciles as the daemon does.
    pub(crate) async fn reconcile(&self, config: &Config, tailnet: &Tailnet) -> Report {
        let device_id = self.driver.client().device_id().await.unwrap();
        self.driver
            .reconcile(config, tailnet, &device_id)
            .await
            .unwrap()
    }

    pub(crate) async fn config(&self) -> Value {
        self.driver.client().get("/rest/config").await.unwrap()
    }

    pub(crate) async fn folder(&self, item: ItemId) -> Option<Value> {
        self.config().await["folders"]
            .as_array()
            .unwrap()
            .iter()
            .find(|folder| folder["id"] == item.to_string())
            .cloned()
    }

    pub(crate) fn dir(&self, name: &str) -> AbsPath {
        AbsPath::new(self.home.path().join(name).to_str().unwrap()).unwrap()
    }
}

impl Drop for Syncthing {
    fn drop(&mut self) {
        kill_group(&self.child);
        let _ = self.child.wait();
    }
}

/// A port free on 127.0.0.1 to 127.0.0.9, the loopback addresses the
/// tests use, and unique in this process. It is below Linux's ephemeral
/// range (32768 and up), so no connection can take it as its own port
/// between choosing and binding it. Processes running tests at once start
/// at different ports.
///
/// A port is free when connecting to it is refused. Binding it to check
/// would race: a process another test spawns meanwhile inherits the
/// socket and holds the port until it execs.
pub(crate) fn free_port() -> u16 {
    const FIRST: u32 = 10_000;
    const COUNT: u32 = 22_000;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let start = std::process::id().wrapping_mul(97) % COUNT;
    for _ in 0..COUNT {
        let offset = (start + NEXT.fetch_add(1, Ordering::Relaxed)) % COUNT;
        let port = u16::try_from(FIRST + offset).expect("ports fit");
        if (1..=9).all(|last| refused(SocketAddr::from((Ipv4Addr::new(127, 0, 0, last), port)))) {
            return port;
        }
    }
    panic!(
        "no port from {FIRST} to {} is free on 127.0.0.1 to 127.0.0.9",
        FIRST + COUNT - 1
    );
}

/// Whether connecting to `addr` is refused, as when nothing listens there.
/// A reset means a listener was there, closing as it was reached.
fn refused(addr: SocketAddr) -> bool {
    match TcpStream::connect_timeout(&addr, Duration::from_secs(1)) {
        Ok(_) => false,
        Err(error) if error.kind() == ErrorKind::ConnectionReset => false,
        Err(error) if error.kind() == ErrorKind::ConnectionRefused => true,
        Err(error) => panic!("can't tell whether {addr} is free: {error}"),
    }
}

/// Stops Syncthing's monitor and child, which share `child`'s process group.
pub(crate) fn kill_group(child: &Child) {
    let group = format!("-{}", child.id());
    let _ = Command::new("kill").args(["-KILL", "--", &group]).status();
}

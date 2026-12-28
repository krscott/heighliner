use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command, Stdio};

use super::*;
use crate::cloud::{NodeClouds, Service};
use crate::config_file::Declared;
use crate::model::{AbsPath, NodeId};
use crate::record::Store;

/// How long anything rclone does here may take.
const TIMEOUT: Duration = Duration::from_secs(60);

/// A Node with one Cloud Folder, `box`, synced by a real rclone with a
/// directory standing in for the cloud.
struct Node {
    // Dropped, and so stopped, before the directory goes.
    rclone: Rclone,
    clouds: Clouds,
    cloud: CloudFolder,
    dir: tempfile::TempDir,
}

struct Rclone(Child);

impl Drop for Rclone {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_rclone(dir: &Path) -> Rclone {
    let socket = dir.join("rc.sock");
    let _ = fs::remove_file(&socket);
    let child = Command::new("rclone")
        .arg("rcd")
        .arg("--config")
        .arg(dir.join("rclone.conf"))
        .arg("--rc-addr")
        .arg(format!("unix://{}", socket.display()))
        .args(["--rc-no-auth", "--color", "NEVER", "--use-json-log"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("rclone runs");
    let rclone = Rclone(child);
    let started = std::time::Instant::now();
    while std::os::unix::net::UnixStream::connect(&socket).is_err() {
        assert!(started.elapsed() < TIMEOUT, "rclone didn't start");
        std::thread::sleep(Duration::from_millis(20));
    }
    rclone
}

fn name() -> CloudName {
    CloudName::new("box").unwrap()
}

impl Node {
    fn unlogged() -> Self {
        // bisync names its listings by both sides' paths.
        let dir = tempfile::Builder::new().prefix("hl").tempdir().unwrap();
        fs::create_dir(dir.path().join("cloud-side")).unwrap();
        let rclone = start_rclone(dir.path());
        let clouds = open(dir.path());
        let path = AbsPath::new(dir.path().join("here").to_str().unwrap().to_owned()).unwrap();
        Self {
            rclone,
            clouds,
            cloud: CloudFolder::new(Service::new("alias").unwrap(), path),
            dir,
        }
    }

    async fn new() -> Self {
        let node = Self::unlogged();
        let login = [
            ("type", "alias".to_owned()),
            ("remote", node.path("cloud-side").display().to_string()),
        ];
        let login = login.map(|(option, value)| (option.to_owned(), value));
        node.clouds
            .login(&name(), login.into_iter().collect())
            .await
            .unwrap();
        node
    }

    fn path(&self, path: &str) -> PathBuf {
        self.dir.path().join(path)
    }

    fn write(&self, path: &str, contents: &str) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    /// Writes files 0 to 29 to the cloud, enough to delete one unasked.
    fn fill_cloud(&self) {
        for n in 0..30 {
            self.write(&format!("cloud-side/file{n}"), "from the cloud");
        }
    }

    /// Syncs, and returns how that went.
    async fn sync(&self) -> CloudState {
        let (_stop, mut stopped) = watch::channel(false);
        let rclone = self.clouds.rclone.as_ref().unwrap();
        let name = name();
        let run = self
            .clouds
            .try_sync(rclone, &name, &self.cloud, &mut stopped);
        tokio::time::timeout(TIMEOUT, run).await.expect("it ends");
        self.clouds.states().remove(&name).unwrap()
    }

    #[track_caller]
    fn assert_same(&self) {
        assert_eq!(files(&self.path("here")), files(&self.path("cloud-side")));
    }

    /// What the files kept from this Node's side held.
    fn displaced(&self) -> BTreeSet<String> {
        let runs = fs::read_dir(self.clouds.displaced(&name())).into_iter();
        runs.flatten()
            .flat_map(|run| files(&run.unwrap().path()).into_values())
            .collect()
    }
}

fn open(dir: &Path) -> Clouds {
    let retention = Duration::from_secs(24 * 60 * 60);
    let changes = Arc::new(watch::Sender::new(()));
    Clouds::open(dir, Some(dir.join("rc.sock")), retention, changes).unwrap()
}

/// The files under `dir`, by path, and what they hold.
fn files(dir: &Path) -> BTreeMap<String, String> {
    let mut found = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if path.is_dir() {
            let inner = files(&path).into_iter();
            found.extend(inner.map(|(path, held)| (format!("{name}/{path}"), held)));
        } else {
            found.insert(name, fs::read_to_string(path).unwrap());
        }
    }
    found
}

#[track_caller]
fn assert_synced(state: &CloudState) {
    assert_eq!(state.trouble, None);
    assert!(state.synced_at.is_some());
    assert_eq!(state.syncing_since, None);
}

#[track_caller]
fn trouble(state: &CloudState) -> (TroubleKind, &str) {
    let trouble = state.trouble.as_ref().expect("it fails");
    (trouble.kind, &trouble.message)
}

#[tokio::test]
async fn a_first_sync_takes_the_clouds_side_and_keeps_what_was_here() {
    let node = Node::new().await;
    node.fill_cloud();
    node.write("here/file0", "older, from here");
    node.write("here/only-here", "gone from the cloud");
    assert_synced(&node.sync().await);
    node.assert_same();
    assert_eq!(files(&node.path("here")).len(), 30);
    let kept = ["gone from the cloud", "older, from here"].map(String::from);
    assert_eq!(node.displaced(), BTreeSet::from(kept));
}

#[tokio::test]
async fn an_empty_cloud_folder_takes_what_is_here() {
    let node = Node::new().await;
    // Both empty, then not: neither a first sync nor a mass deletion.
    assert_synced(&node.sync().await);
    assert_synced(&node.sync().await);
    node.write("here/notes/a", "from here");
    assert_synced(&node.sync().await);
    node.assert_same();
    assert_eq!(files(&node.path("cloud-side"))["notes/a"], "from here");
    assert_eq!(node.displaced(), BTreeSet::new());
}

#[tokio::test]
async fn changes_go_both_ways() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    node.write("here/new/from-here", "1");
    node.write("cloud-side/from-cloud", "2");
    fs::remove_file(node.path("here/file1")).unwrap();
    fs::remove_file(node.path("cloud-side/file2")).unwrap();
    let state = node.sync().await;
    assert_synced(&state);
    node.assert_same();
    let here = files(&node.path("here"));
    assert_eq!(here.len(), 30);
    assert!(!here.contains_key("file1") && !here.contains_key("file2"));
    // What the cloud's deletion took from here can be had back.
    assert_eq!(node.displaced().len(), 1);
    assert!(state.displaced.is_some());
}

#[tokio::test]
async fn both_versions_of_a_file_changed_on_both_sides_stay() {
    let node = Node::new().await;
    node.fill_cloud();
    node.write("cloud-side/budget.xlsx", "before");
    assert_synced(&node.sync().await);
    node.write("cloud-side/budget.xlsx", "older");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    node.write("here/budget.xlsx", "newest");
    let state = node.sync().await;
    assert_synced(&state);
    node.assert_same();
    let here = files(&node.path("here"));
    assert_eq!(here["budget.xlsx"], "newest");
    assert_eq!(here["budget.conflict1.xlsx"], "older");
    assert_eq!(state.conflicts, 1);
    assert_eq!(state.conflicting, ["budget.conflict1.xlsx"]);

    fs::remove_file(node.path("here/budget.conflict1.xlsx")).unwrap();
    assert_eq!(node.sync().await.conflicts, 0);
}

#[tokio::test]
async fn deleting_many_files_waits_for_approval() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    for n in 0..10 {
        fs::remove_file(node.path(&format!("here/file{n}"))).unwrap();
    }
    for _ in 0..2 {
        let state = node.sync().await;
        assert_eq!(
            trouble(&state),
            (
                TroubleKind::Approval,
                "10 of 30 files are gone here, and syncing would delete them from the cloud too"
            )
        );
        assert_eq!(files(&node.path("cloud-side")).len(), 30);
    }
    node.clouds.ask(&name(), Ask::Approve);
    assert_synced(&node.sync().await);
    assert_eq!(files(&node.path("cloud-side")).len(), 20);

    for n in 10..20 {
        fs::remove_file(node.path(&format!("cloud-side/file{n}"))).unwrap();
    }
    // The approval was for one sync.
    let state = node.sync().await;
    let (kind, message) = trouble(&state);
    assert_eq!(kind, TroubleKind::Approval);
    assert!(message.contains("gone from the cloud, and"), "{message}");
}

#[tokio::test]
async fn a_missing_directory_deletes_nothing_in_the_cloud() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    fs::rename(node.path("here"), node.path("elsewhere")).unwrap();
    node.clouds.ask(&name(), Ask::Approve);
    let state = node.sync().await;
    assert!(trouble(&state).1.contains("is missing or empty"));
    fs::create_dir(node.path("here")).unwrap();
    assert!(node.sync().await.trouble.is_some());
    assert_eq!(files(&node.path("cloud-side")).len(), 30);

    fs::remove_dir(node.path("here")).unwrap();
    fs::rename(node.path("elsewhere"), node.path("here")).unwrap();
    assert_synced(&node.sync().await);
}

#[tokio::test]
async fn a_file_that_cant_be_read_holds_up_no_other() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    node.write("here/secret", "secret");
    let secret = node.path("here/secret");
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o0)).unwrap();
    if fs::read(&secret).is_ok() {
        return; // root reads anything
    }
    node.write("here/new", "new");
    fs::remove_file(node.path("cloud-side/file2")).unwrap();
    for _ in 0..2 {
        let state = node.sync().await;
        assert!(trouble(&state).1.contains("permission denied"), "{state:?}");
        assert!(node.path("cloud-side/new").exists());
        // It still knows a deleted file from a new one.
        assert!(!node.path("cloud-side/file2").exists());
    }
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
    assert_synced(&node.sync().await);
    node.assert_same();
    assert!(!node.path("here/file2").exists());
}

#[tokio::test]
async fn excluding_a_file_deletes_it_nowhere() {
    let mut node = Node::new().await;
    node.fill_cloud();
    for n in 0..10 {
        node.write(&format!("cloud-side/{n}.tmp"), "scratch");
    }
    assert_synced(&node.sync().await);
    node.cloud.excludes = vec!["*.tmp".into()];
    assert_synced(&node.sync().await);
    fs::remove_file(node.path("here/0.tmp")).unwrap();
    assert_synced(&node.sync().await);
    assert!(node.path("cloud-side/0.tmp").exists());
    node.cloud.excludes.clear();
    assert_synced(&node.sync().await);
    node.assert_same();
}

#[tokio::test]
async fn lost_listings_copy_what_either_side_lacks() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    for listing in fs::read_dir(node.clouds.listings(&name())).unwrap() {
        fs::remove_file(listing.unwrap().path()).unwrap();
    }
    node.write("here/new", "from here");
    assert_synced(&node.sync().await);
    node.assert_same();
    assert_eq!(files(&node.path("cloud-side")).len(), 31);
}

#[tokio::test]
async fn it_says_to_log_in_and_when_there_is_no_such_folder() {
    let node = Node::unlogged();
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Login);
    let mut node = Node::new().await;
    node.cloud.folder = "work".into();
    let state = node.sync().await;
    assert_eq!(
        trouble(&state),
        (TroubleKind::Failed, "there is no folder \"work\" in alias")
    );
}

#[tokio::test]
async fn it_goes_on_after_rclone_dies() {
    let mut node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    drop(std::mem::replace(
        &mut node.rclone,
        Rclone(Command::new("true").spawn().unwrap()),
    ));
    let lock = node.clouds.listings(&name()).join("left-behind.lck");
    fs::write(&lock, "").unwrap();
    let state = node.sync().await;
    assert!(trouble(&state).1.contains("heighliner-rclone.service"));
    node.rclone = start_rclone(node.dir.path());
    node.clouds = open(node.dir.path());
    node.write("here/new", "new");
    assert_synced(&node.sync().await);
    node.assert_same();
}

/// Records in which this Node declares `folders`.
fn records(folders: &[(CloudName, CloudFolder)]) -> ConfigDb {
    let mut db = ConfigDb::new(NodeId::new("here").unwrap(), Store::default());
    declare(&mut db, folders);
    db
}

fn declare(db: &mut ConfigDb, folders: &[(CloudName, CloudFolder)]) {
    let clouds = NodeClouds {
        folders: folders.iter().cloned().collect(),
    };
    let declared = Declared {
        clouds,
        ..Default::default()
    };
    db.declare(Timestamp::now(), &declared);
}

async fn eventually(mut holds: impl FnMut() -> bool) {
    let started = std::time::Instant::now();
    while !holds() {
        assert!(started.elapsed() < TIMEOUT, "it never held");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn declared_folders_sync_and_others_are_forgotten() {
    let node = Node::new().await;
    node.fill_cloud();
    let db = Mutex::new(records(&[(name(), node.cloud.clone())]));
    let synced_at = || node.clouds.states().get(&name())?.synced_at;
    let check = async {
        eventually(|| synced_at().is_some()).await;
        node.assert_same();
        // Not due for minutes, unless asked.
        let first = synced_at();
        node.write("here/new", "new");
        node.clouds.ask(&name(), Ask::Sync);
        eventually(|| synced_at() != first).await;
        node.assert_same();

        declare(&mut db.lock().unwrap(), &[]);
        node.clouds.changes.send_replace(());
        eventually(|| node.clouds.states().is_empty()).await;
        let conf = fs::read_to_string(node.path("rclone.conf")).unwrap();
        assert!(!conf.contains("[box]"), "{conf}");
        assert_eq!(files(&node.path("here")).len(), 31);
    };
    tokio::select! {
        () = node.clouds.run(&db) => unreachable!("it runs until dropped"),
        () = check => {}
    }
}

#[tokio::test]
async fn a_node_not_set_up_for_them_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let changes = Arc::new(watch::Sender::new(()));
    let clouds = Clouds::open(dir.path(), None, Duration::ZERO, changes).unwrap();
    let path = AbsPath::new("/home/alice/box".to_owned()).unwrap();
    let cloud = CloudFolder::new(Service::new("drive").unwrap(), path);
    let db = Mutex::new(records(&[(name(), cloud)]));
    let said = eventually(|| {
        let states = clouds.states();
        states
            .get(&name())
            .and_then(|state| state.trouble.as_ref())
            .is_some_and(|trouble| trouble.kind == TroubleKind::Disabled)
    });
    tokio::select! {
        () = clouds.run(&db) => unreachable!("it runs until dropped"),
        () = said => {}
    }
}

#[test]
fn an_expired_login_is_told_from_being_offline() {
    let kind = |error: &str| match explain(error) {
        Failure::Trouble(kind, _) => kind,
        Failure::Stopped => panic!("it wasn't stopped"),
    };
    assert_eq!(
        kind("couldn't fetch token: invalid_grant: maybe token expired?"),
        TroubleKind::Login
    );
    assert_eq!(
        kind("googleapi: Error 401: Invalid Credentials, authError"),
        TroubleKind::Login
    );
    assert_eq!(
        kind(
            "couldn't fetch token: Post \"https://oauth2.example/token\": dial tcp: lookup oauth2.example: no such host"
        ),
        TroubleKind::Failed
    );
}

#[test]
fn conflicting_files_are_told_by_name() {
    for name in ["a.conflict1.txt", "a.conflict12", "a.conflict1.tar.gz"] {
        assert!(is_conflict(name), "{name}");
    }
    for name in ["conflict1.txt", "a.conflict.txt", "a.conflicts1", "a.txt"] {
        assert!(!is_conflict(name), "{name}");
    }
}

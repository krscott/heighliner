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
        self.state()
    }

    fn declared(&self) -> NodeClouds {
        declaring(&[(name(), self.cloud.clone())])
    }

    fn state(&self) -> CloudState {
        self.clouds
            .states(&self.declared())
            .remove(&name())
            .unwrap()
    }

    /// Makes the file at `path` unreadable, or returns false, as root reads
    /// anything.
    fn lock(&self, path: &str) -> bool {
        let path = self.path(path);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o0)).unwrap();
        fs::read(&path).is_err()
    }

    fn unlock(&self, path: &str) {
        fs::set_permissions(self.path(path), fs::Permissions::from_mode(0o600)).unwrap();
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
    node.clouds.ask(&name(), Ask::Approve).unwrap();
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
    node.clouds.ask(&name(), Ask::Approve).unwrap();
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
async fn a_file_that_cant_be_copied_holds_up_no_other() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    let bad = "here/a [b] {c} * d?.txt";
    node.write(bad, "secret");
    if !node.lock(bad) {
        return;
    }
    fs::remove_file(node.path("cloud-side/file2")).unwrap();
    for text in ["1", "22", "333"] {
        node.write("here/mine", text);
        node.write("cloud-side/file3", text);
        let state = node.sync().await;
        let (kind, message) = trouble(&state);
        assert_eq!(kind, TroubleKind::Files);
        assert!(message.contains("d?.txt"), "{message}");
        assert!(message.contains("permission denied"), "{message}");
        assert!(state.synced_at.is_some());
        assert_eq!(state.conflicts, 0);
        assert_eq!(files(&node.path("cloud-side"))["mine"], text);
        assert_eq!(fs::read_to_string(node.path("here/file3")).unwrap(), text);
        assert!(!node.path("here/file2").exists());
    }
    node.unlock(bad);
    assert_synced(&node.sync().await);
    node.assert_same();
}

#[tokio::test]
async fn a_large_first_sync_goes_on_without_a_file_that_cant_be_copied() {
    let node = Node::new().await;
    // rclone remembers only its last hundred transfers.
    for n in 0..300 {
        node.write(&format!("cloud-side/file{n}"), "from the cloud");
    }
    node.write("cloud-side/a-secret", "secret");
    if !node.lock("cloud-side/a-secret") {
        return;
    }
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
    assert_eq!(files(&node.path("here")).len(), 300);
    fs::remove_file(node.path("here/file1")).unwrap();
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
    assert!(!node.path("cloud-side/file1").exists());
    assert!(!node.path("here/file1").exists());
}

#[tokio::test]
async fn a_file_left_out_keeps_its_history() {
    let node = Node::new().await;
    node.fill_cloud();
    let doc = "a \"doc\" [1].txt";
    let (here, cloud) = (format!("here/{doc}"), format!("cloud-side/{doc}"));
    node.write(&cloud, "1");
    assert_synced(&node.sync().await);

    node.write(&here, "2, from here");
    if !node.lock(&here) {
        return;
    }
    for _ in 0..2 {
        assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
        assert_eq!(files_of(&node, &cloud), "1");
    }
    node.unlock(&here);
    let state = node.sync().await;
    assert_synced(&state);
    assert_eq!(state.conflicts, 0);
    assert_eq!(files_of(&node, &cloud), "2, from here");

    // The old version stays here until the new one can be had.
    node.write(&cloud, "3, from the cloud");
    node.lock(&cloud);
    for _ in 0..2 {
        assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
        assert_eq!(files_of(&node, &here), "2, from here");
    }
    fs::remove_file(node.path(&cloud)).unwrap();
    assert_synced(&node.sync().await);
    assert!(!node.path(&here).exists());
    node.assert_same();
}

#[tokio::test]
async fn many_files_that_cant_be_copied_hold_up_no_other() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    for n in 0..150 {
        let file = format!("here/locked/{n}");
        node.write(&file, "locked");
        if !node.lock(&file) {
            return;
        }
    }
    for text in ["1", "22"] {
        node.write("here/mine", text);
        node.write("cloud-side/file3", text);
        let state = node.sync().await;
        let (kind, message) = trouble(&state);
        assert_eq!(kind, TroubleKind::Files);
        assert!(message.contains("and 147 more"), "{message}");
        assert_eq!(files_of(&node, "cloud-side/mine"), text);
        assert_eq!(files_of(&node, "here/file3"), text);
        assert_eq!(files(&node.path("cloud-side")).len(), 31);
    }
}

#[tokio::test]
async fn deletions_passed_on_before_a_retry_dont_count_twice() {
    let node = Node::new().await;
    for n in 0..100 {
        node.write(&format!("cloud-side/file{n}"), "from the cloud");
    }
    assert_synced(&node.sync().await);
    for n in 0..6 {
        fs::remove_file(node.path(&format!("here/file{n}"))).unwrap();
        fs::remove_file(node.path(&format!("cloud-side/file{}", n + 6))).unwrap();
    }
    node.write("here/bad", "bad");
    if !node.lock("here/bad") {
        return;
    }
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
    assert_eq!(files(&node.path("cloud-side")).len(), 88);
}

/// Has rclone copy at `rate` at most.
async fn limit(node: &Node, rate: &str) {
    let rclone = node.clouds.rclone.as_ref().unwrap();
    let limit = json!({ "rate": rate });
    rclone.call("core/bwlimit", &limit).await.unwrap();
}

#[tokio::test]
async fn deletions_during_a_sync_with_a_bad_file_wait_for_approval_too() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    node.write("here/big", &"x".repeat(3 << 20));
    node.write("here/bad", "bad");
    if !node.lock("here/bad") {
        return;
    }
    limit(&node, "1M").await;
    let delete = async {
        // Once it uploads, and so has listed both sides.
        let uploading = || {
            let files = fs::read_dir(node.path("cloud-side")).unwrap().flatten();
            let mut names = files.map(|file| file.file_name().into_string().unwrap());
            names.any(|name| name.starts_with("big"))
        };
        eventually(uploading).await;
        for n in 0..15 {
            fs::remove_file(node.path(&format!("here/file{n}"))).unwrap();
        }
    };
    let (state, ()) = tokio::join!(node.sync(), delete);
    assert_eq!(trouble(&state).0, TroubleKind::Approval);
    assert!(node.path("cloud-side/file0").exists());
}

#[tokio::test]
async fn a_deletion_the_daemon_didnt_see_the_end_of_stays_done() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    fs::remove_file(node.path("cloud-side/file1")).unwrap();
    assert_synced(&node.sync().await);
    // As if the daemon had stopped before the end of that sync.
    let displaced = node.clouds.displaced(&name());
    let run = fs::read_dir(&displaced).unwrap().next().unwrap().unwrap();
    fs::rename(run.path(), displaced.join("unfinished")).unwrap();
    assert_synced(&node.sync().await);
    assert!(!node.path("here/file1").exists());
    assert_eq!(node.displaced().len(), 1);
}

/// How many files are here, without those that rclone is writing.
fn finished(node: &Node) -> usize {
    let files = fs::read_dir(node.path("here")).unwrap().flatten();
    let names = files.map(|file| file.file_name().into_string().unwrap());
    names.filter(|name| !name.ends_with(PARTIAL_SUFFIX)).count()
}

#[tokio::test]
async fn a_stopped_sync_leaves_nothing_moved_out() {
    let node = Node::new().await;
    node.fill_cloud();
    node.write("cloud-side/big", "small");
    assert_synced(&node.sync().await);
    // One file is replaced here before the sync is stopped.
    node.write("cloud-side/file0", "2, from the cloud");
    node.write("cloud-side/big", &"y".repeat(3 << 20));
    limit(&node, "1M").await;
    let (stop, mut stopped) = watch::channel(false);
    let rclone = node.clouds.rclone.as_ref().unwrap();
    let name = name();
    let sync = node
        .clouds
        .try_sync(rclone, &name, &node.cloud, &mut stopped);
    let replaced = async {
        let here = node.path("here/file0");
        eventually(|| fs::read_to_string(&here).is_ok_and(|text| text.starts_with('2'))).await;
        stop.send_replace(true);
    };
    tokio::join!(sync, replaced);
    limit(&node, "off").await;
    assert_eq!(files_of(&node, "here/file0"), "2, from the cloud");
    assert!(!node.clouds.displaced(&name).join("unfinished").exists());
    assert_eq!(files_of(&node, "here/big"), "small");
    assert_synced(&node.sync().await);
    node.assert_same();
}

#[tokio::test]
async fn an_interrupted_download_deletes_nothing() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    for n in 0..8 {
        node.write(&format!("cloud-side/file{n}"), &"y".repeat(1 << 20));
    }
    limit(&node, "1M").await;
    let (_stop, mut stopped) = watch::channel(false);
    let rclone = node.clouds.rclone.as_ref().unwrap();
    let name = name();
    {
        let sync = node
            .clouds
            .try_sync(rclone, &name, &node.cloud, &mut stopped);
        // As when the daemon dies.
        tokio::select! {
            () = sync => panic!("it takes seconds"),
            () = eventually(|| finished(&node) < 28) => {}
        }
    }
    limit(&node, "off").await;
    rclone.stop_all().await.unwrap();
    assert!(finished(&node) < 30);
    assert_synced(&node.sync().await);
    node.assert_same();
    assert_eq!(files(&node.path("here")).len(), 30);
}

#[tokio::test]
async fn a_first_sync_that_cant_copy_a_file_moves_no_later_edit_aside() {
    let node = Node::new().await;
    node.fill_cloud();
    node.write("cloud-side/secret", "secret");
    if !node.lock("cloud-side/secret") {
        return;
    }
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
    node.write("here/file0", "edited here");
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Files);
    assert_eq!(files_of(&node, "cloud-side/file0"), "edited here");
    assert_eq!(node.displaced(), BTreeSet::new());
    node.unlock("cloud-side/secret");
    assert_synced(&node.sync().await);
    node.assert_same();
}

#[tokio::test]
async fn a_first_sync_keeps_what_it_cant_read() {
    let node = Node::new().await;
    node.fill_cloud();
    node.write("here/file0", "from the .....");
    if !node.lock("here/file0") {
        return;
    }
    assert_synced(&node.sync().await);
    assert_eq!(files_of(&node, "here/file0"), "from the cloud");
    assert!(node.clouds.displaced(&name()).exists());
}

fn files_of(node: &Node, path: &str) -> String {
    fs::read_to_string(node.path(path)).unwrap()
}

#[tokio::test]
async fn a_folder_of_one_file_syncs_its_edits() {
    let node = Node::new().await;
    node.write("cloud-side/only", "1");
    assert_synced(&node.sync().await);
    node.write("here/only", "two");
    assert_synced(&node.sync().await);
    node.write("cloud-side/only", "three");
    assert_synced(&node.sync().await);
    node.assert_same();
    assert_eq!(files_of(&node, "here/only"), "three");
}

#[tokio::test]
async fn an_emptied_cloud_deletes_nothing_here() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    for n in 0..30 {
        fs::remove_file(node.path(&format!("cloud-side/file{n}"))).unwrap();
    }
    for _ in 0..2 {
        let state = node.sync().await;
        assert!(
            trouble(&state).1.contains("the cloud's folder is empty"),
            "{state:?}"
        );
    }
    assert_eq!(files(&node.path("here")).len(), 30);
}

#[tokio::test]
async fn a_file_put_on_each_side_of_an_empty_folder_merges() {
    let node = Node::new().await;
    assert_synced(&node.sync().await);
    node.write("here/a", "from here");
    node.write("cloud-side/b", "from the cloud");
    assert_synced(&node.sync().await);
    node.assert_same();
    assert_eq!(files(&node.path("here")).len(), 2);
    assert_eq!(node.displaced(), BTreeSet::new());
}

#[tokio::test]
async fn a_cloud_folder_with_only_excluded_files_takes_what_is_here() {
    let mut node = Node::new().await;
    node.cloud.excludes = vec!["*.tmp".into()];
    node.write("cloud-side/1.tmp", "scratch");
    node.write("here/a", "from here");
    assert_synced(&node.sync().await);
    assert_eq!(files_of(&node, "cloud-side/a"), "from here");
    assert_eq!(files_of(&node, "here/a"), "from here");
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
    // Changes from before still go both ways, conflicts and deletions too.
    fs::remove_file(node.path("here/file1")).unwrap();
    node.write("cloud-side/file2", "older");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    node.write("here/file2", "newest");
    let state = node.sync().await;
    assert_synced(&state);
    assert_eq!(state.conflicts, 1);
    assert!(!node.path("cloud-side/file1").exists());
    fs::remove_file(node.path("here/0.tmp")).unwrap();
    assert_synced(&node.sync().await);
    assert!(node.path("cloud-side/0.tmp").exists());
    node.cloud.excludes.clear();
    assert_synced(&node.sync().await);
    node.assert_same();
}

#[tokio::test]
async fn excluding_a_directory_that_cant_be_read_ends_the_trouble() {
    // One that can't be listed, and one whose files can't be looked at.
    for mode in [0o000, 0o444] {
        let mut node = Node::new().await;
        node.fill_cloud();
        assert_synced(&node.sync().await);
        node.write("here/locked/file", "locked");
        let locked = node.path("here/locked");
        let set = |mode| fs::set_permissions(&locked, fs::Permissions::from_mode(mode)).unwrap();
        set(mode);
        if locked.join("file").exists() {
            return; // root reads anything
        }
        let state = node.sync().await;
        let (kind, message) = trouble(&state);
        assert_eq!(kind, TroubleKind::Failed);
        assert!(message.contains("locked"), "{message}");
        node.cloud.excludes = vec!["/locked/**".into()];
        node.write("cloud-side/new", "new");
        assert_synced(&node.sync().await);
        assert_eq!(files_of(&node, "here/new"), "new");
        set(0o700);
    }
}

#[tokio::test]
async fn changing_excludes_while_the_cloud_fails_keeps_the_history() {
    let mut node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    fs::rename(node.path("cloud-side"), node.path("offline")).unwrap();
    fs::remove_file(node.path("here/file1")).unwrap();
    node.cloud.excludes = vec!["*.tmp".into()];
    assert_eq!(trouble(&node.sync().await).0, TroubleKind::Failed);
    fs::rename(node.path("offline"), node.path("cloud-side")).unwrap();
    assert_synced(&node.sync().await);
    assert!(!node.path("cloud-side/file1").exists());
}

#[tokio::test]
async fn lost_listings_copy_what_either_side_lacks() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    let listings = node.clouds.listings(&name());
    let truncate = || {
        for listing in fs::read_dir(&listings).unwrap() {
            fs::write(listing.unwrap().path(), "").unwrap();
        }
    };
    let lose = || fs::remove_dir_all(&listings).unwrap();
    let ways: [&dyn Fn(); 2] = [&truncate, &lose];
    for (n, way) in ways.into_iter().enumerate() {
        way();
        node.write(&format!("here/new{n}"), "from here");
        assert_synced(&node.sync().await);
        node.assert_same();
        assert_eq!(files(&node.path("cloud-side")).len(), 31 + n);
    }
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

#[tokio::test]
async fn a_sync_a_stopped_daemon_left_running_is_ended_first() {
    let node = Node::new().await;
    node.fill_cloud();
    assert_synced(&node.sync().await);
    let rclone = node.clouds.rclone.as_ref().unwrap();
    let slow = json!({ "_async": true, "srcFs": node.path("here"),
        "dstFs": node.path("elsewhere"), "_config": { "BwLimit": "1" } });
    rclone.call("sync/copy", &slow).await.unwrap();
    node.write("here/new", "new");
    assert_synced(&node.sync().await);
    node.assert_same();
    let jobs = rclone.call("job/list", &json!({})).await.unwrap();
    assert_eq!(jobs["runningIds"].as_array().unwrap().len(), 1, "{jobs}");
}

/// Records in which this Node declares `folders`.
fn records(folders: &[(CloudName, CloudFolder)]) -> ConfigDb {
    let mut db = ConfigDb::new(NodeId::new("here").unwrap(), Store::default());
    declare(&mut db, folders);
    db
}

fn declaring(folders: &[(CloudName, CloudFolder)]) -> NodeClouds {
    NodeClouds {
        folders: folders.iter().cloned().collect(),
    }
}

fn declare(db: &mut ConfigDb, folders: &[(CloudName, CloudFolder)]) {
    let clouds = declaring(folders);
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
    let synced_at = || node.clouds.states(&node.declared()).get(&name())?.synced_at;
    let check = async {
        eventually(|| synced_at().is_some()).await;
        node.assert_same();
        // Not due for minutes, unless asked.
        let first = synced_at();
        node.write("here/new", "new");
        node.clouds.ask(&name(), Ask::Sync).unwrap();
        eventually(|| synced_at() != first).await;
        node.assert_same();

        declare(&mut db.lock().unwrap(), &[]);
        node.clouds.changes.send_replace(());
        eventually(|| node.clouds.kept.lock().unwrap().is_empty()).await;
        let conf = fs::read_to_string(node.path("rclone.conf")).unwrap();
        assert!(!conf.contains("[box]"), "{conf}");
        assert_eq!(files(&node.path("here")).len(), 31);
    };
    tokio::select! {
        () = node.clouds.run(&db) => unreachable!("it runs until dropped"),
        () = check => {}
    }
}

#[test]
fn a_node_not_set_up_for_them_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let changes = Arc::new(watch::Sender::new(()));
    let clouds = Clouds::open(dir.path(), None, Duration::ZERO, changes).unwrap();
    let path = AbsPath::new("/home/alice/box".to_owned()).unwrap();
    let cloud = CloudFolder::new(Service::new("drive").unwrap(), path);
    let states = clouds.states(&declaring(&[(name(), cloud)]));
    assert_eq!(trouble(&states[&name()]).0, TroubleKind::Disabled);
    assert_eq!(clouds.ask(&name(), Ask::Sync), Err(NOT_SET_UP.into()));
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

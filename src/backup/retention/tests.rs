use std::num::NonZeroU32;

use super::*;
use crate::backup::Count;

fn keep_last(n: u32) -> Keep {
    Keep {
        last: Some(Count::Last(NonZeroU32::new(n).unwrap())),
        hourly: None,
        daily: None,
        weekly: None,
        monthly: None,
        yearly: None,
    }
}

/// restic, run on the repository at `path` with the password in
/// `password`.
async fn restic(path: &Path, password: &Path, args: &[&str]) -> std::process::Output {
    let cache = path.with_extension("cache");
    let output = restic_output(restic_command(
        path.to_str().unwrap(),
        args,
        Some(password),
        &cache,
    ))
    .await
    .unwrap();
    assert!(output.status.success(), "{}", tail(&output));
    output
}

/// How many pack files the repository at `path` holds.
fn packs(path: &Path) -> usize {
    fs::read_dir(path.join("data"))
        .unwrap()
        .map(|dir| fs::read_dir(dir.unwrap().path()).unwrap().count())
        .sum()
}

/// The tags of each snapshot in the repository at `path`.
async fn tags(path: &Path, password: &Path) -> Vec<String> {
    let listed = restic(path, password, &["snapshots", "--json"]).await;
    let snapshots: Vec<serde_json::Value> = serde_json::from_slice(&listed.stdout).unwrap();
    snapshots
        .iter()
        .map(|snapshot| snapshot["tags"][0].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn retention_forgets_each_backups_snapshots_by_its_own_keep() {
    let dir = tempfile::tempdir().unwrap();
    let (state, data) = (dir.path().join("state"), dir.path().join("data"));
    fs::create_dir(&state).unwrap();
    fs::create_dir(&data).unwrap();
    fs::write(data.join("notes"), "hello").unwrap();
    let password = dir.path().join("password");
    fs::write(&password, "secret").unwrap();
    let path = dir.path().join("n-alpha");
    restic(&path, &password, &["init"]).await;
    let (docs, photos) = (
        BackupName::new("docs").unwrap(),
        BackupName::new("photos").unwrap(),
    );
    for (i, name) in [&docs, &docs, &docs, &photos, &photos]
        .into_iter()
        .enumerate()
    {
        // Each snapshot holds data of its own, so a prune has some to drop.
        fs::write(data.join("notes"), format!("version {i}")).unwrap();
        let tag = snapshot_tag(name);
        let args = [
            "backup",
            "--host",
            "n-alpha",
            "--tag",
            &tag,
            data.to_str().unwrap(),
        ];
        restic(&path, &password, &args).await;
    }
    let repository = AbsPath::new(path.to_str().unwrap()).unwrap();
    let missing = AbsPath::new(dir.path().join("gone").to_str().unwrap()).unwrap();

    let packs_before = packs(&path);
    let retention = Retention::open(&state, Some(password.clone())).unwrap();
    let declared = BTreeMap::from([
        (
            repository.clone(),
            BTreeMap::from([(docs.clone(), keep_last(1)), (photos.clone(), keep_last(2))]),
        ),
        (
            missing.clone(),
            BTreeMap::from([(docs.clone(), keep_last(1))]),
        ),
    ]);
    let now = Timestamp::now();
    retention.apply_due(now, || Some(declared.clone())).await;
    let mut left = tags(&path, &password).await;
    left.sort();
    assert_eq!(
        left,
        [
            "heighliner-backup=docs",
            "heighliner-backup=photos",
            "heighliner-backup=photos"
        ]
    );
    // Applied where there is a repository, and left for later where not.
    let runs = retention.runs();
    assert_eq!(runs.keys().collect::<Vec<_>>(), [&repository]);
    let run = runs[&repository].clone();
    assert_eq!((run.error.as_deref(), run.failures), (None, 0));
    // Pruned, since snapshots were forgotten.
    assert!(!retention.unpruned(&repository));
    assert!(packs(&path) < packs_before);

    // Not again until a day has passed, unless the retention changes. A
    // Backup no longer declared keeps the retention last seen.
    retention.learn(BTreeMap::from([(
        repository.clone(),
        BTreeMap::from([(photos.clone(), keep_last(2))]),
    )]));
    assert_eq!(retention.runs()[&repository], run);
    retention.learn(BTreeMap::from([(
        repository.clone(),
        BTreeMap::from([(photos.clone(), keep_last(1))]),
    )]));
    assert!(retention.runs().is_empty());
    // Nothing is applied while the declared `keep`s can't all be read.
    retention.apply_due(now, || None).await;
    assert!(retention.runs().is_empty());
    assert_eq!(tags(&path, &password).await.len(), 3);

    // Kept, and read back by the next Retention, which has no password.
    let reopened = Retention::open(&state, None).unwrap();
    reopened.apply_due(now, || Some(BTreeMap::new())).await;
    let failed = reopened.runs()[&repository].clone();
    let error = failed.error.as_deref().unwrap();
    assert!(error.contains("no restic password file"), "{error}");
    assert_eq!(failed.failures, 1);
    assert_eq!(failed.next_at(), failed.at.saturating_add(RETRY_AFTER));
    // Nothing was forgotten without it.
    assert_eq!(tags(&path, &password).await.len(), 3);
}

#[test]
fn retention_prunes_only_after_forgetting_or_not_knowing() {
    // Nothing matched, or nothing removed.
    assert!(!forgot_any(b""));
    assert!(!forgot_any(b"\n"));
    assert!(!forgot_any(br#"[{"keep": [{}], "remove": null}]"#));
    assert!(!forgot_any(br#"[{"keep": [{}], "remove": []}]"#));
    // Something removed, or it can't be told.
    assert!(forgot_any(br#"[{"remove": null}, {"remove": [{}]}]"#));
    assert!(forgot_any(b"not json"));
}

#[tokio::test]
async fn retention_removes_locks_left_by_a_stopped_restic() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    fs::create_dir(&state).unwrap();
    let password = dir.path().join("password");
    fs::write(&password, "secret").unwrap();
    let path = dir.path().join("n-alpha");
    restic(&path, &password, &["init"]).await;
    let docs = BackupName::new("docs").unwrap();
    let tag = snapshot_tag(&docs);
    let data = password.to_str().unwrap();
    for _ in 0..2 {
        restic(&path, &password, &["backup", "--tag", &tag, data]).await;
    }

    // A snapshot stopped as the daemon stops it, leaving its lock.
    let mut taking = restic_command(
        path.to_str().unwrap(),
        &["backup", "--tag", &tag, "--stdin"],
        Some(&password),
        &path.with_extension("cache"),
    );
    taking.stdin(std::process::Stdio::piped());
    let mut taking = taking.spawn().unwrap();
    // Once it has written its lock, named by its ID, not a temporary name.
    let locked = || {
        fs::read_dir(path.join("locks"))
            .unwrap()
            .any(|lock| lock.unwrap().file_name().len() == 64)
    };
    while !locked() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    taking.kill().await.unwrap();

    let repository = AbsPath::new(path.to_str().unwrap()).unwrap();
    let retention = Retention::open(&state, Some(password.clone())).unwrap();
    let declared = |keep| {
        Some(BTreeMap::from([(
            repository.clone(),
            BTreeMap::from([(docs.clone(), keep)]),
        )]))
    };
    // Written lately, the lock may be a running restic's, so it is kept,
    // and retention is tried again later.
    let now = Timestamp::now();
    retention.apply_due(now, || declared(keep_last(2))).await;
    assert!(retention.runs().is_empty());
    // Unwritten for half an hour, it is a stopped restic's, removed once
    // retention is tried again.
    let long_ago = std::time::SystemTime::now() - STALE_LOCK_AGE;
    for lock in fs::read_dir(path.join("locks")).unwrap() {
        let lock = fs::File::open(lock.unwrap().path()).unwrap();
        lock.set_modified(long_ago).unwrap();
    }
    // Not with the same `keep` so soon after it was found locked, but at
    // once when its `keep` changes.
    retention.apply_due(now, || declared(keep_last(2))).await;
    assert!(retention.runs().is_empty());
    assert_eq!(tags(&path, &password).await.len(), 2);
    retention.apply_due(now, || declared(keep_last(1))).await;
    let run = retention.runs()[&repository].clone();
    assert_eq!(run.error, None);
    assert_eq!(tags(&path, &password).await.len(), 1);
    assert_eq!(fs::read_dir(path.join("locks")).unwrap().count(), 0);
}

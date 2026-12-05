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
    for name in [&docs, &docs, &docs, &photos, &photos] {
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

    // Kept, and read back by the next Retention, which has no password.
    let reopened = Retention::open(&state, None).unwrap();
    reopened.apply_due(now, || None).await;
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

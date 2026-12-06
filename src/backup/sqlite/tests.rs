use std::sync::atomic::AtomicU64;

use super::*;

fn abs(path: &Path) -> AbsPath {
    AbsPath::new(path.to_str().unwrap()).unwrap()
}

/// A database in WAL mode at `path`, with a table `t` of `rows` rows that
/// each take about a page, and a table `total` holding their sum.
fn database(path: &Path, rows: u64) -> Connection {
    let db = Connection::open(path).unwrap();
    db.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
        .unwrap();
    db.execute_batch(
        "CREATE TABLE t (n INTEGER, pad BLOB);
         CREATE TABLE total (sum INTEGER);
         INSERT INTO total VALUES (0);",
    )
    .unwrap();
    insert(&db, 1..=rows);
    db
}

/// Inserts a row for each of `ns`, and adds them to the total, in one
/// transaction.
fn insert(db: &Connection, ns: impl IntoIterator<Item = u64>) {
    db.execute_batch("BEGIN").unwrap();
    for n in ns {
        db.execute(
            "INSERT INTO t VALUES (?1, zeroblob(3000))",
            [i64::try_from(n).unwrap()],
        )
        .unwrap();
        db.execute(
            "UPDATE total SET sum = sum + ?1",
            [i64::try_from(n).unwrap()],
        )
        .unwrap();
    }
    db.execute_batch("COMMIT").unwrap();
}

/// Whether the database at `path` is whole, with its total matching its
/// rows, and how many rows it has.
fn rows_if_whole(path: &Path) -> Option<i64> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let check: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    let (rows, sum, total): (i64, i64, i64) = db
        .query_row(
            "SELECT count(*), coalesce(sum(n), 0), (SELECT sum FROM total) FROM t",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    (check == "ok" && sum == total).then_some(rows)
}

fn copy_of(staged: &Staged, database: &Path) -> PathBuf {
    staged.dir.join(database.strip_prefix("/").unwrap())
}

#[tokio::test]
async fn a_database_is_copied_whole_while_its_app_writes() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("app.db");
    // Many steps' worth of pages, so the app writes between them.
    let db = database(&live, 3 * PAGES_PER_STEP as u64);
    let (stop, written) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let app = {
        let (stop, written) = (stop.clone(), written.clone());
        std::thread::spawn(move || {
            let mut n = 1_000_000;
            while !stop.load(Ordering::Relaxed) {
                insert(&db, [n, n + 1]);
                n += 2;
                written.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    while written.load(Ordering::Relaxed) == 0 {
        std::thread::yield_now();
    }
    let staged = stage(&[abs(&live)], dir.path().join("staged"))
        .await
        .unwrap();
    let during = written.load(Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    app.join().unwrap();
    assert!(during > 1, "the app wrote only {during} times");
    assert_eq!(staged.copies, [copy_of(&staged, &live)]);
    let rows = rows_if_whole(&copy_of(&staged, &live)).expect("the copy is whole");
    assert!(rows >= 3 * i64::from(PAGES_PER_STEP), "{rows}");
    // Its live files are left out, matched exactly.
    let live = live.to_str().unwrap();
    assert_eq!(
        staged.excludes(),
        [
            live.to_owned(),
            format!("{live}-wal"),
            format!("{live}-shm"),
            format!("{live}-journal")
        ]
    );
    // Dropped, the copies go.
    let staged_dir = staged.dir.clone();
    drop(staged);
    assert!(!staged_dir.exists());
}

#[tokio::test]
async fn only_databases_found_are_copied_each_once() {
    let dir = tempfile::tempdir().unwrap();
    let app = dir.path().join("app");
    fs::create_dir_all(app.join("sub")).unwrap();
    drop(database(&app.join("a.db"), 1));
    drop(database(&app.join("sub/b.db"), 1));
    std::os::unix::fs::symlink(app.join("a.db"), app.join("link.db")).unwrap();
    // Reached only through a link, a database is copied at its real path.
    let real = dir.path().join("real");
    fs::create_dir(&real).unwrap();
    drop(database(&real.join("c.db"), 2));
    std::os::unix::fs::symlink(&real, app.join("linked")).unwrap();
    // A link leading nowhere, as round in a loop, is passed over.
    std::os::unix::fs::symlink(app.join("loop.db"), app.join("loop.db")).unwrap();
    // A leftover from a run that was stopped is cleared.
    let staged_dir = dir.path().join("staged");
    fs::create_dir_all(&staged_dir).unwrap();
    fs::write(staged_dir.join("stale"), "").unwrap();
    let patterns = [
        // Not across a /; a.db once, however reached.
        abs(&app.join("*.db")),
        abs(&app.join("linked/*.db")),
        abs(&app.join("a.db")),
        // Neither its WAL nor its shared memory.
        abs(&app.join("a.db*")),
        // Not through `..`, out of app/sub.
        abs(&app.join("sub/.*/a.db")),
        // Matching nothing is fine.
        abs(&app.join("none/*.db")),
        abs(&app.join("gone.db")),
    ];
    let staged = stage(&patterns, staged_dir.clone()).await.unwrap();
    assert_eq!(
        staged.copies,
        [
            copy_of(&staged, &app.join("a.db")),
            copy_of(&staged, &real.join("c.db"))
        ]
    );
    assert_eq!(
        rows_if_whole(&copy_of(&staged, &real.join("c.db"))),
        Some(2)
    );
    assert_eq!(rows_if_whole(&copy_of(&staged, &app.join("a.db"))), Some(1));
    assert!(!staged_dir.join("stale").exists());
    assert!(staged.unread.is_empty(), "{:?}", staged.unread);
    let live = app.join("a.db");
    let live = live.to_str().unwrap();
    assert!(staged.is_live_file(live));
    assert!(staged.is_live_file(&format!("{live}-wal")));
    assert!(!staged.is_live_file(app.to_str().unwrap()));
    // Its live files are left out by every path it was found at, which a
    // snapshot may meet it by.
    for alias in [app.join("linked/c.db"), real.join("c.db")] {
        assert!(staged.is_live_file(alias.to_str().unwrap()), "{alias:?}");
    }
    // A link it matched is taken as the link it is.
    assert!(!staged.is_live_file(app.join("link.db").to_str().unwrap()));

    // Where it can't look, it says so, rather than finding nothing, and
    // copies what it can find.
    let locked = dir.path().join("locked");
    fs::create_dir(&locked).unwrap();
    drop(database(&locked.join("d.db"), 1));
    drop(database(&app.join("d.db"), 1));
    fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o000)).unwrap();
    // Whether before a wildcard or after one.
    let mut unread = Vec::new();
    for pattern in [locked.join("d.db"), dir.path().join("*/d.db")] {
        let staged = stage(&[abs(&pattern)], staged_dir.clone()).await.unwrap();
        unread.push((staged.copies.clone(), staged.unread.clone()));
    }
    fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let [(none, first), (found, second)] = &unread[..] else {
        unreachable!()
    };
    assert!(none.is_empty(), "{none:?}");
    assert_eq!(
        found,
        &[staged_dir.join(app.join("d.db").strip_prefix("/").unwrap())]
    );
    for unread in [first, second] {
        assert!(
            unread.len() == 1 && unread[0].contains("can't look for databases"),
            "{unread:?}"
        );
    }
    // Nor a database it can't read, which it says.
    fs::set_permissions(
        app.join("d.db"),
        std::os::unix::fs::PermissionsExt::from_mode(0o000),
    )
    .unwrap();
    let staged = stage(&[abs(&app.join("d.db"))], staged_dir.clone())
        .await
        .unwrap();
    assert!(staged.copies.is_empty(), "{:?}", staged.copies);
    assert!(
        staged.unread.len() == 1 && staged.unread[0].contains("can't read the database"),
        "{:?}",
        staged.unread
    );
    // A `]` alone is a name, looked up as one.
    fs::write(app.join("a]b.db"), "not a database").unwrap();
    let staged = stage(&[abs(&app.join("a]b.db"))], staged_dir.clone()).await;
    assert!(staged.unwrap_err().contains("a]b.db"));

    // Something else matched fails, naming it.
    fs::write(app.join("notes.db"), "not a database").unwrap();
    let error = stage(&[abs(&app.join("notes.db"))], staged_dir)
        .await
        .unwrap_err();
    assert!(
        error.contains("notes.db") && error.contains("not a database"),
        "{error}"
    );
}

#[test]
fn a_database_gone_since_it_was_found_is_passed_over_not_made() {
    let dir = tempfile::tempdir().unwrap();
    let gone = dir.path().join("gone.db");
    let to = dir.path().join("copy.db");
    assert_eq!(copy(&gone, &to, &AtomicBool::new(false)), Ok(Copied::Gone));
    assert!(!gone.exists());
    assert!(!to.exists());
}

#[test]
fn a_stopped_copy_stops() {
    // Before it opens the database, so it starts no wait for it.
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("app.db");
    drop(database(&live, 1));
    let error = copy(&live, &dir.path().join("copy.db"), &AtomicBool::new(true)).unwrap_err();
    assert!(error.contains("stopped"), "{error}");
}

#[test]
fn excludes_match_only_the_path_given() {
    assert_eq!(escape("/a/b[1]*?\\c.db"), "/a/b\\[1\\]\\*\\?\\\\c.db");
}

use std::os::unix::fs::symlink;

use super::*;

const ITEM: ItemId = ItemId::from_u128(1);
const OTHER: ItemId = ItemId::from_u128(2);

fn file(path: &Path) -> ConfigFile {
    ConfigFile::new(path.to_owned(), Some(AbsPath::new("/home/alice").unwrap()))
}

/// Edits the file as it is now.
fn edit(config: &ConfigFile, edits: &[(ItemId, Change)]) -> Result<Declared, Error> {
    let text = config.read()?.expect("the file exists");
    config.edit(&text, edits)
}

fn peer(path: &str) -> Replica {
    Replica::new(AbsPath::new(path).unwrap(), "docs", Role::Peer)
}

#[test]
fn reads_what_it_declares() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        format!(
            r#"
[replicas.{ITEM}]
name = "docs"
path = "~/docs"
role = "mirror"
excludes = ["*.tmp"]
paused = true
retention_days = 7

[replicas.{OTHER}]
name = "photos"
path = "/srv/photos"
role = "source"
adopt = true
"#
        ),
    )
    .unwrap();
    let config = file(&path);
    let declared = config.parse(&config.read().unwrap().unwrap()).unwrap();

    let mut docs = Replica::new(
        AbsPath::new("/home/alice/docs").unwrap(),
        "docs",
        Role::Mirror,
    );
    docs.excludes = vec![ExcludePattern::new("*.tmp").unwrap()];
    docs.paused = true;
    docs.retention_days = NonZeroU32::new(7);
    let mut photos = Replica::new(AbsPath::new("/srv/photos").unwrap(), "photos", Role::Source);
    photos.adopt = true;
    assert_eq!(
        declared.replicas,
        BTreeMap::from([(ITEM, docs), (OTHER, photos)])
    );
}

#[test]
fn reads_the_backups_it_declares() {
    let config = file(Path::new("/etc/heighliner.toml"));
    let declared = config
        .parse(
            r#"
[backups.docs]
paths = ["~/docs", "/srv/db"]
destinations = ["nas:/srv/backups", "laptop:/var/backups"]
excludes = ["*.tmp"]
hook = "dump-db"
schedule = "hourly"
keep = { last = 3, yearly = "forever" }

[backups.photos]
paths = ["/srv/photos"]
destinations = ["nas:/srv/backups"]
"#,
        )
        .unwrap();
    let path = |path: &str| AbsPath::new(path).unwrap();
    let mut docs = Backup::new(
        vec![path("/home/alice/docs"), path("/srv/db")],
        vec![
            "nas:/srv/backups".parse().unwrap(),
            "laptop:/var/backups".parse().unwrap(),
        ],
    );
    docs.excludes = vec!["*.tmp".into()];
    docs.hook = Some("dump-db".into());
    docs.schedule = "hourly".into();
    docs.keep = crate::backup::Keep {
        last: Some(crate::backup::Count::Last(NonZeroU32::new(3).unwrap())),
        yearly: Some(crate::backup::Count::Forever),
        ..keep_nothing()
    };
    let photos = Backup::new(
        vec![path("/srv/photos")],
        vec!["nas:/srv/backups".parse().unwrap()],
    );
    assert_eq!(photos.schedule, "daily");
    assert_eq!(photos.keep.to_string(), "30 daily, 12 monthly");
    assert_eq!(
        declared.backups,
        BTreeMap::from([
            (BackupName::new("docs").unwrap(), docs),
            (BackupName::new("photos").unwrap(), photos),
        ])
    );
}

#[test]
fn reads_the_tvs_it_declares_and_keeps_them_through_edits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        "[tvs.living-room]\naddress = \"192.168.1.50\"\n\n[tvs.den]\naddress = \"192.168.1.51\"\n",
    )
    .unwrap();
    let config = file(&path);
    let tvs = BTreeMap::from([
        (
            TvName::new("den").unwrap(),
            Tv {
                address: "192.168.1.51".parse().unwrap(),
            },
        ),
        (
            TvName::new("living-room").unwrap(),
            Tv {
                address: "192.168.1.50".parse().unwrap(),
            },
        ),
    ]);
    let text = config.read().unwrap().unwrap();
    assert_eq!(config.parse(&text).unwrap().tvs, tvs);
    let declared = edit(&config, &[(ITEM, Change::Add(peer("/home/alice/docs")))]).unwrap();
    assert_eq!(declared.tvs, tvs);
}

#[test]
fn a_missing_file_reads_as_none_and_declares_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let config = file(&dir.path().join("config.toml"));
    assert_eq!(config.read().unwrap(), None);
    assert_eq!(config.parse("").unwrap(), Declared::default());
}

#[test]
fn mistakes_are_refused_saying_where() {
    let config = file(Path::new("/etc/heighliner.toml"));
    for (text, expected) in [
        (
            format!(
                "[replicas.{ITEM}]\nname = \"x\"\npath = \"/x\"\nrole = \"peer\"\npuased = true\n"
            ),
            "puased",
        ),
        (
            format!("[replicas.{ITEM}]\nname = \"x\"\npath = \"/x\"\nrole = \"n-way\"\n"),
            "n-way",
        ),
        (
            format!("[replicas.{ITEM}]\nname = \"x\"\npath = \"x\"\nrole = \"peer\"\n"),
            "isn't absolute",
        ),
        (
            format!("[replicas.{ITEM}]\nname = \"x\"\npath = \"/a/../b\"\nrole = \"peer\"\n"),
            "has a .. in it",
        ),
        (
            format!("[replicas.{ITEM}]\nname = \" \"\npath = \"/x\"\nrole = \"peer\"\n"),
            "name: it can't be blank",
        ),
        (
            format!(
                "[replicas.{ITEM}]\nname = \"x\"\npath = \"/x\"\nrole = \"peer\"\nexcludes = [\"(?d)x\"]\n"
            ),
            "(?d)",
        ),
        (
            "[replicas.docs]\nname = \"x\"\npath = \"/x\"\nrole = \"peer\"\n".to_owned(),
            "replicas.docs: the key must be an item ID",
        ),
        (
            format!(
                "[replicas.{}]\nname = \"x\"\npath = \"/x\"\nrole = \"peer\"\n",
                ItemId::from_u128(0xabc).to_string().to_uppercase()
            ),
            "must be an item ID, a lowercase UUID",
        ),
        ("[backup]\n".to_owned(), "backup"),
        (
            "[tvs.\"Living Room\"]\naddress = \"192.168.1.50\"\n".to_owned(),
            "tvs.Living Room: \"Living Room\" isn't a TV name",
        ),
        (
            "[tvs.tv]\naddress = \"tv.lan\"\n".to_owned(),
            "tvs.tv.address: \"tv.lan\" isn't an IPv4 address",
        ),
        (
            "[tvs.tv]\naddress = \"fd00::2\"\n".to_owned(),
            "tvs.tv.address: \"fd00::2\" isn't an IPv4 address",
        ),
        ("[tvs.tv]\naddress = \"10.0.0.2\"\nmac = \"x\"\n".to_owned(), "mac"),
        ("replicas = 1".to_owned(), "replicas"),
        (
            "[backups.Docs]\npaths = [\"/x\"]\ndestinations = [\"nas:/b\"]\n".to_owned(),
            "backups.Docs: \"Docs\" isn't a backup name",
        ),
        (
            "[backups.docs]\npaths = [\"x\"]\ndestinations = [\"nas:/b\"]\n".to_owned(),
            "backups.docs.paths: ",
        ),
        (
            "[backups.docs]\npaths = [\"/x\"]\ndestinations = [\"/b\"]\n".to_owned(),
            "backups.docs.destinations: \"/b\" isn't node:path",
        ),
        (
            "[backups.docs]\npaths = []\ndestinations = [\"nas:/b\"]\n".to_owned(),
            "backups.docs.paths: it needs at least one",
        ),
        (
            "[backups.docs]\npaths = [\"/x\"]\ndestinations = [\"nas:/b\"]\nshedule = \"daily\"\n"
                .to_owned(),
            "shedule",
        ),
        (
            "[backups.docs]\npaths = [\"/x\"]\ndestinations = [\"nas:/b\"]\nkeep = {}\n".to_owned(),
            "backups.docs.keep: it needs at least one level",
        ),
        (
            "[backups.docs]\npaths = [\"/x\"]\ndestinations = [\"nas:/b\"]\nkeep = { daily = 0 }\n"
                .to_owned(),
            "0 isn't a count: give a number of snapshots, or \"forever\" to keep all; leave a level out to keep none of it",
        ),
        (
            "[backups.docs]\npaths = [\"/x\"]\ndestinations = [\"nas:/b\"]\nkeep = { daily = \"always\" }\n"
                .to_owned(),
            "\"always\" isn't a count",
        ),
        (
            "[backups.docs]\npaths = [\"/x\"]\ndestinations = [\"nas:/b\"]\nkeep = { dayly = 7 }\n"
                .to_owned(),
            "dayly",
        ),
    ] {
        let error = config.parse(&text).unwrap_err().to_string();
        assert!(
            error.starts_with("/etc/heighliner.toml is invalid: "),
            "{error}"
        );
        assert!(error.contains(expected), "{expected}: {error}");
        // Its lines end where its text does, for the CLI's indenting.
        assert_eq!(error, error.trim_end());
    }
}

#[test]
fn edits_keep_comments_and_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let original = format!(
        r#"# What this Node holds.

[replicas.{OTHER}]
# The camera roll.
role = "source"
name = "photos"
path = "~/photos" # relative to home
paused = false # until the disk is in
"#
    );
    fs::write(&path, &original).unwrap();
    let config = file(&path);

    let declared = edit(
        &config,
        &[
            (ITEM, Change::Add(peer("/srv/docs"))),
            (OTHER, Change::Pause(true)),
        ],
    )
    .unwrap();
    assert!(declared.replicas[&OTHER].paused);
    let text = fs::read_to_string(&path).unwrap();
    assert_eq!(
        text,
        format!(
            r#"# What this Node holds.

[replicas.{OTHER}]
# The camera roll.
role = "source"
name = "photos"
path = "~/photos" # relative to home
paused = true # until the disk is in

[replicas.{ITEM}]
name = "docs"
path = "/srv/docs"
role = "peer"
"#
        )
    );

    edit(
        &config,
        &[(OTHER, Change::Pause(false)), (ITEM, Change::Remove)],
    )
    .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
}

#[test]
fn an_edit_that_doesnt_fit_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = file(&path);
    config.create(&Declared::default()).unwrap();
    edit(&config, &[(ITEM, Change::Add(peer("/x")))]).unwrap();
    let before = fs::read_to_string(&path).unwrap();

    assert!(matches!(
        edit(
            &config,
            &[
                (OTHER, Change::Add(peer("/y"))),
                (ITEM, Change::Add(peer("/x")))
            ]
        ),
        Err(Error::Declared(ITEM))
    ));
    assert!(matches!(
        edit(&config, &[(OTHER, Change::Pause(true))]),
        Err(Error::Undeclared(OTHER))
    ));
    assert!(matches!(
        edit(&config, &[(OTHER, Change::Remove)]),
        Err(Error::Undeclared(OTHER))
    ));
    assert_eq!(fs::read_to_string(&path).unwrap(), before);
}

#[test]
fn a_new_file_holds_every_setting_and_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = file(&path);
    let mut replica = Replica::new(AbsPath::new("/srv/x").unwrap(), "x", Role::Mirror);
    replica.excludes = vec![
        ExcludePattern::new("*.tmp").unwrap(),
        ExcludePattern::new("cache").unwrap(),
    ];
    replica.paused = true;
    replica.retention_days = NonZeroU32::new(90);
    replica.adopt = true;
    let mut backup = Backup::new(
        vec![AbsPath::new("/srv/x").unwrap()],
        vec!["nas:/srv/backups".parse().unwrap()],
    );
    backup.excludes = vec!["*.tmp".into()];
    backup.hook = Some("/usr/local/bin/dump-db".into());
    backup.schedule = "hourly".into();
    backup.keep.weekly = Some(crate::backup::Count::Forever);
    let declared = Declared {
        replicas: BTreeMap::from([(ITEM, replica)]),
        backups: BTreeMap::from([(BackupName::new("x").unwrap(), backup)]),
        tvs: BTreeMap::new(),
    };
    config.create(&declared).unwrap();
    let text = config.read().unwrap().unwrap();
    assert!(text.starts_with(HEADER), "{text}");
    assert_eq!(config.parse(&text).unwrap(), declared);
    let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o644);
}

#[test]
fn writes_go_through_symlinks_and_keep_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let checkout = dir.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let target = checkout.join("node.toml");
    fs::write(&target, "# mine\n").unwrap();
    fs::set_permissions(&target, fs::Permissions::from_mode(0o640)).unwrap();
    // A link to a link, the second relative.
    let middle = dir.path().join("middle.toml");
    symlink("checkout/node.toml", &middle).unwrap();
    let link = dir.path().join("config.toml");
    symlink(&middle, &link).unwrap();

    edit(&file(&link), &[(ITEM, Change::Add(peer("/x")))]).unwrap();
    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert!(fs::symlink_metadata(&middle).unwrap().is_symlink());
    let text = fs::read_to_string(&target).unwrap();
    assert!(text.starts_with("# mine\n"), "{text}");
    assert!(text.contains(&ITEM.to_string()), "{text}");
    let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o640);
    // Nothing is left beside it.
    let mut names: Vec<_> = fs::read_dir(&checkout)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["node.toml"]);
}

#[test]
fn a_dangling_symlink_is_written_where_it_points() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("node.toml");
    let link = dir.path().join("config.toml");
    symlink(&target, &link).unwrap();
    file(&link).create(&Declared::default()).unwrap();
    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert!(fs::read_to_string(&target).unwrap().starts_with(HEADER));
}

#[test]
fn a_symlink_loop_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let link = dir.path().join("config.toml");
    symlink(&link, &link).unwrap();
    let error = edit(&file(&link), &[(ITEM, Change::Add(peer("/x")))]).unwrap_err();
    assert!(
        matches!(error, Error::Read { .. } | Error::Write { .. }),
        "{error}"
    );
}

#[test]
fn settings_this_version_cant_write_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = file(&path);
    config.create(&Declared::default()).unwrap();
    let newer: Replica = serde_json::from_value(serde_json::json!({
        "path": "/x", "name": "x", "role": "peer", "backup": "daily",
    }))
    .unwrap();
    let error = edit(&config, &[(ITEM, Change::Add(newer))])
        .unwrap_err()
        .to_string();
    assert!(error.contains("upgrade heighliner there"), "{error}");
    assert_eq!(fs::read_to_string(&path).unwrap(), HEADER);
}

#[test]
fn removing_the_first_replica_keeps_the_files_comments() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = file(&path);
    config.create(&Declared::default()).unwrap();
    edit(&config, &[(ITEM, Change::Add(peer("/x")))]).unwrap();
    assert!(
        fs::read_to_string(&path)
            .unwrap()
            .starts_with(&format!("{HEADER}\n[replicas."))
    );
    edit(&config, &[(ITEM, Change::Remove)]).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), HEADER);

    let original = format!(
        "# My Nodes.\n\n# The first.\n[replicas.{ITEM}]\nname = \"a\"\npath = \"/a\"\nrole = \"peer\"\n\n[replicas.{OTHER}]\nname = \"b\"\npath = \"/b\"\nrole = \"peer\"\n"
    );
    fs::write(&path, &original).unwrap();
    edit(&config, &[(ITEM, Change::Remove)]).unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        format!(
            "# My Nodes.\n\n[replicas.{OTHER}]\nname = \"b\"\npath = \"/b\"\nrole = \"peer\"\n"
        )
    );
}

/// A Keep with no level, for tests to fill in.
fn keep_nothing() -> crate::backup::Keep {
    crate::backup::Keep {
        last: None,
        hourly: None,
        daily: None,
        weekly: None,
        monthly: None,
        yearly: None,
    }
}

#[test]
fn the_default_path_is_in_the_xdg_config_dir() {
    let var = |value: &str| Some(OsString::from(value));
    assert_eq!(
        default_path(var("/xdg"), var("/home/alice")),
        Some(PathBuf::from("/xdg/heighliner/config.toml"))
    );
    // A relative XDG_CONFIG_HOME is ignored, as the spec says.
    for xdg in [None, var(""), var("xdg")] {
        assert_eq!(
            default_path(xdg, var("/home/alice")),
            Some(PathBuf::from("/home/alice/.config/heighliner/config.toml"))
        );
    }
    assert_eq!(default_path(None, None), None);
    assert_eq!(default_path(var("xdg"), var("home")), None);
}

/// A state directory with a config file at the earlier default, and the
/// default path, in a config directory not made yet.
fn old_and_new(dir: &Path) -> (PathBuf, PathBuf) {
    fs::create_dir(dir.join("state")).unwrap();
    let old = old_default(&dir.join("state"));
    fs::write(&old, "# mine\n").unwrap();
    fs::set_permissions(&old, fs::Permissions::from_mode(0o600)).unwrap();
    (old, dir.join("config/heighliner/config.toml"))
}

#[test]
fn preparing_the_default_makes_its_directory_private() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config/heighliner/config.toml");
    prepare_default(&path, &dir.path().join("state/config.toml")).unwrap();
    for dir in [
        dir.path().join("config"),
        dir.path().join("config/heighliner"),
    ] {
        let mode = fs::metadata(dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }
    assert!(!path.exists());
}

#[test]
fn the_old_default_is_moved_to_the_new() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = old_and_new(dir.path());
    prepare_default(&new, &old).unwrap();
    assert!(new.is_file() && !new.is_symlink());
    assert_eq!(fs::read_to_string(&new).unwrap(), "# mine\n");
    assert_eq!(
        fs::metadata(&new).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // A symlink to it is left, for an earlier version run again.
    assert_eq!(fs::read_link(&old).unwrap(), new);
    // Which is the file already moved, as is the symlink once the file is
    // gone.
    prepare_default(&new, &old).unwrap();
    fs::remove_file(&new).unwrap();
    prepare_default(&new, &old).unwrap();
    assert!(!new.exists());
}

#[test]
fn the_old_default_moves_through_a_dangling_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = old_and_new(dir.path());
    let checkout = dir.path().join("checkout");
    fs::create_dir_all(&checkout).unwrap();
    fs::create_dir_all(new.parent().unwrap()).unwrap();
    symlink(checkout.join("node.toml"), &new).unwrap();
    prepare_default(&new, &old).unwrap();
    assert!(new.is_symlink());
    assert_eq!(
        fs::read_to_string(checkout.join("node.toml")).unwrap(),
        "# mine\n"
    );
    assert_eq!(fs::read_link(&old).unwrap(), new);
}

#[test]
fn the_old_default_stays_if_the_new_exists() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = old_and_new(dir.path());
    fs::create_dir_all(new.parent().unwrap()).unwrap();
    fs::write(&new, "# new\n").unwrap();
    prepare_default(&new, &old).unwrap();
    assert_eq!(fs::read_to_string(&old).unwrap(), "# mine\n");
    assert_eq!(fs::read_to_string(&new).unwrap(), "# new\n");

    // Nor if the new is a link to it.
    fs::remove_file(&new).unwrap();
    symlink(&old, &new).unwrap();
    prepare_default(&new, &old).unwrap();
    assert!(!old.is_symlink());
    assert_eq!(fs::read_to_string(&new).unwrap(), "# mine\n");

    // Nor if it's a symlink to some other file, or to itself.
    fs::write(dir.path().join("mine.toml"), "# other\n").unwrap();
    fs::remove_file(&new).unwrap();
    fs::write(&new, "# new\n").unwrap();
    for link in [dir.path().join("mine.toml"), old.clone()] {
        fs::remove_file(&old).unwrap();
        symlink(&link, &old).unwrap();
        prepare_default(&new, &old).unwrap();
        assert_eq!(fs::read_link(&old).unwrap(), link);
        assert_eq!(fs::read_to_string(&new).unwrap(), "# new\n");
    }
}

#[test]
fn an_old_default_symlink_isnt_moved() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = old_and_new(dir.path());
    let mine = dir.path().join("mine.toml");
    fs::rename(&old, &mine).unwrap();
    // Leading to a file or, as to a disk not mounted, nowhere.
    for link in [mine.clone(), dir.path().join("unmounted/mine.toml")] {
        fs::remove_file(&old).unwrap_or_default();
        symlink(&link, &old).unwrap();
        let error = prepare_default(&new, &old).unwrap_err();
        assert!(error.to_string().contains("is a symlink"), "{error}");
        assert_eq!(fs::read_link(&old).unwrap(), link);
        assert!(!new.exists());
    }
}

#[test]
fn a_failed_move_names_the_path_it_failed_at() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = old_and_new(dir.path());
    let missing = dir.path().join("checkout/node.toml");
    fs::create_dir_all(new.parent().unwrap()).unwrap();
    symlink(&missing, &new).unwrap();
    let error = prepare_default(&new, &old).unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with(&format!("{}: ", missing.display())),
        "{error}"
    );
    assert_eq!(fs::read_to_string(&old).unwrap(), "# mine\n");
}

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
    config.edit(&text, &Edits::Replicas(edits.to_vec()))
}

/// Edits the file's Database Declarations as it is now.
fn edit_databases(
    config: &ConfigFile,
    edits: &[(DatabaseId, DatabaseChange)],
) -> Result<Declared, Error> {
    let text = config.read()?.expect("the file exists");
    config.edit(&text, &Edits::Databases(edits.to_vec()))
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
    assert!(declared.databases.is_empty());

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
fn database_declarations_survive_replica_edits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = file(&path);
    let text = r#"[databases.brain]
id = "dd7d9254-577f-44a8-a71c-2b25ec016a71" # shared identity

[databases.notes_2-old]
id = "c174f5fb-bb79-4b9e-aece-f37ab5b866ba"
paused = true
"#;
    fs::write(&path, text).unwrap();
    let databases = config.parse(text).unwrap().databases;
    assert_eq!(databases.len(), 2);
    let brain = &databases[&DatabaseName::new("brain").unwrap()];
    assert_eq!(brain.id.to_string(), "dd7d9254-577f-44a8-a71c-2b25ec016a71");
    assert!(!brain.paused);
    assert!(databases[&DatabaseName::new("notes_2-old").unwrap()].paused);

    edit(&config, &[(ITEM, Change::Add(peer("/docs")))]).unwrap();
    edit(&config, &[(ITEM, Change::Pause(true))]).unwrap();
    let written = config.read().unwrap().unwrap();
    assert!(written.contains(text), "{written}");
    assert_eq!(config.parse(&written).unwrap().databases, databases);
}

#[test]
fn database_names_are_safe_local_names() {
    let config = file(Path::new("config.toml"));
    assert!(DatabaseName::new("a".repeat(128)).is_ok());
    assert!(DatabaseName::new("a".repeat(129)).is_err());
    for name in [
        "",
        "_users",
        "_replicator",
        "_global_changes",
        "1db",
        "Brain",
        "aB",
        "a.b",
        "a/b",
        "a%2fb",
        "a?b",
        "a#b",
        "a b",
        "aé",
        "../db",
    ] {
        let text = format!("[databases.'{name}']\nid = '{ITEM}'");
        let error = config.parse(&text).unwrap_err().to_string();
        assert!(
            error.contains("invalid database name") && error.contains(name),
            "{error}"
        );
    }
}

#[test]
fn a_database_id_can_have_only_one_local_name() {
    let config = file(Path::new("config.toml"));
    let id = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
    for alias in [id.to_owned(), id.to_uppercase(), id.replace('-', "")] {
        let text = format!("[databases.brain]\nid = '{id}'\n[databases.notes]\nid = '{alias}'");
        let error = config.parse(&text).unwrap_err().to_string();
        for expected in ["databases.brain", "databases.notes", id] {
            assert!(error.contains(expected), "{error}");
        }
    }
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
sqlite = ["~/.local/share/app/*.db", "/srv/db/main.sqlite"]
schedule = "hourly"
keep = { last = 3, yearly = "forever" }

[backups.photos]
paths = ["/srv/photos"]
destinations = ["nas:/srv/backups"]

[backups.knowledge]
databases = ["notes", "tasks"]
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
    docs.sqlite = vec![
        path("/home/alice/.local/share/app/*.db"),
        path("/srv/db/main.sqlite"),
    ];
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
    let mut knowledge = Backup::new(vec![], vec!["nas:/srv/backups".parse().unwrap()]);
    knowledge.databases = ["notes", "tasks"]
        .map(|name| DatabaseName::new(name).unwrap())
        .to_vec();
    assert_eq!(
        declared.backups,
        BTreeMap::from([
            (BackupName::new("docs").unwrap(), docs),
            (BackupName::new("knowledge").unwrap(), knowledge),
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
        ("[databases.brain]".into(), "missing field `id`"),
        (format!("databases.brain = ['{ITEM}', false, true]"), "table"),
        (r#"databases."a.b\nc" = []"#.into(), r#"databases."a.b\nc": expected a table"#),
        ("[databases.brain]\nid = 'abc'".into(), "databases.brain.id: invalid database ID"),
        ("[databases.brain]\nid = '00000000-0000-0000-0000-000000000000'".into(), "nil UUID"),
        (format!("[databases.brain]\nid = '{ITEM}'\npaused = 'yes'"), "boolean"),
        (format!("[databases.brain]\nid = '{ITEM}'\nrole = 'peer'"), "role"),
        (format!("[databases.brain]\nid = '{ITEM}'\n[databases.'brain']\nid = '{OTHER}'"), "duplicate key"),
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
        ("[links]\n' ' = 'https://example.org'".into(), "links: a link needs a name"),
        ("[links]\nBad = \"javascript:alert(1)\"".into(), "links.Bad: expected an absolute HTTP or HTTPS URL"),
        ("[links]\nBad = \"/relative\"".into(), "links.Bad: expected an absolute HTTP or HTTPS URL"),
        ("[backup]\n".to_owned(), "backup"),
        (
            "[backups.x]\ndestinations = [\"nas:/b\"]\n".to_owned(),
            "backups.x.paths: it needs at least one, or a database",
        ),
        (
            "[backups.x]\ndatabases = [\"Notes\"]\ndestinations = [\"nas:/b\"]\n".to_owned(),
            "backups.x.databases: invalid database name",
        ),
        (
            "[backups.x]\ndatabases = [\"a\", \"a\"]\ndestinations = [\"nas:/b\"]\n".to_owned(),
            "backups.x.databases: a is named twice",
        ),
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
    backup.sqlite = vec![AbsPath::new("/srv/x/*.db").unwrap()];
    backup.schedule = "hourly".into();
    backup.keep.weekly = Some(crate::backup::Count::Forever);
    let mut databases = Backup::new(vec![], vec!["nas:/srv/backups".parse().unwrap()]);
    databases.databases = vec![DatabaseName::new("notes").unwrap()];
    let declared = Declared {
        replicas: BTreeMap::from([(ITEM, replica)]),
        backups: BTreeMap::from([
            (BackupName::new("x").unwrap(), backup),
            (BackupName::new("y").unwrap(), databases),
        ]),
        ..Default::default()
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

#[test]
fn the_default_directory_is_made_private() {
    let dir = tempfile::tempdir().unwrap();
    make_default_dir(&dir.path().join("config/heighliner")).unwrap();
    for dir in [
        dir.path().join("config"),
        dir.path().join("config/heighliner"),
    ] {
        let mode = fs::metadata(dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }
    // And is left as it is if it's there.
    make_default_dir(&dir.path().join("config/heighliner")).unwrap();
}

const BRAIN: &str = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
const NOTES: &str = "c174f5fb-bb79-4b9e-aece-f37ab5b866ba";

fn db_id(id: &str) -> DatabaseId {
    id.parse().unwrap()
}

fn db_name(name: &str) -> DatabaseName {
    DatabaseName::new(name).unwrap()
}

#[test]
fn database_edits_keep_comments_order_and_other_settings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let original = format!(
        r#"# What this Node holds.

[replicas.{ITEM}]
name = "docs"
path = "/srv/docs"
role = "peer"

# Shared with the laptop.
[databases.brain]
id = "{BRAIN}" # made on the desktop
paused = false # until it's caught up

[tvs.den]
address = "192.168.1.50"

[links]
Jellyfin = "http://media:8096"
"#
    );
    fs::write(&path, &original).unwrap();
    let config = file(&path);

    let declared = edit_databases(
        &config,
        &[
            (db_id(NOTES), DatabaseChange::Add(db_name("notes"))),
            (db_id(BRAIN), DatabaseChange::Pause(true)),
        ],
    )
    .unwrap();
    assert!(declared.databases[&db_name("brain")].paused);
    assert_eq!(declared.databases[&db_name("notes")].id, db_id(NOTES));
    assert_eq!(declared.tvs.len(), 1);
    assert_eq!(declared.menu.links.len(), 1);
    let text = fs::read_to_string(&path).unwrap();
    assert!(
        text.contains(&format!(
            "# Shared with the laptop.\n[databases.brain]\nid = \"{BRAIN}\" # made on the desktop\npaused = true # until it's caught up\n"
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!("[databases.notes]\nid = \"{NOTES}\"\n")),
        "{text}"
    );
    assert_eq!(config.parse(&text).unwrap(), declared);

    edit_databases(
        &config,
        &[
            (db_id(BRAIN), DatabaseChange::Pause(false)),
            (db_id(NOTES), DatabaseChange::Remove),
        ],
    )
    .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
}

#[test]
fn the_first_database_keeps_the_files_comments_above_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    fs::write(&path, "# What this Node holds.\n").unwrap();
    let config = file(&path);
    edit_databases(
        &config,
        &[(db_id(BRAIN), DatabaseChange::Add(db_name("brain")))],
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        format!("# What this Node holds.\n\n[databases.brain]\nid = \"{BRAIN}\"\n")
    );
    // Resuming what isn't paused leaves the file as it was.
    edit_databases(&config, &[(db_id(BRAIN), DatabaseChange::Pause(false))]).unwrap();
    edit_databases(&config, &[(db_id(BRAIN), DatabaseChange::Remove)]).unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "# What this Node holds.\n"
    );
}

#[test]
fn inline_database_declarations_can_be_edited() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        format!("databases = {{ brain = {{ id = \"{BRAIN}\" }} }}\n"),
    )
    .unwrap();
    let config = file(&path);
    let declared = edit_databases(
        &config,
        &[
            (db_id(BRAIN), DatabaseChange::Pause(true)),
            (db_id(NOTES), DatabaseChange::Add(db_name("notes"))),
        ],
    )
    .unwrap();
    assert!(declared.databases[&db_name("brain")].paused);
    let declared = edit_databases(&config, &[(db_id(BRAIN), DatabaseChange::Remove)]).unwrap();
    assert_eq!(
        declared.databases.keys().collect::<Vec<_>>(),
        [&db_name("notes")]
    );
    let text = fs::read_to_string(&path).unwrap();
    assert_eq!(config.parse(&text).unwrap(), declared);
}

#[test]
fn a_database_edit_that_doesnt_fit_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    fs::write(&path, format!("[databases.brain]\nid = \"{BRAIN}\"\n")).unwrap();
    let config = file(&path);
    let before = fs::read_to_string(&path).unwrap();

    // Neither the UUID under another name, nor the name for another UUID.
    let error = edit_databases(
        &config,
        &[(db_id(BRAIN), DatabaseChange::Add(db_name("notes")))],
    )
    .unwrap_err();
    assert!(
        matches!(&error, Error::DatabaseDeclared { id, name } if *id == db_id(BRAIN) && name.as_str() == "brain"),
        "{error}"
    );
    let error = edit_databases(
        &config,
        &[
            (db_id(NOTES), DatabaseChange::Add(db_name("notes"))),
            (
                db_id(ITEM.to_string().as_str()),
                DatabaseChange::Add(db_name("brain")),
            ),
        ],
    )
    .unwrap_err();
    assert!(
        matches!(&error, Error::NameTaken { name, id } if name.as_str() == "brain" && *id == db_id(BRAIN)),
        "{error}"
    );
    assert!(
        error.to_string().contains("choose another local name"),
        "{error}"
    );
    for change in [DatabaseChange::Pause(true), DatabaseChange::Remove] {
        let error = edit_databases(&config, &[(db_id(NOTES), change)]).unwrap_err();
        assert!(
            matches!(error, Error::DatabaseUndeclared(id) if id == db_id(NOTES)),
            "{error}"
        );
    }
    assert_eq!(fs::read_to_string(&path).unwrap(), before);
}

#[test]
fn a_database_added_to_a_written_section_leaves_the_files_end_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = file(&path);
    for original in [
        "databases = {}\n# The end.\n".to_owned(),
        format!(
            "[databases]\n\n[replicas.{ITEM}]\nname = \"docs\"\npath = \"/srv/docs\"\nrole = \"peer\"\n# The end.\n"
        ),
    ] {
        fs::write(&path, &original).unwrap();
        edit_databases(
            &config,
            &[(db_id(BRAIN), DatabaseChange::Add(db_name("brain")))],
        )
        .unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.ends_with("# The end.\n"), "{text}");
        edit_databases(&config, &[(db_id(BRAIN), DatabaseChange::Remove)]).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }
}

fn port(port: u16) -> NonZeroU16 {
    NonZeroU16::new(port).unwrap()
}

#[test]
fn app_edits_keep_the_rest_of_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let original = r#"# What this Node holds.

[links]
Jellyfin = "http://media:8096" # not on this Node

[apps.gallery]
port = 7241
local_port = 8000
"#;
    fs::write(&path, original).unwrap();
    let config = file(&path);
    let name = AppName::new("Pose capture").unwrap();
    let add =
        |name: &AppName, local| config.add_app(&fs::read_to_string(&path).unwrap(), name, local);

    let declared = add(&name, port(8471)).unwrap();
    let app = declared.menu.apps[&name];
    assert_eq!(app.local_port, port(8471));
    assert_eq!(declared.menu.apps.len(), 2);
    let text = fs::read_to_string(&path).unwrap();
    assert_eq!(
        text,
        format!(
            "{original}\n[apps.\"Pose capture\"]\nport = {}\nlocal_port = 8471\n",
            app.port
        )
    );
    assert_eq!(config.parse(&text).unwrap(), declared);

    // Added again alike, it works even where the file can't be written.
    let readonly = |readonly| {
        let mut permissions = fs::metadata(dir.path()).unwrap().permissions();
        permissions.set_readonly(readonly);
        fs::set_permissions(dir.path(), permissions).unwrap();
    };
    readonly(true);
    let again = add(&name, port(8471));
    readonly(false);
    assert_eq!(again.unwrap(), declared);
    let error = add(&name, port(8472)).unwrap_err().to_string();
    assert!(
        error.contains("localhost port 8471")
            && error.contains("heighliner app remove \"Pose capture\""),
        "{error}"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), text);

    config.remove_app(&text, &name).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
    let error = config.remove_app(original, &name).unwrap_err();
    assert!(matches!(error, Error::AppUndeclared(_)), "{error}");
}

#[test]
fn apps_that_cant_be_served_are_refused() {
    let config = file(Path::new("config.toml"));
    for (text, expected) in [
        ("[apps.a]\nport = 80\nlocal_port = 1", "from 7200 to 7299"),
        ("[apps.a]\nport = 7200\nlocal_port = 0", "nonzero"),
        ("[apps.a]\nport = 7200", "local_port"),
        ("[apps.a]\nport = 7200\nlocal_port = 1\nhost = 'x'", "host"),
        ("[apps.'a/b']\nport = 7200\nlocal_port = 1", "apps.a/b"),
        (
            "[apps.a]\nport = 7200\nlocal_port = 1\n[apps.b]\nport = 7200\nlocal_port = 2",
            "apps.b.port: 7200 is already apps.a's",
        ),
        ("apps = { a = [7200, 1] }", "expected a table"),
    ] {
        let error = config.parse(text).unwrap_err().to_string();
        assert!(error.contains(expected), "{text}: {error}");
    }
}

#[test]
fn cloud_folders_are_read_and_recovered() {
    let dir = tempfile::tempdir().unwrap();
    let config = file(&dir.path().join("config.toml"));
    let text = r#"
[clouds.gdrive]
service = "drive"
path = "~/gdrive"

[clouds.work]
service = "dropbox"
path = "/srv/work"
folder = "Teams/a"
excludes = ["*.iso"]
every_minutes = 30
paused = true
client_id_file = "/run/secrets/id"
client_secret_file = "~/secret"
"#;
    let declared = config.parse(text).unwrap();
    let folder = |name: &str| &declared.clouds.folders[&CloudName::new(name).unwrap()];
    assert_eq!(folder("gdrive").every_minutes.get(), 5);
    assert!(!folder("gdrive").paused);
    assert_eq!(folder("work").folder, "Teams/a");
    config.create(&declared).unwrap();
    assert_eq!(
        config.parse(&config.read().unwrap().unwrap()).unwrap(),
        declared
    );
}

#[test]
fn cloud_folders_that_cant_sync_are_refused() {
    let config = file(Path::new("config.toml"));
    let replica = "[replicas.0f8fad5b-d9cb-469f-a165-70867728950e]\nname = 'docs'\npath = '/a/docs'\nrole = 'peer'\n";
    for (settings, expected) in [
        ("path = '/a'", "service"),
        ("service = 'drive'", "path"),
        ("service = 'drive,x'\npath = '/b'", "clouds.g.service"),
        ("service = 'drive'\npath = 'b'", "clouds.g.path"),
        (
            "service = 'drive'\npath = '/b'\nfolder = '/x'",
            "clouds.g.folder",
        ),
        (
            "service = 'drive'\npath = '/b'\nexcludes = ['']",
            "clouds.g.excludes",
        ),
        (
            "service = 'drive'\npath = '/b'\nevery_minutes = 0",
            "nonzero",
        ),
        (
            "service = 'drive'\npath = '/b'\nclient_id_file = '/x'",
            "client_secret_file",
        ),
        ("service = 'drive'\npath = '/b'\nmount = true", "mount"),
        (
            "service = 'drive'\npath = '/a'",
            "overlaps the replica of docs at /a/docs",
        ),
        (
            "service = 'drive'\npath = '/b'\n[clouds.h]\nservice = 'drive'\npath = '/b/c'",
            "clouds.h.path: overlaps clouds.g's",
        ),
    ] {
        let text = format!("{replica}[clouds.g]\n{settings}");
        let error = config.parse(&text).unwrap_err().to_string();
        assert!(error.contains(expected), "{settings}: {error}");
    }
}

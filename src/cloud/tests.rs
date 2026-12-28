use super::*;

fn folder(path: &str) -> CloudFolder {
    CloudFolder::new(
        Service::new("drive").unwrap(),
        AbsPath::new(path.to_owned()).unwrap(),
    )
}

#[test]
fn names_can_name_a_directory_and_an_rclone_remote() {
    for name in ["gdrive", "g", "work-docs_2"] {
        assert!(CloudName::new(name).is_ok(), "{name}");
    }
    for name in ["", "-g", "g-", "G", "a:b", "a/b", "..", "a,b", "a b"] {
        assert!(CloudName::new(name).is_err(), "{name}");
    }
}

#[test]
fn a_folder_stays_within_the_account() {
    let mut cloud = folder("/home/alice/gdrive");
    for within in ["", "work", "work/2026", "a b: c"] {
        cloud.folder = within.to_owned();
        assert_eq!(cloud.check(), Ok(()), "{within}");
    }
    for outside in ["/work", "work/", "..", "a/../b", "a//b", "a\nb"] {
        cloud.folder = outside.to_owned();
        assert!(cloud.check().is_err(), "{outside:?}");
    }
}

#[test]
fn cloud_folders_cant_share_a_directory() {
    let named = |name: &str, path: &str| (CloudName::new(name).unwrap(), folder(path));
    let clouds = |folders: Vec<_>| NodeClouds {
        folders: folders.into_iter().collect(),
    };
    let apart = clouds(vec![named("a", "/home/x"), named("b", "/home/xy")]);
    assert_eq!(apart.check(), Ok(()));
    let nested = clouds(vec![named("a", "/home/x"), named("b", "/home/x/y")]);
    assert_eq!(
        nested.check().unwrap_err(),
        "clouds.b.path: overlaps clouds.a's"
    );
}

#[test]
fn a_failure_is_a_problem_once_it_lasts_or_needs_the_user() {
    let at = |minutes: u64| Timestamp::from_millis(minutes * 60_000);
    let state = |kind, synced_at| CloudState {
        synced_at,
        trouble: Some(Trouble {
            kind,
            message: "offline".into(),
            since: at(100),
        }),
        ..Default::default()
    };
    let offline = state(TroubleKind::Failed, Some(at(95)));
    assert_eq!(offline.problem(at(159)), None);
    assert!(offline.problem(at(160)).is_some());
    // One that never synced holds nothing yet, which can't wait.
    assert!(state(TroubleKind::Failed, None).problem(at(100)).is_some());
    for kind in [
        TroubleKind::Login,
        TroubleKind::Approval,
        TroubleKind::Disabled,
    ] {
        assert!(state(kind, Some(at(95))).problem(at(100)).is_some());
    }
}

use std::time::Duration;

use super::fake::FakeTv;
use super::*;

const WAIT: Duration = Duration::from_secs(5);

struct Fixture {
    tv: FakeTv,
    tvs: Tvs,
    name: TvName,
    declared: Tv,
    state_dir: tempfile::TempDir,
}

async fn fixture() -> Fixture {
    let tv = FakeTv::start().await;
    let state_dir = tempfile::tempdir().unwrap();
    let tvs = Tvs::plain(state_dir.path(), tv.addr.port());
    Fixture {
        declared: Tv {
            address: Ipv4Addr::LOCALHOST,
        },
        tv,
        tvs,
        name: TvName::new("living-room").unwrap(),
        state_dir,
    }
}

fn press(buttons: &[Button]) -> Action {
    Action::Press {
        buttons: buttons.to_vec(),
    }
}

fn text(delete: u32, text: &str, enter: bool) -> Action {
    Action::Text {
        delete,
        text: text.to_owned(),
        enter,
    }
}

impl Fixture {
    async fn act(&self, action: Action) -> Result<(), Error> {
        tokio::time::timeout(WAIT, self.tvs.act(&self.name, &self.declared, action))
            .await
            .unwrap()
    }

    /// Pairs, accepting the TV's prompt.
    async fn pair(&self) {
        self.pair_without_waiting_for_apps().await;
        let mut page = self.tvs.watch(&self.name, &self.declared);
        tokio::time::timeout(WAIT, async {
            while !matches!(page.state(), TvState::On { apps, .. } if !apps.is_empty()) {
                page.changed().await;
            }
        })
        .await
        .unwrap();
    }

    async fn pair_without_waiting_for_apps(&self) {
        let pressing = self
            .tvs
            .act(&self.name, &self.declared, press(&[Button::Home]));
        let accepting = async {
            while self.tv.screen().prompts == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            self.tv.accept();
        };
        let (pressed, ()) = tokio::time::timeout(WAIT, async { tokio::join!(pressing, accepting) })
            .await
            .unwrap();
        pressed.unwrap();
    }

    /// The buttons pressed, once there are `count` of them: presses aren't
    /// answered, so they arrive after they're sent.
    async fn presses(&self, count: usize) -> Vec<String> {
        tokio::time::timeout(WAIT, async {
            loop {
                let presses = self.tv.screen().presses.clone();
                if presses.len() >= count {
                    return presses;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    fn saved(&self) -> serde_json::Value {
        let path = self.state_dir.path().join(PAIRINGS_FILE);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }
}

#[test]
fn tv_names_are_like_backup_names() {
    assert!(TvName::new("living-room.2").is_ok());
    assert!(TvName::new("Living Room").is_err());
    assert!(TvName::new("-tv").is_err());
    assert!(TvName::new("").is_err());
}

#[test]
fn macs_are_read_strictly_and_written_plainly() {
    let mac: Mac = "a0:B1:c2:d3:e4:f5".parse().unwrap();
    assert_eq!(mac.to_string(), "a0:b1:c2:d3:e4:f5");
    assert_eq!("a0-b1-c2-d3-e4-f5".parse(), Ok(mac));
    for bad in [
        "",
        "a0:b1:c2:d3:e4",
        "a0:b1:c2:d3:e4:f5:06",
        "a0:b1:c2:d3:e4:f",
        "g0:b1:c2:d3:e4:f5",
    ] {
        assert!(bad.parse::<Mac>().is_err(), "{bad}");
    }
}

#[test]
fn magic_packets_repeat_the_mac_after_six_ff_bytes() {
    let packet = magic_packet(&"a0:b1:c2:d3:e4:f5".parse().unwrap());
    assert_eq!(packet.len(), 102);
    assert_eq!(&packet[..6], &[0xff; 6]);
    assert_eq!(&packet[96..], &[0xa0, 0xb1, 0xc2, 0xd3, 0xe4, 0xf5]);
}

#[tokio::test]
async fn first_use_pairs_and_saves_the_key_and_macs() {
    let f = fixture().await;
    f.pair().await;
    assert_eq!(f.presses(1).await, ["HOME"]);
    let saved = f.saved();
    assert_eq!(saved["living-room"]["key"], "key-1");
    assert_eq!(
        saved["living-room"]["macs"],
        serde_json::json!(["a0:b1:c2:d3:e4:f5", "a0:b1:c2:d3:e4:f6"])
    );
    let mode = std::fs::metadata(f.state_dir.path().join(PAIRINGS_FILE))
        .unwrap()
        .permissions();
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(&mode) & 0o777,
        0o600
    );
}

#[tokio::test]
async fn one_connection_serves_commands_until_idle() {
    let f = fixture().await;
    f.pair().await;
    f.act(press(&[Button::Up, Button::Ok])).await.unwrap();
    f.act(Action::Input {
        id: "HDMI_2".to_owned(),
    })
    .await
    .unwrap();
    assert_eq!(f.presses(3).await, ["HOME", "UP", "ENTER"]);
    let screen = f.tv.screen();
    assert_eq!(screen.input, "HDMI_2");
    assert_eq!(screen.connections, 1);
    assert_eq!(screen.prompts, 1);
}

#[tokio::test]
async fn a_saved_key_pairs_without_a_prompt() {
    let f = fixture().await;
    f.pair().await;
    // Another daemon, with the same state directory.
    let tvs = Tvs::plain(f.state_dir.path(), f.tv.addr.port());
    tokio::time::timeout(WAIT, tvs.act(&f.name, &f.declared, press(&[Button::Back])))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.tv.screen().prompts, 1);
    assert_eq!(f.presses(2).await, ["HOME", "BACK"]);
}

#[tokio::test]
async fn a_denied_prompt_says_so() {
    let f = fixture().await;
    f.tv.screen().deny = true;
    let error = tokio::time::timeout(
        WAIT,
        f.tvs.act(&f.name, &f.declared, press(&[Button::Home])),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(error.to_string().contains("turned down pairing"), "{error}");
}

#[tokio::test]
async fn inputs_are_listed() {
    let f = fixture().await;
    f.pair().await;
    let inputs = f.tvs.inputs(&f.name, &f.declared).await.unwrap();
    assert_eq!(
        inputs,
        [
            Input {
                id: "HDMI_1".into(),
                label: "HDMI 1".into(),
                connected: Some(true)
            },
            Input {
                id: "HDMI_2".into(),
                label: "Console".into(),
                connected: Some(false)
            },
        ]
    );
}

#[tokio::test]
async fn text_goes_to_the_open_keyboard_or_is_refused() {
    let f = fixture().await;
    f.pair().await;
    let error = f.act(text(0, "hi", false)).await.unwrap_err();
    assert!(
        error.to_string().contains("Keyboard is not open"),
        "{error}"
    );
    f.tv.screen().text = Some(String::new());
    f.act(text(0, "helo", false)).await.unwrap();
    f.act(text(2, "llo", true)).await.unwrap();
    assert_eq!(f.tv.screen().text.as_deref(), Some("hello\n"));
    let long = "x".repeat(MAX_TEXT + 1);
    assert!(matches!(
        f.act(text(0, &long, false)).await,
        Err(Error::TooLong)
    ));
}

#[tokio::test]
async fn an_unreachable_tv_says_it_is_off() {
    let f = fixture().await;
    f.tv.turn_off();
    let error = tokio::time::timeout(
        WAIT,
        f.tvs.act(&f.name, &f.declared, press(&[Button::Home])),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
}

#[tokio::test]
async fn a_tv_in_standby_is_off() {
    let f = fixture().await;
    f.pair().await;
    // A new connection finds it in standby.
    f.tv.screen().standby = true;
    let tvs = Tvs::plain(f.state_dir.path(), f.tv.addr.port());
    let error = tokio::time::timeout(WAIT, tvs.act(&f.name, &f.declared, press(&[Button::Home])))
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("standby"), "{error}");
}

#[tokio::test]
async fn turning_on_needs_a_known_mac() {
    let f = fixture().await;
    f.tv.turn_off();
    let error = f.act(Action::On).await.unwrap_err();
    assert!(matches!(error, Error::NoMac(_)), "{error}");
}

#[tokio::test]
async fn turning_on_one_in_standby_learns_its_mac_and_wakes_it() {
    let f = fixture().await;
    f.tv.screen().key = Some("known".to_owned());
    f.tv.screen().standby = true;
    std::fs::write(
        f.state_dir.path().join(PAIRINGS_FILE),
        r#"{"living-room":{"key":"known"}}"#,
    )
    .unwrap();
    let tvs = Tvs::plain(f.state_dir.path(), f.tv.addr.port());
    let turning_on = tvs.act(&f.name, &f.declared, Action::On);
    // It comes on only once found in standby, so On has to wake it.
    let mut watcher = tvs.watch(&f.name, &f.declared);
    let waking = async {
        while !matches!(
            watcher.changed().await,
            TvState::Waking | TvState::Off { .. }
        ) {}
        assert!(
            !tvs.pairings
                .get(&f.name, f.declared.address)
                .macs
                .is_empty()
        );
        f.tv.screen().standby = false;
    };
    // Long enough for a retry to find it in standby, then on.
    let (turned_on, ()) =
        tokio::time::timeout(WAKE_TIMEOUT, async { tokio::join!(turning_on, waking) })
            .await
            .unwrap();
    // Where nothing can be broadcast, as in a build sandbox, it can't wake.
    assert!(
        matches!(turned_on, Ok(()) | Err(Error::Wake(_))),
        "{turned_on:?}"
    );
}

#[tokio::test]
async fn waking_survives_the_requesting_page_and_hides_retries_from_other_pages() {
    let f = fixture().await;
    f.pair().await;
    let mut page = f.tvs.watch(&f.name, &f.declared);
    f.tv.turn_off();
    assert!(matches!(page.changed().await, TvState::Off { .. }));
    let session = f.tvs.session(&f.name, &f.declared);
    tokio::select! {
        result = session.wait_for_wake(WAKE_TIMEOUT) => panic!("{result:?}"),
        state = page.changed() => assert_eq!(state, &TvState::Waking),
    }
    drop(page);
    let mut other = f.tvs.watch(&f.name, &f.declared);
    assert_eq!(other.state(), &TvState::Waking);
    let mut states = session.state.subscribe();
    tokio::time::timeout(WAIT, states.wait_for(|c| c.link.failed()))
        .await
        .unwrap()
        .unwrap();
    f.tv.screen().off = false;
    assert!(matches!(
        tokio::time::timeout(WAIT, other.changed()).await.unwrap(),
        TvState::On { .. }
    ));
}

#[tokio::test]
async fn a_wake_timeout_restores_off_and_keeps_retrying() {
    let f = fixture().await;
    f.pair().await;
    let mut page = f.tvs.watch(&f.name, &f.declared);
    f.tv.turn_off();
    assert!(matches!(page.changed().await, TvState::Off { .. }));
    let session = f.tvs.session(&f.name, &f.declared);
    let observe = async {
        assert_eq!(page.changed().await, &TvState::Waking);
        assert!(matches!(page.changed().await, TvState::Off { .. }));
    };
    let (result, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(session.wait_for_wake(Duration::from_millis(100)), observe)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::DidNotWake(_))));
    f.tv.screen().off = false;
    assert!(matches!(
        tokio::time::timeout(WAIT, page.changed()).await.unwrap(),
        TvState::On { .. }
    ));
}

#[tokio::test]
async fn a_tv_in_use_that_goes_into_standby_is_off() {
    let f = fixture().await;
    f.pair().await;
    let mut watcher = f.tvs.watch(&f.name, &f.declared);
    f.tv.screen().standby = true;
    let state = tokio::time::timeout(CHECK_EVERY + WAIT, watcher.changed())
        .await
        .unwrap();
    assert!(matches!(state, TvState::Off { why, .. } if why == IN_STANDBY));
}

#[tokio::test]
async fn a_tv_in_use_that_stops_answering_is_off() {
    let f = fixture().await;
    f.pair().await;
    let mut watcher = f.tvs.watch(&f.name, &f.declared);
    f.tv.screen().silent = true;
    let state = tokio::time::timeout(
        CHECK_EVERY + webos::REQUEST_TIMEOUT + WAIT,
        watcher.changed(),
    )
    .await
    .unwrap();
    assert!(matches!(state, TvState::Off { why, .. } if why == "the TV stopped answering"));
}

#[tokio::test]
async fn turning_on_one_already_on_needs_no_mac() {
    let f = fixture().await;
    f.tv.screen().key = Some("known".to_owned());
    std::fs::write(
        f.state_dir.path().join(PAIRINGS_FILE),
        r#"{"living-room":{"key":"known"}}"#,
    )
    .unwrap();
    let tvs = Tvs::plain(f.state_dir.path(), f.tv.addr.port());
    tokio::time::timeout(WAIT, tvs.act(&f.name, &f.declared, Action::On))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_watching_page_sees_the_tv_turn_off_and_come_back() {
    let f = fixture().await;
    f.pair().await;
    let mut watcher = f.tvs.watch(&f.name, &f.declared);
    assert!(matches!(watcher.state(), TvState::On { .. }));
    f.act(Action::Off).await.unwrap();
    let state = tokio::time::timeout(WAIT, watcher.changed()).await.unwrap();
    assert!(matches!(state, TvState::Off { why, .. } if why == "it was turned off"));
    // It comes back on, as Wake-on-LAN would have it.
    f.tv.screen().off = false;
    let state = tokio::time::timeout(WAIT, async {
        loop {
            if let TvState::On { inputs, .. } = watcher.changed().await {
                return inputs.clone();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(state.len(), 2);
    assert_eq!(f.tv.screen().connections, 2);
}

#[tokio::test]
async fn a_changed_address_gets_a_new_connection() {
    let f = fixture().await;
    f.pair().await;
    let moved = Tv {
        address: Ipv4Addr::new(127, 0, 0, 2),
    };
    let old = f.tvs.session(&f.name, &f.declared);
    let new = f.tvs.session(&f.name, &moved);
    assert!(!Arc::ptr_eq(&old, &new));
    assert!(Arc::ptr_eq(&new, &f.tvs.session(&f.name, &moved)));
    assert_eq!(new.state.borrow().menus, Menus::default());
    assert_eq!(
        f.tvs.pairings.get(&f.name, moved.address),
        Pairing::default()
    );
    assert!(f.tvs.apps(&f.name, &moved).await.is_err());
    assert!(f.tvs.inputs(&f.name, &moved).await.is_err());
    new.update_pairing(|pairing| pairing.key = Some("replacement".into()));
    old.update_pairing(|pairing| pairing.key = Some("old".into()));
    let saved = Pairings::open(f.state_dir.path()).get(&f.name, moved.address);
    assert_eq!(saved.key.as_deref(), Some("replacement"));
    assert!(saved.macs.is_empty());
    assert_eq!(saved.menus, Menus::default());
}

#[tokio::test]
async fn a_denied_prompt_isnt_shown_again_until_asked() {
    let f = fixture().await;
    f.tv.screen().deny = true;
    let mut watcher = f.tvs.watch(&f.name, &f.declared);
    let state = tokio::time::timeout(WAIT, async {
        loop {
            if let TvState::Off { why, .. } = watcher.changed().await {
                return why.clone();
            }
        }
    })
    .await
    .unwrap();
    assert!(state.contains("turned down pairing"), "{state}");
    // Longer than a retry would wait.
    tokio::time::sleep(RETRY * 2).await;
    assert_eq!(f.tv.screen().prompts, 1);
    // A command asks again.
    f.pair().await;
    assert_eq!(f.tv.screen().prompts, 2);
}

#[tokio::test]
async fn a_failed_command_tries_again_rather_than_repeat_its_reason() {
    let f = fixture().await;
    f.pair().await;
    f.presses(1).await;
    let mut watcher = f.tvs.watch(&f.name, &f.declared);
    f.tv.turn_off();
    // Off, the page's session keeps retrying.
    tokio::time::timeout(WAIT, async {
        while !matches!(watcher.changed().await, TvState::Off { .. }) {}
    })
    .await
    .unwrap();
    assert!(f.act(press(&[Button::Up])).await.is_err());
    f.tv.screen().off = false;
    f.act(press(&[Button::Down])).await.unwrap();
    assert_eq!(f.presses(2).await, ["HOME", "DOWN"]);
    drop(watcher);
}

#[test]
fn pairings_saved_after_a_failed_write() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    // Missing, the directory can't take the file.
    let pairings = Pairings::open(&state_dir);
    let name = TvName::new("tv").unwrap();
    pairings.update(&name, |pairing| pairing.key = Some("k".to_owned()));
    std::fs::create_dir(&state_dir).unwrap();
    // Unchanged, but not yet saved.
    pairings.update(&name, |pairing| pairing.key = Some("k".to_owned()));
    let reopened = Pairings::open(&state_dir);
    assert_eq!(
        reopened.get(&name, Ipv4Addr::LOCALHOST).key.as_deref(),
        Some("k")
    );
}

#[tokio::test]
async fn a_failed_tls_handshake_does_not_report_the_tv_as_off() {
    use tokio::io::AsyncWriteExt;
    let f = fixture().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tvs = Tvs::with_transport(
        f.state_dir.path(),
        Transport::tls_on(listener.local_addr().unwrap().port()),
    );
    let rejecting = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let _ = tcp.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
        }
    });
    let mut watcher = tvs.watch(&f.name, &f.declared);
    tokio::time::timeout(WAIT, async {
        while !matches!(watcher.changed().await, TvState::TlsFailed { .. }) {}
        let error = tvs.inputs(&f.name, &f.declared).await.unwrap_err();
        assert!(
            error.to_string().starts_with("TLS handshake with "),
            "{error}"
        );
    })
    .await
    .unwrap();
    rejecting.abort();
}

#[tokio::test]
async fn only_successful_launches_reorder_apps_even_after_a_restart() {
    let f = fixture().await;
    f.pair().await;
    let apps = f.tvs.apps(&f.name, &f.declared).await.unwrap();
    assert_eq!(apps.len(), 2);
    assert_eq!(apps[0].id, "hulu");
    f.act(Action::App {
        id: "netflix".into(),
    })
    .await
    .unwrap();
    f.tv.screen().refuse_apps = true;
    assert!(f.act(Action::App { id: "hulu".into() }).await.is_err());
    f.tv.turn_off();
    let tvs = Tvs::plain(f.state_dir.path(), f.tv.addr.port());
    let apps = tvs.apps(&f.name, &f.declared).await.unwrap();
    assert_eq!(apps[0].id, "netflix");
    let inputs = tvs.inputs(&f.name, &f.declared).await.unwrap();
    assert_eq!(inputs[0].id, "HDMI_1");
    assert_eq!(inputs[1].connected, None);
    f.tv.screen().refuse_inputs = true;
    f.tv.screen().off = false;
    tvs.act(&f.name, &f.declared, press(&[Button::Home]))
        .await
        .unwrap();
    let page = tvs.watch(&f.name, &f.declared);
    assert!(matches!(page.state(), TvState::On { inputs: saved, .. } if saved == &inputs));
    f.tv.screen().refuse_apps = false;
    assert_eq!(tvs.apps(&f.name, &f.declared).await.unwrap(), apps);
}

#[tokio::test]
async fn selecting_an_app_or_input_wakes_before_acting() {
    for action in [
        Action::App {
            id: "netflix".into(),
        },
        Action::Input {
            id: "HDMI_2".into(),
        },
    ] {
        let f = fixture().await;
        f.pair().await;
        let mut page = f.tvs.watch(&f.name, &f.declared);
        if matches!(action, Action::App { .. }) {
            f.act(Action::Off).await.unwrap();
        } else {
            f.tv.screen().standby = true;
        }
        let wake = async {
            while !matches!(page.changed().await, TvState::Waking) {}
            f.tv.screen().off = false;
            f.tv.screen().standby = false;
        };
        let selecting = f.act(action.clone());
        tokio::pin!(selecting);
        tokio::select! {
            () = wake => {}
            // The build sandbox may forbid UDP broadcasts.
            result = &mut selecting => {
                assert!(matches!(result, Err(Error::Wake(_))), "{result:?}");
                continue;
            }
        }
        selecting.await.unwrap();
        match action {
            Action::App { id } => assert_eq!(f.tv.screen().app, Some(id)),
            Action::Input { id } => assert_eq!(f.tv.screen().input, id),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn a_launch_before_app_discovery_counts_towards_recency() {
    let f = fixture().await;
    f.tv.screen().refuse_apps = true;
    f.pair_without_waiting_for_apps().await;
    f.tv.screen().refuse_apps = false;
    f.act(Action::App {
        id: "netflix".into(),
    })
    .await
    .unwrap();
    let apps = f.tvs.apps(&f.name, &f.declared).await.unwrap();
    assert_eq!(apps[0].id, "netflix");
}

#[tokio::test]
async fn pairing_denied_during_wake_reports_the_refusal() {
    let f = fixture().await;
    f.tv.screen().deny = true;
    let session = f.tvs.session(&f.name, &f.declared);
    let result = tokio::time::timeout(WAIT, session.wait_for_wake(WAKE_TIMEOUT))
        .await
        .unwrap();
    assert!(matches!(result, Err(Error::Pairing(why)) if why.contains("turned down pairing")));
}

#[tokio::test]
async fn a_tv_that_ignores_app_discovery_still_accepts_commands() {
    let f = fixture().await;
    f.tv.screen().ignore_apps = true;
    f.pair_without_waiting_for_apps().await;
    f.act(Action::Input {
        id: "HDMI_2".into(),
    })
    .await
    .unwrap();
    assert_eq!(f.tv.screen().input, "HDMI_2");
}

#[tokio::test]
async fn a_selection_rechecks_the_tv_after_pairing() {
    let f = fixture().await;
    let mut page = f.tvs.watch(&f.name, &f.declared);
    let declared = AtomicBool::new(true);
    let selecting = f.tvs.act_if_declared(
        &f.name,
        &f.declared,
        Action::App {
            id: "netflix".into(),
        },
        || declared.load(Ordering::SeqCst),
    );
    let remove = async {
        while !matches!(page.state(), TvState::Pairing) {
            page.changed().await;
        }
        declared.store(false, Ordering::SeqCst);
        f.tv.accept();
    };
    let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(selecting, remove) })
        .await
        .unwrap();
    assert!(matches!(result, Err(Error::Changed)));
    assert!(f.tv.screen().app.is_none());
}

#[tokio::test]
async fn listing_after_power_loss_uses_the_saved_menus() {
    let f = fixture().await;
    f.pair().await;
    f.tv.screen().silent = true;
    let (apps, inputs) = tokio::join!(
        f.tvs.apps(&f.name, &f.declared),
        f.tvs.inputs(&f.name, &f.declared),
    );
    assert_eq!(apps.unwrap()[0].id, "hulu");
    assert_eq!(inputs.unwrap()[0].connected, None);
}

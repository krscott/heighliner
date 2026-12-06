# Two Nodes on a tailnet that headscale runs: an item tracked on one is
# replicated to the other in both directions, each Node's config file,
# moved from its earlier default on one, declares its replicas and takes
# edits from the other, each Node's daemon and web UI see the Fleet, a
# Backup declared on one keeps snapshots on the other, which only adds to
# them and alone deletes them as the Backup's retention says, and Remote
# Input sent from one reaches the other's kernel.
{ pkgs, module }:

let
  certificates = pkgs.runCommand "headscale-certificates" { nativeBuildInputs = [ pkgs.openssl ]; } ''
    openssl req -x509 -newkey rsa:2048 -sha256 -days 365 -nodes \
      -out cert.pem -keyout key.pem \
      -subj '/CN=headscale' -addext 'subjectAltName=DNS:headscale'
    mkdir -p $out
    cp cert.pem key.pem $out
  '';

  node = {
    imports = [ module ];
    security.pki.certificateFiles = [ "${certificates}/cert.pem" ];
    services.tailscale = {
      enable = true;
      openFirewall = true;
    };
    services.heighliner = {
      enable = true;
      user = "alice";
      pullEvery = 2;
      backups.passwordFile = "/etc/heighliner-restic";
    };
    users.users.alice.isNormalUser = true;
    environment.etc.heighliner-restic = {
      text = "correct horse battery staple";
      user = "alice";
      mode = "0400";
    };
    environment.systemPackages = [
      pkgs.curl
      pkgs.restic
      pkgs.websocat
    ];
  };
in
pkgs.testers.runNixOSTest {
  name = "heighliner-fleet";

  nodes = {
    alpha = {
      imports = [ node ];
      services.heighliner.remoteInput.enable = true;
      systemd.tmpfiles.rules = [
        # Where alpha keeps its own Backup's snapshots. Made at boot, which
        # suits only a directory with no disk of its own to mount.
        "d /srv/local 0700 alice users -"
        # A config file at the earlier default, which the daemon moves to
        # the user's XDG config directory.
        "d /var/lib/heighliner 0700 alice users -"
        "f /var/lib/heighliner/config.toml 0600 alice users - # alpha's own\\n"
      ];
    };
    beta = {
      imports = [ node ];
      # The default config file is a symlink into a checkout of the user's
      # configuration, which doesn't hold the file yet, as Home Manager
      # would link it.
      systemd.tmpfiles.rules = [
        "d /home/alice/fleet 0755 alice users -"
        "d /home/alice/.config 0700 alice users -"
        "d /home/alice/.config/heighliner 0700 alice users -"
        "L+ /home/alice/.config/heighliner/config.toml - - - - /home/alice/fleet/beta.toml"
        # Made at boot, as alpha's /srv/local is.
        "d /srv/backups 0700 alice users -"
      ];
    };

    headscale = {
      services.headscale = {
        enable = true;
        port = 8080;
        settings = {
          server_url = "https://headscale";
          prefixes.v4 = "100.64.0.0/10";
          derp = {
            server = {
              enabled = true;
              region_id = 999;
              stun_listen_addr = "0.0.0.0:3478";
            };
            urls = [ ];
          };
          dns = {
            base_domain = "tailnet";
            override_local_dns = false;
          };
        };
      };
      services.nginx = {
        enable = true;
        virtualHosts.headscale = {
          addSSL = true;
          sslCertificate = "${certificates}/cert.pem";
          sslCertificateKey = "${certificates}/key.pem";
          locations."/" = {
            proxyPass = "http://127.0.0.1:8080";
            proxyWebsockets = true;
          };
        };
      };
      networking.firewall = {
        allowedTCPPorts = [
          80
          443
        ];
        allowedUDPPorts = [ 3478 ];
      };
      environment.systemPackages = [ pkgs.headscale ];
    };
  };

  testScript = ''
    import json
    import shlex

    def as_alice(machine, command):
        return machine.succeed(f"su - alice -c {shlex.quote(command)}")

    start_all()
    headscale.wait_for_unit("headscale")
    headscale.wait_for_open_port(443)
    headscale.succeed("headscale users create alice")
    key = headscale.succeed("headscale preauthkeys -u 1 create --reusable").strip()
    for machine in [alpha, beta]:
        machine.wait_for_unit("tailscaled.service")
        machine.succeed(f"tailscale up --login-server https://headscale --auth-key {key}")
    alpha.wait_until_succeeds("tailscale ping beta")

    beta_ip = beta.succeed("tailscale ip -4").strip()
    for machine in [alpha, beta]:
        machine.wait_until_succeeds("journalctl -u heighliner.service | grep -q 'serving the Node protocol'")
    # Moved before the daemon starts serving, keeping its comments, into a
    # directory made for it, leaving a symlink to it.
    alpha.succeed(
        "test \"$(readlink /var/lib/heighliner/config.toml)\" = /home/alice/.config/heighliner/config.toml"
    )
    alpha.succeed("grep -qx \"# alpha's own\" /home/alice/.config/heighliner/config.toml")
    alpha.succeed("test \"$(stat -c '%U %a' /home/alice/.config/heighliner)\" = 'alice 700'")
    # Written after the first pull round, before which a Node started
    # without its config file refuses edits of its replicas.
    beta.wait_until_succeeds("test -e /home/alice/fleet/beta.toml", timeout=60)

    with subtest("Syncthing listens only on the tailnet"):
        beta.wait_until_succeeds(f"ss -ltn | grep -q '{beta_ip}:22000'")
        beta.fail("ss -ltn | grep -E '(0.0.0.0|\\*|\\[::\\]):22000'")

    with subtest("Without network-map caching, the daemon says so"):
        alpha.succeed("journalctl -u heighliner.service | grep -q \"doesn't cache Tailscale's network map\"")

    with subtest("An item tracked on one Node is replicated to the other"):
        as_alice(alpha, "mkdir ~/docs && echo hello >~/docs/hello.txt")
        as_alice(alpha, "heighliner track ~/docs")
        # ~ is beta's user's home, once beta has shared it.
        alpha.wait_until_succeeds(
            "su - alice -c " + shlex.quote("heighliner sync docs beta:~/docs"), timeout=120
        )
        beta.wait_until_succeeds("grep -q hello /home/alice/docs/hello.txt", timeout=120)
        assert beta.succeed("stat -c %U /home/alice/docs/hello.txt").strip() == "alice"

    with subtest("Each Node's config file declares its replicas"):
        alpha.succeed("grep -qF 'path = \"/home/alice/docs\"' /home/alice/.config/heighliner/config.toml")
        beta.succeed("test -L /home/alice/.config/heighliner/config.toml")
        beta.succeed("grep -qF 'path = \"/home/alice/docs\"' /home/alice/fleet/beta.toml")

    with subtest("Another Node's replica is edited in its config file"):
        as_alice(alpha, "heighliner pause docs beta")
        beta.succeed("grep -qx 'paused = true' /home/alice/fleet/beta.toml")
        beta.succeed("test -L /home/alice/.config/heighliner/config.toml")
        assert beta.succeed("stat -c %U /home/alice/fleet/beta.toml").strip() == "alice"
        status = as_alice(alpha, "heighliner status")
        assert "beta:/home/alice/docs peer, paused" in status, status
        # And edits to the file reach the other Node.
        as_alice(beta, "sed -i '/^paused = true$/d' ~/fleet/beta.toml")
        alpha.wait_until_succeeds(
            "su - alice -c 'heighliner status'"
            " | grep '^  beta:/home/alice/docs peer' | grep -qv paused",
            timeout=60,
        )

    with subtest("Changes go both ways"):
        as_alice(beta, "echo from beta >~/docs/reply.txt")
        alpha.wait_until_succeeds("grep -q 'from beta' /home/alice/docs/reply.txt", timeout=120)

    with subtest("Both Nodes see the item fully replicated"):
        for machine in [alpha, beta]:
            # The whole line: "not confirmed fully replicated" contains it.
            machine.wait_until_succeeds(
                "su - alice -c 'heighliner status' | grep -qx '  fully replicated'", timeout=120
            )

    with subtest("The web UI answers at the Node's MagicDNS name, from another Node"):
        beta.wait_until_succeeds(
            "curl -sf http://alpha.tailnet:7130/items"
            " | grep -qF '<span class=\"badge good\">fully replicated</span>'",
            timeout=60,
        )
        page = beta.succeed("curl -sf http://alpha.tailnet:7130/items")
        assert ">docs</a>" in page, page

    with subtest("Remote Input sent from another Node reaches the kernel"):
        name = "heighliner Remote Input"
        event = alpha.wait_until_succeeds(
            "for d in /sys/class/input/event*; do"
            f" grep -qx '{name}' $d/device/name && basename $d; done | grep ."
        ).strip()
        # By path, since systemd-run's PATH lacks the system's packages, and
        # line-buffered, so each event is in the file as it happens.
        alpha.succeed(
            "systemd-run --unit=evtest sh -c"
            f" '${pkgs.coreutils}/bin/stdbuf -oL ${pkgs.evtest}/bin/evtest /dev/input/{event} >/tmp/events'"
        )
        alpha.wait_until_succeeds("grep -q 'Testing ...' /tmp/events", timeout=30)
        messages = [
            '{"type":"text","text":"Hi"}',
            '{"type":"keys","keys":["ctrl","escape"]}',
            '{"type":"move","x":5,"y":-3}',
            '{"type":"button","button":"left","down":true}',
        ]
        url = "ws://alpha.tailnet:7130/ui/input"
        beta.succeed(
            f"printf '%s\\n' {' '.join(shlex.quote(m) for m in messages)}"
            # The URL first: -H takes every argument after it.
            f" | websocat -E {url} -H 'Origin: http://alpha.tailnet:7130'"
        )
        for seen in [
            "(KEY_LEFTSHIFT), value 1",
            "(KEY_H), value 1",
            "(KEY_I), value 0",
            "(KEY_ESC), value 1",
            "(REL_X), value 5",
            "(REL_Y), value -3",
            "(BTN_LEFT), value 1",
            # Released when the connection closed.
            "(BTN_LEFT), value 0",
        ]:
            alpha.wait_until_succeeds(f"grep -qF '{seen}' /tmp/events", timeout=30)

        # Another site's page can't open the connection.
        beta.fail(f"echo '{messages[0]}' | websocat -E {url} -H 'Origin: http://evil.example'")

        page = beta.succeed("curl -sf http://beta.tailnet:7130/input")
        assert "Remote Input is off on this Node" in page, page
        page = beta.succeed("curl -sf http://alpha.tailnet:7130/input")
        assert 'data-socket="/ui/input"' in page, page
        menu = beta.succeed("curl -sf http://alpha.tailnet:7130/ui/peripheral-menu")
        assert "Pair, forget or rename them" in menu, menu

    with subtest("A Backup keeps snapshots on the Node it names, which only adds to them"):
        as_alice(
            alpha,
            "printf '%s\\n' '[backups.docs]' 'paths = [\"~/docs\"]'"
            " 'destinations = [\"beta:/srv/backups\", \"alpha:/srv/local\"]'"
            " >>/home/alice/.config/heighliner/config.toml",
        )
        alpha_id = json.loads(alpha.succeed("tailscale status --json"))["Self"]["ID"]
        repository = f"/srv/backups/{alpha_id}"
        # Waiting, as the receiver applies retention to new snapshots.
        restic = "RESTIC_PASSWORD_FILE=/etc/heighliner-restic restic --no-cache --retry-lock 5m"
        # The first run may come before beta has heard of the Backup; it's
        # tried again a minute later.
        beta.wait_until_succeeds(
            f"{restic} -r {repository} snapshots --json --tag heighliner-backup=docs"
            f" | grep -qF '\"hostname\":\"{alpha_id}\"'",
            timeout=300,
        )
        beta.succeed(f"{restic} -r {repository} dump latest /home/alice/docs/hello.txt | grep -qx hello")
        # alpha's own destination goes through its own receiver.
        alpha.wait_until_succeeds(
            f"{restic} -r /srv/local/{alpha_id} snapshots --json | grep -qF '\"hostname\":\"{alpha_id}\"'",
            timeout=60,
        )
        snapshot = json.loads(beta.succeed(f"{restic} -r {repository} snapshots --json"))[0]["id"]
        # alpha can add to its repository but not delete from it.
        url = f"rest:http://{beta_ip}:7131{repository}/"
        refused = alpha.fail(f"su - alice -c '{restic} -r {url} forget {snapshot}' 2>&1")
        assert "403" in refused, refused
        beta.succeed(f"{restic} -r {repository} snapshots --json | grep -qF '{snapshot}'")
        # beta, whose Backups don't send there, can't reach it.
        code = beta.succeed(
            f"curl -s -o /dev/null -w '%{{http_code}}' http://{beta_ip}:7131{repository}/config"
        )
        assert code == "403", code
        # alpha restores through beta, as the README says.
        as_alice(
            alpha,
            f"{restic} -r {url} restore latest --tag heighliner-backup=docs --target /tmp/restore",
        )
        alpha.succeed("grep -qx hello /tmp/restore/home/alice/docs/hello.txt")

    with subtest("Only the receiver deletes snapshots, as the Backup's retention says"):
        # Another snapshot, as if alpha had taken it, then retention keeping one.
        as_alice(
            beta,
            f"{restic} -r {repository} backup --host {alpha_id} --tag heighliner-backup=docs /etc/hosts",
        )
        snapshots = f"{restic} -r {repository} snapshots --json | grep -o '\"id\":' | wc -l"
        assert int(beta.succeed(snapshots)) >= 2
        as_alice(alpha, "echo 'keep = { last = 1 }' >>/home/alice/.config/heighliner/config.toml")
        beta.wait_until_succeeds(f"test $({snapshots}) = 1", timeout=180)
        # Every Node's status shows the Backup, with no problem.
        for machine in [alpha, beta]:
            machine.wait_until_succeeds(
                "su - alice -c 'heighliner status' | grep -q 'beta:/srv/backups: snapshot at'",
                timeout=60,
            )
            status = as_alice(machine, "heighliner status")
            assert "docs on alpha (daily; keeps the last 1" in status, status
            assert "Problems" not in status, status

    with subtest("A Node that stops is shown unreachable, as last read"):
        beta.succeed("systemctl stop heighliner.service heighliner-syncthing.service")
        alpha.wait_until_succeeds(
            "su - alice -c 'heighliner status' | grep -q 'beta: unreachable'", timeout=60
        )
        status = as_alice(alpha, "heighliner status")
        assert "not confirmed fully replicated" in status, status

    with subtest("A Node that can't be reached can't have its replicas edited"):
        refused = alpha.fail("su - alice -c 'heighliner pause docs beta' 2>&1")
        assert "can't be reached" in refused, refused
  '';
}

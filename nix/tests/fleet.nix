# Two Nodes on a tailnet that headscale runs: an item tracked on one is
# replicated to the other in both directions, each Node's config file
# declares its replicas and takes edits from the other, each Node's daemon
# and web UI see the Fleet, a Backup declared on one keeps snapshots on the
# other, which only adds to them and alone deletes them as the Backup's
# retention says, Remote Input sent from one reaches the other's kernel, and
# a Database pull job given by hand carries documents between the Nodes'
# private CouchDBs, through the daemons alone.
{
  pkgs,
  module,
  package ? null,
}:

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
      databases.enable = true;
    }
    // pkgs.lib.optionalAttrs (package != null) { inherit package; };
    users.users.alice.isNormalUser = true;
    environment.etc.heighliner-restic = {
      text = "correct horse battery staple";
      user = "alice";
      mode = "0400";
    };
    environment.systemPackages = [
      pkgs.curl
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
      # Where alpha keeps its own Backup's snapshots. Made at boot, which
      # suits only a directory with no disk of its own to mount.
      systemd.tmpfiles.rules = [ "d /srv/local 0700 alice users -" ];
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
    # The default config file's directory, made at start.
    alpha.succeed("test \"$(stat -c '%U %a' /home/alice/.config/heighliner)\" = 'alice 700'")
    # Written after the first pull round, before which a Node started
    # without its config file refuses edits of its replicas.
    alpha.wait_until_succeeds("test -e /home/alice/.config/heighliner/config.toml", timeout=60)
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
            # The URL first: -H takes every argument after it. Without -E,
            # websocat sends Close on stdin EOF and waits for the server to
            # finish closing rather than exiting with unread frames.
            f" | websocat {url} -H 'Origin: http://alpha.tailnet:7130'",
            timeout=30,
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
        assert '<a href="/peripherals">Manage</a>' in menu, menu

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

    with subtest("A Database pull job carries documents through the daemons"):
        import datetime
        import hashlib
        import hmac

        database = "dd7d9254-577f-44a8-a71c-2b25ec016a71"
        couchdb = "http://127.0.0.1:15984"
        forwarder = "http://127.0.0.1:15985"

        def password(machine):
            pid = machine.succeed("systemctl show -p MainPID --value heighliner").strip()
            credential = "/run/credentials/heighliner.service/couchdb-password"
            return machine.succeed(f"nsenter -t {pid} -m cat {credential}")

        def admin(machine, path, *args):
            user = shlex.quote(f"heighliner:{password(machine)}")
            command = f"curl -fsS --max-time 10 -u {user} -H 'Content-Type: application/json'"
            arguments = " ".join(shlex.quote(a) for a in args)
            return json.loads(machine.succeed(f"{command} {arguments} {couchdb}{path}"))

        def replicator(machine):
            key = password(machine).encode()
            return hmac.new(key, b"heighliner-replicator", hashlib.sha256).hexdigest()

        def endpoint(machine, url):
            credential = {"username": "heighliner-replicator", "password": replicator(machine)}
            return {"url": url, "auth": {"basic": credential}}

        # Different local names: each Node resolves the UUID itself.
        as_alice(alpha, f"printf '[databases.notes]\\nid = \"{database}\"\\n' >>~/.config/heighliner/config.toml")
        as_alice(beta, f"printf '[databases.beta-notes]\\nid = \"{database}\"\\n' >>~/fleet/beta.toml")
        for machine, name in [(alpha, "notes"), (beta, "beta-notes")]:
            machine.wait_until_succeeds("journalctl -u heighliner.service | grep -q 'forwarding the local CouchDB'")
            machine.wait_until_succeeds(
                f"curl -fsS -u heighliner:{password(machine)} {couchdb}/_users/org.couchdb.user:heighliner-replicator",
                timeout=60,
            )
            admin(machine, f"/{name}", "-X", "PUT")
            # As placement will: the account administers each local copy.
            security = {"admins": {"names": ["heighliner-replicator"]}, "members": {"roles": ["_admin"]}}
            admin(machine, f"/{name}/_security", "-X", "PUT", "-d", json.dumps(security))
        admin(alpha, "/notes/plain", "-X", "PUT", "-d", '{"value":1}')
        design = {"views": {"all": {"map": "function (doc) { emit(doc._id); }"}}}
        admin(alpha, "/notes/_design/app", "-X", "PUT", "-d", json.dumps(design))

        alpha_id = json.loads(alpha.succeed("tailscale status --json"))["Self"]["ID"]
        job = {
            "source": endpoint(beta, f"{forwarder}/{alpha_id}/{database}"),
            "target": endpoint(beta, f"{couchdb}/beta-notes"),
            "continuous": True,
        }
        admin(beta, "/_replicator/pull-notes", "-X", "PUT", "-d", json.dumps(job))

        def replicated(doc):
            beta.wait_until_succeeds(
                f"curl -fsS -u heighliner:{password(beta)} {couchdb}/beta-notes/{doc}", timeout=120
            )

        replicated("plain")
        replicated("_design/app")
        assert admin(beta, "/beta-notes/_design/app")["views"] == design["views"]
        # CouchDB checkpoints every 30 seconds, on both ends: the source's
        # through the transport. On this idle source, a checkpoint covers
        # every change once it names the feed's last sequence. Sequences
        # are opaque, so only equality counts. The scheduler reports a
        # checkpoint once both ends have it, and a single checkpoint on the
        # source means the job kept its replication ID.
        def checkpoint():
            rows = admin(alpha, "/notes/_local_docs?include_docs=true")["rows"]
            assert len(rows) <= 1, rows
            return rows[0]["doc"] if rows else {}

        def caught_up(_):
            seq = admin(alpha, "/notes/_changes?since=now")["last_seq"]
            jobs = admin(beta, "/_scheduler/jobs")["jobs"]
            assert len(jobs) == 1, jobs
            # A job reports nothing until its first batch.
            job = jobs[0]["info"] or {}
            assert job.get("doc_write_failures", 0) == 0, job
            return job.get("checkpointed_source_seq") == seq == checkpoint().get("source_last_seq")

        retry(caught_up, timeout=datetime.timedelta(seconds=120))
        first = checkpoint()["source_last_seq"]

        # The job resumes after either end restarts, from its checkpoint.
        beta.succeed("systemctl restart heighliner-couchdb.service heighliner.service")
        alpha.succeed("systemctl restart heighliner.service")
        beta.wait_until_succeeds(f"curl -fsS -u heighliner:{password(beta)} {couchdb}/_up")
        admin(alpha, "/notes/later", "-X", "PUT", "-d", '{"value":2}')
        replicated("later")
        retry(caught_up, timeout=datetime.timedelta(seconds=120))
        latest = checkpoint()["history"][0]
        assert latest["start_last_seq"] == first, latest
        assert admin(beta, "/beta-notes")["doc_count"] == 3

        # The forwarder answers only the replication account; the source
        # answers only what a pull needs, and nothing else of CouchDB.
        prefix = f"{forwarder}/{alpha_id}/{database}"
        for user in ["", f"-u heighliner:{password(beta)}"]:
            code = beta.succeed(f"curl -s -o /dev/null -w '%{{http_code}}' {user} {prefix}/")
            assert code == "401", code
        source = f"http://alpha.tailnet:7130/node/v1/databases/{database}"
        for path in ["/_all_docs", "/_security", "/../_users/_all_docs"]:
            code = beta.succeed(f"curl -s -o /dev/null -w '%{{http_code}}' --path-as-is {source}{path}")
            assert code in ["403", "404"], (path, code)
        code = beta.succeed(f"curl -s -o /dev/null -w '%{{http_code}}' -X DELETE {source}/plain")
        assert code == "403", code
        for machine in [alpha, beta]:
            machine.fail("ss -ltn | grep -v 127.0.0.1 | grep -qE ':1598[45] '")

        # Neither password leaves the credential and the job.
        for machine in [alpha, beta]:
            for secret in [password(machine), replicator(machine)]:
                code, _ = machine.execute(f"journalctl -b --no-pager | grep -Fq {secret}")
                assert code == 1, code
        assert replicator(beta) not in json.dumps(admin(beta, "/_scheduler/docs"))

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

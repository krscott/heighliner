import json
import re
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
        "runuser -u alice -- curl -sf http://alpha.tailnet:7130/items"
        " | grep -qF '<span class=\"badge good\">fully replicated</span>'",
        timeout=60,
    )
    page = beta.succeed("runuser -u alice -- curl -sf http://alpha.tailnet:7130/items")
    assert ">docs</a>" in page, page

with subtest("Only heighliner's user can call a Node, from another Node or its own"):
    # Refused at once, as by a closed port: curl exits with 7.
    ipv6 = {machine: machine.succeed("tailscale ip -6").strip() for machine in [alpha, beta]}
    for target in ["alpha.tailnet", "beta.tailnet", f"[{ipv6[alpha]}]", f"[{ipv6[beta]}]"]:
        for port in [7130, 7131]:
            call = f"curl -gs -o /dev/null --max-time 10 'http://{target}:{port}/'"
            for machine in [alpha, beta]:
                machine.succeed(f"runuser -u alice -- {call}")
                for user in ["bob", "root"]:
                    code, _ = machine.execute(f"runuser -u {user} -- {call}")
                    assert code == 7, f"{user}: {call} exited {code}"
    # tailscaled dials for any local user, but as itself.
    answer = beta.fail("timeout 10 runuser -u bob -- tailscale nc alpha 7130 </dev/null 2>&1")
    assert "refused" in answer, answer

    # An SMC socket, which falls back to TCP, has no user to match. nginx on
    # headscale shows that it connects where nothing refuses it.
    headscale_ip = beta.succeed("getent ahostsv4 headscale | awk 'NR == 1 {print $1}'").strip()
    alpha_ip = alpha.succeed("tailscale ip -4").strip()
    beta.succeed(f"runuser -u bob -- @python@ @smc@ {headscale_ip} 80")
    for ip in [alpha_ip, beta_ip]:
        refused = beta.fail(f"runuser -u bob -- @python@ @smc@ {ip} 7130 2>&1")
        assert "Connection refused" in refused, refused

with subtest("A container on a Node can't call another Node"):
    # A network of its own, translated to beta's Tailscale address.
    beta.succeed(
        "ip netns add guest",
        "ip link add host0 type veth peer name guest0 netns guest",
        "ip addr add 10.9.0.1/24 dev host0 && ip link set host0 up",
        "ip -n guest addr add 10.9.0.2/24 dev guest0 && ip -n guest link set guest0 up",
        "ip -n guest route add default via 10.9.0.1",
        "sysctl -w net.ipv4.ip_forward=1",
        "nft 'table ip guest { chain nat { type nat hook postrouting priority srcnat;"
        " ip saddr 10.9.0.0/24 masquerade; }; }'",
    )
    # Syncthing's port shows that the container reaches alpha at all.
    connect = f"ip netns exec guest timeout 10 bash -c 'echo >/dev/tcp/{alpha_ip}/%d' 2>&1"
    beta.wait_until_succeeds(connect % 22000, timeout=30)
    refused = beta.fail(connect % 7130)
    assert "Connection refused" in refused, refused
    beta.succeed("ip netns delete guest")

with subtest("The rule is back whenever the firewall is loaded again"):
    call = "curl -s -o /dev/null --max-time 10 http://alpha.tailnet:7130/"
    for action in ["reload", "restart", "stop", "start"]:
        beta.succeed(f"systemctl {action} nftables.service")
        if action == "stop":
            continue
        code, _ = beta.execute(f"runuser -u bob -- {call}")
        assert code == 7, f"after {action}, curl exited {code}"
        beta.succeed(f"runuser -u alice -- {call}")

with subtest("Reloading the firewall never lets another user in"):
    # bob opens connections all the while nftables flushes and reloads.
    beta.succeed(f"systemd-run --unit=attempt --uid=bob @python@ @attempt@ {alpha_ip} 7130")
    beta.wait_until_succeeds("test -e /tmp/attempting", timeout=10)
    for _ in range(20):
        beta.succeed("systemctl reload nftables.service")
    beta.succeed("systemctl is-active attempt.service", "systemctl stop attempt.service")
    beta.fail("test -e /tmp/entered")

with subtest("A connection opened while the rule was missing ends once it's back"):
    # Connects, waits for the rule, then asks for a page.
    ask = shlex.quote(
        f"exec 3<>/dev/tcp/{beta_ip}/7130; touch /tmp/$USER-open;"
        " until test -e /tmp/loaded; do sleep 0.1; done;"
        " printf 'GET / HTTP/1.1\\r\\nHost: beta.tailnet:7130\\r\\n\\r\\n' >&3;"
        " timeout 5 head -c 8 <&3 >/tmp/$USER-answer"
    )
    # Stopping succeeds with the table already gone.
    alpha.succeed("nft delete table inet heighliner", "systemctl stop heighliner-callers.service")
    for user in ["alice", "bob"]:
        alpha.succeed(f"systemd-run --unit=ask-{user} --uid={user} -E USER={user} -E PATH=$PATH bash -c {ask}")
        alpha.wait_until_succeeds(f"test -e /tmp/{user}-open", timeout=10)
    alpha.succeed("systemctl start heighliner-callers.service", "touch /tmp/loaded")
    alpha.wait_until_succeeds("grep -q HTTP/1.1 /tmp/alice-answer", timeout=10)
    alpha.wait_until_fails("systemctl is-active ask-bob.service", timeout=20)
    alpha.succeed("test -e /tmp/bob-answer && ! test -s /tmp/bob-answer")

with subtest("An App added on one Node opens from another, until it is removed"):
    # From beta, with no change to either Node's configuration.
    url = as_alice(beta, "heighliner --on alpha app add gallery 8000").strip()
    assert re.fullmatch(r"http://100\.64\.0\.\d+:72\d\d/", url), url
    named = re.sub(r"//[\d.]+:", "//alpha.tailnet:", url)
    for address in [url, named]:
        page = beta.wait_until_succeeds(f"runuser -u alice -- curl -sf {address}", timeout=30)
        assert page == "a gallery", page
    for machine in [alpha, beta]:
        for user in ["bob", "root"]:
            code, _ = machine.execute(f"runuser -u {user} -- curl -s --max-time 10 {url}")
            assert code == 7, f"{user} opening {url} exited {code}"
    listed = f"  gallery: {url} (localhost:8000)"
    alpha.succeed(f"su - alice -c 'heighliner app list' | grep -qxF '{listed}'")
    beta.wait_until_succeeds(
        f"su - alice -c 'heighliner app list' | grep -qxF '{listed}'", timeout=30
    )
    beta.wait_until_succeeds(
        f"runuser -u alice -- curl -sf http://beta.tailnet:7130/ | grep -qF 'href=\"{url}\"'", timeout=30
    )
    code = beta.succeed(
        "runuser -u alice -- curl -s -o /dev/null -w '%{http_code}' -X POST"
        f" -H 'Origin: https://evil.example' {named}"
    )
    assert code == "403", code

    alpha.succeed("systemctl stop gallery.service")
    listed = as_alice(alpha, "heighliner app list")
    assert "Not running: nothing is listening on localhost:8000" in listed, listed
    as_alice(alpha, "heighliner app remove gallery")
    beta.wait_until_fails(f"runuser -u alice -- curl -s {url}", timeout=30)
    beta.wait_until_succeeds(
        "su - alice -c 'heighliner app list' | grep -qx 'No Node has any Apps.'", timeout=30
    )

with subtest("A Cloud Folder syncs both ways once its Node is logged in"):
    # rclone's service for local files, which needs no account.
    as_alice(alpha, "mkdir ~/account && echo hello >~/account/hello.txt")
    section = "[clouds.box]\nservice = \"local\"\nfolder = \"home/alice/account\"\npath = \"~/box\"\n"
    as_alice(alpha, f"printf %s {shlex.quote(section)} >>~/.config/heighliner/config.toml")
    beta.wait_until_succeeds(
        "su - alice -c 'heighliner cloud' | grep -qF 'heighliner cloud login box'", timeout=30
    )
    as_alice(alpha, "heighliner cloud login box")
    alpha.wait_until_succeeds("grep -qx hello /home/alice/box/hello.txt", timeout=30)
    as_alice(alpha, "echo bye >~/box/bye.txt")
    # Asked from the other Node, long before it is due.
    as_alice(beta, "heighliner --on alpha cloud sync box")
    alpha.wait_until_succeeds("grep -qx bye /home/alice/account/bye.txt", timeout=30)
    beta.wait_until_succeeds(
        "su - alice -c 'heighliner cloud' | grep -q 'box on alpha: synced at'", timeout=30
    )
    alpha.succeed("test \"$(stat -c '%U %a' /var/lib/heighliner/rclone/rclone.conf)\" = 'alice 600'")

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
        f" '@stdbuf@ -oL @evtest@ /dev/input/{event} >/tmp/events'"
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
        f" | runuser -u alice -- websocat {url} -H 'Origin: http://alpha.tailnet:7130'",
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
    beta.fail(f"echo '{messages[0]}' | runuser -u alice -- websocat -E {url} -H 'Origin: http://evil.example'")

    page = beta.succeed("runuser -u alice -- curl -sf http://beta.tailnet:7130/input")
    assert "Remote Input is off on this Node" in page, page
    page = beta.succeed("runuser -u alice -- curl -sf http://alpha.tailnet:7130/input")
    assert 'data-socket="/ui/input"' in page, page
    menu = beta.succeed("runuser -u alice -- curl -sf http://alpha.tailnet:7130/ui/peripheral-menu")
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
        f"runuser -u alice -- curl -s -o /dev/null -w '%{{http_code}}' http://{beta_ip}:7131{repository}/config"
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

with subtest("Database Declarations place each Node's copy and pull it from the other"):
    import datetime
    import hashlib
    import hmac
    import time
    import urllib.parse

    database = "dd7d9254-577f-44a8-a71c-2b25ec016a71"
    couchdb = "http://127.0.0.1:15984"
    forwarder = "http://127.0.0.1:15985"

    def credential(machine):
        pid = machine.succeed("systemctl show -p MainPID --value heighliner").strip()
        path = "/run/credentials/heighliner.service/couchdb-password"
        return machine.succeed(f"nsenter -t {pid} -m cat {path}")

    # Read while the daemons run, for while one doesn't.
    passwords = {machine: credential(machine) for machine in [alpha, beta]}

    def password(machine):
        return passwords[machine]

    def get(machine, path, *args):
        user = shlex.quote(f"heighliner:{password(machine)}")
        command = f"curl -fsS --max-time 10 -u {user} -H 'Content-Type: application/json'"
        arguments = " ".join(shlex.quote(a) for a in args)
        url = shlex.quote(f"{couchdb}{path}")
        code, out = machine.execute(f"{command} {arguments} {url}")
        return json.loads(out) if code == 0 else None

    def admin(machine, path, *args):
        answer = get(machine, path, *args)
        assert answer is not None, path
        return answer

    def replicator(machine):
        key = password(machine).encode()
        return hmac.new(key, b"heighliner-replicator", hashlib.sha256).hexdigest()

    def tailnet_id(machine):
        return json.loads(machine.succeed("tailscale status --json"))["Self"]["ID"]

    ids = {machine: tailnet_id(machine) for machine in [alpha, beta]}
    files = {alpha: "~/.config/heighliner/config.toml", beta: "~/fleet/beta.toml"}

    def other(machine):
        return beta if machine is alpha else alpha

    def declare(machine, tables):
        # Database tables come last, so they are replaced together, in
        # one rename.
        lines = []
        for name, (uuid, paused) in tables.items():
            lines += [f"[databases.{name}]", f'id = "{uuid}"', f"paused = {str(paused).lower()}"]
        path = files[machine]
        printed = " ".join(shlex.quote(line) for line in lines)
        as_alice(
            machine,
            f"{{ sed '/^\\[databases\\./,$d' {path}; printf '%s\\n' {printed}; }} >{path}.new"
            f" && mv {path}.new {path}",
        )

    def job_id(machine, uuid=database):
        return f"heighliner-pull:{uuid}:{ids[other(machine)]}"

    def jobs(machine):
        rows = admin(machine, "/_replicator/_all_docs")["rows"]
        return {row["id"]: row["value"]["rev"] for row in rows if row["id"].startswith("heighliner-")}

    def scheduled(machine):
        job = urllib.parse.quote(job_id(machine), safe="")
        return get(machine, f"/_scheduler/docs/_replicator/{job}") or {}

    def without_jobs(*machines):
        for machine in machines:
            retry(lambda _: jobs(machine) == {}, timeout=datetime.timedelta(seconds=60))

    def has(machine, db, doc):
        return get(machine, f"/{db}/{doc}") is not None

    # Different local names: each Node resolves the UUID itself.
    names = {alpha: "notes", beta: "beta-notes"}
    # A job heighliner doesn't own, which it leaves alone.
    unrelated = {"source": "http://127.0.0.1:9/x", "target": "http://127.0.0.1:9/y"}
    admin(beta, "/_replicator/unrelated", "-X", "PUT", "-d", json.dumps(unrelated))
    for machine in [alpha, beta]:
        declare(machine, {names[machine]: (database, False)})
    for machine in [alpha, beta]:
        machine.wait_until_succeeds(
            f"curl -fsS -u heighliner:{password(machine)} {couchdb}/{names[machine]}", timeout=60
        )
    admin(alpha, "/notes/plain", "-X", "PUT", "-d", '{"value":1}')
    design = {"views": {"all": {"map": "function (doc) { emit(doc._id); }"}}}
    admin(alpha, "/notes/_design/app", "-X", "PUT", "-d", json.dumps(design))
    admin(beta, "/beta-notes/from-beta", "-X", "PUT", "-d", '{"value":2}')

    def replicated(machine, docs, db=None, timeout=120):
        db = db or names[machine]
        retry(lambda _: all(has(machine, db, doc) for doc in docs), timeout=datetime.timedelta(seconds=timeout))

    replicated(beta, ["plain", "_design/app"])
    replicated(alpha, ["from-beta"])
    assert admin(beta, "/beta-notes/_design/app")["views"] == design["views"]
    for machine in [alpha, beta]:
        assert set(jobs(machine)) == {job_id(machine)}, jobs(machine)
        security = admin(machine, f"/{names[machine]}/_security")
        # CouchDB's defaults stay, with the account added and the mark.
        assert security == {
            "members": {"roles": ["_admin"]},
            "admins": {"roles": ["_admin"], "names": ["heighliner-replicator"]},
            "heighliner": {"database": database},
        }, security

    # CouchDB checkpoints every 30 seconds, on both ends: the source's
    # through the transport. On an idle source, a checkpoint covers
    # every change once it names the feed's last sequence. Sequences
    # are opaque, so only equality counts. The scheduler reports a
    # checkpoint once both ends have it. Its state and info may still
    # be pending, and running alone doesn't mean caught up.
    def checkpoint(source):
        replication = scheduled(other(source)).get("id")
        if not replication:
            return {}
        return get(source, f"/{names[source]}/_local/{replication.split('+')[0]}") or {}

    def caught_up(source):
        seq = admin(source, f"/{names[source]}/_changes?since=now")["last_seq"]
        info = scheduled(other(source)).get("info")
        if not isinstance(info, dict):
            return False
        assert info.get("doc_write_failures", 0) == 0, info
        return info.get("checkpointed_source_seq") == seq == checkpoint(source).get("source_last_seq")

    def wait_caught_up():
        for source in [alpha, beta]:
            retry(lambda _: caught_up(source), timeout=datetime.timedelta(seconds=180))

    wait_caught_up()
    first = checkpoint(alpha)["source_last_seq"]
    # Converged: later rounds, every 2 seconds, leave jobs alone.
    revisions = {machine: jobs(machine) for machine in [alpha, beta]}
    time.sleep(10)
    for machine in [alpha, beta]:
        assert jobs(machine) == revisions[machine], (revisions, jobs(machine))

    # Offline, each Node still takes writes, and keeps its job. Jobs
    # resume after either end restarts, from their checkpoints.
    alpha.succeed("systemctl stop heighliner.service")
    admin(alpha, "/notes/offline-alpha", "-X", "PUT", "-d", '{"value":3}')
    admin(beta, "/beta-notes/offline-beta", "-X", "PUT", "-d", '{"value":4}')
    beta.succeed("systemctl restart heighliner-couchdb.service heighliner.service")
    beta.wait_until_succeeds(f"curl -fsS -u heighliner:{password(beta)} {couchdb}/_up")
    alpha.succeed("systemctl start heighliner.service")
    replicated(beta, ["offline-alpha"], timeout=300)
    replicated(alpha, ["offline-beta"], timeout=300)
    wait_caught_up()
    latest = checkpoint(alpha)["history"][0]
    assert latest["start_last_seq"] == first, latest
    for machine in [alpha, beta]:
        assert jobs(machine) == revisions[machine], (revisions, jobs(machine))
        assert admin(machine, f"/{names[machine]}")["doc_count"] == 5

    # Pausing either side stops both pulls, and each Node still takes
    # writes. Resuming catches up from the checkpoints.
    resumed_from = checkpoint(alpha)["source_last_seq"]
    declare(beta, {"beta-notes": (database, True)})
    without_jobs(alpha, beta)
    admin(alpha, "/notes/paused-alpha", "-X", "PUT", "-d", '{"value":5}')
    admin(beta, "/beta-notes/paused-beta", "-X", "PUT", "-d", '{"value":6}')
    time.sleep(5)
    assert not has(beta, "beta-notes", "paused-alpha")
    assert not has(alpha, "notes", "paused-beta")
    declare(beta, {"beta-notes": (database, False)})
    replicated(beta, ["paused-alpha"])
    replicated(alpha, ["paused-beta"])
    wait_caught_up()
    latest = checkpoint(alpha)["history"][0]
    assert latest["start_last_seq"] == resumed_from, latest

    # Removing a declaration stops the pulls and keeps the documents.
    declare(beta, {})
    without_jobs(alpha, beta)
    assert admin(beta, "/beta-notes")["doc_count"] == 7

    # A name that holds another Database's documents isn't reused for
    # a new one: it fails closed, neither pulled into nor served.
    reused = "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1"
    declare(alpha, {"notes": (database, False), "other": (reused, False)})
    declare(beta, {"beta-notes": (reused, False)})
    beta.wait_until_succeeds(
        "journalctl -u heighliner.service"
        f" | grep -qF 'the local CouchDB database beta-notes holds Database {database}, so it can'\"'\"'t hold {reused}'",
        timeout=60,
    )
    # alpha pulls once it hears of beta's declaration. The wait lets beta
    # hear of alpha's too, so the refusal comes from the collision.
    retry(lambda _: job_id(alpha, reused) in jobs(alpha), timeout=datetime.timedelta(seconds=60))
    time.sleep(10)
    code = alpha.succeed(
        f"runuser -u alice -- curl -s -o /dev/null -w '%{{http_code}}' http://beta.tailnet:7130/node/v1/databases/{reused}/"
    )
    assert code == "403", code
    assert jobs(beta) == {}, jobs(beta)
    assert admin(beta, "/beta-notes/_security")["heighliner"] == {"database": database}
    assert admin(beta, "/beta-notes")["doc_count"] == 7
    assert admin(alpha, "/other")["doc_count"] == 0
    # Declared under a fresh name, it replicates.
    declare(beta, {"beta-other": (reused, False)})
    admin(alpha, "/other/in-other", "-X", "PUT", "-d", '{"value":7}')
    replicated(beta, ["in-other"], db="beta-other")
    # alpha's pull, refused until now, recovers too.
    admin(beta, "/beta-other/from-beta-other", "-X", "PUT", "-d", '{"value":8}')
    replicated(alpha, ["from-beta-other"], db="other", timeout=300)
    assert set(jobs(beta)) == {job_id(beta, reused)}, jobs(beta)
    assert admin(beta, "/beta-notes")["doc_count"] == 7
    assert admin(beta, "/_replicator/unrelated")["source"] == unrelated["source"]

    # The forwarder answers only the replication account; the source
    # answers only what a pull needs, and nothing else of CouchDB.
    prefix = f"{forwarder}/{ids[alpha]}/{reused}"
    for user in ["", f"-u heighliner:{password(beta)}"]:
        code = beta.succeed(f"curl -s -o /dev/null -w '%{{http_code}}' {user} {prefix}/")
        assert code == "401", code
    source = f"http://alpha.tailnet:7130/node/v1/databases/{reused}"
    for path in ["/_all_docs", "/_security", "/../_users/_all_docs"]:
        code = beta.succeed(
            f"runuser -u alice -- curl -s -o /dev/null -w '%{{http_code}}' --path-as-is {source}{path}"
        )
        assert code in ["403", "404"], (path, code)
    code = beta.succeed(
        f"runuser -u alice -- curl -s -o /dev/null -w '%{{http_code}}' -X DELETE {source}/in-other"
    )
    assert code == "403", code
    for machine in [alpha, beta]:
        machine.fail("ss -ltn | grep -v 127.0.0.1 | grep -qE ':1598[45] '")

    # Neither password leaves the credential and the jobs.
    for machine in [alpha, beta]:
        for secret in [password(machine), replicator(machine)]:
            code, _ = machine.execute(f"journalctl -b --no-pager | grep -Fq {secret}")
            assert code == 1, code
        assert replicator(machine) not in json.dumps(admin(machine, "/_scheduler/docs"))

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

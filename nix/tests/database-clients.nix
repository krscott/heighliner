# One Node whose local applications reach the Databases its config file
# declares through Database Clients' accounts: each reads and writes only its
# own Database, its password file is its user's alone and survives restarts,
# and changing or removing the client or the declaration revokes its access
# while keeping every document. A headscale on the same machine gives the
# daemon its Tailscale identity; no other Node is ever reachable.
{
  pkgs,
  module,
  package ? null,
}:

let
  inherit (pkgs) lib;

  heighliner = {
    imports = [ module ];
    services.tailscale.enable = true;
    services.heighliner = {
      enable = true;
      user = "alice";
      pullEvery = 2;
    }
    // lib.optionalAttrs (package != null) { inherit package; };
    users.users.alice.isNormalUser = true;
  };

  # Clients need the local CouchDB, rather than going unused without it.
  disabled = pkgs.nixos {
    imports = [ heighliner ];
    services.heighliner.databases.clients.notes = {
      database = "notes";
      user = "alice";
    };
    boot.isContainer = true;
    system.stateVersion = lib.trivial.release;
  };
  failed = map (a: a.message) (lib.filter (a: !a.assertion) disabled.config.assertions);
  needsEnable = "services.heighliner.databases.clients needs services.heighliner.databases.enable.";
in
assert lib.assertMsg (failed == [ needsEnable ]) (builtins.toJSON failed);
pkgs.testers.runNixOSTest {
  name = "heighliner-database-clients";

  nodes.machine = {
    imports = [ heighliner ];
    services.heighliner.databases = {
      enable = true;
      clients = {
        notes = {
          database = "notes";
          user = "app";
        };
        other = {
          database = "taken";
          user = "bob";
        };
      };
    };
    users.users.app = {
      isSystemUser = true;
      group = "app";
    };
    users.groups.app = { };
    users.users.bob.isNormalUser = true;
    environment.systemPackages = [
      pkgs.curl
      pkgs.headscale
    ];

    services.headscale = {
      enable = true;
      port = 8080;
      settings = {
        server_url = "http://127.0.0.1:8080";
        prefixes.v4 = "100.64.0.0/10";
        # Headscale needs a DERP region, which one Node never uses.
        derp = {
          urls = [ ];
          paths = [
            (pkgs.writeText "derp.yaml" ''
              regions:
                900:
                  regionid: 900
                  regioncode: none
                  regionname: none
                  nodes:
                    - name: 900a
                      regionid: 900
                      hostname: 127.0.0.1
                      stunport: -1
            '')
          ];
        };
        dns = {
          base_domain = "tailnet";
          override_local_dns = false;
        };
      };
    };

    # The notes client moves to another user, and the other is removed.
    specialisation.changed.configuration.services.heighliner.databases.clients = lib.mkForce {
      notes = {
        database = "notes";
        user = "bob";
      };
    };
  };

  testScript = ''
    import json
    import shlex

    url = "http://127.0.0.1:15984"
    files = "/run/heighliner-couchdb-clients"
    secrets = "/var/lib/heighliner-couchdb-clients"
    uuid = "dd7d9254-577f-44a8-a71c-2b25ec016a71"

    start_all()
    machine.wait_for_unit("headscale.service")
    machine.wait_for_open_port(8080)
    machine.succeed("headscale users create alice")
    key = machine.succeed("headscale preauthkeys -u 1 create --reusable").strip()
    machine.wait_for_unit("tailscaled.service")
    machine.succeed(f"tailscale up --login-server http://127.0.0.1:8080 --auth-key {key}")
    machine.wait_until_succeeds("journalctl -u heighliner.service | grep -q 'serving the Node protocol'")

    def admin(path, *args):
        # Feed curl its credentials on stdin, out of argv and test output.
        pid = machine.succeed("systemctl show -p MainPID --value heighliner").strip()
        read = f"nsenter -t {pid} -m cat /run/credentials/heighliner.service/couchdb-password"
        arguments = " ".join(shlex.quote(a) for a in args)
        return machine.succeed(
            f"(printf 'user = heighliner:'; {read}) | curl -fsS --max-time 10 --config -"
            f" -H 'Content-Type: application/json' {arguments} {shlex.quote(url + path)}"
        )

    def status(user, client, path, *args, password=None):
        """The HTTP status of a request as `user`, with `client`'s password."""
        password = password or f"cat {files}/{client}"
        arguments = " ".join(shlex.quote(a) for a in args)
        command = (
            f"(printf 'user = heighliner-client-{client}:'; {password}) | curl -sS --max-time 10"
            f" --config - -o /dev/null -w '%{{http_code}}' -H 'Content-Type: application/json'"
            f" {arguments} {shlex.quote(url + path)}"
        )
        # 000 while CouchDB isn't listening.
        return machine.execute(f"runuser -u {user} -- sh -c {shlex.quote(command)}")[1]

    def eventually(user, client, path, expected, **kwargs):
        for _ in range(60):
            if status(user, client, path, **kwargs) == expected:
                return
            machine.sleep(1)
        assert False, f"{client} at {path} never returned {expected}"

    def declare(tables):
        lines = []
        for name, database in tables.items():
            lines += [f"[databases.{name}]", f'id = "{database}"']
        path = "/home/alice/.config/heighliner/config.toml"
        printed = " ".join(shlex.quote(line) for line in lines)
        command = (
            f"{{ sed '/^\\[databases\\./,$d' {path}; printf '%s\\n' {printed}; }} >{path}.new"
            f" && mv {path}.new {path}"
        )
        machine.succeed(f"su - alice -c {shlex.quote(command)}")

    machine.wait_until_succeeds("test -e /home/alice/.config/heighliner/config.toml")

    with subtest("Each password file is its user's alone"):
        machine.succeed(f"""test "$(stat -c '%U %a' {files})" = 'root 711'""")
        machine.succeed(f"""test "$(stat -c '%U %a' {files}/notes)" = 'app 400'""")
        machine.succeed(f"""test "$(stat -c '%U %a' {files}/other)" = 'bob 400'""")
        for user in ["alice", "bob"]:
            machine.fail(f"runuser -u {user} -- cat {files}/notes")
        machine.fail(f"runuser -u app -- ls {files}")
        machine.succeed(f"""test "$(stat -c '%U %a' {secrets})" = 'root 700'""")
        machine.succeed(f"cmp {secrets}/notes.app {files}/notes")
        machine.succeed(f"grep -Eqx '[0-9a-f]{{64}}' {files}/notes")
        machine.succeed(f"test $(stat -c %s {files}/notes) = 64")

    with subtest("A client reads and writes only its declared Database"):
        # Documents heighliner didn't place there make taken a collision.
        admin("/taken", "-X", "PUT")
        admin("/taken/kept", "-X", "PUT", "-d", '{"value":0}')
        admin("/private", "-X", "PUT")
        declare({"notes": uuid, "taken": "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1"})
        eventually("app", "notes", "/notes", "200")
        assert status("app", "notes", "/notes/doc", "-X", "PUT", "-d", '{"value":1}') == "201"
        assert status("app", "notes", "/notes/doc") == "200"
        for path, args in [
            ("/notes/_design/app", ["-X", "PUT", "-d", '{"views":{}}']),
            ("/taken", []),
            ("/private", []),
            ("/_replicator/job", ["-X", "PUT", "-d", '{"source":"a","target":"b"}']),
            ("/_users/_all_docs", []),
            ("/_all_dbs", []),
            ("/new", ["-X", "PUT"]),
        ]:
            code = status("app", "notes", path, *args)
            assert code in ["401", "403"], f"{path}: {code}"
        # CouchDB rejects a member's write of the rules as a failed write.
        code = status("app", "notes", "/notes/_security", "-X", "PUT", "-d", "{}")
        assert code in ["401", "403", "500"], code
        # A collision admits no one, and another Database isn't its own.
        for path in ["/taken", "/notes"]:
            assert status("bob", "other", path) == "403"
        # Failed logins never lock an account.
        for _ in range(6):
            assert status("app", "notes", "/notes", password="printf wrong") == "401"
        assert status("app", "notes", "/notes") == "200"
        assert json.loads(admin("/notes/doc"))["value"] == 1
        security = json.loads(admin("/notes/_security"))
        assert security["members"]["roles"] == ["_admin", f"heighliner-database:notes:{uuid}"], security
        assert security["admins"]["names"] == ["heighliner-replicator"], security

    with subtest("Passwords stay out of logs, command lines and environments"):
        for client in ["notes", "other"]:
            for command in ["journalctl -b --no-pager", "ps axeww"]:
                code, _ = machine.execute(f"{command} | grep -Fqf {files}/{client}")
                assert code == 1, f"{command} shows {client}'s password: {code}"

    with subtest("Credentials and access survive restarts and a client's tampering"):
        before = machine.succeed(f"cat {files}/notes")
        # The daemon loads root's copy, so this can't keep it from starting.
        machine.succeed(
            f"runuser -u app -- sh -c 'chmod u+w {files}/notes && head -c 2M /dev/zero >{files}/notes'"
        )
        machine.succeed("systemctl restart heighliner && sleep 3 && systemctl is-active heighliner")
        machine.succeed("systemctl restart heighliner-couchdb-clients heighliner-couchdb heighliner")
        machine.wait_for_unit("heighliner.service")
        assert machine.succeed(f"cat {files}/notes") == before
        machine.succeed(f"""test "$(stat -c '%U %a' {files}/notes)" = 'app 400'""")
        eventually("app", "notes", "/notes/doc", "200")

    with subtest("Removing the declaration revokes access and keeps documents"):
        declare({"taken": "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1"})
        eventually("app", "notes", "/notes/doc", "403")
        assert json.loads(admin("/notes/doc"))["value"] == 1
        declare({"notes": uuid})
        eventually("app", "notes", "/notes/doc", "200")

    with subtest("A new user gets a new password, and a removed client loses its account"):
        for client in ["notes", "other"]:
            machine.succeed(f"cp {files}/{client} /root/{client}-password")
        machine.succeed("/run/current-system/specialisation/changed/bin/switch-to-configuration test")
        machine.wait_for_unit("heighliner.service")
        machine.fail(f"test -e {files}/other")
        machine.succeed(f"""test "$(ls {secrets})" = notes.bob""")
        machine.succeed(f"""test "$(stat -c '%U %a' {files}/notes)" = 'bob 400'""")
        machine.fail(f"cmp -s /root/notes-password {files}/notes")
        eventually("bob", "notes", "/notes/doc", "200")
        machine.fail(f"runuser -u app -- test -r {files}/notes")
        for client in ["notes", "other"]:
            password = f"cat /root/{client}-password"
            assert status("root", client, "/_session", password=password) == "401"
        admin_users = json.loads(admin("/_users/_all_docs"))["rows"]
        assert [row["id"] for row in admin_users if "heighliner-client-" in row["id"]] == [
            "org.couchdb.user:heighliner-client-notes"
        ], admin_users
  '';
}

{
  pkgs,
  module,
  package ? null,
}:

let
  node = {
    imports = [ module ];
    services.tailscale.enable = true;
    services.heighliner = {
      enable = true;
      user = "alice";
    }
    // pkgs.lib.optionalAttrs (package != null) { inherit package; };
    users.users.alice.isNormalUser = true;
    environment.systemPackages = [ pkgs.curl ];
  };
in
pkgs.testers.runNixOSTest {
  name = "heighliner-databases";

  nodes.machine = {
    imports = [ node ];
    services.heighliner.databases.enable = true;
    users.users.bob.isNormalUser = true;
    # Exercise the listener itself without relying on firewall rules.
    networking.firewall.enable = false;
  };

  nodes.outside =
    { config, ... }:
    {
      imports = [ node ];
      assertions = [
        {
          assertion =
            !config.services.heighliner.databases.enable
            && !(config.systemd.services ? heighliner-couchdb)
            && !(config.systemd.services ? heighliner-couchdb-password)
            && !(config.systemd.services ? heighliner-couchdb-clients)
            && !(config.systemd.services.heighliner.serviceConfig ? LoadCredential)
            && !(pkgs.lib.hasInfix "--databases" config.systemd.services.heighliner.serviceConfig.ExecStart);
          message = "CouchDB and its credentials must be opt-in.";
        }
      ];
    };

  testScript = ''
    import json
    import shlex

    start_all()
    unit = "heighliner-couchdb.service"
    url = "http://127.0.0.1:15984"
    source = "/var/lib/heighliner-couchdb-password/password"
    machine.wait_for_unit(unit)
    machine.wait_for_unit("heighliner.service")
    machine.wait_for_open_port(15984)

    # Read the daemon's credential inside its mount namespace. Feed curl
    # its credentials on stdin, keeping them out of argv and test output.
    pid = machine.succeed("systemctl show -p MainPID --value heighliner").strip()
    credential = "/run/credentials/heighliner.service/couchdb-password"
    read = f"nsenter -t {pid} -m runuser -u alice -- cat {credential}"
    admin = (
        f"(printf 'user = heighliner:'; {read}) | "
        f"curl -fsS --max-time 10 --config - {url}"
    )

    with subtest("The unauthenticated and remote interfaces are closed"):
        outside.wait_for_unit("multi-user.target")
        outside.fail("test -e /var/lib/heighliner-couchdb-password")
        code, _ = outside.execute("curl -sS --max-time 5 http://machine:15984/")
        assert code == 7, code  # connection failed
        machine.succeed("ss -lnt | grep -F '127.0.0.1:15984 '")
        for path in ["/", "/_all_dbs"]:
            status = machine.succeed(f"curl -sS -o /dev/null -w '%{{http_code}}' {url}{path}")
            assert status == "401", status

    with subtest("The daemon can write offline without a tailnet or peers"):
        machine.wait_until_succeeds(f"{admin}/_users")
        identity = json.loads(machine.succeed(f"{admin}/"))["uuid"]
        membership = json.loads(machine.succeed(f"{admin}/_membership"))
        assert membership["all_nodes"] == ["nonode@nohost"], membership
        machine.succeed(f"{admin}/offline -X PUT")
        machine.succeed(f"""{admin}/offline/doc -X PUT -H 'Content-Type: application/json' -d '{{"value":42}}'""")

    with subtest("The same credentials and data survive restart"):
        machine.succeed(f"systemctl restart {unit}")
        machine.wait_until_succeeds(f"{admin}/_up")
        assert json.loads(machine.succeed(f"{admin}/"))["uuid"] == identity
        assert json.loads(machine.succeed(f"{admin}/offline/doc"))["value"] == 42

    with subtest("A dump restores into a new database only administrators read"):
        header = {"format": "heighliner-couchdb-dump/1", "database": "dd7d9254-577f-44a8-a71c-2b25ec016a71", "name": "offline", "revs_limit": 3}
        leaf = '{"_id":"doc","_rev":"1-a","_revisions":{"start":1,"ids":["a"]},"value":12345678901234567890123}'
        lines = [json.dumps(header), leaf, '{"end":true,"revisions":1}']
        dump = "".join(line + "\n" for line in lines)
        write = f"umask 077 && printf %s {shlex.quote(dump)} >/tmp/dump.ndjson"
        machine.succeed(f"runuser -u alice -- sh -c {shlex.quote(write)}")
        machine.succeed("head -c -1 /tmp/dump.ndjson >/tmp/cut.ndjson")
        # As the README says to run it.
        restore = f"systemd-run --pipe --wait --quiet --collect --same-dir -p LoadCredential=couchdb-password:{source} heighliner db restore"
        before = machine.succeed(f"{admin}/_all_dbs")
        for command, error in [
            (f"{restore} /tmp/cut.ndjson", "it was cut short in line 3"),
            ("heighliner --on machine db restore /tmp/dump.ndjson", "without --on"),
        ]:
            code, output = machine.execute(f"{command} 2>&1")
            assert code == 1 and error in output, output
        assert machine.succeed(f"{admin}/_all_dbs") == before
        out = machine.succeed(f"{restore} /tmp/dump.ndjson")
        db = out.split("at http://127.0.0.1:15984/")[1].split(". ")[0]
        assert db.startswith("heighliner-restore%24"), out
        assert "12345678901234567890123" in machine.succeed(f"{admin}/{db}/doc")
        assert machine.succeed(f"{admin}/{db}/_revs_limit").strip() == "3"
        assert json.loads(machine.succeed(f"{admin}/offline/doc"))["value"] == 42
        security = json.loads(machine.succeed(f"{admin}/{db}/_security"))
        assert security["members"] == {"names": [], "roles": ["_admin"]}, security

    with subtest("State and credentials stay private"):
        machine.succeed(f"""test "$(stat -c '%U %a' {source})" = 'root 600'""")
        machine.succeed("test $(stat -Lc %a /var/lib/heighliner-couchdb) = 700")
        machine.fail(f"runuser -u alice -- test -r {source}")
        machine.fail(f"nsenter -t {pid} -m runuser -u bob -- test -r {credential}")
        machine.fail("runuser -u bob -- test -r /run/heighliner-couchdb/local.ini")
        machine.succeed(f"{read} | cmp - {source}")
        machine.succeed(f"{read} | curl -fsS -d name=heighliner --data-urlencode password@- {url}/_session")
        machine.fail("journalctl -b -u heighliner-couchdb | grep -Fq '[chttpd_auth] secret set to'")
        for command in ["journalctl -b --no-pager", "ps axeww"]:
            code, _ = machine.execute(f"{command} | grep -Fqf {source}")
            assert code == 1, f"checking {command} for the password returned {code}"
  '';
}

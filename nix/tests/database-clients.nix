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

  testScript = builtins.readFile ./database-clients.py;
}

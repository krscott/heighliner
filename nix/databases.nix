{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.heighliner;
  couchdb = pkgs.couchdb3;
  port = 15984;
  state = "/var/lib/heighliner-couchdb";
  runtime = "/run/heighliner-couchdb";
  credential = "heighliner-couchdb-password";
  password = "/var/lib/${credential}/password";

  # Without a node name Erlang runs standalone, with no distribution
  # socket or shared Erlang port mapper.
  args = pkgs.runCommand "heighliner-couchdb.args" { } ''
    substitute ${couchdb}/etc/vm.args "$out" --replace-fail '-name couchdb@127.0.0.1' ""
  '';

  settings = pkgs.writeText "heighliner-couchdb.ini" ''
    [couchdb]
    single_node = true
    database_dir = ${state}
    view_index_dir = ${state}
    uri_file = ${runtime}/couchdb.uri

    [smoosh]
    state_dir = ${state}

    [cluster]
    n = 1

    [chttpd]
    bind_address = 127.0.0.1
    port = ${toString port}
    require_valid_user = true
  '';

  withPassword = {
    requires = [ "${credential}.service" ];
    after = [ "${credential}.service" ];
    serviceConfig.LoadCredential = [ "couchdb-password:${password}" ];
  };
in
{
  options.services.heighliner.databases.enable = lib.mkEnableOption ''
    a private single-node CouchDB for Heighliner on 127.0.0.1:${toString port}
  '';

  config = lib.mkIf (cfg.enable && cfg.databases.enable) {
    assertions = [
      {
        assertion =
          let
            other = config.services.couchdb;
          in
          !other.enable || toString (other.extraConfig.chttpd.port or other.port) != toString port;
        message = "services.heighliner.databases reserves port ${toString port}. Change services.couchdb.port or its extraConfig.chttpd.port override.";
      }
    ];

    # Neither consumer can replace the source of the other's credential.
    systemd.services.${credential} = {
      description = "Provision Heighliner's local CouchDB administrator password";
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
        StateDirectory = credential;
        StateDirectoryMode = "0700";
        UMask = "0077";
      };
      script = ''
        set -euo pipefail
        cd "$STATE_DIRECTORY"
        if [ ! -e password ]; then
          ${lib.getExe pkgs.openssl} rand -hex 32 >password.new
          mv password.new password
        fi
        if [[ ! $(<password) =~ ^[0-9a-f]{64}$ ]]; then
          echo "Invalid CouchDB password file: ${password}" >&2
          exit 1
        fi
      '';
    };

    systemd.services.heighliner = withPassword;

    # The NixOS CouchDB module owns the machine's general-purpose instance.
    systemd.services.heighliner-couchdb = lib.mkMerge [
      withPassword
      {
        description = "Heighliner's local CouchDB";
        wantedBy = [ "multi-user.target" ];
        environment = {
          COUCHDB_ARGS_FILE = args;
          COUCHDB_INI_FILES = "${couchdb}/etc/default.ini ${settings} ${state}/identity.ini ${runtime}/local.ini";
          HOME = state;
        };
        serviceConfig = {
          DynamicUser = true;
          StateDirectory = "heighliner-couchdb";
          StateDirectoryMode = "0700";
          RuntimeDirectory = "heighliner-couchdb";
          RuntimeDirectoryMode = "0700";
          UMask = "0077";
          IPAddressAllow = "localhost";
          IPAddressDeny = "any";
          ExecStart = "${couchdb}/bin/couchdb";
          # Let Erlang stop its own helper processes on shutdown.
          KillMode = "mixed";
          Restart = "on-failure";
          RestartSec = 5;
        };
        preStart = ''
          set -euo pipefail
          cd "$STATE_DIRECTORY"
          if [ ! -e identity.ini ]; then
            printf '[couchdb]\nuuid = ' >identity.ini.new
            ${lib.getExe pkgs.openssl} rand -hex 16 >>identity.ini.new
            mv identity.ini.new identity.ini
          fi
          # CouchDB hashes the password in its last, writable INI file.
          {
            printf '[admins]\nheighliner = '
            cat "$CREDENTIALS_DIRECTORY/couchdb-password"
          } >"$RUNTIME_DIRECTORY/local.ini"
        '';
      }
    ];
  };
}

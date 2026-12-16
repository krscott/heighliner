{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.heighliner;
  other = config.services.couchdb;
  couchdb = pkgs.couchdb3;
  port = 15984;
  state = "/var/lib/heighliner-couchdb";
  runtime = "/run/heighliner-couchdb";
  credential = "heighliner-couchdb-password";
  password = "/var/lib/${credential}/password";
  reserved = [
    state
    runtime
    (dirOf password)
    # DynamicUser stores state under private, and /var/run links to /run.
    "/var/lib/private/heighliner-couchdb"
    "/var/run/heighliner-couchdb"
  ];
  isReserved = path: lib.any (dir: lib.path.hasPrefix (/. + dir) (/. + toString path)) reserved;

  # Without a node name Erlang runs standalone, with no distribution
  # socket or shared Erlang port mapper. Existing shard maps refer to
  # this node as nonode@nohost, so its name must stay stable.
  args = pkgs.runCommand "heighliner-couchdb.args" { } ''
    sed -E '/^[[:space:]]*-s?name[[:space:]]/d' ${couchdb}/etc/vm.args >"$out"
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
    a private single-node CouchDB for Heighliner on 127.0.0.1:${toString port},
    and the daemon's replication forwarder on 127.0.0.1:${toString (port + 1)}
  '';

  config = lib.mkIf (cfg.enable && cfg.databases.enable) {
    assertions = lib.optionals other.enable [
      {
        # The daemon forwards replication on the next port.
        assertion =
          !lib.elem (toString (other.extraConfig.chttpd.port or other.port)) [
            (toString port)
            (toString (port + 1))
          ];
        message = "services.heighliner.databases reserves ports ${toString port} and ${toString (port + 1)}. Change services.couchdb.port or its extraConfig.chttpd.port override.";
      }
      {
        # Both services manage ownership of their directories at start.
        assertion =
          !lib.any isReserved [
            other.databaseDir
            other.viewIndexDir
            other.configFile
            other.uriFile
            other.logFile
          ];
        message = "Keep services.couchdb files outside Heighliner's reserved directories (${lib.concatStringsSep ", " reserved}).";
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
        if [[ ! -e password || $(stat -c %s password) != 64 || ! $(<password) =~ ^[0-9a-f]{64}$ ]]; then
          ${lib.getExe pkgs.openssl} rand -hex 32 | tr -d '\n' >password.new
          mv password.new password
        fi
      '';
    };

    # The daemon sends credentials to CouchDB's port, so let CouchDB take
    # it first at boot.
    systemd.services.heighliner = lib.mkMerge [
      withPassword
      {
        wants = [ "heighliner-couchdb.service" ];
        after = [ "heighliner-couchdb.service" ];
      }
    ];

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
          if [ ! -s identity.ini ]; then
            printf '[couchdb]\nuuid = ' >identity.ini.new
            ${lib.getExe pkgs.openssl} rand -hex 16 >>identity.ini.new
            sync -d identity.ini.new
            mv identity.ini.new identity.ini
          fi
          # CouchDB hashes the password in its last, writable INI file.
          {
            # Generating the cookie secret on first login would log it.
            printf '[chttpd_auth]\nsecret = '
            ${lib.getExe pkgs.openssl} rand -hex 32
            printf '[admins]\nheighliner = '
            cat "$CREDENTIALS_DIRECTORY/couchdb-password"
            printf '\n'
          } >"$RUNTIME_DIRECTORY/local.ini"
        '';
      }
    ];
  };
}

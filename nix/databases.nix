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
  clientsDir = "/var/lib/heighliner-couchdb-clients";
  reserved = [
    state
    runtime
    (dirOf password)
    clientsDir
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

  clients = cfg.databases.clients;
  localName = "[a-z][a-z0-9_-]{0,127}";

  withPassword = {
    requires = [ "${credential}.service" ];
    after = [ "${credential}.service" ];
    serviceConfig.LoadCredential = [ "couchdb-password:${password}" ];
  };
in
{
  options.services.heighliner.databases = {
    enable = lib.mkEnableOption ''
      a private single-node CouchDB for Heighliner on 127.0.0.1:${toString port},
      and the daemon's replication forwarder on 127.0.0.1:${toString (port + 1)}
    '';

    clients = lib.mkOption {
      default = { };
      example = lib.literalExpression ''
        {
          notes = {
            database = "notes";
            user = "notes";
          };
        }
      '';
      description = ''
        Database Clients: local applications that each read and write one
        Database in Heighliner's CouchDB, through an account of their own.
        The account reaches the Database only while this Node's config file
        declares it under `database`, and only where the local name holds
        the declared UUID. It can't change design documents or security
        rules, and reaches no other Database. Removing a client deletes its
        account; giving it another user gives it a new password.
      '';
      type = lib.types.attrsOf (
        lib.types.submodule (
          { name, config, ... }:
          {
            options = {
              database = lib.mkOption {
                type = lib.types.strMatching localName;
                example = "notes";
                description = "The local name of the Database, as this Node's config file declares it.";
              };
              user = lib.mkOption {
                type = lib.types.str;
                example = "notes";
                description = "The local user, defined in users.users, who alone can read the password file.";
              };
              url = lib.mkOption {
                type = lib.types.str;
                readOnly = true;
                default = "http://127.0.0.1:${toString port}/${config.database}";
                defaultText = lib.literalExpression ''"http://127.0.0.1:${toString port}/''${database}"'';
                description = "The Database's URL, for the client.";
              };
              username = lib.mkOption {
                type = lib.types.str;
                readOnly = true;
                default = "heighliner-client-${name}";
                defaultText = lib.literalExpression ''"heighliner-client-<name>"'';
                description = "The client's CouchDB account name.";
              };
              passwordFile = lib.mkOption {
                type = lib.types.str;
                readOnly = true;
                default = "${clientsDir}/${name}";
                defaultText = lib.literalExpression ''"${clientsDir}/<name>"'';
                description = ''
                  The file holding the account's password, 64 hexadecimal
                  digits with no newline. It persists across restarts.
                '';
              };
            };
          }
        )
      );
    };
  };

  # Clients without databases.enable fail its assertion, not go unused.
  config = lib.mkIf (cfg.enable && (cfg.databases.enable || clients != { })) {
    assertions = [
      {
        assertion = cfg.databases.enable;
        message = "services.heighliner.databases.clients needs services.heighliner.databases.enable.";
      }
    ]
    ++ lib.concatLists (
      lib.mapAttrsToList (name: client: [
        {
          assertion = builtins.match localName name != null;
          message = "services.heighliner.databases.clients.${name}: start the name with a-z and use only a-z, 0-9, _ and - (128 characters at most).";
        }
        {
          assertion = config.users.users ? ${client.user};
          message = "services.heighliner.databases.clients.${name}.user names ${client.user}, who isn't in users.users.";
        }
      ]) clients
    )
    ++ lib.optionals other.enable [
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

    # Each password file belongs to its client's user. Only root can
    # change the directory, so a client can't swap its file for a link.
    systemd.services.heighliner-couchdb-clients = {
      description = "Provision Heighliner's Database Client passwords";
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
        StateDirectory = "heighliner-couchdb-clients";
        StateDirectoryMode = "0711";
        UMask = "0077";
      };
      script = ''
        set -euo pipefail
        shopt -s nullglob
        cd "$STATE_DIRECTORY"
        declare -A users=(${
          lib.concatStrings (
            lib.mapAttrsToList (
              name: client: " [${lib.escapeShellArg name}]=${lib.escapeShellArg client.user}"
            ) clients
          )
        } )
        for file in *; do
          [[ -v users[$file] ]] || rm -f -- "$file"
        done
        for client in "''${!users[@]}"; do
          user=''${users[$client]}
          # Another user gets another password, so the last can't keep it.
          if [[ -L $client || ! -f $client || $(stat -c %U "$client") != "$user" ||
            $(stat -c %s "$client") != 64 || ! $(<"$client") =~ ^[0-9a-f]{64}$ ]]; then
            rm -f -- "$client"
            ${lib.getExe pkgs.openssl} rand -hex 32 | tr -d '\n' >"$client.new"
            chown -- "$user" "$client.new"
            mv -- "$client.new" "$client"
          fi
          chmod 0400 -- "$client"
        done
      '';
    };

    systemd.services.heighliner = lib.mkMerge [
      withPassword
      {
        requires = [ "heighliner-couchdb-clients.service" ];
        after = [ "heighliner-couchdb-clients.service" ];
        serviceConfig.LoadCredential = lib.mapAttrsToList (
          name: client: "couchdb-client-${name}:${client.passwordFile}"
        ) clients;
        # The daemon sets the passwords it loads at start.
        restartTriggers = [ (builtins.toJSON (lib.mapAttrs (_: client: client.user) clients)) ];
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

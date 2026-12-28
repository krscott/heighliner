# Runs heighliner and the Syncthing it drives as one user, reachable only
# over Tailscale, and able to reach nothing else. Cloud Folders, if enabled,
# add an rclone that reaches the internet, which only the user can drive.
{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.heighliner;
  inherit (config.services.tailscale) interfaceName;

  stateDir = "/var/lib/heighliner";
  syncthingHome = "${stateDir}/syncthing";
  apiKeyFile = "${stateDir}/syncthing-api-key";
  socket = "/run/heighliner/syncthing.sock";
  rcloneSocket = "/run/heighliner-rclone/rclone.sock";
  # The ports Apps are served on, fixed in the daemon.
  appPorts = {
    from = 7200;
    to = 7299;
  };

  # Syncthing's sync port, which heighliner configures it to listen on.
  syncthingPort = 22000;

  syncthing = lib.getExe cfg.syncthingPackage;

  # Creates the API key and Syncthing's first configuration, hardened
  # before Syncthing ever starts, so it never contacts the internet.
  prepareSyncthing = pkgs.writeShellScript "heighliner-syncthing-prepare" ''
    set -euo pipefail
    umask 077
    if [ ! -s ${apiKeyFile} ]; then
      ${lib.getExe' pkgs.coreutils "head"} -c 32 /dev/urandom \
        | ${lib.getExe' pkgs.coreutils "base64"} \
        | ${lib.getExe' pkgs.coreutils "tr"} -d '/+=\n' >${apiKeyFile}.new
      mv ${apiKeyFile}.new ${apiKeyFile}
    fi
    if [ -e ${syncthingHome} ]; then
      exit 0
    fi
    # Made aside and moved into place, so a start cut short never leaves
    # a configuration that isn't hardened.
    rm -rf ${syncthingHome}.new
    STNODEFAULTFOLDER=1 ${syncthing} generate --home=${syncthingHome}.new --no-port-probing
    config=${syncthingHome}.new/config.xml
    harden() {
      if ! grep -qF "$1" "$config"; then
        echo "can't harden Syncthing's first configuration: it has no $1" >&2
        exit 1
      fi
      sed -i "s|$1|$2|" "$config"
    }
    harden '<globalAnnounceEnabled>true' '<globalAnnounceEnabled>false'
    harden '<localAnnounceEnabled>true' '<localAnnounceEnabled>false'
    harden '<relaysEnabled>true' '<relaysEnabled>false'
    harden '<natEnabled>true' '<natEnabled>false'
    harden '<crashReportingEnabled>true' '<crashReportingEnabled>false'
    harden '<urAccepted>0' '<urAccepted>-1'
    harden '<stunKeepaliveStartS>180' '<stunKeepaliveStartS>0'
    # Until heighliner sets this device's Tailscale addresses.
    harden '<listenAddress>default' '<listenAddress>tcp://127.0.0.1:${toString syncthingPort}'
    mv ${syncthingHome}.new ${syncthingHome}
  '';

  runSyncthing = pkgs.writeShellScript "heighliner-syncthing" ''
    set -euo pipefail
    STGUIAPIKEY=$(<${apiKeyFile})
    export STGUIAPIKEY
    exec ${syncthing} serve \
      --home=${syncthingHome} \
      --gui-address=unix://${socket} \
      --no-browser \
      --no-restart \
      --no-upgrade
  '';

  # Nodes authorize the calling device, not the local account on it, so
  # each Node keeps its other accounts, root included, from calling any
  # Node. A system service that makes requests for others, such as a Nix
  # build or a proxy, runs as another account and is refused too, and so
  # are containers and VMs, whose forwarded traffic may leave with this
  # Node's address.
  #
  # Some sockets, such as SMC's, have no user to match, and neither do the
  # last packets of a closed one, so a packet with no user is refused only
  # if it opens a connection. The rejection is ICMP, from this machine:
  # Tailscale's own firewall drops a TCP reset, which would come from the
  # other Node's address.
  ports = "{ ${
    lib.concatMapStringsSep ", " toString [
      cfg.port
      cfg.backups.port
      cfg.https.port
      "${toString appPorts.from}-${toString appPorts.to}"
    ]
  } }";
  callers = ''
    chain output {
      type filter hook output priority filter; policy accept;
      ip daddr 100.64.0.0/10 tcp dport ${ports} jump local
      ip6 daddr fd7a:115c:a1e0::/48 tcp dport ${ports} jump local
    }
    chain local {
      meta skuid "${cfg.user}" accept
      meta skuid != "${cfg.user}" reject with icmpx port-unreachable
      tcp flags & (syn | ack) == syn reject with icmpx port-unreachable
    }
    chain forward {
      type filter hook forward priority filter; policy accept;
      ip daddr 100.64.0.0/10 tcp dport ${ports} reject with icmpx port-unreachable
      ip6 daddr fd7a:115c:a1e0::/48 tcp dport ${ports} reject with icmpx port-unreachable
    }
  '';

  service = {
    User = cfg.user;
    Group = config.users.users.${cfg.user}.group;
    StateDirectory = "heighliner";
    StateDirectoryMode = "0700";
    Restart = "on-failure";
    RestartSec = 5;
    # Only Tailscale's addresses and this machine; the egress allowlist.
    # The IPv6 range is where headscale and Tailscale give devices their
    # addresses; it also holds Tailscale's 4via6 routes to subnets behind
    # subnet routers, which a deny can't carve out, since allows win.
    IPAddressAllow = [
      "localhost"
      "100.64.0.0/10"
      "fd7a:115c:a1e0::/48"
    ];
    IPAddressDeny = "any";
    RestrictAddressFamilies = [
      "AF_UNIX"
      "AF_INET"
      "AF_INET6"
      "AF_NETLINK"
    ];
    # Not PrivateTmp or PrivateDevices: a Replica may be anywhere the user
    # can write, /tmp and /dev/shm included.
    NoNewPrivileges = true;
    ProtectSystem = "full";
    ProtectKernelTunables = true;
    ProtectKernelModules = true;
    ProtectKernelLogs = true;
    ProtectControlGroups = true;
    ProtectClock = true;
    ProtectHostname = true;
    RestrictNamespaces = true;
    RestrictRealtime = true;
    RestrictSUIDSGID = true;
    LockPersonality = true;
    SystemCallArchitectures = "native";
  };
in
{
  imports = [ ./databases.nix ];

  options.services.heighliner = {
    enable = lib.mkEnableOption "heighliner, a control plane for the owner's Tailscale devices that keeps directories replicated with Syncthing, moves Bluetooth Peripherals between them, takes Remote Input from its web UI, and controls TVs on their LANs";

    package = lib.mkOption {
      type = lib.types.package;
      default = pkgs.callPackage ../default.nix { };
      defaultText = lib.literalMD "heighliner, built from this flake";
      description = "The heighliner package.";
    };

    syncthingPackage = lib.mkPackageOption pkgs "syncthing" { };

    user = lib.mkOption {
      type = lib.types.str;
      example = "alice";
      description = ''
        The user whose directories this Node replicates. Heighliner and
        Syncthing run as this user, so they can read and write the
        replicas, and only this user's Tailscale devices can use them. On
        this Node, no other account can call heighliner, on any Node.
      '';
    };

    port = lib.mkOption {
      type = lib.types.port;
      default = 7130;
      description = ''
        The port heighliner serves its web UI, API and Node protocol on,
        on this device's Tailscale addresses. Every Node of a Fleet must
        use the same one.
      '';
    };

    https = {
      enable = lib.mkEnableOption ''
        the installable HTTPS UI, forwarding to other Fleet Nodes, and HTTPS
        for this Node's Apps, whose addresses it changes.
        Requests a Tailscale certificate at startup, permanently publishing
        this Node's full DNS name in public certificate transparency logs
      '';
      port = lib.mkOption {
        type = lib.types.port;
        default = 7132;
        description = ''
          Port for the HTTPS UI on this Node's Tailscale addresses. Set the
          same one on every Node of a Fleet, even those without HTTPS: each
          keeps its other accounts from calling this port on any Node.
          Choose a port the service user can bind. The module does not
          grant permission to bind privileged ports such as 443.
        '';
      };
    };

    configFile = lib.mkOption {
      type = lib.types.nullOr (lib.types.strMatching "/.+");
      default = null;
      example = "/home/alice/fleet/laptop.toml";
      description = ''
        This Node's TOML config file. If null, it defaults to
        ~/.config/heighliner/config.toml in the user's home. The daemon
        creates the directory at startup if needed, so the home must then
        be writable. If the file is missing, the daemon recovers Replicas,
        Database Declarations, Backups, Apps, web links and Cloud Folders
        from saved state and the first pull of other Nodes' records. If it
        can't read any of these but Replicas and Backups, it leaves the file
        missing and reports why. The daemon rereads the file when it changes and keeps
        comments when the web UI or CLI edits it.

        It may be a symlink, for example into a checkout of your
        configuration; edits replace what it points to by writing a new file
        beside it and renaming that over it. So the user must be able to write
        the file and the directory it's in, which rules out /etc and /usr,
        read-only to the daemon. Give it as a string, not a Nix path, which
        would be copied into the read-only Nix store.
      '';
    };

    retentionDays = lib.mkOption {
      type = lib.types.ints.between 1 36500;
      default = 30;
      description = ''
        The Retention Window: how many days superseded configuration and
        displaced versions are kept. An item can set its own.
      '';
    };

    pullEvery = lib.mkOption {
      type = lib.types.ints.positive;
      default = 60;
      description = "Seconds between pulls of the other Nodes' configuration.";
    };

    backups = {
      port = lib.mkOption {
        type = lib.types.port;
        default = 7131;
        description = ''
          The port this Node serves the restic repositories it receives
          Backups in on, on its Tailscale addresses. Every Node of a Fleet
          must use the same one.
        '';
      };

      passwordFile = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "/.+");
        default = null;
        example = "/run/secrets/heighliner-restic";
        description = ''
          A file holding the restic repositories' password, readable by
          the user. Give every Node the same one; restoring a snapshot
          needs it too. Without it, this Node takes no snapshots of its
          Backups, and though it still receives other Nodes', it can't
          delete the snapshots their `keep` no longer keeps.
        '';
      };
    };

    cloud = {
      enable = lib.mkEnableOption ''
        Cloud Folders: syncing directories with cloud storage accounts, as
        this Node's config file declares. Runs an rclone that, unlike the
        daemon and Syncthing, can reach the internet
      '';
      package = lib.mkPackageOption pkgs "rclone" { };
    };

    audio.enable = lib.mkEnableOption ''
      control of the active desktop's PipeWire devices on seat0. The owner's
      Tailscale devices can select, mute, unmute and adjust outputs and
      microphones for any local desktop user, even while locked
    '';

    remoteInput.enable = lib.mkEnableOption ''
      Remote Input: the web UI's touchpad and keyboard for this Node. The
      daemon gets write access to /dev/uinput, to create a virtual keyboard
      and pointer, which can type into any session on the machine, the
      login screen included
    '';

    tvNetworks = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "192.168.1.0/24" ];
      description = ''
        The networks of the TVs this Node's config file declares, in CIDR
        notation. The daemon may otherwise reach only Tailscale and this
        machine, so these are opened to it, along with the broadcast
        address 255.255.255.255, which Wake-on-LAN sends to.
      '';
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion =
          !cfg.https.enable
          || !(builtins.elem cfg.https.port [
            cfg.port
            cfg.backups.port
            syncthingPort
          ]);
        message = "services.heighliner.https.port must be distinct from the HTTP, Backup and Syncthing ports.";
      }
      {
        assertion = lib.all (port: port < appPorts.from || port > appPorts.to) (
          [
            cfg.port
            cfg.backups.port
          ]
          ++ lib.optional cfg.https.enable cfg.https.port
        );
        message = "services.heighliner's ports must not be from 7200 to 7299, which its Apps are served on.";
      }
      {
        assertion = config.services.tailscale.enable;
        message = "services.heighliner needs services.tailscale.enable: Nodes only reach each other over Tailscale.";
      }
      {
        # With nftables, a missing user would keep the Node's whole firewall from loading.
        assertion =
          let
            user = config.users.users.${cfg.user} or null;
          in
          user != null && user.enable && user.name == cfg.user;
        message = "services.heighliner.user names ${cfg.user}, who must be an enabled account in users.users under that same name.";
      }
    ];

    environment.systemPackages = [
      cfg.package
      # For restoring Backups, with the restic that takes them.
      pkgs.restic
    ]
    # For `heighliner cloud login`.
    ++ lib.optional cfg.cloud.enable cfg.cloud.package;

    hardware.uinput.enable = lib.mkIf cfg.remoteInput.enable true;

    # Reachable only over Tailscale.
    networking.firewall.interfaces.${interfaceName} = {
      allowedTCPPorts = [
        cfg.port
        cfg.backups.port
        syncthingPort
      ]
      ++ lib.optional cfg.https.enable cfg.https.port;
      allowedTCPPortRanges = [ appPorts ];
    };

    # NixOS's nftables firewall replaces all its tables in one step, so a
    # reload never leaves this one out, even when it flushes every table.
    networking.nftables = lib.mkIf config.networking.nftables.enable {
      tables.heighliner = {
        family = "inet";
        content = callers;
      };
      # The build sandbox, which checks the rules, doesn't have the user.
      preCheckRuleset = ''
        sed -i 's/skuid \(!= \)\?"${cfg.user}"/skuid \1"nobody"/' ruleset.conf
      '';
    };
    # With the iptables firewall, or none, a service loads the table.
    systemd.services.heighliner-callers = lib.mkIf (!config.networking.nftables.enable) (
      let
        nft = lib.getExe pkgs.nftables;
        load = "${nft} -f ${pkgs.writeText "heighliner-callers.nft" ''
          table inet heighliner
          delete table inet heighliner
          table inet heighliner {
            ${callers}
          }
        ''}";
      in
      {
        description = "Let only ${cfg.user} call heighliner's Nodes";
        wantedBy = [ "multi-user.target" ];
        wants = [ "network-pre.target" ];
        before = [
          "network-pre.target"
          "shutdown.target"
        ];
        after = [ "sysinit.target" ];
        # As for the firewall's own services: start before the network
        # without waiting for basic.target, which could make a cycle.
        unitConfig.DefaultDependencies = false;
        conflicts = [ "shutdown.target" ];
        # Replaces the table in one step, never leaving it out.
        reloadIfChanged = true;
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
          ExecStart = load;
          ExecReload = load;
          ExecStop = "${nft} 'table inet heighliner; delete table inet heighliner'";
        };
      }
    );

    # Only the daemon gets the supplementary group. Keep the key outside
    # user-writable directories and replace the key and chain together.
    users.groups.heighliner-https = lib.mkIf cfg.https.enable { };
    systemd.services.heighliner-certificate = lib.mkIf cfg.https.enable {
      description = "Renew Heighliner's Tailscale certificate";
      after = [ "tailscaled.service" ];
      wants = [ "tailscaled.service" ];
      path = [
        config.services.tailscale.package
        pkgs.jq
        pkgs.openssl
      ];
      serviceConfig = {
        Type = "oneshot";
        Group = "heighliner-https";
        RuntimeDirectory = "heighliner-https";
        RuntimeDirectoryMode = "0750";
        RuntimeDirectoryPreserve = "yes";
        UMask = "0077";
        Restart = "on-failure";
        RestartSec = "5min";
        TimeoutStartSec = "3min";
      };
      script = ''
        set -euo pipefail
        cd "$RUNTIME_DIRECTORY"
        name=$(tailscale status --json | jq -er '.Self.DNSName | rtrimstr(".") | select(length > 0)')
        tailscale cert --min-validity=168h --cert-file=chain --key-file=key "$name"
        openssl pkey -in key -out next.pem
        cat chain >> next.pem
        chmod 0640 next.pem
        mv -f next.pem server.pem
      '';
    };
    systemd.timers.heighliner-certificate = lib.mkIf cfg.https.enable {
      wantedBy = [ "timers.target" ];
      # Start issuance on activation without holding up boot or a switch.
      timerConfig = {
        OnActiveSec = "1s";
        OnCalendar = "daily";
      };
    };

    systemd.services.heighliner-syncthing = {
      description = "Syncthing, driven by heighliner";
      wantedBy = [ "multi-user.target" ];
      after = [ "network.target" ];
      serviceConfig = service // {
        ExecStartPre = prepareSyncthing;
        ExecStart = runSyncthing;
        RuntimeDirectory = "heighliner";
        RuntimeDirectoryMode = "0700";
      };
    };

    # Moves Cloud Folders' files, as the daemon tells it to. It alone may
    # reach the internet.
    systemd.services.heighliner-rclone = lib.mkIf cfg.cloud.enable {
      description = "rclone, driven by heighliner";
      wantedBy = [ "multi-user.target" ];
      after = [ "network.target" ];
      serviceConfig =
        removeAttrs service [
          "IPAddressAllow"
          "IPAddressDeny"
        ]
        // {
          ExecStart = lib.escapeShellArgs [
            (lib.getExe cfg.cloud.package)
            "rcd"
            "--config"
            "${stateDir}/rclone/rclone.conf"
            "--rc-addr"
            "unix://${rcloneSocket}"
            "--rc-no-auth"
            "--color"
            "NEVER"
            # The daemon reads why a sync failed from this.
            "--use-json-log"
          ];
          RuntimeDirectory = "heighliner-rclone";
          RuntimeDirectoryMode = "0700";
        };
    };

    # Only the daemon can reach the socket. Start a helper on demand as
    # the desktop user, without sharing their PipeWire socket or home.
    users.groups.heighliner-audio = lib.mkIf cfg.audio.enable { };
    systemd.sockets = lib.mkIf cfg.audio.enable (
      lib.mapAttrs' (
        _: user:
        lib.nameValuePair "heighliner-audio@${user.name}" {
          wantedBy = [ "sockets.target" ];
          socketConfig = {
            ListenStream = "/run/heighliner-audio/${user.name}.sock";
            SocketGroup = "heighliner-audio";
            SocketMode = "0660";
            RemoveOnStop = true;
          };
        }
      ) (lib.filterAttrs (_: user: user.isNormalUser) config.users.users)
    );

    systemd.services."heighliner-audio@" = lib.mkIf cfg.audio.enable {
      description = "Heighliner audio controls for %i";
      path = [
        pkgs.pipewire
        pkgs.wireplumber
      ];
      serviceConfig = {
        User = "%i";
        ExecStart = "${lib.getExe cfg.package} audio-service";
        StandardInput = "socket";
        StandardOutput = "journal";
        NoNewPrivileges = true;
        RestrictAddressFamilies = [ "AF_UNIX" ];
        ProtectSystem = "strict";
        ProtectHome = "read-only";
      };
    };

    systemd.services.heighliner = {
      environment.HEIGHLINER_AUDIO = lib.mkIf cfg.audio.enable "1";
      description = "heighliner";
      wantedBy = [ "multi-user.target" ];
      # The config file may be on a mount, as a home may be.
      unitConfig.RequiresMountsFor = [
        (
          if cfg.configFile == null then
            "${config.users.users.${cfg.user}.home}/.config/heighliner/config.toml"
          else
            cfg.configFile
        )
      ];
      wants = [
        "heighliner-syncthing.service"
        "tailscaled.service"
      ]
      ++ lib.optional cfg.cloud.enable "heighliner-rclone.service";
      after = [
        "heighliner-syncthing.service"
        "tailscaled.service"
      ]
      ++ lib.optional cfg.cloud.enable "heighliner-rclone.service";
      # restic takes Backups' snapshots, rest-server receives them, and
      # systemd-analyze reads their schedules.
      path = [
        pkgs.restic
        pkgs.restic-rest-server
        config.systemd.package
      ];
      serviceConfig = service // {
        ExecStart = lib.escapeShellArgs (
          map toString (
            [
              (lib.getExe cfg.package)
              "--port"
              cfg.port
              "daemon"
              "--state-dir"
              stateDir
              "--pull-every"
              cfg.pullEvery
              "--retention-days"
              cfg.retentionDays
              "--syncthing-socket"
              socket
              "--syncthing-api-key-file"
              apiKeyFile
              "--backup-port"
              cfg.backups.port
            ]
            ++ lib.optionals (cfg.configFile != null) [
              "--config-file"
              cfg.configFile
            ]
            ++ lib.optionals (cfg.backups.passwordFile != null) [
              "--backup-password-file"
              cfg.backups.passwordFile
            ]
            ++ lib.optionals cfg.cloud.enable [
              "--rclone-socket"
              rcloneSocket
            ]
            ++ lib.optionals cfg.https.enable [
              "--https-pem"
              "/run/heighliner-https/server.pem"
              "--https-port"
              cfg.https.port
            ]
            ++ lib.optional cfg.remoteInput.enable "--remote-input"
            ++ lib.optionals cfg.databases.enable (
              [ "--databases" ]
              ++ lib.concatLists (
                lib.mapAttrsToList (name: client: [
                  "--database-client"
                  "${name}=${client.database}"
                ]) cfg.databases.clients
              )
            )
          )
        );
        # /dev/uinput is the daemon's alone; the user's own sessions don't
        # get it.
        SupplementaryGroups =
          lib.optional cfg.remoteInput.enable "uinput"
          ++ lib.optional cfg.audio.enable "heighliner-audio"
          ++ lib.optional cfg.https.enable "heighliner-https";
        # TVs, on the LAN, and Wake-on-LAN's broadcast, for the daemon only.
        IPAddressAllow =
          service.IPAddressAllow ++ cfg.tvNetworks ++ lib.optional (cfg.tvNetworks != [ ]) "255.255.255.255";
      };
    };
  };
}

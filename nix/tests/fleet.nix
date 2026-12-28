# Two Nodes on a tailnet that headscale runs: an item tracked on one is
# replicated to the other in both directions, each Node's config file
# declares its replicas and takes edits from the other, each Node's daemon
# and web UI see the Fleet, a Backup declared on one keeps snapshots on the
# other, which only adds to them and alone deletes them as the Backup's
# retention says, Remote Input sent from one reaches the other's kernel, an
# App on one opens from the other, a Cloud Folder on one syncs with a
# directory standing in for a cloud, and
# a Database declared on both Nodes, under different names, is placed in
# each Node's private CouchDB and pulled both ways, through the daemons alone.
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
      services.heighliner.cloud.enable = true;
      # An application for the owner's devices, on localhost alone.
      systemd.services.gallery = {
        wantedBy = [ "multi-user.target" ];
        serviceConfig = {
          DynamicUser = true;
          ExecStart = "${pkgs.python3}/bin/python3 -m http.server 8000 --bind 127.0.0.1 --directory ${pkgs.writeTextDir "index.html" "a gallery"}";
        };
      };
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

  # fleet.py writes @stdbuf@ and @evtest@ where it needs these commands' store paths.
  testScript =
    builtins.replaceStrings
      [
        "@stdbuf@"
        "@evtest@"
      ]
      [
        "${pkgs.coreutils}/bin/stdbuf"
        "${pkgs.evtest}/bin/evtest"
      ]
      (builtins.readFile ./fleet.py);
}

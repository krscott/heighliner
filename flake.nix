{
  inputs = {
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      flake = false;
    };
    verus-bin = {
      url = "https://github.com/verus-lang/verus/releases/download/release/0.2026.12.13.c2ee748/verus-0.2026.12.13.c2ee748-x86-linux.zip";
      flake = false;
    };
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      nixpkgs,
      flake-utils,
      rust-overlay,
      verus-bin,
      ...
    }:
    let
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
    in
    {
      nixosModules.default = ./nix/module.nix;
    }
    // flake-utils.lib.eachSystem supportedSystems (
      system:
      let
        pkgs = nixpkgs.legacyPackages.${system};

        package = pkgs.callPackage ./default.nix { };

        prebuiltPackage =
          binary:
          pkgs.stdenvNoCC.mkDerivation {
            inherit (package) pname version;
            dontUnpack = true;
            nativeBuildInputs = [ pkgs.autoPatchelfHook ];
            buildInputs = package.buildInputs ++ [ pkgs.stdenv.cc.cc.lib ];
            installPhase = ''
              install -Dm755 ${binary} $out/bin/heighliner
            '';
            meta.mainProgram = "heighliner";
          };

        vmTestsFor =
          vmPackage:
          let
            vmTest =
              path:
              import path {
                inherit pkgs;
                module = ./nix/module.nix;
                package = vmPackage;
              };
          in
          {
            database-clients = vmTest ./nix/tests/database-clients.nix;
            databases = vmTest ./nix/tests/databases.nix;
            egress = vmTest ./nix/tests/egress.nix;
            fleet = vmTest ./nix/tests/fleet.nix;
          };
      in
      {
        packages = {
          "heighliner" = package;
          default = package;
        }
        // pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          verus = pkgs.callPackage ./nix/verus.nix {
            inherit verus-bin;
            inherit (pkgs.extend (import rust-overlay)) rust-bin;
          };
        };

        checks.package = package;

        # NixOS VM tests, apart from `checks` since they need KVM and take
        # minutes: `just vm-test` runs `vmTests` against the default release
        # package; CI passes a Cargo-built debug binary via `vmTestsWithBinary`.
        legacyPackages = {
          vmTests = vmTestsFor null;
          vmTestsWithBinary = binary: vmTestsFor (prebuiltPackage binary);
        };

        devShells.default = pkgs.mkShell {
          inputsFrom = [ package ];

          packages = with pkgs; [
            clippy
            just
            nixfmt
            rust-analyzer
            rustfmt
            shfmt
            shellcheck
            syncthing
            rclone
            restic
            couchdb3
            restic-rest-server
            bash
          ];
        };

        formatter = pkgs.nixfmt;
      }
    );
}

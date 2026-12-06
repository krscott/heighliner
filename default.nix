{
  lib,
  pkg-config,
  rustPlatform,
  restic,
  restic-rest-server,
  sqlite,
  syncthing,
  systemd,
}:

let
  cargoToml = lib.importTOML ./Cargo.toml;
in
rustPlatform.buildRustPackage {
  pname = cargoToml.package.name;
  inherit (cargoToml.package) version;

  src = lib.fileset.toSource {
    root = ./.;
    # Exclude only files the build can't use, so new build inputs are
    # included by default.
    fileset = lib.fileset.difference ./. (
      lib.fileset.unions [
        ./.githooks
        ./.github
        ./GLOSSARY.md
        ./LICENSE
        ./README.md
        ./default.nix
        ./docs
        ./flake.lock
        ./flake.nix
        ./justfile
        ./nix
      ]
    );
  };

  cargoLock.lockFile = ./Cargo.lock;

  # Nixpkgs' cargo setup links rusqlite to its SQLite rather than the bundled
  # one.
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ sqlite ];

  # The Syncthing driver's tests run real Syncthing instances, and the
  # Backup tests real restic, REST servers and systemd-analyze.
  nativeCheckInputs = [
    restic
    restic-rest-server
    syncthing
    systemd
  ];

  meta = {
    license = lib.licenses.gpl3Plus;
    mainProgram = "heighliner";
  };
}

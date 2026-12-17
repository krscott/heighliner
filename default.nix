{
  lib,
  openssl,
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

  # rusqlite links SQLite, found through pkg-config.
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [
    openssl
    sqlite
  ];

  # The Syncthing driver's tests run real Syncthing instances, and the
  # Backup tests real restic, REST servers and systemd-analyze.
  nativeCheckInputs = [
    restic
    restic-rest-server
    syncthing
    systemd
  ];
  # CouchDB's replicator needs the system's CA certificates, which the build
  # sandbox lacks, so its tests run only in the dev shell.
  checkFlags = [ "--skip=daemon::placement::health::tests::against_couchdb::" ];

  meta = {
    license = lib.licenses.gpl3Plus;
    mainProgram = "heighliner";
  };
}

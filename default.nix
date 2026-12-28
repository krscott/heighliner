{
  cacert,
  couchdb3,
  lib,
  openssl,
  pkg-config,
  rclone,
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
        ./verification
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

  # The Syncthing driver's tests run real Syncthing instances, the
  # Backup tests real restic, REST servers and systemd-analyze, the Cloud
  # Folder tests real rclone, and the Database health and dump tests a real
  # CouchDB, which needs CA certificates.
  nativeCheckInputs = [
    cacert
    couchdb3
    rclone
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

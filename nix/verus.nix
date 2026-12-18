{
  stdenvNoCC,
  stdenv,
  fetchurl,
  autoPatchelfHook,
  makeWrapper,
  unzip,
  zlib,
}:

let
  version = "0.2026.12.13.c2ee748";
  # rust_verify links to the compiler's private ABI.
  rust = "1.100.1-x86_64-unknown-linux-gnu";
  component =
    name: sha256:
    fetchurl {
      url = "https://static.rust-lang.org/dist/2026-11-27/${name}-${rust}.tar.xz";
      inherit sha256;
    };
  rustc = component "rustc" "e8e8f0a79da23a7526aea34f2da59e96ea8f51e4ef5e5a3831f71f41e63a495e";
  std = component "rust-std" "27c6ff8ce7d6a968dc98c74e0c214a92a1e7b61d7c2b027189040bc649a4bdc1";
in
stdenvNoCC.mkDerivation {
  pname = "verus";
  inherit version;
  src = fetchurl {
    url = "https://github.com/verus-lang/verus/releases/download/release/${version}/verus-${version}-x86-linux.zip";
    hash = "sha256-iavKs9fChBTD9rikOOZ6XR9F1EMuZ6b1ZRML5g126GU=";
  };

  nativeBuildInputs = [
    autoPatchelfHook
    makeWrapper
    unzip
  ];
  buildInputs = [
    stdenv.cc.cc.lib
    zlib
  ];
  dontStrip = true;

  installPhase = ''
    runHook preInstall
    mkdir -p "$out/lib"
    cp rust_verify z3 *.rlib *.so vstd.vir "$out/lib/"
    tar -xf ${rustc} -C "$out" --strip-components=2 --wildcards --no-wildcards-match-slash '*/rustc/lib/*.so*'
    tar -xf ${std} -C "$out" --strip-components=2 "rust-std-${rust}/rust-std-x86_64-unknown-linux-gnu/lib"
    makeWrapper "$out/lib/rust_verify" "$out/bin/verus" \
      --add-flags "--sysroot $out" --set VERUS_Z3_PATH "$out/lib/z3"
    runHook postInstall
  '';
  meta.mainProgram = "verus";
}

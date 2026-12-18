{
  stdenvNoCC,
  stdenv,
  autoPatchelfHook,
  makeWrapper,
  verus-bin,
  rust-bin,
}:
let
  release = (builtins.fromJSON (builtins.readFile "${verus-bin}/version.json")).verus;
  # rust_verify needs the exact compiler ABI named in the release's toolchain triple.
  channel = builtins.head (builtins.split "-" release.toolchain);
  rust = rust-bin.stable.${channel};
in
stdenvNoCC.mkDerivation {
  pname = "verus";
  inherit (release) version;
  src = verus-bin;
  nativeBuildInputs = [
    autoPatchelfHook
    makeWrapper
  ];
  buildInputs = [ stdenv.cc.cc.lib ];
  dontStrip = true;
  # The trait-conflict checker locates rustlib relative to librustc_driver,
  # so copy the driver into this sysroot alongside the rustlib link.
  installPhase = ''
    runHook preInstall
    mkdir -p "$out/lib"
    cp ${rust.rustc}/lib/librustc_driver*.so "$out/lib/"
    ln -s ${rust.rustc}/lib/libLLVM.so.* "$out/lib/"
    ln -s ${rust.rust-std}/lib/rustlib "$out/lib/rustlib"
    cp rust_verify z3 *.rlib *.so vstd.vir "$out/lib/"
    makeWrapper "$out/lib/rust_verify" "$out/bin/verus" \
      --add-flags "--sysroot $out" --set VERUS_Z3_PATH "$out/lib/z3"
    runHook postInstall
  '';
  meta.mainProgram = "verus";
}

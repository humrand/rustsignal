#!/usr/bin/env bash
# Genera el AppImage. Ejecutar en Ubuntu 24.04 (o un contenedor distrobox/toolbox).
#   ./scripts/build-appimage.sh          sin llamadas
#   ./scripts/build-appimage.sh calls    con llamadas (RingRTC)
# Deps: cargo, clang, cmake, protobuf-compiler, pkg-config, libssl-dev, libdbus-1-dev,
#       libfontconfig-dev, llvm-20, curl, file; con llamadas: libpulse-dev libasound2-dev libspeexdsp-dev
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="$PWD/target"
args=(--release --locked -p rustsignal)

if [ "${1:-}" = calls ]; then
  if [ ! -f webrtc/release/obj/libwebrtc.a ]; then
    mkdir -p webrtc
    curl -fL https://build-artifacts.signal.org/libraries/webrtc-8127b-linux-x64-release.tar.bz2 | tar xj -C webrtc
  fi
  ./scripts/prefix-boringssl.sh "$PWD/webrtc" "$PWD/target/webrtc-prefixed"
  export OUTPUT_DIR="$PWD/target/webrtc-prefixed"
  args+=(--features calls)
fi
cargo build "${args[@]}"
bin="$CARGO_TARGET_DIR/release/rustsignal"

# Si falta libcrypto, algo ha vuelto a suplantar a OpenSSL.
readelf -d "$bin" | grep -q 'libcrypto\.so' || { echo "ERROR: el binario no enlaza libcrypto" >&2; exit 1; }

tools="$CARGO_TARGET_DIR/tools"; mkdir -p "$tools"
ld="$tools/linuxdeploy-x86_64.AppImage"
[ -x "$ld" ] || { curl -fL -o "$ld" https://github.com/linuxdeploy/linuxdeploy/releases/download/continuous/linuxdeploy-x86_64.AppImage; chmod +x "$ld"; }

app="$CARGO_TARGET_DIR/AppDir"; rm -rf "$app"; mkdir -p "$app"
cat > "$CARGO_TARGET_DIR/rustsignal.desktop" <<D
[Desktop Entry]
Type=Application
Name=Rustsignal
Exec=rustsignal
Icon=rustsignal
Categories=Network;InstantMessaging;
D
echo '<svg xmlns="http://www.w3.org/2000/svg" width="256" height="256"><circle cx="128" cy="128" r="120" fill="#3a76f0"/></svg>' > "$CARGO_TARGET_DIR/rustsignal.svg"

# winit/Slint cargan estas con dlopen: linuxdeploy no las detecta solo.
libs=()
for l in libxkbcommon.so.0 libxkbcommon-x11.so.0; do
  p="$(ldconfig -p | awk -v l="$l" '$1==l{print $NF; exit}')"; [ -n "$p" ] && libs+=(--library "$p")
done
APPIMAGE_EXTRACT_AND_RUN=1 OUTPUT="$PWD/Rustsignal-x86_64.AppImage" "$ld" --appdir "$app" \
  -e "$bin" -d "$CARGO_TARGET_DIR/rustsignal.desktop" -i "$CARGO_TARGET_DIR/rustsignal.svg" \
  "${libs[@]}" --output appimage

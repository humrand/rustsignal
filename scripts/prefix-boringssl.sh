#!/usr/bin/env bash
# libwebrtc.a trae BoringSSL y exporta los mismos nombres que OpenSSL (libcrypto),
# que usa SQLCipher. Con --allow-multiple-definition el enlazador los mezcla sin
# avisar y el programa hace SIGSEGV en el hilo de SQLite.
# Aquí se renombran (brssl_*) dentro de una COPIA de libwebrtc.a.
# Uso: prefix-boringssl.sh <webrtc_original> <webrtc_salida>
set -euo pipefail
src="$1/release/obj/libwebrtc.a"
dst="$2/release/obj/libwebrtc.a"
crypto="$(pkg-config --variable=libdir libcrypto)/libcrypto.so.3"
ssl="$(dirname "$crypto")/libssl.so.3"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT

nm -D --defined-only "$crypto" "$ssl" | awk 'NF==3{sub(/@.*/,"",$3); print $3}' | sort -u > "$tmp/openssl"
/usr/lib/llvm-20/bin/llvm-nm -g --defined-only "$src" 2>/dev/null | awk 'NF==3{print $3}' | sort -u > "$tmp/webrtc"
comm -12 "$tmp/openssl" "$tmp/webrtc" | grep -vE '^(_init|_fini)$' | awk '{print $1" brssl_"$1}' > "$tmp/map"
echo "Símbolos en conflicto: $(wc -l < "$tmp/map")"

mkdir -p "$(dirname "$dst")"
if [ -s "$tmp/map" ]; then "${OBJCOPY:-/usr/lib/llvm-20/bin/llvm-objcopy}" --redefine-syms="$tmp/map" "$src" "$dst"; else cp "$src" "$dst"; fi

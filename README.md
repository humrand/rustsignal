# Rustsignal

An **unofficial** desktop client for Signal, written entirely in Rust, with no Electron or webview.
It is not affiliated with Signal Messenger or the Signal Foundation. License: AGPL-3.0-only.

## Components
- `crates/core`: Backend. Uses `presage` (Signal API) on top of `libsignal` (encryption) and `presage-store-sqlite` (SQLCipher). Runs on its own thread.
- `crates/ui`: Native interface built with Slint. The window opens before any disk or network access.

## Build
Requirements: a recent stable Rust toolchain, `protoc`, `clang`, `cmake`, and `pkg-config`.
```
cargo run --release -p rustsignal
```
On first launch, select “Generate QR code” and scan it using the Signal mobile app (Settings → Linked devices).

## Calls (RingRTC)
1:1 **voice** calls with [RingRTC](https://github.com/signalapp/ringrtc) v2.78.2 (Signal’s official library) are enabled with the `calls` feature. RingRTC requires Signal’s prebuilt WebRTC library:

```
curl -LO https://build-artifacts.signal.org/libraries/webrtc-8127b-linux-x64-release.tar.bz2
mkdir -p webrtc && tar xjf webrtc-8127b-linux-x64-release.tar.bz2 -C webrtc   # creates webrtc/release/obj/libwebrtc.a
sudo apt install libpulse-dev libasound2-dev libspeexdsp-dev
OUTPUT_DIR=$PWD/webrtc cargo build --release -p rustsignal --features calls
```
Without the feature, the call buttons only display a notice. Current limitations: voice only (no video or group calls), and public STUN only (calls may fail behind strict NAT).

## Features
Chats with profile pictures; sending and receiving text, photos, audio, and files (using the system file picker); emoji reactions; delete for me / for everyone; optional read receipts; configurable notifications and notification content; light/dark themes; bubble colors and text size settings; PIN lock; profile name and “About” editing; tooltips and animations. Closing the window minimizes it (use the ⏻ button to quit).

Set `RUSTSIGNAL_DEMO=1` to launch with sample data and preview the interface without an account.

## Status
The project builds, but network features (messages, attachments, reactions, deletion, and calls) have not been tested with a real account. The unique username (`user.NN`) cannot be changed here because the API in use does not support it. Recording voice notes with a microphone is not available; audio files can only be sent.

Planned: video calls, group calls, Signal TURN servers, downloading received files, replying/quoting, and disappearing messages.

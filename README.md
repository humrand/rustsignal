# Rustsignal

Cliente de escritorio **no oficial** para Signal, 100 % Rust, sin Electron ni webview.
No está afiliado a Signal Messenger ni a la Signal Foundation. Licencia: AGPL-3.0-only.

## Piezas
- `crates/core`: backend. Usa `presage` (API de Signal) sobre `libsignal` (cifrado) y `presage-store-sqlite` (SQLCipher). Corre en un hilo propio.
- `crates/ui`: interfaz nativa con Slint. La ventana abre antes de tocar disco o red.

## Compilar
Requisitos: Rust estable reciente, `protoc`, `clang`, `cmake`, `pkg-config`.
```
cargo run --release -p rustsignal
```
Al abrir por primera vez: "Generar código QR" y escanéalo desde Signal móvil
(Ajustes → Dispositivos vinculados).

## Llamadas (RingRTC)
Llamadas de **voz** 1:1 con [RingRTC](https://github.com/signalapp/ringrtc) v2.78.2 (la librería oficial de Signal),
activadas con la feature `calls`. RingRTC necesita WebRTC precompilado de Signal:

```
curl -LO https://build-artifacts.signal.org/libraries/webrtc-8127b-linux-x64-release.tar.bz2
mkdir -p webrtc && tar xjf webrtc-8127b-linux-x64-release.tar.bz2 -C webrtc   # crea webrtc/release/obj/libwebrtc.a
sudo apt install libpulse-dev libasound2-dev libspeexdsp-dev
OUTPUT_DIR=$PWD/webrtc cargo build --release -p rustsignal --features calls
```
Sin la feature, los botones de llamada solo muestran un aviso. Límites actuales: solo voz (la videollamada y las
llamadas de grupo no están), y solo STUN público (sin los servidores TURN de Signal, puede fallar tras NAT estricto).

## Funciones
Chats con fotos de perfil, envío y recepción de texto, fotos, audios y archivos (selector del sistema), reacciones
con emojis, borrar para mí / para todos, confirmaciones de lectura (opcional), notificaciones (activables, con
contenido configurable), tema claro/oscuro, color de burbujas y tamaño de texto, bloqueo con PIN, edición del
nombre de perfil y «Acerca de», tooltips y animaciones. La ventana se minimiza al cerrar (botón ⏻ para salir).
`RUSTSIGNAL_DEMO=1` arranca con datos de ejemplo para ver la interfaz sin cuenta.

## Estado
Compila; las funciones de red (mensajes, adjuntos, reacciones, borrado, llamadas) no se han probado contra una
cuenta real. El nombre de usuario único (usuario.NN) no se puede cambiar desde aquí: la API usada no lo ofrece.
Grabar notas de voz con el micrófono no está (solo enviar archivos de audio). Pendiente: videollamadas,
llamadas de grupo, TURN de Signal, descargar archivos recibidos, responder/citar, mensajes que desaparecen.

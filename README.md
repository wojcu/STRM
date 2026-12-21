## How it works
* **Host capture is browser-native.** The host page calls `getDisplayMedia()` to let
  the browser/OS picker choose an application window, browser tab, or entire screen.
  This works the same way on macOS, Windows, and Linux without native server capture
  dependencies.
* **Host encoding** uses WebCodecs `VideoEncoder` (H.264, AVCC format, realtime
  latency mode, 1s keyframe interval). Settings for frame rate (30/60), max
  output width, and bitrate/quality are in the host page.
* **Server relay**: a small Rust (axum/tokio) server authenticates the single host
  connection with the generated token, fans out H.264 chunks over WebSocket to all
  viewers, caches the latest config and GOP so late joiners start immediately, and
  tracks viewer count and connection state.
* **Viewer playback** uses WebCodecs `VideoDecoder` and paints frames to a canvas.
  No external JS/CSS/fonts are used. Viewers automatically reconnect with backoff
  and recover from the cached GOP/keyframe.
* The host and viewer UI is a single self-contained page: `web/index.html`. The
  server serves it at `/` (embedded in the binary), and the same file can be hosted
  anywhere else statically.

## Running

```bash
cargo run --release
```

The server prints the host token, host URL, and viewer URL:

```text
MicroStream listening on http://0.0.0.0:8080
Host token: <random token>
Host URL: http://localhost:8080/?server=http%3A%2F%2Flocalhost%3A8080&token=<token>
Viewer URL: http://localhost:8080/?server=http%3A%2F%2Flocalhost%3A8080
```

Open the **Host URL** in the stream host's browser and click **Start streaming**;
the browser's native picker offers windows, tabs, and the entire screen. Open the
**Viewer URL** in any number of viewer browsers. Sharing the viewer URL works
because the page is public; only the URL with `token` can publish.

CLI options:

```text
--host <ADDR>         Bind address (default 0.0.0.0)
--port <PORT>         TCP port (default 8080)
--token <TOKEN>       Fixed host token instead of a random one
--tls-cert <FILE>     PEM certificate chain; enables HTTPS and WSS
--tls-key <FILE>      PEM private key (required with --tls-cert)
--public-url <URL>    Base URL used in the printed host/viewer links
```

### Browser requirements

* A recent Chromium-based browser (Chrome/Edge), Safari 16.4+, or Firefox with
  WebCodecs support for both the host (`VideoEncoder`) and viewer (`VideoDecoder`).
* WebCodecs and screen capture require a secure context: use `localhost` or serve
  the page and server over **HTTPS/WSS**. For access from other devices over a LAN,
  pass `--tls-cert` and `--tls-key` (or terminate TLS in a reverse proxy) so the
  static page can open a `wss://` connection to the server.
* If the page is hosted externally over HTTPS, the server URL must also be HTTPS
  (`--tls-cert` / `--tls-key` or reverse proxy); browsers block `ws://` from an
  HTTPS page.

### Hosting the page externally

Upload only `web/index.html`. Open it as:

* Viewer: `https://your-host/page.html?server=https://stream-server:8080`
* Host: `https://your-host/page.html?server=https://stream-server:8080&token=<host-token>`

Without a `token` query parameter the page is always a viewer. If `server` is
omitted and the page was served by MicroStream itself, the page's own origin is
used.

## Protocol

WebSocket endpoint: `/ws`

* `/ws` (no token) — viewer. Optional `client=<id>` lets reconnects replace the
  previous connection so viewer count stays accurate.
* `/ws?token=<host-token>` — single host publisher. Invalid tokens receive HTTP
  401 before upgrade. A new host connection replaces any previous host.
* Server → all: JSON text status messages
  `{"type":"status","live":bool,"width":w,"height":h,"fps":f,"viewer_count":n,"host_connected":bool}`.
* Host → server → viewers: binary messages, big-endian:
  * Config (type `1`): `[1][u32 width][u32 height][u32 fps][u32 avcC_len][avcC bytes]`
  * Frame (type `2`): `[2][u8 flags (bit0 = keyframe)][u64 timestamp_us][u32 data_len][AVCC bytes]`
* Host text `{"type":"stop"}` clears the live stream while keeping the host
  connected; host disconnect also clears it.
* HTTP: `GET /` and `GET /index.html` serve the page; `GET /api/status` returns
  the current public status JSON. CORS is permissive so the externally hosted page
  can reach the server.

## Verification

```bash
cargo test
```

Tests cover protocol parsing, hub fan-out/GOP replay/viewer counts/reconnect
replacement, host auth, HTTP status/page, and WebSocket relay end-to-end.

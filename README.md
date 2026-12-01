# reachy-mini-signalling

The Reachy Mini's WebRTC signalling server, in its own process. It is
gst-plugins-rs' stock server (`gst-plugin-webrtc-signalling`) for LAN peers on
`:8443`, webrtcsink's protocol, with HF central brought in as a second way in:
central's remote clients (the JS SDK, the mobile app) become virtual peers of
the same handler, so the daemon's webrtcsink sees them as ordinary consumers.
It replaces the Python daemon's `central_signaling_relay.py` for the Rust
daemon (`pollen-robotics/reachy_mini_daemon_rs`, ARCHITECTURE.md, phase 4).

```
LAN peers (Python SDK, apps) ──ws :8443──┐
                                         ├─ Handler (stock) ── the daemon's webrtcsink (producer)
HF central ── SSE /events + POST /send ──┘     central sessions = virtual consumers (central.rs)
```

## Run

```sh
reachy-mini-signalling
```

| env | default |
|---|---|
| `SIGNALLING_ADDR` | `0.0.0.0:8443` |
| `REACHY_CENTRAL_URL` | `https://pollen-robotics-reachy-mini-central.hf.space`; empty disables central |
| `REACHY_DAEMON_URL` | `http://127.0.0.1:8000`, asked for each session's link (`/internal/sessions`) |
| `HF_TOKEN` | else the daemon's credential store, else huggingface_hub's token file |
| `RUST_LOG` | `info` |

The robot registers on central under its name (`~/.config/reachy_mini/robot_name.json`)
while a local producer (the daemon's webrtcsink) is registered here.

## Build

In the daemon's Docker images (`reachy_mini_daemon_rs`'s README):

```sh
run() { docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD:$PWD" \
  -v "$PWD/target-docker:/build/t" -e CARGO_HOME=/build/t/cargo -e CARGO_TARGET_DIR="/build/t/$2" \
  -w "$PWD" "$1" "${@:3}"; }
run reachy-mini-daemon:native native cargo build
run reachy-mini-daemon:cross cross cargo build --release --target aarch64-unknown-linux-gnu
```

## Status

Spike (2026-10-27), on a Wireless with the Rust daemon: a remote session
through central and a LAN Python SDK session at once, both receiving video;
a server restart mid-run, the daemon falls back to its camera socket and
rebuilds WebRTC once the server answers. Session gate (2026-10-28): one
remote session, a ghost (its client silent on the peer link, as the daemon
reports) superseded by a new one. Not yet: the app lock, token refresh, the producer health poll,
eviction, `hardware_id` in the meta, protocol v1.1 (the robot's webrtcsink
announces it; this 0.15 server ignores it), a systemd unit.

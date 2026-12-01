# reachy_mini_signalling

The Reachy Mini's WebRTC signalling server (README.md): gst-plugins-rs' stock
server for LAN peers, with HF central bridged in (`src/central.rs`).

- The design lives in `reachy_mini_daemon_rs`'s `ARCHITECTURE.md` (phase 4,
  "Remote"); a change to the protocol or the daemon contract updates it.
- Central's protocol is the Python daemon's `central_signaling_relay.py`
  (reachy_mini): read it before changing the bridge. The wire is webrtcsink's
  protocol; the JS SDK (reachy_mini `ts/lib`) is central's other client.
- Keep the stock server and handler; central is a stream of virtual peers fed
  into the handler, not a fork of it.
- Build and test through the daemon's Docker images (README). Before
  committing: `cargo fmt`, `cargo clippy --all-targets -- -D warnings`.
- Nothing runs on the robot without asking.

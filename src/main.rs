// SPDX-License-Identifier: Apache-2.0

//! reachy-mini-signalling: the robot's WebRTC signalling server. The stock
//! gst-plugins-rs server for LAN peers on :8443 (webrtcsink's own protocol),
//! with HF central as a second way in: central's remote clients become
//! virtual peers of the same handler (central.rs), so the daemon's
//! webrtcsink sees them as ordinary consumers.
//!
//!   SIGNALLING_ADDR     listen address (default 0.0.0.0:8443)
//!   REACHY_CENTRAL_URL  central (default the Pollen Space); "" disables it
//!   RUST_LOG            log filter (default info)

mod central;

use futures::channel::mpsc;
use futures::prelude::*;
use gst_plugin_webrtc_signalling::handlers::Handler;
use gst_plugin_webrtc_signalling::server::Server;
use tokio::net::TcpListener;

const DEFAULT_ADDR: &str = "0.0.0.0:8443";
const DEFAULT_CENTRAL: &str = "https://pollen-robotics-reachy-mini-central.hf.space";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let addr = std::env::var("SIGNALLING_ADDR").unwrap_or_else(|_| DEFAULT_ADDR.into());
    let central_url =
        std::env::var("REACHY_CENTRAL_URL").unwrap_or_else(|_| DEFAULT_CENTRAL.into());

    // Central's peers in, the handler's messages for them out.
    let (inject, injected) = mpsc::unbounded();
    let (outbox, for_central) = mpsc::unbounded();
    let server = Server::spawn(move |sockets| {
        Handler::new(Box::pin(stream::select(sockets, injected))).filter_map(move |(peer, msg)| {
            future::ready(if central::is_virtual(&peer) {
                let _ = outbox.unbounded_send((peer, msg));
                None
            } else {
                Some((peer, msg))
            })
        })
    });
    if central_url.is_empty() {
        tracing::info!("central disabled");
    } else {
        tokio::spawn(central::run(central_url, inject, for_central));
    }

    let listener = TcpListener::bind(&addr).await?;
    tracing::info!("listening on {addr}");
    loop {
        match listener.accept().await {
            Ok((stream, from)) => {
                tracing::debug!("connection from {from}");
                let mut server = server.clone();
                tokio::spawn(async move { server.accept_async(stream).await });
            }
            // Transient (out of fds, aborted handshake): never a reason to exit.
            Err(e) => {
                tracing::warn!("accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

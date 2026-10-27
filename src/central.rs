// SPDX-License-Identifier: Apache-2.0

//! HF central as a second way into the handler. Central speaks the same
//! protocol over SSE (`GET /events`) and POST (`/send`), Bearer HF token, as
//! the Python daemon's central_signaling_relay.py does: the robot registers
//! as a producer, and each remote client's session arrives as `startSession`.
//!
//! Each central session becomes a virtual consumer peer (`central:<id>`)
//! that starts a session with the local producer (the daemon's webrtcsink),
//! found by a virtual listener. The handler names its own sessions: one map
//! links central's ids to them. Central going away leaves running sessions
//! alone (their media is peer to peer); reconnection registers again.

use std::collections::HashMap;
use std::time::Duration;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures::prelude::*;
use gst_plugin_webrtc_signalling_protocol as p;
use serde_json::{Value, json};

const PREFIX: &str = "central:";
const LISTENER: &str = "central:listener";
/// The daemon's webrtcsink meta name; other producers (an app's stream) aren't the robot.
const PRODUCER_NAME: &str = "reachymini";
/// central_signaling_relay.py's: backoff, SSE keepalive, POST budget, token poll.
const RECONNECT: Duration = Duration::from_secs(5);
const MAX_RECONNECT: Duration = Duration::from_secs(60);
const SSE_READ: Duration = Duration::from_secs(60);
const SEND: Duration = Duration::from_secs(5);
const TOKEN_CHECK: Duration = Duration::from_secs(30);
const DEFAULT_HEARTBEAT: f64 = 5.0;

type Inject = UnboundedSender<(String, Option<p::IncomingMessage>)>;
type Outbox = UnboundedReceiver<(String, p::OutgoingMessage)>;

/// A peer this module stands in for: its messages go to central.
pub fn is_virtual(peer: &str) -> bool {
    peer.starts_with(PREFIX)
}

struct Bridge {
    url: String,
    http: reqwest::Client,
    inject: Inject,
    token: Option<String>,
    /// The local producer: the daemon's webrtcsink.
    producer: Option<String>,
    /// Central's session id to the handler's, once it answered sessionStarted.
    /// The virtual peer is `PREFIX` + central's id.
    sessions: HashMap<String, Option<String>>,
    /// Central welcomed us: registration and heartbeats may go.
    welcomed: bool,
    heartbeat: Duration,
}

pub async fn run(url: String, inject: Inject, mut outbox: Outbox) {
    let mut b = Bridge {
        url: url.trim_end_matches('/').to_owned(),
        http: reqwest::Client::new(),
        inject,
        token: None,
        producer: None,
        sessions: HashMap::new(),
        welcomed: false,
        heartbeat: Duration::from_secs_f64(DEFAULT_HEARTBEAT),
    };
    // The listener learns which peer is the producer, now and as it changes.
    b.send_local(LISTENER, p::IncomingMessage::NewPeer);
    b.send_local(
        LISTENER,
        p::IncomingMessage::SetPeerStatus(p::PeerStatus {
            roles: vec![p::PeerRole::Listener],
            meta: Some(json!({"name": "central-bridge"})),
            peer_id: None,
        }),
    );
    b.send_local(LISTENER, p::IncomingMessage::List);

    let mut delay = RECONNECT;
    loop {
        b.welcomed = false;
        b.token = token();
        let wait = match b.token.clone() {
            None => {
                tracing::info!("central: no HF token, log in to reach this robot remotely");
                TOKEN_CHECK
            }
            Some(token) => match b.connect(&token, &mut outbox).await {
                Ok(true) => {
                    delay = RECONNECT;
                    RECONNECT
                }
                Ok(false) => next(&mut delay),
                Err(e) => {
                    tracing::warn!("central: {e:#}");
                    next(&mut delay)
                }
            },
        };
        // Still serving the handler meanwhile: the producer may change.
        let pause = tokio::time::sleep(wait);
        tokio::pin!(pause);
        loop {
            tokio::select! {
                _ = &mut pause => break,
                Some((peer, msg)) = outbox.next() => b.on_local(&peer, msg).await,
            }
        }
    }
}

fn is_robot(meta: Option<&Value>) -> bool {
    meta.is_some_and(|m| m["name"] == PRODUCER_NAME)
}

/// The backoff, doubled up to its cap, with 0-10% jitter.
fn next(delay: &mut Duration) -> Duration {
    let now = *delay;
    *delay = (*delay * 2).min(MAX_RECONNECT);
    let jitter = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos() % 100);
    now + now * jitter / 1000
}

/// HF_TOKEN, else the Python daemon's credential store, else
/// huggingface_hub's token file.
// shortcut: no refresh; the daemon's sidecar refreshes a device-code login.
fn token() -> Option<String> {
    if let Ok(t) = std::env::var("HF_TOKEN")
        && !t.is_empty()
    {
        return Some(t);
    }
    let home = std::env::var("HOME").unwrap_or_default();
    let hf_home = std::env::var("HF_HOME").unwrap_or_else(|_| format!("{home}/.cache/huggingface"));
    let file = std::env::var("HF_TOKEN_PATH").unwrap_or_else(|_| format!("{hf_home}/token"));
    let store = std::path::Path::new(&file).with_file_name("reachy_mini_daemon_credentials.json");
    if let Ok(bytes) = std::fs::read(store)
        && let Ok(s) = serde_json::from_slice::<Value>(&bytes)
        && s["version"] == 1
        && s["signed_out"] != true
        && let Some(t) = s["access_token"].as_str()
    {
        return Some(t.to_owned());
    }
    std::fs::read_to_string(file)
        .ok()
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty())
}

/// What central lists: utils/robot_name.py's name, else "reachymini".
fn robot_name() -> String {
    let home = std::env::var("HOME").unwrap_or_default();
    std::fs::read(format!("{home}/.config/reachy_mini/robot_name.json"))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v["name"].as_str().map(str::to_owned))
        .unwrap_or_else(|| "reachymini".into())
}

impl Bridge {
    fn send_local(&self, peer: &str, msg: p::IncomingMessage) {
        let _ = self.inject.unbounded_send((peer.to_owned(), Some(msg)));
    }

    fn drop_local(&self, peer: &str) {
        let _ = self.inject.unbounded_send((peer.to_owned(), None));
    }

    /// One connection, until it drops. Ok(true): it got as far as welcome.
    async fn connect(&mut self, token: &str, outbox: &mut Outbox) -> anyhow::Result<bool> {
        let response = self
            .http
            .get(format!("{}/events", self.url))
            .bearer_auth(token)
            .send()
            .await?;
        match response.status().as_u16() {
            200 => (),
            401 => anyhow::bail!("central refused the HF token (401)"),
            s => anyhow::bail!("central answered HTTP {s}"),
        }
        tracing::info!("central: connected");
        let mut sse = response.bytes_stream();
        let mut buf = Vec::new();
        let mut beat = tokio::time::interval(self.heartbeat);
        beat.tick().await;
        loop {
            tokio::select! {
                chunk = tokio::time::timeout(SSE_READ, sse.next()) => {
                    let Ok(Some(chunk)) = chunk else {
                        tracing::info!("central: stream ended or went silent");
                        return Ok(self.welcomed);
                    };
                    buf.extend_from_slice(&chunk?);
                    while let Some(end) = buf.iter().position(|&c| c == b'\n') {
                        let line: Vec<u8> = buf.drain(..=end).collect();
                        let line = String::from_utf8_lossy(&line);
                        if let Some(data) = line.trim().strip_prefix("data:")
                            && let Ok(msg) = serde_json::from_str::<Value>(data.trim())
                        {
                            let was = self.welcomed;
                            self.on_central(msg).await;
                            if !was && self.welcomed {
                                beat = tokio::time::interval(self.heartbeat);
                                beat.tick().await;
                            }
                        }
                    }
                }
                Some((peer, msg)) = outbox.next() => self.on_local(&peer, msg).await,
                _ = beat.tick() => if self.welcomed { self.register().await },
            }
        }
    }

    async fn post(&self, msg: Value) -> bool {
        let Some(token) = &self.token else {
            return false;
        };
        let kind = msg["type"].as_str().unwrap_or("?").to_owned();
        let sent = self
            .http
            .post(format!("{}/send", self.url))
            .bearer_auth(token)
            .timeout(SEND)
            .json(&msg)
            .send()
            .await;
        match sent {
            Ok(r) if r.status().is_success() => true,
            Ok(r) => {
                tracing::warn!("central: {kind} answered HTTP {}", r.status());
                false
            }
            Err(e) => {
                tracing::warn!("central: {kind} not sent: {e}");
                false
            }
        }
    }

    /// setPeerStatus as a producer while the daemon's webrtcsink is there,
    /// none otherwise; also the heartbeat that keeps central's lease.
    async fn register(&self) {
        let roles = if self.producer.is_some() {
            json!(["producer"])
        } else {
            json!([])
        };
        self.post(json!({
            "type": "setPeerStatus",
            "roles": roles,
            "meta": {
                "name": robot_name(),
                "transport": "wifi",
                "session_liveness": "peer",
                "session_active": !self.sessions.is_empty(),
            },
        }))
        .await;
    }

    async fn end_central(&self, central: &str) {
        self.post(json!({"type": "endSession", "sessionId": central}))
            .await;
    }

    async fn on_central(&mut self, msg: Value) {
        let central = msg["sessionId"].as_str().unwrap_or_default().to_owned();
        match msg["type"].as_str().unwrap_or_default() {
            "welcome" => {
                let secs = msg["recommended_heartbeat_interval_seconds"]
                    .as_f64()
                    .or_else(|| msg["lease_seconds"].as_f64().map(|l| l / 3.0))
                    .unwrap_or(DEFAULT_HEARTBEAT);
                self.heartbeat = Duration::from_secs_f64(secs.clamp(1.0, 60.0));
                self.welcomed = true;
                tracing::info!(
                    "central: welcome, heartbeat {:?}, producer {}",
                    self.heartbeat,
                    self.producer.as_deref().unwrap_or("not there yet")
                );
                self.register().await;
            }
            "startSession" => {
                // One session at a time, as the relay's safety net.
                // shortcut: the daemon's session gate (app lock, ghosts) comes after the spike.
                let Some(producer) = self.producer.clone() else {
                    tracing::warn!("central: session {central} refused, no producer");
                    return self.end_central(&central).await;
                };
                if !self.sessions.is_empty() {
                    tracing::warn!("central: session {central} refused, one already runs");
                    return self.end_central(&central).await;
                }
                let peer = format!("{PREFIX}{central}");
                tracing::info!("central: session {central} from {}", msg["peerId"]);
                self.sessions.insert(central, None);
                self.send_local(&peer, p::IncomingMessage::NewPeer);
                self.send_local(
                    &peer,
                    p::IncomingMessage::StartSession(p::StartSessionMessage {
                        peer_id: producer,
                        offer: None,
                    }),
                );
            }
            "peer" => {
                let Some(local) = self.sessions.get(&central) else {
                    return;
                };
                let Some(local) = local else {
                    return tracing::warn!(
                        "central: peer message before session {central} started"
                    );
                };
                let mut msg = msg.clone();
                msg["sessionId"] = json!(local);
                match serde_json::from_value::<p::PeerMessage>(msg) {
                    Ok(m) => {
                        self.send_local(&format!("{PREFIX}{central}"), p::IncomingMessage::Peer(m))
                    }
                    Err(e) => tracing::warn!("central: bad peer message: {e}"),
                }
            }
            "endSession" => {
                if let Some(local) = self.sessions.remove(&central) {
                    tracing::info!("central: session {central} ended by the client");
                    let peer = format!("{PREFIX}{central}");
                    if let Some(local) = local {
                        self.send_local(
                            &peer,
                            p::IncomingMessage::EndSession(p::EndSessionMessage {
                                session_id: local,
                            }),
                        );
                    }
                    self.drop_local(&peer);
                }
            }
            _ => (),
        }
    }

    async fn on_local(&mut self, peer: &str, msg: p::OutgoingMessage) {
        if peer == LISTENER {
            return self.listener(msg).await;
        }
        let Some(central) = peer
            .strip_prefix(PREFIX)
            .filter(|c| self.sessions.contains_key(*c))
            .map(str::to_owned)
        else {
            return;
        };
        match msg {
            p::OutgoingMessage::SessionStarted { session_id, .. } => {
                tracing::info!("central: session {central} is local session {session_id}");
                self.sessions.insert(central, Some(session_id));
            }
            p::OutgoingMessage::Peer(mut m) => {
                m.session_id = central;
                if let Ok(v) = serde_json::to_value(p::OutgoingMessage::Peer(m)) {
                    self.post(v).await;
                }
            }
            p::OutgoingMessage::EndSession(_) => {
                tracing::info!("central: session {central} ended by the robot");
                self.sessions.remove(&central);
                self.end_central(&central).await;
                self.drop_local(peer);
            }
            p::OutgoingMessage::Error { details } => {
                tracing::warn!("central: session {central}: {details}");
                if self.sessions.get(&central).is_some_and(Option::is_none) {
                    self.sessions.remove(&central);
                    self.end_central(&central).await;
                    self.drop_local(peer);
                }
            }
            _ => (),
        }
    }

    /// The producer arriving or leaving (the daemon starting, restarting).
    async fn listener(&mut self, msg: p::OutgoingMessage) {
        let before = self.producer.clone();
        match msg {
            p::OutgoingMessage::List { producers } => {
                self.producer = producers
                    .into_iter()
                    .find(|p| is_robot(p.meta.as_ref()))
                    .map(|p| p.id);
            }
            p::OutgoingMessage::PeerStatusChanged(status) => {
                let robot = status.producing() && is_robot(status.meta.as_ref());
                let Some(id) = status.peer_id else { return };
                if robot {
                    self.producer = Some(id);
                } else if self.producer.as_deref() == Some(id.as_str()) {
                    self.producer = None;
                }
            }
            _ => return,
        }
        if self.producer != before {
            tracing::info!(
                "central: local producer {}",
                self.producer.as_deref().unwrap_or("gone")
            );
            if self.welcomed {
                self.register().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::channel::mpsc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Central's session ids in, the handler's out, and back; the robot is
    /// the producer named reachymini, whatever else registers.
    #[tokio::test]
    async fn session_ids_are_translated() {
        // Central's /send: answers 200 and hands over the body.
        let central = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", central.local_addr().unwrap());
        let posted = tokio::spawn(async move {
            let (mut s, _) = central.accept().await.unwrap();
            let mut req = Vec::new();
            let mut buf = [0; 4096];
            while !String::from_utf8_lossy(&req).contains("\"answer\"") {
                let n = s.read(&mut buf).await.unwrap();
                req.extend_from_slice(&buf[..n]);
            }
            s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .unwrap();
            let req = String::from_utf8(req).unwrap();
            serde_json::from_str::<Value>(&req[req.find("\r\n\r\n").unwrap() + 4..]).unwrap()
        });
        let (inject, mut injected) = mpsc::unbounded();
        let mut b = Bridge {
            url,
            http: reqwest::Client::new(),
            inject,
            token: Some("t".into()),
            producer: None,
            sessions: HashMap::new(),
            welcomed: false,
            heartbeat: Duration::from_secs(5),
        };
        let peer = |id: &str, name: &str| p::Peer {
            id: id.into(),
            meta: Some(json!({ "name": name })),
        };
        b.listener(p::OutgoingMessage::List {
            producers: vec![peer("app", "an-app"), peer("robot", PRODUCER_NAME)],
        })
        .await;
        b.listener(p::OutgoingMessage::PeerStatusChanged(p::PeerStatus {
            roles: vec![p::PeerRole::Producer],
            meta: Some(json!({"name": "another-app"})),
            peer_id: Some("app2".into()),
        }))
        .await;
        assert_eq!(b.producer.as_deref(), Some("robot"));

        b.on_central(json!({"type": "startSession", "sessionId": "C", "peerId": "client"}))
            .await;
        assert!(matches!(
            injected.next().await,
            Some((peer, Some(p::IncomingMessage::NewPeer))) if peer == "central:C"
        ));
        assert!(matches!(
            injected.next().await,
            Some((_, Some(p::IncomingMessage::StartSession(s)))) if s.peer_id == "robot"
        ));
        b.on_local(
            "central:C",
            p::OutgoingMessage::SessionStarted {
                peer_id: "robot".into(),
                session_id: "L".into(),
            },
        )
        .await;

        // Client to robot: central's id becomes the handler's.
        b.on_central(
            json!({"type": "peer", "sessionId": "C", "sdp": {"type": "offer", "sdp": "v=0"}}),
        )
        .await;
        assert!(matches!(
            injected.next().await,
            Some((peer, Some(p::IncomingMessage::Peer(m)))) if peer == "central:C" && m.session_id == "L"
        ));
        // Robot to client: the handler's id becomes central's.
        b.on_local(
            "central:C",
            p::OutgoingMessage::Peer(p::PeerMessage {
                session_id: "L".into(),
                peer_message: p::PeerMessageInner::Sdp(p::SdpMessage::Answer { sdp: "v=0".into() }),
            }),
        )
        .await;
        let sent = posted.await.unwrap();
        assert_eq!(
            (sent["type"].as_str(), sent["sessionId"].as_str()),
            (Some("peer"), Some("C"))
        );
    }
}

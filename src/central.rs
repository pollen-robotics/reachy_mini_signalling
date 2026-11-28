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
//!
//! The session gate is the relay's: one remote session at a time, unless
//! every running one is a ghost (settled, and its client silent on the peer
//! link), which a new session supersedes. The link is the daemon's to judge
//! (`GET /internal/sessions`); without an answer nothing is a ghost.
//!
//! The daemon answering 503 (quitting) or not at all (gone) is
//! the robot going away: central hears `robot_stopping` for each session
//! while its link still runs, as the relay's stop does, so the client
//! believes it instead of re-dialing when the link drops.

use std::collections::{HashMap, HashSet};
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
/// While sessions outlive a central drop: their clients need the robot back
/// on central to re-dial, and only robots in that state retry this often.
const KEPT_SESSIONS_MAX_RECONNECT: Duration = Duration::from_secs(10);
const SSE_READ: Duration = Duration::from_secs(60);
const SEND: Duration = Duration::from_secs(5);
const TOKEN_CHECK: Duration = Duration::from_secs(30);
const DEFAULT_HEARTBEAT: f64 = 5.0;
/// central_signaling_relay.SESSION_SETTLE_S: younger, a session may still be
/// negotiating, never a ghost.
const SETTLE: f64 = 10.0;
/// The daemon's API on the robot, for the links.
const DEFAULT_DAEMON: &str = "http://127.0.0.1:8000";
const DAEMON_ASK: Duration = Duration::from_secs(2);
/// How often to reread the token (a sign-in, a sign-out) and, while remote
/// sessions run, to look for ones a local app evicted.
// shortcut: polled, so a session outlives its eviction by up to 1 s (Python
// awaited the teardown before spawning the app); push it if that shows.
const EVICT_CHECK: Duration = Duration::from_secs(1);

type Inject = UnboundedSender<(String, Option<p::IncomingMessage>)>;
type Outbox = UnboundedReceiver<(String, p::OutgoingMessage)>;

/// A peer this module stands in for: its messages go to central.
pub fn is_virtual(peer: &str) -> bool {
    peer.starts_with(PREFIX)
}

/// Each consumer's peer link, as the daemon sees it: `{peer: {live, age_s}}`.
type Links = serde_json::Map<String, Value>;

/// The daemon's answer to `/internal/sessions`.
enum Daemon {
    Links(Links),
    /// 503 or no daemon listening: the robot is going away.
    Stopping,
    /// A timeout or a bad answer: nothing to conclude.
    Unknown,
}

struct Bridge {
    url: String,
    daemon: String,
    http: reqwest::Client,
    inject: Inject,
    token: Option<String>,
    /// The local producer: the daemon's webrtcsink.
    producer: Option<String>,
    /// Central's session id to the handler's, once it answered sessionStarted.
    /// The virtual peer is `PREFIX` + central's id.
    sessions: HashMap<String, Option<String>>,
    /// Sessions central already heard end with `robot_stopping`; the
    /// daemon's media stop ends them here.
    told: HashSet<String>,
    /// Central welcomed us: registration and heartbeats may go.
    welcomed: bool,
    heartbeat: Duration,
}

pub async fn run(url: String, inject: Inject, mut outbox: Outbox) {
    let mut b = Bridge {
        url: url.trim_end_matches('/').to_owned(),
        daemon: std::env::var("REACHY_DAEMON_URL").unwrap_or_else(|_| DEFAULT_DAEMON.into()),
        http: reqwest::Client::new(),
        inject,
        token: None,
        producer: None,
        sessions: HashMap::new(),
        told: HashSet::new(),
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
    let mut watch = tokio::time::interval(EVICT_CHECK);
    loop {
        b.welcomed = false;
        b.token = token();
        let wait = match b.token.clone() {
            None => {
                tracing::info!("central: no HF token, log in to reach this robot remotely");
                TOKEN_CHECK
            }
            Some(token) => match b.connect(&token, &mut outbox, &mut watch).await {
                Ok(true) => {
                    delay = RECONNECT;
                    RECONNECT
                }
                Ok(false) => next(&mut delay, !b.sessions.is_empty()),
                Err(e) => {
                    tracing::warn!("central: {e:#}");
                    next(&mut delay, !b.sessions.is_empty())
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
                _ = watch.tick() => {
                    if token() != b.token {
                        break;
                    }
                    b.end_evicted().await
                }
            }
        }
    }
}

fn is_robot(meta: Option<&Value>) -> bool {
    meta.is_some_and(|m| m["name"] == PRODUCER_NAME)
}

/// The backoff, doubled up to its cap (lower while sessions are kept), with
/// 0-10% jitter.
fn next(delay: &mut Duration, kept: bool) -> Duration {
    let cap = if kept {
        KEPT_SESSIONS_MAX_RECONNECT
    } else {
        MAX_RECONNECT
    };
    *delay = (*delay).min(cap);
    let now = *delay;
    *delay = (*delay * 2).min(cap);
    let jitter = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos() % 100);
    now + now * jitter / 1000
}

/// HF_TOKEN, else hf_auth.get_hf_token's: the daemon's credential store
/// only (no store is signed out), an expired token is none.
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
    let s: Value = serde_json::from_slice(&std::fs::read(store).ok()?).ok()?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let expired = s["expires_at"].as_i64().is_some_and(|t| t <= now);
    if s["version"] != 1 || s["signed_out"] == true || expired {
        return None;
    }
    s["access_token"].as_str().map(str::to_owned)
}

/// What central lists: utils/robot_name.py's name, else "reachymini". In
/// platformdirs' config dir, else where it lived before reachy_mini#1568.
fn robot_name() -> String {
    let home = std::env::var("HOME").unwrap_or_default();
    let config = std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|d| !d.trim().is_empty())
        .unwrap_or_else(|| format!("{home}/.config"));
    [config, format!("{home}/.config")]
        .iter()
        .find_map(|dir| {
            std::fs::read(format!("{dir}/reachy_mini/robot_name.json"))
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .and_then(|v| v["name"].as_str().map(|n| n.trim().to_owned()))
                .filter(|n| !n.is_empty())
        })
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
    async fn connect(
        &mut self,
        token: &str,
        outbox: &mut Outbox,
        watch: &mut tokio::time::Interval,
    ) -> anyhow::Result<bool> {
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
                _ = watch.tick() => {
                    // Signed in as someone else, or out: central sees the change now.
                    if crate::central::token().as_deref() != Some(token) {
                        tracing::info!("central: the HF token changed, reconnecting");
                        return Ok(true);
                    }
                    self.end_evicted().await
                }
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

    /// The reasons are the relay's, which the JS SDK tells apart.
    async fn end_central(&self, central: &str, reason: Option<&str>) {
        let mut msg = json!({"type": "endSession", "sessionId": central});
        if let Some(reason) = reason {
            msg["reason"] = json!(reason);
        }
        self.post(msg).await;
    }

    /// The daemon's view of each consumer's link.
    async fn links(&self) -> Daemon {
        let asked = self
            .http
            .get(format!("{}/internal/sessions", self.daemon))
            .timeout(DAEMON_ASK)
            .send()
            .await
            .and_then(|r| r.error_for_status());
        match asked {
            Ok(r) => r.json().await.map_or(Daemon::Unknown, Daemon::Links),
            Err(e) if e.is_connect() || e.status().is_some_and(|s| s == 503) => {
                tracing::info!("central: the daemon is going away: {e}");
                Daemon::Stopping
            }
            Err(e) => {
                tracing::warn!("central: no link state from the daemon: {e}");
                Daemon::Unknown
            }
        }
    }

    /// Tells central each session ends, link still up; the daemon's media
    /// stop ends them here after.
    async fn robot_stopping(&mut self) {
        let fresh: Vec<String> = self
            .sessions
            .keys()
            .filter(|c| !self.told.contains(*c))
            .cloned()
            .collect();
        for central in fresh {
            tracing::info!("central: session {central} ends, the robot is stopping");
            self.end_central(&central, Some("robot_stopping")).await;
            self.told.insert(central);
        }
    }

    /// Our end of a session: the handler's, then the virtual peer.
    fn end_local(&mut self, central: &str) {
        self.told.remove(central);
        let Some(local) = self.sessions.remove(central) else {
            return;
        };
        let peer = format!("{PREFIX}{central}");
        if let Some(local) = local {
            self.send_local(
                &peer,
                p::IncomingMessage::EndSession(p::EndSessionMessage { session_id: local }),
            );
        }
        self.drop_local(&peer);
    }

    /// Ends the sessions a local app took the robot from (the daemon's
    /// app lock), with the relay's reason; all of them if the robot is
    /// stopping.
    async fn end_evicted(&mut self) {
        if self.sessions.is_empty() {
            return;
        }
        let links = match self.links().await {
            Daemon::Links(links) => links,
            Daemon::Stopping => return self.robot_stopping().await,
            Daemon::Unknown => return,
        };
        let evicted: Vec<String> = self
            .sessions
            .keys()
            .filter(|c| {
                links
                    .get(&format!("{PREFIX}{c}"))
                    .is_some_and(|l| l["evicted"] == true)
            })
            .cloned()
            .collect();
        for central in evicted {
            tracing::info!("central: session {central} evicted by a local app");
            self.end_local(&central);
            self.end_central(&central, Some("local_app_started")).await;
        }
    }

    /// Ends the running sessions if every one is a ghost.
    async fn supersede_ghosts(&mut self) {
        let Daemon::Links(links) = self.links().await else {
            return;
        };
        let ghost = |central: &String| {
            links
                .get(&format!("{PREFIX}{central}"))
                .is_some_and(|l| l["live"] == false && l["age_s"].as_f64() >= Some(SETTLE))
        };
        if !self.sessions.keys().all(ghost) {
            return;
        }
        let ghosts: Vec<String> = self.sessions.keys().cloned().collect();
        for central in ghosts {
            tracing::info!("central: session {central} is a ghost, superseded");
            self.end_local(&central);
            self.end_central(&central, Some("superseded")).await;
        }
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
                if !self.told.is_empty() {
                    tracing::info!("central: session {central} refused, the robot is stopping");
                    return self.end_central(&central, Some("robot_stopping")).await;
                }
                // shortcut: no app lock yet (apps are the sidecar's, phase 4); a
                // local app will accept the session as control-only, as the relay.
                let Some(producer) = self.producer.clone() else {
                    tracing::warn!("central: session {central} refused, no producer");
                    return self.end_central(&central, None).await;
                };
                if !self.sessions.is_empty() {
                    self.supersede_ghosts().await;
                }
                if !self.sessions.is_empty() {
                    tracing::warn!("central: session {central} refused, one already runs");
                    return self.end_central(&central, Some("robot_busy_local")).await;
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
                // Central echoes our robot_stopping: the link stays up till the
                // daemon's media stop, or the client sees it drop and re-dials.
                if !self.sessions.contains_key(&central) || self.told.contains(&central) {
                    return;
                }
                // Without a reason it's central's bookkeeping (the client's
                // signalling timed out), not a hang-up: a live link keeps the
                // session, superseded once it goes quiet.
                if msg["reason"].as_str().is_none_or(str::is_empty)
                    && let Daemon::Links(links) = self.links().await
                    && links
                        .get(&format!("{PREFIX}{central}"))
                        .is_some_and(|l| l["live"] == true)
                {
                    return tracing::info!(
                        "central: dropped session {central}, its link is live: kept"
                    );
                }
                tracing::info!(
                    "central: session {central} ended by the client ({})",
                    msg["reason"]
                );
                self.end_local(&central);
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
                self.sessions.remove(&central);
                // Central already heard: the media stop we waited for.
                if !self.told.remove(&central) {
                    // A daemon gone without notice (killed): late, but the
                    // JS SDK only believes it with a reason.
                    let reason =
                        matches!(self.links().await, Daemon::Stopping).then_some("robot_stopping");
                    tracing::info!(
                        "central: session {central} ended by the robot ({})",
                        reason.unwrap_or("daemon up")
                    );
                    self.end_central(&central, reason).await;
                }
                self.drop_local(peer);
            }
            p::OutgoingMessage::Error { details } => {
                tracing::warn!("central: session {central}: {details}");
                if self.sessions.get(&central).is_some_and(Option::is_none) {
                    self.sessions.remove(&central);
                    self.end_central(&central, None).await;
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

    /// Kept sessions cap the backoff at 10 s, even after it grew to 60.
    #[test]
    fn kept_sessions_retry_sooner() {
        let mut delay = RECONNECT;
        let mut wait = |kept, secs: u64| {
            let w = next(&mut delay, kept);
            let base = Duration::from_secs(secs);
            assert!(w >= base && w < base * 11 / 10, "{w:?} for {base:?}");
        };
        for secs in [5, 10, 20, 40, 60, 60] {
            wait(false, secs);
        }
        wait(true, 10);
        wait(true, 10);
        // Sessions gone, it grows again from there.
        wait(false, 10);
        wait(false, 20);
    }

    /// An HTTP server answering `body` to every request (keep-alive), handing
    /// over each request's body.
    async fn fake(body: &'static str) -> (String, mpsc::UnboundedReceiver<Value>) {
        fake_status("200 OK", body).await
    }

    async fn fake_status(
        status: &'static str,
        body: &'static str,
    ) -> (String, mpsc::UnboundedReceiver<Value>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::unbounded();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    let (mut req, mut buf) = (Vec::new(), [0; 4096]);
                    loop {
                        let head = loop {
                            if let Some(i) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                                break i + 4;
                            }
                            match s.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => req.extend_from_slice(&buf[..n]),
                            }
                        };
                        let len = String::from_utf8_lossy(&req[..head])
                            .to_lowercase()
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok())
                            .unwrap_or(0);
                        while req.len() < head + len {
                            match s.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => req.extend_from_slice(&buf[..n]),
                            }
                        }
                        let rest = req.split_off(head + len);
                        let _ = tx.unbounded_send(
                            serde_json::from_slice(&req[head..]).unwrap_or(Value::Null),
                        );
                        req = rest;
                        let reply = format!(
                            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if s.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (url, rx)
    }

    fn bridge(url: String, daemon: String, inject: Inject) -> Bridge {
        Bridge {
            url,
            daemon,
            http: reqwest::Client::new(),
            inject,
            token: Some("t".into()),
            producer: Some("robot".into()),
            sessions: HashMap::new(),
            told: HashSet::new(),
            welcomed: false,
            heartbeat: Duration::from_secs(5),
        }
    }

    /// Central's session ids in, the handler's out, and back; the robot is
    /// the producer named reachymini, whatever else registers.
    #[tokio::test]
    async fn session_ids_are_translated() {
        let (url, mut posted) = fake("").await;
        let (inject, mut injected) = mpsc::unbounded();
        let mut b = bridge(url, String::new(), inject);
        b.producer = None;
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
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["type"].as_str(), sent["sessionId"].as_str()),
            (Some("peer"), Some("C"))
        );
    }

    /// A ghost (settled, silent link) gives way to a new session; a live
    /// session refuses it as busy, and outlives central dropping it.
    #[tokio::test]
    async fn the_gate_supersedes_ghosts_only() {
        let (url, mut posted) = fake("").await;
        let (ghost, _) = fake(r#"{"central:A": {"live": false, "age_s": 30.0}}"#).await;
        let (live, _) = fake(r#"{"central:B": {"live": true, "age_s": 30.0}}"#).await;
        let (inject, mut injected) = mpsc::unbounded();
        let mut b = bridge(url, ghost, inject);
        b.sessions.insert("A".into(), Some("LA".into()));

        b.on_central(json!({"type": "startSession", "sessionId": "B"}))
            .await;
        assert!(matches!(
            injected.next().await,
            Some((peer, Some(p::IncomingMessage::EndSession(e)))) if peer == "central:A" && e.session_id == "LA"
        ));
        assert!(matches!(injected.next().await, Some((peer, None)) if peer == "central:A"));
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["sessionId"].as_str(), sent["reason"].as_str()),
            (Some("A"), Some("superseded"))
        );
        assert!(matches!(
            injected.next().await,
            Some((peer, Some(p::IncomingMessage::NewPeer))) if peer == "central:B"
        ));
        injected.next().await;
        b.sessions.insert("B".into(), Some("LB".into()));

        b.daemon = live;
        b.on_central(json!({"type": "startSession", "sessionId": "C"}))
            .await;
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["sessionId"].as_str(), sent["reason"].as_str()),
            (Some("C"), Some("robot_busy_local"))
        );
        b.on_central(json!({"type": "endSession", "sessionId": "B"}))
            .await;
        assert!(
            b.sessions.contains_key("B"),
            "central's bookkeeping kept a live session"
        );
        b.on_central(json!({"type": "endSession", "sessionId": "B", "reason": "client_stop"}))
            .await;
        assert!(b.sessions.is_empty());
    }

    /// The credential store only: no store, signed out or expired is no token.
    #[test]
    fn the_token_is_the_stores() {
        let dir = std::env::temp_dir().join(format!("rms-token-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Only this test reads these; HF_TOKEN would bypass the store.
        unsafe {
            std::env::remove_var("HF_TOKEN");
            std::env::set_var("HF_TOKEN_PATH", dir.join("token"));
        }
        std::fs::write(dir.join("token"), "hub-file-token").unwrap();
        assert_eq!(token(), None, "huggingface_hub's file isn't read");
        let store = dir.join("reachy_mini_daemon_credentials.json");
        let write = |v: Value| std::fs::write(&store, v.to_string()).unwrap();
        write(json!({"version": 1, "signed_out": false, "access_token": "t1"}));
        assert_eq!(token().as_deref(), Some("t1"));
        write(json!({"version": 1, "signed_out": true, "access_token": "t1"}));
        assert_eq!(token(), None);
        write(json!({"version": 1, "signed_out": false, "access_token": "t1", "expires_at": 1}));
        assert_eq!(token(), None);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The name in XDG_CONFIG_HOME, else in ~/.config (a rename from before
    /// reachy_mini#1568), else the default.
    #[test]
    fn the_robot_name_moved_to_the_config_dir() {
        let dir = std::env::temp_dir().join(format!("rms-name-{}", std::process::id()));
        let (home, xdg) = (dir.join("home"), dir.join("xdg"));
        // Only this test reads these (the token test sets HF_TOKEN_PATH).
        unsafe {
            std::env::set_var("HOME", &home);
            std::env::set_var("XDG_CONFIG_HOME", &xdg);
        }
        let write = |base: &std::path::Path, name: &str| {
            std::fs::create_dir_all(base.join("reachy_mini")).unwrap();
            let file = base.join("reachy_mini/robot_name.json");
            std::fs::write(file, json!({"name": name}).to_string()).unwrap();
        };
        assert_eq!(robot_name(), "reachymini");
        write(&home.join(".config"), " old ");
        assert_eq!(robot_name(), "old");
        write(&xdg, "new");
        assert_eq!(robot_name(), "new");
        write(&xdg, "  ");
        assert_eq!(robot_name(), "old", "a blank name falls through");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A session a local app evicted ends, with the reason the JS SDK shows.
    #[tokio::test]
    async fn evicted_sessions_end() {
        let (url, mut posted) = fake("").await;
        let (daemon, _) =
            fake(r#"{"central:A": {"live": true, "age_s": 30.0, "evicted": true}, "central:B": {"live": true, "age_s": 30.0, "evicted": false}}"#)
                .await;
        let (inject, mut injected) = mpsc::unbounded();
        let mut b = bridge(url, daemon, inject);
        b.sessions.insert("A".into(), Some("LA".into()));
        b.sessions.insert("B".into(), Some("LB".into()));
        b.end_evicted().await;
        assert!(matches!(
            injected.next().await,
            Some((peer, Some(p::IncomingMessage::EndSession(e)))) if peer == "central:A" && e.session_id == "LA"
        ));
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["sessionId"].as_str(), sent["reason"].as_str()),
            (Some("A"), Some("local_app_started"))
        );
        assert_eq!(b.sessions.keys().collect::<Vec<_>>(), ["B"]);
    }

    /// The robot ending a session: "robot_stopping" once the daemon no longer
    /// reports links (gone), no reason while it does.
    #[tokio::test]
    async fn the_robot_going_away_says_so() {
        let (url, mut posted) = fake("").await;
        let (daemon, _) = fake("{}").await;
        let (inject, _injected) = mpsc::unbounded();
        let mut b = bridge(url.clone(), daemon, inject.clone());
        let end = |s: &str| {
            p::OutgoingMessage::EndSession(p::EndSessionMessage {
                session_id: s.into(),
            })
        };
        b.sessions.insert("A".into(), Some("LA".into()));
        b.on_local("central:A", end("LA")).await;
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["sessionId"].as_str(), sent.get("reason")),
            (Some("A"), None)
        );

        // Nothing listens on the daemon's port any more.
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let daemon = format!("http://{}", gone.local_addr().unwrap());
        drop(gone);
        let mut b = bridge(url, daemon, inject);
        b.sessions.insert("B".into(), Some("LB".into()));
        b.on_local("central:B", end("LB")).await;
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["sessionId"].as_str(), sent["reason"].as_str()),
            (Some("B"), Some("robot_stopping"))
        );
        assert!(b.sessions.is_empty());
    }

    /// A quitting daemon (503): central hears robot_stopping on the next
    /// check, once, with the session left running; its end then posts nothing.
    #[tokio::test]
    async fn a_quitting_daemon_ends_sessions_first() {
        let (url, mut posted) = fake("").await;
        let (daemon, _) = fake_status("503 Service Unavailable", "{}").await;
        let (inject, _injected) = mpsc::unbounded();
        let mut b = bridge(url, daemon, inject);
        b.sessions.insert("A".into(), Some("LA".into()));
        b.end_evicted().await;
        b.end_evicted().await;
        let sent = posted.next().await.unwrap();
        assert_eq!(
            (sent["sessionId"].as_str(), sent["reason"].as_str()),
            (Some("A"), Some("robot_stopping"))
        );
        assert!(
            b.sessions.contains_key("A"),
            "the link runs on until the media stops"
        );
        // Central's echo of it doesn't end it early either.
        b.on_central(json!({"type": "endSession", "sessionId": "A", "reason": "robot_stopping"}))
            .await;
        assert!(b.sessions.contains_key("A"), "the echo left it running");

        let end = p::OutgoingMessage::EndSession(p::EndSessionMessage {
            session_id: "LA".into(),
        });
        b.on_local("central:A", end).await;
        assert!(b.sessions.is_empty() && b.told.is_empty());
        // Nothing more went to central: a marker post comes next.
        b.end_central("marker", None).await;
        assert_eq!(posted.next().await.unwrap()["sessionId"], "marker");
    }
}

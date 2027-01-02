//! Async BitChord Connect client manager exposing a UI-toolkit-independent command/event API.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio_tungstenite::tungstenite::Message;

use crate::crypto::{self, Channel};
use crate::discovery::{DiscoveredPeer, spawn_mdns_browser};
use crate::protocol::{
    self, Addons, ConnectError, ConnectMessage, Control, DeviceInfo, Favorite, Hello, Load,
    LyricsAnswer, LyricsRequest, PairOffer, Ping, Pong, Queue, Ready, Release, State,
};
use crate::qr::{KnockEvent, PairingQr, build_pairing_qr, detect_lan_ipv4, start_knock_server};
use crate::store::{ConnectStore, PairedPhone, parse_endpoint};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const PAIR_ACCEPT_TIMEOUT: Duration = Duration::from_secs(95);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
// A paired phone may only start listening when Aria comes to the foreground.
// Bound the wait on networks without multicast discovery, even after a long sleep.
const RETRY_TICK: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(4);

/// Commands accepted by the background Connect manager.
#[derive(Debug, Clone)]
pub enum ConnectCommand {
    SendState(Box<State>),
    SendQueue(Queue),
    SendLoad {
        peer_id: String,
        load: Load,
    },
    SendControl {
        peer_id: String,
        control: Control,
    },
    SendRelease {
        peer_id: String,
        release: Release,
    },
    SendFavorite(Favorite),
    SendAddons(Addons),
    SendLyricsRequest(LyricsRequest),
    SendLyricsAnswer(LyricsAnswer),
    SendError {
        peer_id: String,
        error: ConnectError,
    },
    DialManual(String),
    StartQrPairing,
    StopQrPairing,
    Unpair(String),
    Rename(String),
    Shutdown,
}

/// Events emitted by the background Connect manager for Sonora's state and UI layers.
#[derive(Debug, Clone)]
pub enum ConnectEvent {
    Discovered(DiscoveredPeer),
    Connected {
        peer_id: String,
        peer_name: String,
        platform: String,
        form: String,
        host: String,
        port: u16,
    },
    Disconnected {
        peer_id: String,
        reason: String,
    },
    PairingCode {
        peer_id: String,
        peer_name: String,
        code: String,
    },
    QrReady(PairingQr),
    PeerState {
        peer_id: String,
        state: Box<State>,
    },
    PeerQueue {
        peer_id: String,
        queue: Queue,
    },
    PeerLoad {
        peer_id: String,
        load: Load,
    },
    PeerControl {
        peer_id: String,
        control: Control,
    },
    PeerRelease {
        peer_id: String,
        release: Release,
    },
    PeerDeviceInfo {
        peer_id: String,
        name: String,
    },
    PeerFavorite {
        peer_id: String,
        favorite: Favorite,
    },
    PeerAddonsRequest {
        peer_id: String,
    },
    PeerAddons {
        peer_id: String,
        addons: Addons,
    },
    PeerLyricsRequest {
        peer_id: String,
        request: LyricsRequest,
    },
    PeerLyricsAnswer {
        peer_id: String,
        answer: LyricsAnswer,
    },
    PeerError {
        peer_id: String,
        code: String,
        message: Option<String>,
    },
    PairedPhonesChanged(Vec<PairedPhone>),
    Error(String),
}

/// Cloneable handle for sending commands to a running BitChord Connect manager.
#[derive(Clone)]
pub struct ConnectHandle {
    cmd_tx: mpsc::UnboundedSender<ConnectCommand>,
}

impl ConnectHandle {
    /// Build a handle and its command stream for a custom transport.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<ConnectCommand>) {
        let (cmd_tx, rx) = mpsc::unbounded_channel();
        (Self { cmd_tx }, rx)
    }

    /// Loads the default store and spawns the Connect manager on the current Tokio runtime.
    pub fn spawn() -> Result<(Self, mpsc::UnboundedReceiver<ConnectEvent>)> {
        let store = ConnectStore::load()?;
        Ok(Self::spawn_with_store(store))
    }

    /// Spawns the Connect manager with the provided store on the current Tokio runtime.
    pub fn spawn_with_store(store: ConnectStore) -> (Self, mpsc::UnboundedReceiver<ConnectEvent>) {
        let (handle, cmd_rx) = Self::channel();
        let (evt_tx, evt_rx) = mpsc::unbounded_channel();
        tokio::spawn(run_manager(store, cmd_rx, evt_tx));
        (handle, evt_rx)
    }

    /// Spawns the Connect manager on an explicit Tokio runtime handle (useful from non-async UI threads).
    pub fn spawn_on(
        runtime: &tokio::runtime::Handle,
        store: ConnectStore,
    ) -> (Self, mpsc::UnboundedReceiver<ConnectEvent>) {
        let (handle, cmd_rx) = Self::channel();
        let (evt_tx, evt_rx) = mpsc::unbounded_channel();
        runtime.spawn(run_manager(store, cmd_rx, evt_tx));
        (handle, evt_rx)
    }

    pub fn send(&self, cmd: ConnectCommand) -> Result<()> {
        self.cmd_tx
            .send(cmd)
            .map_err(|_| anyhow::anyhow!("BitChord Connect manager stopped"))
    }

    pub fn send_state(&self, state: State) {
        let _ = self.send(ConnectCommand::SendState(Box::new(state)));
    }

    pub fn send_queue(&self, queue: Queue) {
        let _ = self.send(ConnectCommand::SendQueue(queue));
    }

    pub fn send_load(&self, peer_id: impl Into<String>, load: Load) {
        let _ = self.send(ConnectCommand::SendLoad {
            peer_id: peer_id.into(),
            load,
        });
    }

    pub fn send_control(&self, peer_id: impl Into<String>, control: Control) {
        let _ = self.send(ConnectCommand::SendControl {
            peer_id: peer_id.into(),
            control,
        });
    }

    pub fn send_release(&self, peer_id: impl Into<String>, release: Release) {
        let _ = self.send(ConnectCommand::SendRelease {
            peer_id: peer_id.into(),
            release,
        });
    }

    pub fn send_favorite(&self, favorite: Favorite) {
        let _ = self.send(ConnectCommand::SendFavorite(favorite));
    }

    pub fn send_addons(&self, addons: Addons) {
        let _ = self.send(ConnectCommand::SendAddons(addons));
    }

    pub fn send_lyrics_request(&self, request: LyricsRequest) {
        let _ = self.send(ConnectCommand::SendLyricsRequest(request));
    }

    pub fn send_lyrics_answer(&self, answer: LyricsAnswer) {
        let _ = self.send(ConnectCommand::SendLyricsAnswer(answer));
    }

    pub fn send_error(
        &self,
        peer_id: impl Into<String>,
        code: impl Into<String>,
        message: Option<String>,
    ) {
        let _ = self.send(ConnectCommand::SendError {
            peer_id: peer_id.into(),
            error: ConnectError {
                code: code.into(),
                message,
            },
        });
    }

    pub fn dial_manual(&self, addr: impl Into<String>) {
        let _ = self.send(ConnectCommand::DialManual(addr.into()));
    }

    pub fn start_qr_pairing(&self) {
        let _ = self.send(ConnectCommand::StartQrPairing);
    }

    pub fn stop_qr_pairing(&self) {
        let _ = self.send(ConnectCommand::StopQrPairing);
    }

    pub fn unpair(&self, peer_id: impl Into<String>) {
        let _ = self.send(ConnectCommand::Unpair(peer_id.into()));
    }

    pub fn rename(&self, name: impl Into<String>) {
        let _ = self.send(ConnectCommand::Rename(name.into()));
    }

    pub fn shutdown(&self) {
        let _ = self.send(ConnectCommand::Shutdown);
    }
}

struct ActiveSession {
    session_id: u64,
    host: String,
    port: u16,
    out_tx: mpsc::UnboundedSender<ConnectMessage>,
    abort: AbortHandle,
}

enum InternalMsg {
    SessionEstablished {
        registered: oneshot::Sender<()>,
        session_id: u64,
        peer_id: String,
        peer_name: String,
        platform: String,
        form: String,
        host: String,
        port: u16,
        remember_manual: bool,
        new_pairing_key: Option<[u8; 32]>,
        out_tx: mpsc::UnboundedSender<ConnectMessage>,
        abort: AbortHandle,
    },
    SessionEnded {
        session_id: u64,
        peer_id: String,
        reason: String,
    },
    DialFinished {
        host: String,
        port: u16,
        succeeded: bool,
    },
    PeerRenamed {
        peer_id: String,
        name: String,
    },
}

struct DialParams {
    session_id: u64,
    host: String,
    port: u16,
    client_id: String,
    device_name: String,
    known_keys: HashMap<String, [u8; 32]>,
    remember_manual: bool,
}

struct ManagerState {
    store: ConnectStore,
    evt_tx: mpsc::UnboundedSender<ConnectEvent>,
    internal_tx: mpsc::UnboundedSender<InternalMsg>,
    knock_tx: mpsc::UnboundedSender<KnockEvent>,
    knock_server: Option<JoinHandle<()>>,
    sessions: HashMap<String, ActiveSession>,
    in_flight: HashSet<(String, u16)>,
    backoff: HashMap<(String, u16), (u32, Instant)>,
    next_session_id: u64,
}

impl ManagerState {
    fn emit(&self, event: ConnectEvent) {
        let _ = self.evt_tx.send(event);
    }

    fn emit_phones(&self) {
        self.emit(ConnectEvent::PairedPhonesChanged(
            self.store.phones().to_vec(),
        ));
    }

    fn is_endpoint_connected(&self, host: &str, port: u16) -> bool {
        self.sessions
            .values()
            .any(|s| s.host == host && s.port == port)
    }

    fn is_peer_connected(&self, peer_id: &str) -> bool {
        self.sessions.contains_key(peer_id)
    }

    fn broadcast(&self, msg: &ConnectMessage) {
        for session in self.sessions.values() {
            let _ = session.out_tx.send(msg.clone());
        }
    }

    fn known_keys(&self) -> HashMap<String, [u8; 32]> {
        self.store
            .phones()
            .iter()
            .filter_map(|p| p.pairing_key().ok().map(|k| (p.id.clone(), k)))
            .collect()
    }

    fn start_dial(&mut self, host: String, port: u16, remember_manual: bool, bypass_backoff: bool) {
        let key = (host.clone(), port);
        if self.in_flight.contains(&key) {
            return;
        }
        if !bypass_backoff && self.is_endpoint_connected(&host, port) {
            return;
        }
        if !bypass_backoff
            && let Some((_, next_at)) = self.backoff.get(&key)
            && Instant::now() < *next_at
        {
            return;
        }

        self.in_flight.insert(key);
        self.next_session_id = self.next_session_id.wrapping_add(1);
        let session_id = self.next_session_id;

        let params = DialParams {
            session_id,
            host,
            port,
            client_id: self.store.client_id().to_string(),
            device_name: self.store.device_name().to_string(),
            known_keys: self.known_keys(),
            remember_manual,
        };
        let evt_tx = self.evt_tx.clone();
        let internal_tx = self.internal_tx.clone();
        tokio::spawn(async move {
            run_dial(params, evt_tx, internal_tx).await;
        });
    }

    fn stop_qr_pairing(&mut self) {
        if let Some(handle) = self.knock_server.take() {
            handle.abort();
        }
    }

    async fn start_qr_pairing(&mut self) {
        self.stop_qr_pairing();
        let Some(ip) = detect_lan_ipv4() else {
            self.emit(ConnectEvent::Error(
                "Could not determine local LAN IPv4 address for QR pairing".into(),
            ));
            return;
        };
        let host = ip.to_string();
        let token = crypto::random_token();
        let (port, handle) = match start_knock_server(token.clone(), self.knock_tx.clone()).await {
            Ok(res) => res,
            Err(err) => {
                self.emit(ConnectEvent::Error(format!(
                    "Failed to start QR knock server: {err}"
                )));
                return;
            }
        };
        match build_pairing_qr(host, port, token, self.store.device_name()) {
            Ok(qr) => {
                self.knock_server = Some(handle);
                self.emit(ConnectEvent::QrReady(qr));
            }
            Err(err) => {
                handle.abort();
                self.emit(ConnectEvent::Error(format!(
                    "Failed to encode QR code: {err}"
                )));
            }
        }
    }

    async fn handle_command(&mut self, cmd: ConnectCommand) -> bool {
        match cmd {
            ConnectCommand::SendState(s) => self.broadcast(&ConnectMessage::State(s)),
            ConnectCommand::SendQueue(q) => self.broadcast(&ConnectMessage::Queue(q)),
            ConnectCommand::SendLoad { peer_id, load } => {
                if let Some(session) = self.sessions.get(&peer_id) {
                    let _ = session.out_tx.send(ConnectMessage::Load(load));
                }
            }
            ConnectCommand::SendControl { peer_id, control } => {
                if let Some(session) = self.sessions.get(&peer_id) {
                    let _ = session.out_tx.send(ConnectMessage::Control(control));
                }
            }
            ConnectCommand::SendRelease { peer_id, release } => {
                if let Some(session) = self.sessions.get(&peer_id) {
                    let _ = session.out_tx.send(ConnectMessage::Release(release));
                }
            }
            ConnectCommand::SendFavorite(f) => self.broadcast(&ConnectMessage::Favorite(f)),
            ConnectCommand::SendAddons(a) => self.broadcast(&ConnectMessage::Addons(a)),
            ConnectCommand::SendLyricsRequest(r) => {
                self.broadcast(&ConnectMessage::LyricsRequest(r))
            }
            ConnectCommand::SendLyricsAnswer(a) => self.broadcast(&ConnectMessage::LyricsAnswer(a)),
            ConnectCommand::SendError { peer_id, error } => {
                if let Some(session) = self.sessions.get(&peer_id) {
                    let _ = session.out_tx.send(ConnectMessage::ConnectError(error));
                }
            }
            ConnectCommand::DialManual(raw) => match parse_endpoint(&raw) {
                Ok((host, port)) => {
                    self.start_dial(host, port, true, true);
                }
                Err(err) => {
                    self.emit(ConnectEvent::Error(format!("Invalid address: {err}")));
                }
            },
            ConnectCommand::StartQrPairing => {
                self.start_qr_pairing().await;
            }
            ConnectCommand::StopQrPairing => {
                self.stop_qr_pairing();
            }
            ConnectCommand::Unpair(peer_id) => {
                if let Err(err) = self.store.remove_phone(&peer_id) {
                    self.emit(ConnectEvent::Error(format!(
                        "Failed to remove paired phone: {err}"
                    )));
                }
                if let Some(session) = self.sessions.remove(&peer_id) {
                    session.abort.abort();
                    self.emit(ConnectEvent::Disconnected {
                        peer_id,
                        reason: "unpaired".into(),
                    });
                }
                self.emit_phones();
            }
            ConnectCommand::Rename(name) => {
                if let Err(err) = self.store.set_device_name(name) {
                    self.emit(ConnectEvent::Error(format!(
                        "Failed to save device name: {err}"
                    )));
                    return true;
                }
                self.broadcast(&ConnectMessage::DeviceInfo(DeviceInfo {
                    name: self.store.device_name().to_string(),
                }));
            }
            ConnectCommand::Shutdown => {
                return false;
            }
        }
        true
    }

    fn handle_mdns(&mut self, peer: DiscoveredPeer) {
        let is_known = peer
            .id
            .as_deref()
            .is_some_and(|id| self.store.find(id).is_some())
            || self.store.phones().iter().any(|p| {
                p.last_host.as_deref() == Some(peer.host.as_str())
                    || p.endpoint()
                        .is_some_and(|(h, port)| h == peer.host && port == peer.port)
            });

        self.emit(ConnectEvent::Discovered(peer.clone()));

        if !is_known {
            return;
        }
        if let Some(id) = peer.id.as_deref()
            && self.is_peer_connected(id)
        {
            return;
        }
        // A matching announcement after wake is a fresh reachability signal.
        // Never replace a live connection or bypass pairing authentication.
        if peer
            .id
            .as_deref()
            .is_some_and(|id| self.store.find(id).is_some())
        {
            self.backoff.remove(&(peer.host.clone(), peer.port));
        }
        self.start_dial(peer.host, peer.port, false, false);
    }

    fn handle_knock(&mut self, knock: KnockEvent) {
        log::info!(
            "BitChord Connect knock received for {}:{}",
            knock.host,
            knock.port
        );
        self.stop_qr_pairing();
        self.start_dial(knock.host, knock.port, true, true);
    }

    fn handle_internal(&mut self, msg: InternalMsg) {
        match msg {
            InternalMsg::SessionEstablished {
                registered,
                session_id,
                peer_id,
                peer_name,
                platform,
                form,
                host,
                port,
                remember_manual,
                new_pairing_key,
                out_tx,
                abort,
            } => {
                if let Some(old) = self.sessions.insert(
                    peer_id.clone(),
                    ActiveSession {
                        session_id,
                        host: host.clone(),
                        port,
                        out_tx,
                        abort,
                    },
                ) && old.session_id != session_id
                {
                    old.abort.abort();
                }

                let manual_str = remember_manual.then(|| format_endpoint(&host, port));
                if let Some(key) = new_pairing_key {
                    let existing_manual = self
                        .store
                        .find(&peer_id)
                        .and_then(|p| p.manual_addr.clone());
                    let phone = PairedPhone {
                        id: peer_id.clone(),
                        name: peer_name.clone(),
                        pairing_key_b64: STANDARD.encode(key),
                        last_host: Some(host.clone()),
                        last_port: Some(port),
                        manual_addr: manual_str.or(existing_manual),
                    };
                    if let Err(err) = self.store.upsert_phone(phone) {
                        self.emit(ConnectEvent::Error(format!(
                            "Failed to save pairing key: {err}"
                        )));
                    }
                    self.emit_phones();
                } else {
                    let mut changed = false;
                    if let Err(err) = self
                        .store
                        .update_last_endpoint(&peer_id, host.clone(), port)
                    {
                        log::warn!("BitChord Connect failed to update endpoint: {err}");
                    } else {
                        changed = true;
                    }
                    if let Some(m) = manual_str
                        && self.store.set_manual_addr(&peer_id, Some(m)).is_ok()
                    {
                        changed = true;
                    }
                    if self
                        .store
                        .update_phone_name(&peer_id, peer_name.clone())
                        .unwrap_or(false)
                    {
                        changed = true;
                    }
                    if changed {
                        self.emit_phones();
                    }
                }

                self.emit(ConnectEvent::Connected {
                    peer_id,
                    peer_name,
                    platform,
                    form,
                    host,
                    port,
                });
                let _ = registered.send(());
            }
            InternalMsg::SessionEnded {
                session_id,
                peer_id,
                reason,
            } => {
                if self
                    .sessions
                    .get(&peer_id)
                    .is_some_and(|s| s.session_id == session_id)
                {
                    self.sessions.remove(&peer_id);
                    self.emit(ConnectEvent::Disconnected { peer_id, reason });
                }
            }
            InternalMsg::DialFinished {
                host,
                port,
                succeeded,
            } => {
                let key = (host, port);
                self.in_flight.remove(&key);
                if succeeded {
                    self.backoff.remove(&key);
                } else {
                    let attempts = self
                        .backoff
                        .get(&key)
                        .map_or(1, |(a, _)| a.saturating_add(1));
                    let secs = (RETRY_TICK.as_secs() * (1u64 << attempts.saturating_sub(1).min(3)))
                        .min(MAX_BACKOFF.as_secs());
                    self.backoff
                        .insert(key, (attempts, Instant::now() + Duration::from_secs(secs)));
                }
            }
            InternalMsg::PeerRenamed { peer_id, name } => {
                if self
                    .store
                    .update_phone_name(&peer_id, name)
                    .unwrap_or(false)
                {
                    self.emit_phones();
                }
            }
        }
    }

    fn dial_remembered(&mut self) {
        // The same phone can have both a manual address and a LAN address.
        // Once connected, retrying its other address can replace a healthy session.
        let endpoints = self.store.endpoints_for(|id| !self.is_peer_connected(id));
        for (host, port) in endpoints {
            self.start_dial(host, port, false, false);
        }
    }

    fn shutdown(mut self) {
        self.stop_qr_pairing();
        for (_, session) in self.sessions.drain() {
            session.abort.abort();
        }
    }
}

async fn run_manager(
    store: ConnectStore,
    mut cmd_rx: mpsc::UnboundedReceiver<ConnectCommand>,
    evt_tx: mpsc::UnboundedSender<ConnectEvent>,
) {
    let (internal_tx, mut internal_rx) = mpsc::unbounded_channel();
    let (mdns_tx, mut mdns_rx) = mpsc::unbounded_channel();
    let (knock_tx, mut knock_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let mdns_handle = spawn_mdns_browser(mdns_tx, shutdown_rx);

    let mut state = ManagerState {
        store,
        evt_tx,
        internal_tx,
        knock_tx,
        knock_server: None,
        sessions: HashMap::new(),
        in_flight: HashSet::new(),
        backoff: HashMap::new(),
        next_session_id: 0,
    };

    state.emit_phones();
    state.dial_remembered();

    let mut retry = tokio::time::interval(RETRY_TICK);
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    retry.tick().await;

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(cmd) => {
                        if !state.handle_command(cmd).await {
                            break;
                        }
                    }
                    None => break,
                }
            }
            Some(peer) = mdns_rx.recv() => {
                state.handle_mdns(peer);
            }
            Some(knock) = knock_rx.recv() => {
                state.handle_knock(knock);
            }
            Some(msg) = internal_rx.recv() => {
                state.handle_internal(msg);
            }
            _ = retry.tick() => {
                state.dial_remembered();
            }
        }
    }

    let _ = shutdown_tx.send(true);
    if let Some(handle) = mdns_handle {
        handle.abort();
    }
    state.shutdown();
}

async fn run_dial(
    params: DialParams,
    evt_tx: mpsc::UnboundedSender<ConnectEvent>,
    internal_tx: mpsc::UnboundedSender<InternalMsg>,
) {
    let host = params.host.clone();
    let port = params.port;
    let url = format_ws_url(&host, port);

    let ws_stream =
        match tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(&url)).await {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(err)) => {
                log::debug!("BitChord Connect dial {url} failed: {err}");
                let _ = internal_tx.send(InternalMsg::DialFinished {
                    host,
                    port,
                    succeeded: false,
                });
                return;
            }
            Err(_) => {
                log::debug!("BitChord Connect dial {url} timed out");
                let _ = internal_tx.send(InternalMsg::DialFinished {
                    host,
                    port,
                    succeeded: false,
                });
                return;
            }
        };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let handshake_res = perform_handshake(&mut ws_tx, &mut ws_rx, &params, &evt_tx).await;
    let handshake = match handshake_res {
        Ok(h) => h,
        Err(err) => {
            log::debug!("BitChord Connect handshake with {url} failed: {err}");
            if params.remember_manual {
                let _ = evt_tx.send(ConnectEvent::Error(format!(
                    "Connect handshake with {host}:{port} failed: {err}"
                )));
            }
            let _ = internal_tx.send(InternalMsg::DialFinished {
                host,
                port,
                succeeded: false,
            });
            return;
        }
    };

    let _ = internal_tx.send(InternalMsg::DialFinished {
        host: host.clone(),
        port,
        succeeded: true,
    });

    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let peer_id = handshake.peer_id.clone();
    let peer_name = handshake.peer_name.clone();
    let session_id = params.session_id;
    let session_evt = evt_tx.clone();
    let session_internal = internal_tx.clone();
    let session_peer_id = peer_id.clone();

    // The phone sends state immediately after Ready. Register the peer before
    // delivering it, even if the reader runs first on another worker.
    let (registered, ready) = oneshot::channel();
    let session_handle = tokio::spawn(async move {
        if ready.await.is_err() {
            return;
        }
        let reason = run_session(
            ws_tx,
            ws_rx,
            handshake.channel,
            session_peer_id.clone(),
            out_rx,
            session_evt,
            session_internal.clone(),
        )
        .await;
        let _ = session_internal.send(InternalMsg::SessionEnded {
            session_id,
            peer_id: session_peer_id,
            reason,
        });
    });

    let _ = internal_tx.send(InternalMsg::SessionEstablished {
        registered,
        session_id,
        peer_id,
        peer_name,
        platform: handshake.platform,
        form: handshake.form,
        host,
        port,
        remember_manual: params.remember_manual,
        new_pairing_key: handshake.new_pairing_key,
        out_tx,
        abort: session_handle.abort_handle(),
    });
}

struct HandshakeOutcome {
    peer_id: String,
    peer_name: String,
    platform: String,
    form: String,
    channel: Channel,
    new_pairing_key: Option<[u8; 32]>,
}

async fn perform_handshake<S, R>(
    ws_tx: &mut S,
    ws_rx: &mut R,
    params: &DialParams,
    evt_tx: &mpsc::UnboundedSender<ConnectEvent>,
) -> Result<HandshakeOutcome>
where
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    R: futures::Stream<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
{
    let client_nonce = crypto::nonce();
    send_text_message(
        ws_tx,
        &ConnectMessage::Hello(Hello {
            v: protocol::VERSION,
            id: params.client_id.clone(),
            name: params.device_name.clone(),
            platform: protocol::current_platform().to_string(),
            form: protocol::current_form().to_string(),
            app: env!("CARGO_PKG_VERSION").to_string(),
            nonce: STANDARD.encode(client_nonce),
            known: None,
        }),
    )
    .await?;

    let server_hello = match recv_text_message(ws_rx, HANDSHAKE_TIMEOUT).await? {
        ConnectMessage::Hello(h) => h,
        ConnectMessage::ConnectError(err) => {
            bail!(
                "peer rejected hello: {} {}",
                err.code,
                err.message.unwrap_or_default()
            );
        }
        other => bail!("expected hello, got {other:?}"),
    };

    if server_hello.v != protocol::VERSION {
        bail!(
            "protocol version mismatch: peer uses v{}, we use v{}",
            server_hello.v,
            protocol::VERSION
        );
    }

    let server_nonce = STANDARD
        .decode(&server_hello.nonce)
        .context("invalid server nonce base64")?;
    if server_nonce.len() != crypto::NONCE_BYTES {
        bail!("invalid server nonce length {}", server_nonce.len());
    }

    let local_key = params.known_keys.get(&server_hello.id).copied();
    if let Some(key) = local_key
        && server_hello.known == Some(true)
    {
        let (c2s, s2c) = crypto::session_keys(&key, &client_nonce, &server_nonce);
        let mut channel = Channel::new(&c2s, &s2c);
        send_sealed_message(
            ws_tx,
            &mut channel,
            &ConnectMessage::Ready(Ready {
                name: Some(params.device_name.clone()),
            }),
        )
        .await?;

        let ready = recv_ready_or_error(ws_rx, &mut channel, HANDSHAKE_TIMEOUT).await?;
        let peer_name = ready
            .name
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| server_hello.name.clone());
        return Ok(HandshakeOutcome {
            peer_id: server_hello.id,
            peer_name,
            platform: server_hello.platform,
            form: server_hello.form,
            channel,
            new_pairing_key: None,
        });
    }

    // Pairing flow for a new or unrecognized peer.
    let keypair = crypto::generate_keypair();
    let client_pub = keypair.encode_public();
    send_text_message(
        ws_tx,
        &ConnectMessage::PairOffer(PairOffer {
            public_key: STANDARD.encode(client_pub),
        }),
    )
    .await?;

    let server_offer = match recv_text_message(ws_rx, HANDSHAKE_TIMEOUT).await? {
        ConnectMessage::PairOffer(offer) => offer,
        ConnectMessage::ConnectError(err) => {
            bail!(
                "peer rejected pair offer: {} {}",
                err.code,
                err.message.unwrap_or_default()
            );
        }
        other => bail!("expected pair offer, got {other:?}"),
    };

    let server_pub_raw = STANDARD
        .decode(&server_offer.public_key)
        .context("invalid peer public key base64")?;
    let server_pub = crypto::decode_public(&server_pub_raw)?;
    let shared = crypto::agree(&keypair, &server_pub);
    let tx = crypto::transcript(
        &params.client_id,
        &server_hello.id,
        &client_nonce,
        &server_nonce,
        &client_pub,
        &server_pub_raw,
    );
    let code = crypto::pairing_code(&shared, &tx);

    let _ = evt_tx.send(ConnectEvent::PairingCode {
        peer_id: server_hello.id.clone(),
        peer_name: server_hello.name.clone(),
        code,
    });

    let key = crypto::pairing_key(&shared, &tx);
    let (c2s, s2c) = crypto::session_keys(&key, &client_nonce, &server_nonce);
    let mut channel = Channel::new(&c2s, &s2c);

    // Wait for the phone's sealed Ready proving the user accepted on-screen.
    let ready = recv_ready_or_error(ws_rx, &mut channel, PAIR_ACCEPT_TIMEOUT).await?;

    send_sealed_message(
        ws_tx,
        &mut channel,
        &ConnectMessage::Ready(Ready {
            name: Some(params.device_name.clone()),
        }),
    )
    .await?;

    let peer_name = ready
        .name
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| server_hello.name.clone());

    Ok(HandshakeOutcome {
        peer_id: server_hello.id,
        peer_name,
        platform: server_hello.platform,
        form: server_hello.form,
        channel,
        new_pairing_key: Some(key),
    })
}

async fn run_session<S, R>(
    mut ws_tx: S,
    mut ws_rx: R,
    mut channel: Channel,
    peer_id: String,
    mut out_rx: mpsc::UnboundedReceiver<ConnectMessage>,
    evt_tx: mpsc::UnboundedSender<ConnectEvent>,
    internal_tx: mpsc::UnboundedSender<InternalMsg>,
) -> String
where
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    R: futures::Stream<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
{
    let mut last_report = Instant::now();
    let mut keepalive = tokio::time::interval(KEEPALIVE_INTERVAL);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    keepalive.tick().await;

    loop {
        tokio::select! {
            outbound = out_rx.recv() => {
                let Some(msg) = outbound else {
                    return "closed".into();
                };
                if let Err(err) = send_sealed_message(&mut ws_tx, &mut channel, &msg).await {
                    return format!("send failed: {err}");
                }
            }
            inbound = ws_rx.next() => {
                match inbound {
                    Some(Ok(Message::Binary(bytes))) => {
                        let plain = match channel.open(&bytes) {
                            Ok(Some(p)) => p,
                            Ok(None) => return "invalid or replayed frame".into(),
                            Err(err) => return format!("decrypt error: {err}"),
                        };
                        let Ok(msg) = serde_json::from_slice::<ConnectMessage>(&plain) else {
                            log::debug!("BitChord Connect ignoring unreadable frame from {peer_id}");
                            continue;
                        };
                        last_report = Instant::now();
                        if let ConnectMessage::Ping(Ping { at }) = msg {
                            let _ = send_sealed_message(
                                &mut ws_tx,
                                &mut channel,
                                &ConnectMessage::Pong(Pong { at }),
                            ).await;
                            continue;
                        }
                        dispatch_event(&peer_id, msg, &evt_tx, &internal_tx);
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if let Err(err) = ws_tx.send(Message::Pong(payload)).await {
                            return format!("pong failed: {err}");
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        return "closed".into();
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        return format!("socket error: {err}");
                    }
                }
            }
            _ = keepalive.tick() => {
                if last_report.elapsed() >= KEEPALIVE_INTERVAL * 2 {
                    return "phone stopped responding".into();
                }
                let ping = ConnectMessage::Ping(Ping { at: unix_millis() });
                if let Err(err) = send_sealed_message(&mut ws_tx, &mut channel, &ping).await {
                    return format!("keepalive failed: {err}");
                }
            }
        }
    }
}

fn dispatch_event(
    peer_id: &str,
    msg: ConnectMessage,
    evt_tx: &mpsc::UnboundedSender<ConnectEvent>,
    internal_tx: &mpsc::UnboundedSender<InternalMsg>,
) {
    let event = match msg {
        ConnectMessage::State(state) => ConnectEvent::PeerState {
            peer_id: peer_id.to_string(),
            state,
        },
        ConnectMessage::Queue(queue) => ConnectEvent::PeerQueue {
            peer_id: peer_id.to_string(),
            queue,
        },
        ConnectMessage::Load(load) => ConnectEvent::PeerLoad {
            peer_id: peer_id.to_string(),
            load,
        },
        ConnectMessage::Control(control) => ConnectEvent::PeerControl {
            peer_id: peer_id.to_string(),
            control,
        },
        ConnectMessage::Release(release) => ConnectEvent::PeerRelease {
            peer_id: peer_id.to_string(),
            release,
        },
        ConnectMessage::DeviceInfo(DeviceInfo { name }) => {
            let _ = internal_tx.send(InternalMsg::PeerRenamed {
                peer_id: peer_id.to_string(),
                name: name.clone(),
            });
            ConnectEvent::PeerDeviceInfo {
                peer_id: peer_id.to_string(),
                name,
            }
        }
        ConnectMessage::Favorite(favorite) => ConnectEvent::PeerFavorite {
            peer_id: peer_id.to_string(),
            favorite,
        },
        ConnectMessage::AddonsRequest => ConnectEvent::PeerAddonsRequest {
            peer_id: peer_id.to_string(),
        },
        ConnectMessage::Addons(addons) => ConnectEvent::PeerAddons {
            peer_id: peer_id.to_string(),
            addons,
        },
        ConnectMessage::LyricsRequest(request) => ConnectEvent::PeerLyricsRequest {
            peer_id: peer_id.to_string(),
            request,
        },
        ConnectMessage::LyricsAnswer(answer) => ConnectEvent::PeerLyricsAnswer {
            peer_id: peer_id.to_string(),
            answer,
        },
        ConnectMessage::ConnectError(err) => ConnectEvent::PeerError {
            peer_id: peer_id.to_string(),
            code: err.code,
            message: err.message,
        },
        ConnectMessage::Pong(_)
        | ConnectMessage::Ping(_)
        | ConnectMessage::Hello(_)
        | ConnectMessage::PairOffer(_)
        | ConnectMessage::Ready(_) => return,
    };
    let _ = evt_tx.send(event);
}

async fn send_text_message<S>(ws_tx: &mut S, msg: &ConnectMessage) -> Result<()>
where
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let text = serde_json::to_string(msg)?;
    ws_tx.send(Message::Text(text.into())).await?;
    Ok(())
}

async fn send_sealed_message<S>(
    ws_tx: &mut S,
    channel: &mut Channel,
    msg: &ConnectMessage,
) -> Result<()>
where
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let plain = serde_json::to_vec(msg)?;
    let frame = channel.seal(&plain)?;
    ws_tx.send(Message::Binary(frame.into())).await?;
    Ok(())
}

async fn recv_text_message<R>(ws_rx: &mut R, timeout: Duration) -> Result<ConnectMessage>
where
    R: futures::Stream<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let frame = tokio::time::timeout_at(deadline, ws_rx.next())
            .await
            .context("timed out waiting for handshake frame")?
            .context("connection closed during handshake")?
            .context("websocket error during handshake")?;
        match frame {
            Message::Text(text) => {
                return serde_json::from_str::<ConnectMessage>(&text)
                    .context("invalid handshake JSON");
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => bail!("peer closed connection during handshake"),
            other => bail!("unexpected frame during handshake: {other:?}"),
        }
    }
}

async fn recv_ready_or_error<R>(
    ws_rx: &mut R,
    channel: &mut Channel,
    timeout: Duration,
) -> Result<Ready>
where
    R: futures::Stream<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let frame = tokio::time::timeout_at(deadline, ws_rx.next())
            .await
            .context("timed out waiting for ready")?
            .context("connection closed waiting for ready")?
            .context("websocket error waiting for ready")?;
        match frame {
            Message::Binary(bytes) => {
                let plain = channel
                    .open(&bytes)?
                    .context("failed to decrypt peer ready frame")?;
                let msg = serde_json::from_slice::<ConnectMessage>(&plain)
                    .context("invalid ready JSON")?;
                match msg {
                    ConnectMessage::Ready(ready) => return Ok(ready),
                    ConnectMessage::ConnectError(err) => {
                        bail!(
                            "peer error: {} {}",
                            err.code,
                            err.message.unwrap_or_default()
                        );
                    }
                    other => bail!("expected ready, got {other:?}"),
                }
            }
            Message::Text(text) => {
                let msg = serde_json::from_str::<ConnectMessage>(&text)
                    .context("invalid text frame waiting for ready")?;
                if let ConnectMessage::ConnectError(err) = msg {
                    bail!(
                        "peer rejected connection ({}){}",
                        err.code,
                        err.message.map(|m| format!(": {m}")).unwrap_or_default()
                    );
                }
                bail!("unexpected plaintext frame waiting for ready: {msg:?}");
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => bail!("peer closed connection waiting for ready"),
            other => bail!("unexpected frame waiting for ready: {other:?}"),
        }
    }
}

fn format_ws_url(host: &str, port: u16) -> String {
    let host = host.trim();
    if host.contains(':') && !host.starts_with('[') {
        format!("ws://[{host}]:{port}{}", protocol::PATH)
    } else {
        format!("ws://{host}:{port}{}", protocol::PATH)
    }
}

fn format_endpoint(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_manager() -> (
        ManagerState,
        mpsc::UnboundedReceiver<ConnectMessage>,
        mpsc::UnboundedReceiver<ConnectMessage>,
    ) {
        let dir = std::env::temp_dir().join(format!(
            "bitchord-client-test-{}-{}",
            std::process::id(),
            unix_millis()
        ));
        let store = ConnectStore::load_from(dir.join("connect.json")).expect("temp store");
        let (evt_tx, _evt_rx) = mpsc::unbounded_channel();
        let (internal_tx, _internal_rx) = mpsc::unbounded_channel();
        let (knock_tx, _knock_rx) = mpsc::unbounded_channel();
        let (tx_a, rx_a) = mpsc::unbounded_channel();
        let (tx_b, rx_b) = mpsc::unbounded_channel();
        let abort_a = tokio::spawn(async {}).abort_handle();
        let abort_b = tokio::spawn(async {}).abort_handle();

        let mut sessions = HashMap::new();
        sessions.insert(
            "peer-a".to_string(),
            ActiveSession {
                session_id: 1,
                host: "127.0.0.1".to_string(),
                port: 47231,
                out_tx: tx_a,
                abort: abort_a,
            },
        );
        sessions.insert(
            "peer-b".to_string(),
            ActiveSession {
                session_id: 2,
                host: "127.0.0.2".to_string(),
                port: 47231,
                out_tx: tx_b,
                abort: abort_b,
            },
        );

        let manager = ManagerState {
            store,
            evt_tx,
            internal_tx,
            knock_tx,
            knock_server: None,
            sessions,
            in_flight: HashSet::new(),
            backoff: HashMap::new(),
            next_session_id: 2,
        };
        (manager, rx_a, rx_b)
    }

    #[tokio::test]
    async fn send_error_targets_only_requested_peer() {
        let (mut manager, mut rx_a, mut rx_b) = test_manager();
        let keep_going = manager
            .handle_command(ConnectCommand::SendError {
                peer_id: "peer-a".into(),
                error: ConnectError {
                    code: "unplayable".into(),
                    message: Some("Sign in to Subsonic / Navidrome".into()),
                },
            })
            .await;
        assert!(keep_going);
        assert_eq!(
            rx_a.try_recv().expect("peer-a error"),
            ConnectMessage::ConnectError(ConnectError {
                code: "unplayable".into(),
                message: Some("Sign in to Subsonic / Navidrome".into()),
            })
        );
        assert!(rx_b.try_recv().is_err());

        // Missing peer is ignored without disturbing existing sessions.
        let keep_going = manager
            .handle_command(ConnectCommand::SendError {
                peer_id: "missing".into(),
                error: ConnectError {
                    code: "unplayable".into(),
                    message: None,
                },
            })
            .await;
        assert!(keep_going);
        assert!(rx_a.try_recv().is_err());
        assert!(rx_b.try_recv().is_err());
    }

    #[tokio::test]
    async fn send_load_control_and_release_target_only_requested_peer() {
        let (mut manager, mut rx_a, mut rx_b) = test_manager();
        let load = Load {
            tracks: Vec::new(),
            index: 0,
            position_ms: 1234,
            playing: true,
            repeat: "off".into(),
            shuffle: false,
            scrobble: None,
        };
        let control = Control::action("pause");
        let release = Release { stop: true };

        assert!(
            manager
                .handle_command(ConnectCommand::SendLoad {
                    peer_id: "peer-a".into(),
                    load: load.clone(),
                })
                .await
        );
        assert_eq!(
            rx_a.try_recv().expect("peer-a load"),
            ConnectMessage::Load(load.clone())
        );
        assert!(rx_b.try_recv().is_err());

        assert!(
            manager
                .handle_command(ConnectCommand::SendControl {
                    peer_id: "peer-b".into(),
                    control: control.clone(),
                })
                .await
        );
        assert!(rx_a.try_recv().is_err());
        assert_eq!(
            rx_b.try_recv().expect("peer-b control"),
            ConnectMessage::Control(control.clone())
        );

        assert!(
            manager
                .handle_command(ConnectCommand::SendRelease {
                    peer_id: "peer-a".into(),
                    release: release.clone(),
                })
                .await
        );
        assert_eq!(
            rx_a.try_recv().expect("peer-a release"),
            ConnectMessage::Release(release.clone())
        );
        assert!(rx_b.try_recv().is_err());

        // Missing peer is ignored without disturbing connected sessions.
        assert!(
            manager
                .handle_command(ConnectCommand::SendLoad {
                    peer_id: "missing".into(),
                    load,
                })
                .await
        );
        assert!(
            manager
                .handle_command(ConnectCommand::SendControl {
                    peer_id: "missing".into(),
                    control,
                })
                .await
        );
        assert!(
            manager
                .handle_command(ConnectCommand::SendRelease {
                    peer_id: "missing".into(),
                    release,
                })
                .await
        );
        assert!(rx_a.try_recv().is_err());
        assert!(rx_b.try_recv().is_err());
    }

    #[test]
    fn dispatch_event_preserves_peer_error_code_and_peer_id() {
        let (evt_tx, mut evt_rx) = mpsc::unbounded_channel();
        let (internal_tx, _internal_rx) = mpsc::unbounded_channel();
        dispatch_event(
            "phone-1",
            ConnectMessage::ConnectError(ConnectError {
                code: "unplayable".into(),
                message: Some("Cannot play Apple Music track".into()),
            }),
            &evt_tx,
            &internal_tx,
        );
        match evt_rx.try_recv().expect("peer error event") {
            ConnectEvent::PeerError {
                peer_id,
                code,
                message,
            } => {
                assert_eq!(peer_id, "phone-1");
                assert_eq!(code, "unplayable");
                assert_eq!(message.as_deref(), Some("Cannot play Apple Music track"));
            }
            other => panic!("expected PeerError, got {other:?}"),
        }
    }
}

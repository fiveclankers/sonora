use std::collections::HashMap;
use std::time::{Duration, Instant};

use bitchord_connect::{
    ConnectEvent, ConnectHandle, ConnectStore, ConnectTrack, Control as WireControl, Load,
    PairedPhone, PairingQr, QUEUE_AHEAD, QUEUE_BEHIND, Queue as WireQueue, Release,
    State as WireState, is_portable_id, navidrome_track_id, parse_navidrome_id,
};
mod phone;
use crate::queue::Reach;
use gpui::{App, Context, Entity, Task};
use music::connect::QueuedTrack;
use music::connect::Repeat;
use music::{MusicApi, Track, TrackId};
pub(crate) use phone::PhonePlayback;

use crate::{Io, Outcome, Playback, PlaybackState, Queue, Session, SessionState, Shelf, Toasts};

/// Interval between outbound playback position updates while playing and a phone is connected.
const TICK: Duration = Duration::from_millis(500);
/// Provider slug for Navidrome / Subsonic accounts.
const SUBSONIC_SLUG: &str = "subsonic";
/// Provider slug for YouTube Music accounts.
const YOUTUBE_SLUG: &str = "youtube";

/// Live state for a currently connected BitChord phone.
#[derive(Debug, Clone)]
pub struct ConnectedPhone {
    pub id: String,
    pub name: String,
    pub platform: String,
    pub form: String,
    pub host: String,
    pub port: u16,
    pub state: Option<WireState>,
    pub state_at: Option<Instant>,
    pub queue: Option<WireQueue>,
}

impl ConnectedPhone {
    /// Estimates the phone's live playhead in milliseconds, extrapolating forward from the last
    /// `PeerState` timestamp while actively playing and not buffering.
    pub fn estimated_position_ms(&self) -> u64 {
        self.estimated_position_ms_at(Instant::now())
    }

    fn estimated_position_ms_at(&self, now: Instant) -> u64 {
        let Some(state) = &self.state else {
            return 0;
        };
        let base = state.position_ms.max(0) as u64;
        if state.playing && !state.buffering {
            let Some(state_at) = self.state_at else {
                return base;
            };
            let elapsed_ms = now.saturating_duration_since(state_at).as_millis() as f64;
            let rate = state.rate.max(0.1) as f64;
            let extrapolated = base.saturating_add((elapsed_ms * rate) as u64);
            if state.duration_ms > 0 {
                extrapolated.min(state.duration_ms as u64)
            } else {
                extrapolated
            }
        } else {
            base
        }
    }
}

type PortableQueue = (Vec<ConnectTrack>, i32, Vec<(String, String)>);

struct PendingLoad {
    target_slug: &'static str,
    target_name: &'static str,
    peer_id: Option<String>,
    load: Load,
    fallbacks: HashMap<String, String>,
}

struct ActiveLoad {
    peer_id: Option<String>,
    _task: Task<()>,
    abort: tokio::task::AbortHandle,
}

impl Drop for ActiveLoad {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

/// Manages pairing, remote control, and bidirectional playback handoff with BitChord phones.
pub struct BitChordConnect {
    handle: Option<ConnectHandle>,
    session: Entity<Session>,
    playback: Entity<Playback>,
    queue: Entity<Queue>,
    io: Io,
    connected_peers: Vec<ConnectedPhone>,
    paired_phones: Vec<PairedPhone>,
    active_qr: Option<PairingQr>,
    pairing_code: Option<(String, String, String)>,
    remote_peer: Option<String>,
    /// Recover a paused speaker after a brief network loss.
    disconnected_speaker: Option<String>,
    last_error: Option<String>,
    panel_open: bool,
    /// `(queue_uid, wire_id)` entries matching the last `Queue` sent to phones.
    last_queue_uids: Vec<(String, String)>,
    /// `navidrome:<songId> -> fallback_youtube_id` entries from the active incoming `Load`.
    fallback_youtube_ids: HashMap<String, String>,
    /// Queue revision and provider slug of the last published `Queue`.
    last_queue_sig: Option<(u64, Option<&'static str>)>,
    /// Load waiting for a provider switch to finish settling.
    pending_load: Option<PendingLoad>,
    /// Active async task resolving tracks for an incoming handoff.
    load_task: Option<ActiveLoad>,
    load_generation: u64,
    /// Periodic position publisher active while playing with at least one connected phone.
    ticker: Option<Task<()>>,
    _events: Option<Task<()>>,
}

impl Drop for BitChordConnect {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.shutdown();
        }
    }
}

impl BitChordConnect {
    pub fn new(
        session: Entity<Session>,
        playback: Entity<Playback>,
        queue: Entity<Queue>,
        io: Io,
        cx: &mut Context<Self>,
    ) -> Self {
        let transport =
            ConnectStore::load().map(|store| ConnectHandle::spawn_on(&io.handle(), store));
        Self::with_transport(session, playback, queue, io, transport, cx)
    }

    fn with_transport(
        session: Entity<Session>,
        playback: Entity<Playback>,
        queue: Entity<Queue>,
        io: Io,
        transport: anyhow::Result<(
            ConnectHandle,
            tokio::sync::mpsc::UnboundedReceiver<ConnectEvent>,
        )>,
        cx: &mut Context<Self>,
    ) -> Self {
        let (handle, events, last_error) = match transport {
            Ok((handle, mut rx)) => {
                let task = cx.spawn(async move |this, cx| {
                    while let Some(event) = rx.recv().await {
                        if this
                            .update(cx, |this, cx| this.handle_event(event, cx))
                            .is_err()
                        {
                            break;
                        }
                    }
                });
                (Some(handle), Some(task), None)
            }
            Err(error) => {
                let message = format!("{error:#}");
                log::warn!("bitchord: cannot open pairing store: {message}");
                (None, None, Some(message))
            }
        };

        cx.observe(&playback, |this, _, cx| {
            this.sync_ticker(cx);
            if this.any_connected() && this.remote_peer.is_none() {
                this.publish_state(cx);
            }
        })
        .detach();

        cx.observe(&queue, |this, _, cx| {
            if this.any_connected() && this.remote_peer.is_none() {
                this.publish_queue(false, cx);
                this.publish_state(cx);
            }
        })
        .detach();

        cx.observe(&session, |this, _, cx| {
            this.settle_pending_load(cx);
            if this.any_connected() && this.remote_peer.is_none() {
                this.publish_queue(true, cx);
                this.publish_state(cx);
            }
        })
        .detach();

        Self {
            handle,
            session,
            playback,
            queue,
            io,
            connected_peers: Vec::new(),
            paired_phones: Vec::new(),
            active_qr: None,
            pairing_code: None,
            remote_peer: None,
            disconnected_speaker: None,
            last_error,
            panel_open: false,
            last_queue_uids: Vec::new(),
            fallback_youtube_ids: HashMap::new(),
            last_queue_sig: None,
            pending_load: None,
            load_task: None,
            load_generation: 0,
            ticker: None,
            _events: events,
        }
    }

    pub fn connected_peers(&self) -> &[ConnectedPhone] {
        &self.connected_peers
    }

    pub fn paired_phones(&self) -> &[PairedPhone] {
        &self.paired_phones
    }

    pub fn active_qr(&self) -> Option<&PairingQr> {
        self.active_qr.as_ref()
    }

    /// `(peer_id, peer_name, code)` for the active pairing verification prompt.
    pub fn pairing_code(&self) -> Option<&(String, String, String)> {
        self.pairing_code.as_ref()
    }

    pub(crate) fn phone_playback(&self, cx: &App) -> Option<PhonePlayback> {
        let id = self.remote_peer.as_deref()?;
        let phone = self.connected_peers.iter().find(|p| p.id == id)?;
        PhonePlayback::new(
            phone,
            self.handle.clone()?,
            self.session.read(cx).provider_slug(),
        )
    }

    pub fn remote_peer(&self) -> Option<&str> {
        self.remote_peer.as_deref()
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    pub fn panel_shown(&self) -> bool {
        self.panel_open
    }

    pub fn any_connected(&self) -> bool {
        !self.connected_peers.is_empty()
    }

    pub fn is_connected(&self, peer_id: &str) -> bool {
        self.connected_peers.iter().any(|peer| peer.id == peer_id)
    }

    pub fn show_panel(&mut self, open: bool, cx: &mut Context<Self>) {
        if self.panel_open == open {
            return;
        }
        self.panel_open = open;
        if !open && self.active_qr.is_some() {
            self.stop_qr_pairing(cx);
        }
        cx.notify();
    }

    pub fn clear_error(&mut self, cx: &mut Context<Self>) {
        if self.last_error.take().is_some() {
            cx.notify();
        }
    }

    pub fn start_qr_pairing(&mut self, cx: &mut Context<Self>) {
        let Some(handle) = &self.handle else {
            return;
        };
        self.last_error = None;
        self.pairing_code = None;
        handle.start_qr_pairing();
        cx.notify();
    }

    pub fn stop_qr_pairing(&mut self, cx: &mut Context<Self>) {
        if let Some(handle) = &self.handle {
            handle.stop_qr_pairing();
        }
        self.active_qr = None;
        cx.notify();
    }

    pub fn dial_manual(&mut self, addr: String, cx: &mut Context<Self>) {
        let trimmed = addr.trim();
        if trimmed.is_empty() {
            return;
        }
        let Some(handle) = &self.handle else {
            return;
        };
        self.last_error = None;
        handle.dial_manual(trimmed);
        cx.notify();
    }

    pub fn unpair(&mut self, peer_id: String, cx: &mut Context<Self>) {
        if let Some(handle) = &self.handle {
            handle.unpair(peer_id.clone());
        }
        if self
            .pairing_code
            .as_ref()
            .is_some_and(|(id, _, _)| id == &peer_id)
        {
            self.pairing_code = None;
        }
        if self.remote_peer.as_deref() == Some(peer_id.as_str()) {
            self.remote_peer = None;
        }
        if self.disconnected_speaker.as_ref() == Some(&peer_id) {
            self.disconnected_speaker = None;
        }
        self.cancel_loads_for_peer(&peer_id);
        self.connected_peers.retain(|peer| peer.id != peer_id);
        self.sync_ticker(cx);
        cx.notify();
    }

    /// Exports the current portable queue and hands playback off to `peer_id`.
    pub fn transfer_to_phone(&mut self, peer_id: String, cx: &mut Context<Self>) {
        let Some(handle) = self.handle.clone() else {
            return;
        };
        if !self.is_connected(&peer_id) {
            Toasts::show(Outcome::Failed, "toast-bitchord-not-connected", cx);
            return;
        }
        let previous = self.remote_peer.clone();
        let load = if let Some(id) = &previous {
            self.resume_load(id)
        } else {
            self.build_portable_queue(cx).map(|(tracks, index, _)| {
                let playback = self.playback.read(cx);
                Load {
                    tracks,
                    index,
                    position_ms: playback.live_position().as_millis() as i64,
                    playing: is_playing_or_starting(playback),
                    repeat: repeat_to_wire(playback.repeat(cx)).to_owned(),
                    shuffle: self.queue.read(cx).shuffle(),
                }
            })
        };
        let Some(load) = load else {
            Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
            return;
        };
        if let Some(old) = previous {
            if old == peer_id {
                return;
            }
            handle.send_release(old, Release { stop: true });
        } else {
            self.playback
                .update(cx, |p, cx| p.locally(cx, |p, cx| p.pause(cx)));
        }
        // Steer immediately, even before Android's controller has woken up.
        if let Some(peer) = self.connected_peers.iter_mut().find(|p| p.id == peer_id) {
            let track = load.tracks.get(load.index as usize).cloned();
            peer.state = Some(WireState {
                active: true,
                playing: load.playing,
                buffering: true,
                duration_ms: track
                    .as_ref()
                    .and_then(|t| t.duration_ms)
                    .unwrap_or_default(),
                volume: peer.state.as_ref().map_or(1., |s| s.volume),
                track,
                position_ms: load.position_ms,
                repeat: load.repeat.clone(),
                shuffle: load.shuffle,
                ..WireState::default()
            });
            peer.state_at = Some(Instant::now());
            peer.queue = Some(WireQueue {
                tracks: load.tracks.clone(),
                index: load.index,
                edit: false,
            });
        }
        handle.send_load(&peer_id, load);
        self.remote_peer = Some(peer_id);
        self.disconnected_speaker = None;
        self.sync_ticker(cx);
        cx.notify();
    }

    fn resume_load(&self, peer_id: &str) -> Option<Load> {
        let peer = self
            .connected_peers
            .iter()
            .find(|peer| peer.id == peer_id)?;
        let state = peer.state.as_ref().filter(|s| s.active)?;
        let track = state.track.clone().filter(|t| is_portable_id(&t.id))?;
        Some(build_resume_load(
            track,
            peer.queue.clone(),
            peer.estimated_position_ms() as i64,
            state,
        ))
    }

    /// Keep the phone playing until the provider has accepted the current song.
    pub fn take_back(&mut self, cx: &mut Context<Self>) {
        let Some(peer_id) = self.remote_peer.clone() else {
            return;
        };
        let Some(load) = self.resume_load(&peer_id) else {
            Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
            return;
        };
        self.handle_load(load, Some(peer_id), cx);
    }

    /// Sends a remote transport or setting control to the phone while `remote_peer` is active.
    pub fn send_remote_control(&mut self, control: WireControl, cx: &mut Context<Self>) {
        let _ = cx;
        let Some(peer_id) = self.remote_peer.as_deref() else {
            return;
        };
        if let Some(handle) = &self.handle {
            handle.send_control(peer_id, control);
        }
    }

    fn handle_event(&mut self, event: ConnectEvent, cx: &mut Context<Self>) {
        match event {
            ConnectEvent::Discovered(_) => {}
            ConnectEvent::PairedPhonesChanged(phones) => {
                self.paired_phones = phones;
                cx.notify();
            }
            ConnectEvent::QrReady(qr) => {
                self.active_qr = Some(qr);
                self.last_error = None;
                cx.notify();
            }
            ConnectEvent::PairingCode {
                peer_id,
                peer_name,
                code,
            } => {
                self.pairing_code = Some((peer_id, peer_name, code));
                self.active_qr = None;
                self.panel_open = true;
                cx.notify();
            }
            ConnectEvent::Connected {
                peer_id,
                peer_name,
                platform,
                form,
                host,
                port,
            } => {
                if self
                    .pairing_code
                    .as_ref()
                    .is_some_and(|(id, _, _)| id == &peer_id)
                {
                    self.pairing_code = None;
                }
                self.last_error = None;
                if let Some(existing) = self
                    .connected_peers
                    .iter_mut()
                    .find(|peer| peer.id == peer_id)
                {
                    existing.name = peer_name;
                    existing.platform = platform;
                    existing.form = form;
                    existing.host = host;
                    existing.port = port;
                } else {
                    self.connected_peers.push(ConnectedPhone {
                        id: peer_id.clone(),
                        name: peer_name,
                        platform,
                        form,
                        host,
                        port,
                        state: None,
                        state_at: None,
                        queue: None,
                    });
                }
                if let Some(handle) = &self.handle {
                    handle.send_control(&peer_id, WireControl::action("sync"));
                }
                self.sync_ticker(cx);
                if self.remote_peer.is_none() {
                    self.publish_queue(true, cx);
                    self.publish_state(cx);
                }
                cx.notify();
            }
            ConnectEvent::Disconnected { peer_id, reason } => {
                log::debug!("bitchord: peer {peer_id} disconnected: {reason}");
                self.cancel_loads_for_peer(&peer_id);
                self.connected_peers.retain(|peer| peer.id != peer_id);
                if self
                    .pairing_code
                    .as_ref()
                    .is_some_and(|(id, _, _)| id == &peer_id)
                {
                    self.pairing_code = None;
                }
                if self.remote_peer.as_deref() == Some(peer_id.as_str()) {
                    self.disconnected_speaker = self.remote_peer.take();
                }
                self.sync_ticker(cx);
                cx.notify();
            }
            ConnectEvent::PeerState { peer_id, state } => {
                if let Some(peer) = self
                    .connected_peers
                    .iter_mut()
                    .find(|peer| peer.id == peer_id)
                {
                    let selected = self.remote_peer.as_ref() == Some(&peer_id);
                    let reconnect = self.disconnected_speaker.as_ref() == Some(&peer_id);
                    let playback = self.playback.read(cx);
                    let busy = self.remote_peer.is_some()
                        || is_playing_or_starting(playback)
                        || playback.steered(cx).is_some()
                        || self.load_task.is_some()
                        || self.pending_load.is_some();
                    let follow = phone::follows(&state, selected || (reconnect && !busy), busy);
                    if reconnect {
                        self.disconnected_speaker = None;
                    }
                    if follow {
                        self.remote_peer = Some(peer_id);
                    } else if selected {
                        self.remote_peer = None;
                    }
                    peer.state = Some(state);
                    peer.state_at = Some(Instant::now());
                    self.sync_ticker(cx);
                    cx.notify();
                }
            }
            ConnectEvent::PeerQueue { peer_id, queue } => {
                if queue.edit {
                    if self.remote_peer.is_none() && self.is_connected(&peer_id) {
                        self.apply_edit(queue, cx);
                    }
                    return;
                }
                if let Some(peer) = self
                    .connected_peers
                    .iter_mut()
                    .find(|peer| peer.id == peer_id)
                {
                    peer.queue = Some(queue);
                    cx.notify();
                }
            }
            ConnectEvent::PeerDeviceInfo { peer_id, name } => {
                if let Some(peer) = self
                    .connected_peers
                    .iter_mut()
                    .find(|peer| peer.id == peer_id)
                {
                    peer.name = name;
                    cx.notify();
                }
            }
            ConnectEvent::PeerControl {
                peer_id: _,
                control,
            } => {
                if self.remote_peer.is_none() {
                    self.handle_control(control, cx);
                }
            }
            ConnectEvent::PeerLoad { peer_id, load } => {
                // Android has already stopped its local output for this handoff.
                self.remote_peer = None;
                self.disconnected_speaker = None;
                self.handle_load(load, Some(peer_id), cx);
                cx.notify();
            }
            ConnectEvent::PeerRelease { peer_id, release } => {
                self.cancel_loads_for_peer(&peer_id);
                if self.remote_peer.as_deref() == Some(peer_id.as_str()) {
                    self.remote_peer = None;
                }
                if release.stop {
                    self.playback.update(cx, |playback, cx| playback.pause(cx));
                }
                self.sync_ticker(cx);
                self.publish_state(cx);
                cx.notify();
            }
            ConnectEvent::PeerFavorite { .. }
            | ConnectEvent::PeerAddonsRequest { .. }
            | ConnectEvent::PeerAddons { .. }
            | ConnectEvent::PeerLyricsRequest { .. }
            | ConnectEvent::PeerLyricsAnswer { .. } => {}
            ConnectEvent::Error(message) => {
                log::warn!("bitchord: {message}");
                if message.starts_with("Connect handshake ") {
                    self.pairing_code = None;
                }
                self.last_error = Some(message);
                cx.notify();
            }
        }
    }

    /// Apply explicit controller edits only to the matching current song.
    /// A phone's periodic queue reports never overwrite local playback.
    fn apply_edit(&mut self, queue: WireQueue, cx: &mut Context<Self>) {
        let Some((_, index, uids)) = self.build_portable_queue(cx) else {
            return;
        };
        let Some(current) = queue.tracks.get(queue.index as usize) else {
            return;
        };
        if !wire_id_matches(
            &uids[index as usize].1,
            &current.id,
            &self.fallback_youtube_ids,
        ) {
            self.publish_queue(true, cx);
            return;
        }
        let Some(slug) = self.session.read(cx).provider_slug() else {
            return;
        };
        let Some((tracks, at)) = portable_window(&queue.tracks, queue.index as usize, slug) else {
            return;
        };
        let (past, current, next) = remote_rows(tracks, at);
        self.queue.update(cx, |local, cx| {
            local.replace_remote(
                past,
                current,
                next,
                Reach::Reported {
                    past: index as usize,
                    upcoming: uids.len() - index as usize - 1,
                },
                cx,
            )
        });
    }

    fn handle_control(&mut self, control: WireControl, cx: &mut Context<Self>) {
        let mut republish_queue = false;
        match control.action.as_str() {
            "play" => {
                self.remote_peer = None;
                self.playback.update(cx, |playback, cx| playback.resume(cx));
            }
            "pause" => {
                self.playback.update(cx, |playback, cx| playback.pause(cx));
            }
            "toggle" => {
                self.remote_peer = None;
                self.playback
                    .update(cx, |playback, cx| playback.toggle_play(cx));
            }
            "seek" => {
                if let Some(ms) = control.position_ms {
                    let target = Duration::from_millis(ms.max(0) as u64);
                    self.playback
                        .update(cx, |playback, cx| playback.seek(target, cx));
                }
            }
            "next" => {
                self.remote_peer = None;
                self.playback.update(cx, |playback, cx| playback.next(cx));
                republish_queue = true;
            }
            "previous" => {
                self.remote_peer = None;
                self.playback
                    .update(cx, |playback, cx| playback.previous(cx));
                republish_queue = true;
            }
            "jump" => {
                let uid = resolve_jump_uid(
                    &self.last_queue_uids,
                    control.id.as_deref(),
                    control.index,
                    &self.fallback_youtube_ids,
                );
                if let Some(uid) = uid {
                    self.remote_peer = None;
                    self.playback
                        .update(cx, |playback, cx| playback.play_queue(&uid, cx));
                    republish_queue = true;
                }
            }
            "volume" => {
                if let Some(volume) = control.volume {
                    self.playback
                        .update(cx, |playback, cx| playback.set_volume(volume, cx));
                }
            }
            "repeat" => {
                if let Some(repeat) = control.repeat.as_deref() {
                    self.playback.update(cx, |playback, cx| {
                        playback.set_repeat(repeat_from_wire(repeat), cx)
                    });
                    republish_queue = true;
                }
            }
            "shuffle" => {
                if let Some(shuffle) = control.shuffle {
                    self.playback
                        .update(cx, |playback, cx| playback.set_shuffle(shuffle, cx));
                    republish_queue = true;
                }
            }
            "stop" => {
                self.playback.update(cx, |playback, cx| {
                    playback.pause(cx);
                    playback.seek(Duration::ZERO, cx);
                });
            }
            "sync" => {
                republish_queue = true;
            }
            other => {
                log::debug!("bitchord: ignoring unknown control action '{other}'");
                return;
            }
        }
        self.sync_ticker(cx);
        if republish_queue {
            self.publish_queue(true, cx);
        }
        self.publish_state(cx);
    }

    fn cancel_loads_for_peer(&mut self, peer_id: &str) {
        if self
            .pending_load
            .as_ref()
            .is_some_and(|pending| pending.peer_id.as_deref() == Some(peer_id))
        {
            self.pending_load = None;
            self.load_generation = self.load_generation.wrapping_add(1);
        }
        if self
            .load_task
            .as_ref()
            .is_some_and(|active| active.peer_id.as_deref() == Some(peer_id))
        {
            self.load_generation = self.load_generation.wrapping_add(1);
            self.load_task = None;
        }
    }

    fn report_load_error(&self, peer_id: Option<&str>, message: impl Into<String>) {
        if let (Some(handle), Some(peer_id)) = (&self.handle, peer_id) {
            handle.send_error(peer_id, "unplayable", Some(message.into()));
        }
    }

    fn handle_load(&mut self, load: Load, peer_id: Option<String>, cx: &mut Context<Self>) {
        let fallbacks = collect_fallback_ids(&load);
        self.start_load_with_fallbacks(load, peer_id, fallbacks, cx);
    }

    fn start_load_with_fallbacks(
        &mut self,
        load: Load,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        cx: &mut Context<Self>,
    ) {
        if load.tracks.get(load.index as usize).is_none() {
            self.report_load_error(peer_id.as_deref(), "That queue has no tracks to play");
            return;
        }
        let raw_idx = load.index.clamp(0, (load.tracks.len() - 1) as i32) as usize;
        let Some(target_slug) = target_provider_slug(&load.tracks[raw_idx].id) else {
            Toasts::show(Outcome::Warning, "toast-bitchord-unsupported-track", cx);
            self.report_load_error(peer_id.as_deref(), "That track cannot be played on Sonora");
            return;
        };

        let session = self.session.read(cx);
        if settled_on(session, target_slug) && session.client().is_some() {
            self.pending_load = None;
            self.resolve_and_play_load(target_slug, load, peer_id, fallbacks, cx);
            return;
        }

        let Some((name, stored)) = session.account(target_slug) else {
            if target_slug == SUBSONIC_SLUG
                && self.try_youtube_fallback(&load, raw_idx, peer_id.clone(), &fallbacks, cx)
            {
                return;
            }
            let label = provider_label(target_slug);
            Toasts::about(
                Outcome::Warning,
                "toast-bitchord-provider-unavailable",
                label,
                cx,
            );
            self.report_load_error(
                peer_id.as_deref(),
                format!("{label} is not available in this build"),
            );
            return;
        };
        if !stored {
            if target_slug == SUBSONIC_SLUG
                && self.try_youtube_fallback(&load, raw_idx, peer_id.clone(), &fallbacks, cx)
            {
                return;
            }
            Toasts::about(
                Outcome::Warning,
                "toast-bitchord-sign-in-provider",
                name,
                cx,
            );
            self.report_load_error(
                peer_id.as_deref(),
                format!("Sign in to {name} to play this track on Sonora"),
            );
            return;
        }
        if session.is_pending() {
            Toasts::show(Outcome::Warning, "toast-bitchord-provider-busy", cx);
            self.report_load_error(
                peer_id.as_deref(),
                "Another sign-in is in progress on Sonora",
            );
            return;
        }

        self.pending_load = Some(PendingLoad {
            target_slug,
            target_name: name,
            peer_id,
            load,
            fallbacks,
        });
        self.session
            .update(cx, |session, cx| session.switch(target_slug, cx));
    }

    fn try_youtube_fallback(
        &mut self,
        load: &Load,
        raw_idx: usize,
        peer_id: Option<String>,
        fallbacks: &HashMap<String, String>,
        cx: &mut Context<Self>,
    ) -> bool {
        let Some(fallback) = build_fallback_load(load, raw_idx) else {
            return false;
        };
        if !can_use_provider(self.session.read(cx), YOUTUBE_SLUG) {
            return false;
        }
        log::info!(
            "bitchord: falling back from {} to YouTube {}",
            load.tracks[raw_idx].id,
            fallback.tracks[raw_idx].id
        );
        self.start_load_with_fallbacks(fallback, peer_id, fallbacks.clone(), cx);
        true
    }

    fn settle_pending_load(&mut self, cx: &mut Context<Self>) {
        let session = self.session.read(cx);
        if session.is_pending() {
            return;
        }
        let Some(pending) = self.pending_load.take() else {
            return;
        };
        if settled_on(session, pending.target_slug) && session.client().is_some() {
            self.resolve_and_play_load(
                pending.target_slug,
                pending.load,
                pending.peer_id,
                pending.fallbacks,
                cx,
            );
        } else {
            let raw_idx = pending
                .load
                .index
                .clamp(0, pending.load.tracks.len().saturating_sub(1) as i32)
                as usize;
            if pending.target_slug == SUBSONIC_SLUG
                && self.try_youtube_fallback(
                    &pending.load,
                    raw_idx,
                    pending.peer_id.clone(),
                    &pending.fallbacks,
                    cx,
                )
            {
                return;
            }
            Toasts::about(
                Outcome::Failed,
                "toast-bitchord-switch-failed",
                pending.target_name,
                cx,
            );
            self.report_load_error(
                pending.peer_id.as_deref(),
                format!("Could not switch Sonora to {}", pending.target_name),
            );
        }
    }

    fn resolve_and_play_load(
        &mut self,
        target_slug: &'static str,
        load: Load,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        cx: &mut Context<Self>,
    ) {
        let raw_idx = load
            .index
            .clamp(0, load.tracks.len().saturating_sub(1) as i32) as usize;
        let Some(client) = self.session.read(cx).client() else {
            if target_slug == SUBSONIC_SLUG
                && self.try_youtube_fallback(&load, raw_idx, peer_id.clone(), &fallbacks, cx)
            {
                return;
            }
            let label = provider_label(target_slug);
            Toasts::about(Outcome::Failed, "toast-bitchord-switch-failed", label, cx);
            self.report_load_error(
                peer_id.as_deref(),
                format!("Could not switch Sonora to {label}"),
            );
            return;
        };

        let Some((tracks, start_index)) = portable_window(&load.tracks, raw_idx, target_slug)
        else {
            Toasts::show(Outcome::Warning, "toast-bitchord-unsupported-track", cx);
            self.report_load_error(peer_id.as_deref(), "That track cannot be played on Sonora");
            return;
        };

        self.load_generation = self.load_generation.wrapping_add(1);
        let generation = self.load_generation;
        let position = Duration::from_millis(load.position_ms.max(0) as u64);
        let playing = load.playing;
        let repeat = repeat_from_wire(&load.repeat);
        let shuffle = load.shuffle;
        let task_peer = peer_id.clone();

        let handle = self
            .io
            .spawn(resolve_handoff_tracks(client, tracks, start_index));
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            let resolved = handle.await;
            let result = match resolved {
                Ok(res) => res,
                Err(error) => {
                    log::warn!("bitchord: handoff resolution task failed: {error}");
                    this.update(cx, |this, cx| {
                        if this.load_generation == generation {
                            this.load_task = None;
                            Toasts::show(Outcome::Failed, "toast-bitchord-load-failed", cx);
                            this.report_load_error(
                                peer_id.as_deref(),
                                format!("Could not load that track on Sonora: {error}"),
                            );
                        }
                    })
                    .ok();
                    return;
                }
            };

            this.update(cx, |this, cx| {
                if this.load_generation != generation {
                    return;
                }
                this.load_task = None;
                let Some((tracks, resolved_start)) = result else {
                    if target_slug == SUBSONIC_SLUG
                        && this.try_youtube_fallback(
                            &load,
                            raw_idx,
                            peer_id.clone(),
                            &fallbacks,
                            cx,
                        )
                    {
                        return;
                    }
                    Toasts::show(Outcome::Failed, "toast-bitchord-load-failed", cx);
                    this.report_load_error(
                        peer_id.as_deref(),
                        "Could not resolve that track on Sonora",
                    );
                    return;
                };
                let mut position = position;
                let mut playing = playing;
                if let Some(remote) = &this.remote_peer {
                    if Some(remote) != peer_id.as_ref() {
                        return;
                    }
                    let Some(latest) = this.resume_load(remote) else {
                        return;
                    };
                    if latest.tracks[latest.index as usize].id != load.tracks[raw_idx].id
                        && valid_youtube_fallback(&latest.tracks[latest.index as usize])
                            != Some(load.tracks[raw_idx].id.as_str())
                    {
                        return;
                    }
                    position = Duration::from_millis(latest.position_ms.max(0) as u64);
                    playing = latest.playing;
                    if let Some(handle) = &this.handle {
                        handle.send_release(remote, Release { stop: true });
                    }
                }
                this.remote_peer = None;
                this.fallback_youtube_ids = fallbacks;
                let window = shuffle.then(|| remote_rows(tracks.clone(), resolved_start));
                this.playback.update(cx, |playback, cx| {
                    playback.locally(cx, |playback, cx| {
                        playback.set_repeat(repeat, cx);
                        playback.set_shuffle(shuffle, cx);
                        playback.start_at(tracks, resolved_start, None, position, cx);
                        if !playing {
                            playback.pause(cx);
                        }
                    })
                });
                if let Some((past, current, next)) = window {
                    this.queue.update(cx, |q, cx| {
                        q.replace_remote(past, current, next, Reach::Handed, cx)
                    });
                }
                this.sync_ticker(cx);
                this.publish_queue(true, cx);
                this.publish_state(cx);
                cx.notify();
            })
            .ok();
        });
        self.load_task = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
    }

    fn sync_ticker(&mut self, cx: &mut Context<Self>) {
        let should_tick = self.any_connected()
            && self.remote_peer.is_none()
            && matches!(self.playback.read(cx).state(), PlaybackState::Playing);
        if should_tick {
            if self.ticker.is_some() {
                return;
            }
            self.ticker = Some(cx.spawn(async move |this, cx| {
                loop {
                    cx.background_executor().timer(TICK).await;
                    let keep_going = this
                        .update(cx, |this, cx| {
                            if !this.any_connected()
                                || this.remote_peer.is_some()
                                || !matches!(this.playback.read(cx).state(), PlaybackState::Playing)
                            {
                                this.ticker = None;
                                return false;
                            }
                            this.publish_state(cx);
                            true
                        })
                        .unwrap_or(false);
                    if !keep_going {
                        break;
                    }
                }
            }));
        } else {
            self.ticker = None;
        }
    }

    fn publish_state(&mut self, cx: &App) {
        let Some(handle) = &self.handle else {
            return;
        };
        if !self.any_connected() || self.remote_peer.is_some() {
            return;
        }
        let playback = self.playback.read(cx);
        let session = self.session.read(cx);
        let track = playback
            .track()
            .and_then(|track| to_connect_track(track, session, &self.fallback_youtube_ids));
        let duration_ms = playback
            .track()
            .map_or(0, |track| track.duration.as_millis() as i64);
        let state = WireState {
            active: track.is_some(),
            playing: is_playing_or_starting(playback),
            buffering: matches!(playback.state(), PlaybackState::Loading),
            ended: matches!(playback.state(), PlaybackState::Idle) && playback.track().is_none(),
            track,
            position_ms: playback.live_position().as_millis() as i64,
            duration_ms,
            volume: playback.volume().clamp(0.0, 1.0),
            repeat: repeat_to_wire(playback.repeat(cx)).to_owned(),
            shuffle: self.queue.read(cx).shuffle(),
            rate: 1.0,
        };
        handle.send_state(state);
    }

    fn publish_queue(&mut self, force: bool, cx: &App) {
        let Some(handle) = &self.handle else {
            return;
        };
        if !self.any_connected() || self.remote_peer.is_some() {
            return;
        }
        let sig = (
            self.queue.read(cx).revision(),
            self.session.read(cx).provider_slug(),
        );
        if !force && self.last_queue_sig == Some(sig) {
            return;
        }
        self.last_queue_sig = Some(sig);

        let Some((tracks, index, uids)) = self.build_portable_queue(cx) else {
            self.last_queue_uids.clear();
            handle.send_queue(WireQueue {
                edit: false,
                tracks: Vec::new(),
                index: 0,
            });
            return;
        };
        self.last_queue_uids = uids;
        handle.send_queue(WireQueue {
            tracks,
            index,
            edit: false,
        });
    }

    /// Collects the windowed portable queue around the current track along with `(uid, wire_id)`
    /// pairs so incoming `jump` controls land on the exact occurrence.
    fn build_portable_queue(&self, cx: &App) -> Option<PortableQueue> {
        let queue = self.queue.read(cx);
        let session = self.session.read(cx);
        let current_track = queue.current()?;
        let current_wire = to_connect_track(current_track, session, &self.fallback_youtube_ids)?;
        let current_uid = queue.current_uid().map(str::to_owned).unwrap_or_default();

        let past_len = queue.past().len();
        let skip_past = past_len.saturating_sub(QUEUE_BEHIND);
        let mut tracks = Vec::new();
        let mut uids = Vec::new();

        for (uid, track) in queue.past_uids().zip(queue.past()).skip(skip_past) {
            if let Some(wire) = to_connect_track(track, session, &self.fallback_youtube_ids) {
                uids.push((uid.to_owned(), wire.id.clone()));
                tracks.push(wire);
            }
        }

        let current_index = tracks.len() as i32;
        uids.push((current_uid, current_wire.id.clone()));
        tracks.push(current_wire);

        for (uid, track) in queue
            .upcoming_uids()
            .zip(queue.upcoming())
            .take(QUEUE_AHEAD)
        {
            if let Some(wire) = to_connect_track(track, session, &self.fallback_youtube_ids) {
                uids.push((uid.to_owned(), wire.id.clone()));
                tracks.push(wire);
            }
        }

        Some((tracks, current_index, uids))
    }
}

/// Whether the session is settled on `slug` (signed in or cached offline).
fn settled_on(session: &Session, slug: &str) -> bool {
    session.provider_slug().map(music::credentials::kind) == Some(slug)
        && matches!(
            session.state(),
            SessionState::SignedIn(_) | SessionState::Offline(_)
        )
}

/// Whether `slug` is already active or has stored credentials that can be switched to.
fn can_use_provider(session: &Session, slug: &str) -> bool {
    (settled_on(session, slug) && session.client().is_some())
        || session.account(slug).is_some_and(|(_, stored)| stored)
}

fn valid_youtube_fallback(track: &ConnectTrack) -> Option<&str> {
    track
        .fallback_youtube_id
        .as_deref()
        .filter(|id| parse_navidrome_id(id).is_none() && is_portable_id(id))
}

fn collect_fallback_ids(load: &Load) -> HashMap<String, String> {
    load.tracks
        .iter()
        .filter(|track| parse_navidrome_id(&track.id).is_some())
        .filter_map(|track| {
            valid_youtube_fallback(track).map(|yt_id| (track.id.clone(), yt_id.to_owned()))
        })
        .collect()
}

/// Rewrites a `navidrome:` load onto YouTube when the target track carries a valid fallback id.
fn build_fallback_load(load: &Load, raw_idx: usize) -> Option<Load> {
    let target = load.tracks.get(raw_idx)?;
    parse_navidrome_id(&target.id)?;
    valid_youtube_fallback(target)?;
    let tracks = load
        .tracks
        .iter()
        .map(|track| {
            let mut next = track.clone();
            if parse_navidrome_id(&next.id).is_some()
                && let Some(yt_id) = valid_youtube_fallback(track)
            {
                next.id = yt_id.to_owned();
                next.fallback_youtube_id = None;
            }
            next
        })
        .collect();
    Some(Load {
        tracks,
        index: raw_idx as i32,
        position_ms: load.position_ms,
        playing: load.playing,
        repeat: load.repeat.clone(),
        shuffle: load.shuffle,
    })
}

fn wire_id_matches(
    entry_wire_id: &str,
    wanted_id: &str,
    fallback_youtube_ids: &HashMap<String, String>,
) -> bool {
    entry_wire_id == wanted_id
        || fallback_youtube_ids
            .get(wanted_id)
            .is_some_and(|fb| fb == entry_wire_id)
        || fallback_youtube_ids
            .get(entry_wire_id)
            .is_some_and(|fb| fb == wanted_id)
}

/// Resolves a `jump` control against the last published `(uid, wire_id)` window without trusting
/// a stale `index` when an `id` is supplied.
fn resolve_jump_uid(
    queue_uids: &[(String, String)],
    control_id: Option<&str>,
    control_index: Option<i32>,
    fallback_youtube_ids: &HashMap<String, String>,
) -> Option<String> {
    let hint = control_index
        .filter(|&index| index >= 0)
        .map(|index| index as usize);
    let Some(wanted) = control_id else {
        return hint
            .and_then(|index| queue_uids.get(index))
            .map(|(uid, _)| uid.clone());
    };
    if let Some(index) = hint
        && let Some((uid, wire_id)) = queue_uids.get(index)
        && wire_id_matches(wire_id, wanted, fallback_youtube_ids)
    {
        return Some(uid.clone());
    }
    let matches = queue_uids
        .iter()
        .enumerate()
        .filter(|(_, (_, wire_id))| wire_id_matches(wire_id, wanted, fallback_youtube_ids));
    let best = match hint {
        Some(target) => matches.min_by_key(|(idx, _)| idx.abs_diff(target)),
        None => matches.min_by_key(|(idx, _)| *idx),
    };
    best.map(|(_, (uid, _))| uid.clone())
}

fn is_playing_or_starting(playback: &Playback) -> bool {
    matches!(playback.state(), PlaybackState::Playing)
        || (matches!(playback.state(), PlaybackState::Loading) && playback.wants_playing())
}

fn target_provider_slug(wire_id: &str) -> Option<&'static str> {
    if parse_navidrome_id(wire_id).is_some() {
        Some(SUBSONIC_SLUG)
    } else if is_portable_id(wire_id) {
        Some(YOUTUBE_SLUG)
    } else {
        None
    }
}

fn provider_label(slug: &'static str) -> &'static str {
    match slug {
        SUBSONIC_SLUG => "Subsonic / Navidrome",
        YOUTUBE_SLUG => "YouTube Music",
        other => other,
    }
}

fn provider_id_for_slug(wire_id: &str, slug: &str) -> Option<String> {
    match music::credentials::kind(slug) {
        SUBSONIC_SLUG => parse_navidrome_id(wire_id).map(str::to_owned),
        YOUTUBE_SLUG => (parse_navidrome_id(wire_id).is_none() && is_portable_id(wire_id))
            .then(|| wire_id.to_owned()),
        _ => None,
    }
}

/// Keep every portable neighbor, including repeated occurrences, without waiting
/// for a network lookup per row. Only the selected track needs resolving now.
fn portable_window(
    songs: &[ConnectTrack],
    index: usize,
    slug: &str,
) -> Option<(Vec<Track>, usize)> {
    let mut tracks = Vec::new();
    let mut start = None;
    for (i, song) in songs
        .iter()
        .enumerate()
        .take(index.saturating_add(QUEUE_AHEAD + 1))
        .skip(index.saturating_sub(QUEUE_BEHIND))
    {
        let mut track = phone::metadata(song, Some(slug));
        if track.id.is_none() && music::credentials::kind(slug) == YOUTUBE_SLUG {
            track.id = valid_youtube_fallback(song).map(|id| TrackId::Provider(id.to_owned()));
            track.playable = track.id.is_some();
        }
        if track.id.is_some() {
            if i == index {
                start = Some(tracks.len());
            }
            tracks.push(track);
        }
    }
    Some((tracks, start?))
}

fn remote_rows(tracks: Vec<Track>, index: usize) -> logic::connect::RemoteWindow {
    let mut rows: Vec<_> = tracks
        .into_iter()
        .map(|track| {
            let row = QueuedTrack::new(track.provider_id().unwrap_or_default().to_owned(), false);
            (track, row)
        })
        .collect();
    let upcoming = rows.split_off(index + 1);
    let current = rows.pop().map(|(_, row)| row);
    (rows, current, upcoming)
}

async fn resolve_handoff_tracks(
    client: std::sync::Arc<dyn MusicApi>,
    mut tracks: Vec<Track>,
    index: usize,
) -> Option<(Vec<Track>, usize)> {
    let id = tracks.get(index)?.provider_id()?;
    let target = client.track(id).await.ok().filter(|track| track.playable)?;
    tracks[index] = target;
    Some((tracks, index))
}

fn to_connect_track(
    track: &Track,
    session: &Session,
    fallback_youtube_ids: &HashMap<String, String>,
) -> Option<ConnectTrack> {
    let id = track.id.as_ref()?;
    if id.is_local() {
        return None;
    }
    let raw_id = TrackId::provider(id)?;
    let wire_id = match music::credentials::kind(session.provider_slug()?) {
        SUBSONIC_SLUG => navidrome_track_id(raw_id),
        YOUTUBE_SLUG if is_portable_id(raw_id) && parse_navidrome_id(raw_id).is_none() => {
            raw_id.to_owned()
        }
        _ => return None,
    };
    let artist_id = track
        .artist_refs
        .first()
        .and_then(|artist| artist.id.as_ref())
        .filter(|id| Shelf::of(id) == Shelf::Streaming)
        .map(|id| id.as_str().to_owned());
    let album = (!track.album.is_empty()).then(|| track.album.to_string());
    let album_id = track
        .album_id
        .as_ref()
        .filter(|id| Shelf::of(id) == Shelf::Streaming)
        .map(|id| id.as_str().to_owned());
    let duration_ms = (!track.duration.is_zero()).then_some(track.duration.as_millis() as i64);
    let thumbnail = track
        .cover
        .as_deref()
        .filter(|_| session.public_art())
        .map(str::to_owned);
    let fallback_youtube_id = fallback_youtube_ids.get(&wire_id).cloned();
    Some(ConnectTrack {
        id: wire_id,
        title: track.name.clone(),
        artist: track.artists.to_string(),
        artist_id,
        album,
        album_id,
        duration_ms,
        thumbnail,
        explicit: track.explicit,
        video: false,
        fallback_youtube_id,
    })
}

fn build_resume_load(
    track: ConnectTrack,
    queue: Option<WireQueue>,
    position_ms: i64,
    state: &WireState,
) -> Load {
    if let Some(queue) = queue
        && queue
            .tracks
            .get(queue.index as usize)
            .is_some_and(|item| item.id == track.id)
    {
        return Load {
            tracks: queue.tracks,
            index: queue.index,
            position_ms,
            playing: state.playing && !state.ended,
            repeat: state.repeat.clone(),
            shuffle: state.shuffle,
        };
    }
    Load {
        tracks: vec![track],
        index: 0,
        position_ms,
        playing: state.playing && !state.ended,
        repeat: state.repeat.clone(),
        shuffle: state.shuffle,
    }
}

fn repeat_to_wire(repeat: Repeat) -> &'static str {
    match repeat {
        Repeat::Off => "off",
        Repeat::All => "all",
        Repeat::One => "one",
    }
}

fn repeat_from_wire(raw: &str) -> Repeat {
    match raw {
        "all" => Repeat::All,
        "one" => Repeat::One,
        _ => Repeat::Off,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn track(id: &str, fallback_youtube_id: Option<&str>) -> ConnectTrack {
        ConnectTrack {
            id: id.into(),
            title: "Track".into(),
            artist: "Artist".into(),
            artist_id: None,
            album: None,
            album_id: None,
            duration_ms: None,
            thumbnail: None,
            explicit: false,
            video: false,
            fallback_youtube_id: fallback_youtube_id.map(str::to_owned),
        }
    }

    #[test]
    fn additional_accounts_keep_their_provider_track_ids() {
        assert_eq!(
            provider_id_for_slug("navidrome:42", "subsonic-2").as_deref(),
            Some("42")
        );
        assert_eq!(provider_id_for_slug("navidrome:42", "youtube-3"), None);
    }

    #[test]
    fn build_fallback_load_rewrites_navidrome_tracks_with_valid_youtube_ids() {
        let load = Load {
            tracks: vec![
                track("navidrome:1", Some("dQw4w9WgXcQ")),
                track("navidrome:2", None),
                track("navidrome:3", Some("navidrome:99")),
                track("abc_123-XYZ", None),
            ],
            index: 0,
            position_ms: 4200,
            playing: true,
            repeat: "all".into(),
            shuffle: true,
        };
        let fallbacks = collect_fallback_ids(&load);
        assert_eq!(fallbacks.len(), 1);
        assert_eq!(
            fallbacks.get("navidrome:1").map(String::as_str),
            Some("dQw4w9WgXcQ")
        );

        let rewritten = build_fallback_load(&load, 0).expect("fallback load");
        assert_eq!(rewritten.index, 0);
        assert_eq!(rewritten.position_ms, 4200);
        assert_eq!(rewritten.tracks[0].id, "dQw4w9WgXcQ");
        assert_eq!(rewritten.tracks[0].fallback_youtube_id, None);
        assert_eq!(rewritten.tracks[1].id, "navidrome:2");
        assert_eq!(rewritten.tracks[2].id, "navidrome:3");
        assert_eq!(rewritten.tracks[3].id, "abc_123-XYZ");

        let (tracks, start) =
            portable_window(&rewritten.tracks, 0, YOUTUBE_SLUG).expect("filtered");
        let ids: Vec<_> = tracks.iter().filter_map(Track::provider_id).collect();
        assert_eq!(ids, vec!["dQw4w9WgXcQ", "abc_123-XYZ"]);
        assert_eq!(start, 0);

        assert!(build_fallback_load(&load, 1).is_none());
        assert!(build_fallback_load(&load, 2).is_none());
        assert!(build_fallback_load(&load, 3).is_none());
    }

    #[test]
    fn resolve_jump_uid_guards_against_shifted_indices_and_supports_fallbacks() {
        let queue = vec![
            ("u0".into(), "dQw4w9WgXcQ".into()),
            ("u1".into(), "abc_123-XYZ".into()),
            ("u2".into(), "dQw4w9WgXcQ".into()),
            ("u3".into(), "xyz_987-ABC".into()),
        ];
        let mut fallbacks = HashMap::new();
        fallbacks.insert("navidrome:1".into(), "dQw4w9WgXcQ".into());

        // Exact match at index.
        assert_eq!(
            resolve_jump_uid(&queue, Some("abc_123-XYZ"), Some(1), &fallbacks),
            Some("u1".into())
        );
        // Shifted index finds closest matching wire id.
        assert_eq!(
            resolve_jump_uid(&queue, Some("dQw4w9WgXcQ"), Some(3), &fallbacks),
            Some("u2".into())
        );
        // Matches via fallback_youtube_id in both directions.
        assert_eq!(
            resolve_jump_uid(&queue, Some("navidrome:1"), Some(0), &fallbacks),
            Some("u0".into())
        );
        assert_eq!(
            resolve_jump_uid(&queue, Some("navidrome:1"), Some(3), &fallbacks),
            Some("u2".into())
        );
        // Does not blindly trust index when id does not exist.
        assert_eq!(
            resolve_jump_uid(&queue, Some("missing_123"), Some(1), &fallbacks),
            None
        );
        // Empty string id is still Some(""), so do not jump blindly to index.
        assert_eq!(
            resolve_jump_uid(&queue, Some(""), Some(1), &fallbacks),
            None
        );
        // Falls back to raw index only when id is None.
        assert_eq!(
            resolve_jump_uid(&queue, None, Some(1), &fallbacks),
            Some("u1".into())
        );
        assert_eq!(resolve_jump_uid(&queue, None, Some(-1), &fallbacks), None);
        assert_eq!(resolve_jump_uid(&queue, None, Some(9), &fallbacks), None);
    }

    #[test]
    fn paused_handoff_preserves_the_second_occurrence_and_the_whole_window() {
        let tracks: Vec<_> = (0..100).map(|_| track("abc_123-XYZ", None)).collect();
        let queue = WireQueue {
            tracks: tracks.clone(),
            index: 12,
            edit: false,
        };
        let load = build_resume_load(tracks[12].clone(), Some(queue), 4800, &WireState::default());
        assert!(!load.playing);
        assert_eq!(load.index, 12);
        let (songs, index) =
            portable_window(&load.tracks, load.index as usize, YOUTUBE_SLUG).unwrap();
        assert_eq!((songs.len(), index), (100, 12));
    }

    #[test]
    fn estimated_position_ms_extrapolates_and_clamps_correctly() {
        let base_time = Instant::now();
        let later = base_time + Duration::from_millis(2_000);
        let mut phone = ConnectedPhone {
            id: "peer-a".into(),
            name: "Phone".into(),
            platform: "android".into(),
            form: "phone".into(),
            host: "127.0.0.1".into(),
            port: 47231,
            state: None,
            state_at: None,
            queue: None,
        };
        assert_eq!(phone.estimated_position_ms_at(later), 0);

        // Playing without a timestamp returns reported position.
        phone.state = Some(WireState {
            active: true,
            playing: true,
            buffering: false,
            ended: false,
            track: None,
            position_ms: 5_000,
            duration_ms: 10_000,
            volume: 1.0,
            repeat: "off".into(),
            shuffle: false,
            rate: 1.5,
        });
        assert_eq!(phone.estimated_position_ms_at(later), 5_000);

        // Playing with a timestamp extrapolates by rate and clamps to duration.
        phone.state_at = Some(base_time);
        assert_eq!(phone.estimated_position_ms_at(later), 8_000);
        assert_eq!(
            phone.estimated_position_ms_at(base_time + Duration::from_millis(10_000)),
            10_000
        );

        // Zero duration disables upper clamping.
        phone.state.as_mut().unwrap().duration_ms = 0;
        assert_eq!(
            phone.estimated_position_ms_at(base_time + Duration::from_millis(10_000)),
            20_000
        );

        // Buffering, paused, and negative position do not extrapolate past reported position.
        phone.state.as_mut().unwrap().buffering = true;
        assert_eq!(phone.estimated_position_ms_at(later), 5_000);
        phone.state.as_mut().unwrap().buffering = false;
        phone.state.as_mut().unwrap().playing = false;
        assert_eq!(phone.estimated_position_ms_at(later), 5_000);
        phone.state.as_mut().unwrap().position_ms = -200;
        assert_eq!(phone.estimated_position_ms_at(later), 0);

        // Very low / NaN rate floors at 0.1.
        phone.state.as_mut().unwrap().playing = true;
        phone.state.as_mut().unwrap().position_ms = 1_000;
        phone.state.as_mut().unwrap().rate = 0.0;
        assert_eq!(phone.estimated_position_ms_at(later), 1_200);
        phone.state.as_mut().unwrap().rate = f32::NAN;
        assert_eq!(phone.estimated_position_ms_at(later), 1_200);
    }
}

#[cfg(test)]
mod transport_test;

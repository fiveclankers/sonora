use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitchord_connect::{
    ConnectEvent, ConnectHandle, ConnectStore, ConnectTrack, Control as WireControl, Load,
    PairedPhone, PairingQr, QUEUE_AHEAD, QUEUE_BEHIND, Queue as WireQueue, Release,
    ScrobbleHandoff, State as WireState, apple_track_id, is_portable_id, is_youtube_id,
    navidrome_track_id, parse_apple_id, parse_navidrome_id,
};
mod phone;
use crate::playback::ActiveOverride;
use crate::queue::Reach;
use crate::source_priority::{
    APPLE_SLUG, ResolvedAlternative, SUBSONIC_SLUG, YOUTUBE_SLUG, match_on_client,
    match_youtube_fallback_until, provider_playback_ready, remaining_budget,
    resolve_navidrome_track_until, restore_provider_client_until, song_ref_for_connect_track,
    song_ref_for_track,
};
use gpui::{App, Context, Entity, Task, WeakEntity};
use music::connect::QueuedTrack;
use music::connect::Repeat;
use music::features::IsrcLookup;
use music::{Encoding, Isrc, MusicApi, Track, TrackId, TrackSignal};
pub(crate) use phone::PhonePlayback;

use crate::{
    AppSettings, Devices, Io, Outcome, Playback, PlaybackState, Queue, Scrobbling, Session,
    SessionState, Shelf, Toasts,
};

/// Interval between outbound playback position updates while playing and a phone is connected.
const TICK: Duration = Duration::from_millis(500);
/// Minimum spacing between a `PositionTick`-driven publish and a fallback timer tick so we avoid
/// duplicate back-to-back state frames while preserving at-least-500ms updates.
const MIN_TICK_PUBLISH_GAP: Duration = Duration::from_millis(200);
/// Tight aggregate budget for Connect-level Apple matching (Aria enforces a 12s handoff timeout).
const CONNECT_APPLE_MATCH_BUDGET: Duration = Duration::from_millis(3000);
/// Bounded budget for attaching YouTube fallback / ISRC metadata when transferring an Apple Music
/// desktop track to Aria.
const TRANSFER_FALLBACK_BUDGET: Duration = Duration::from_millis(2500);
/// How long an outbound desktop -> phone transfer waits for the phone to confirm playback before
/// timing out and leaving PC playback untouched.
const OUTBOUND_TRANSFER_TIMEOUT: Duration = Duration::from_secs(12);
/// Maximum time `resolve_handoff_tracks` may wait on `client.track(id)` so desktop cannot start
/// playing late after the phone's 12s handoff timeout has elapsed.
const HANDOFF_TRACK_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum wall-clock age for a `PendingLoad` waiting on a provider switch before it expires.
const HANDOFF_SWITCH_BUDGET: Duration = Duration::from_secs(10);
/// Maximum neighboring rows eagerly matched in the background after an Apple-only handoff starts.
const APPLE_BG_MATCH_LIMIT: usize = 20;
/// Per-neighbor timeout during background Apple Music queue enrichment.
const APPLE_BG_TRACK_TIMEOUT: Duration = Duration::from_millis(2500);
/// Total aggregate budget for background Apple Music queue enrichment.
const APPLE_BG_TOTAL_BUDGET: Duration = Duration::from_secs(15);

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

    /// Estimates the phone's live scrobble handoff snapshot for take-back, extrapolating
    /// `listened_ms` forward while playing and not buffering (bounded against stale states).
    pub fn estimated_scrobble_handoff(&self) -> Option<ScrobbleHandoff> {
        self.estimated_scrobble_handoff_at(Instant::now())
    }

    fn estimated_scrobble_handoff_at(&self, now: Instant) -> Option<ScrobbleHandoff> {
        let state = self.state.as_ref()?;
        let handoff = state.scrobble.as_ref()?;
        let base = handoff.listened_ms.max(0) as u64;
        let listened_ms = if state.playing && !state.buffering && !state.ended {
            let elapsed_ms = self
                .state_at
                .map_or(0, |at| now.saturating_duration_since(at).as_millis() as u64);
            let extrapolated = base.saturating_add(elapsed_ms);
            if state.duration_ms > 0 {
                extrapolated.min((state.duration_ms as u64).max(base))
            } else {
                extrapolated
            }
        } else {
            base
        };
        if listened_ms == 0 && handoff.credited.is_empty() {
            return None;
        }
        Some(ScrobbleHandoff {
            listened_ms: listened_ms.min(i64::MAX as u64) as i64,
            started_at_ms: handoff.started_at_ms,
            credited: handoff.credited.clone(),
        })
    }
}

type PortableQueue = (Vec<ConnectTrack>, i32, Vec<(String, String)>);

struct PendingLoad {
    target_slug: &'static str,
    target_account_slug: Option<&'static str>,
    target_name: &'static str,
    peer_id: Option<String>,
    load: Load,
    fallbacks: HashMap<String, String>,
    matched_origins: HashMap<String, String>,
    tried_apple_match: bool,
    resolved_track: Option<Track>,
    started_at: Instant,
}

/// Outbound desktop -> phone (or phone -> phone) transfer waiting for the target phone to
/// confirm playback so local desktop playback stays uninterrupted if the phone cannot accept it.
struct PendingOutboundTransfer {
    generation: u64,
    peer_id: String,
    previous_remote: Option<String>,
    origin_track_id: Option<TrackId>,
    expected_track: ConnectTrack,
    expected_playing: bool,
    _timeout: Task<()>,
}

impl PendingOutboundTransfer {
    fn confirmed_by(
        &self,
        state: &WireState,
        fallbacks: &HashMap<String, String>,
        origins: &HashMap<String, String>,
    ) -> bool {
        if state.independent || !state.active || state.ended || state.buffering {
            return false;
        }
        if self.expected_playing && !state.playing {
            return false;
        }
        state
            .track
            .as_ref()
            .is_some_and(|incoming| self.matches_track(incoming, fallbacks, origins))
    }

    fn matches_track(
        &self,
        incoming: &ConnectTrack,
        fallbacks: &HashMap<String, String>,
        origins: &HashMap<String, String>,
    ) -> bool {
        if wire_id_matches(&incoming.id, &self.expected_track.id, fallbacks, origins) {
            return true;
        }
        if let Some(in_fb) = valid_youtube_fallback(incoming)
            && (in_fb == self.expected_track.id
                || valid_youtube_fallback(&self.expected_track) == Some(in_fb))
        {
            return true;
        }
        if let Some(want_fb) = valid_youtube_fallback(&self.expected_track)
            && incoming.id == want_fb
        {
            return true;
        }
        if let (Some(want_isrc), Some(got_isrc)) = (
            self.expected_track.isrc.as_deref().and_then(Isrc::read),
            incoming.isrc.as_deref().and_then(Isrc::read),
        ) && want_isrc == got_isrc
        {
            return true;
        }
        normalized_track_identity_matches(incoming, &self.expected_track)
    }
}

/// Placeholder entry retained in Sonora's Apple queue for a non-Apple Connect neighbor row so
/// queue positions, `Next`/`Previous`, and remote queue state stay intact while bounded background
/// or lazy on-demand matching resolves it.
#[derive(Clone)]
struct AppleQueueSlot {
    wire: ConnectTrack,
    unmatched: bool,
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
    settings: Entity<AppSettings>,
    scrobbling: Option<Entity<Scrobbling>>,
    devices: Option<WeakEntity<Devices>>,
    io: Io,
    connected_peers: Vec<ConnectedPhone>,
    paired_phones: Vec<PairedPhone>,
    active_qr: Option<PairingQr>,
    pairing_code: Option<(String, String, String)>,
    remote_peer: Option<String>,
    /// Recover a paused speaker after a brief network loss.
    disconnected_speaker: Option<String>,
    /// Outbound transfer waiting for the phone to accept before pausing desktop playback.
    pending_transfer: Option<PendingOutboundTransfer>,
    /// Async fallback metadata lookup running before sending an outbound transfer `Load`.
    transfer_prepare: Option<ActiveLoad>,
    transfer_generation: u64,
    last_error: Option<String>,
    panel_open: bool,
    /// `(queue_uid, wire_id)` entries matching the last `Queue` sent to phones.
    last_queue_uids: Vec<(String, String)>,
    /// `non_youtube_wire_id -> fallback_youtube_id` entries from incoming `Load`s or active
    /// overrides (for example `navidrome:<id> -> <yt>` and `apple:<digits> -> <yt>`).
    fallback_youtube_ids: HashMap<String, String>,
    /// `played_wire_id -> original_wire_id` entries when an incoming track without a YouTube
    /// fallback was matched onto Apple Music, so remote `jump` and edits still match.
    matched_origin_ids: HashMap<String, String>,
    /// Queue revision, provider slug, and active override wire ID of the last published `Queue`.
    last_queue_sig: Option<(u64, Option<&'static str>, Option<String>)>,
    /// Load waiting for a provider switch to finish settling.
    pending_load: Option<PendingLoad>,
    /// True during the single deferred turn between `Session::signed_in` and starting a
    /// pre-resolved handoff so `Playback` finishes `start_engine` + `adopt` first and stale
    /// adopted tracks are never published.
    settling_handoff: bool,
    /// Active async task resolving tracks for an incoming handoff.
    load_task: Option<ActiveLoad>,
    load_generation: u64,
    handoff_started: Instant,
    matched_around: Option<String>,
    /// Non-Apple neighbor rows preserved as placeholders on an Apple-only queue while background
    /// or lazy matching resolves them onto Apple catalog tracks.
    apple_slots: HashMap<TrackId, AppleQueueSlot>,
    /// Bounded background task upgrading preserved Apple queue placeholders closest-first.
    bg_match_task: Option<ActiveLoad>,
    bg_match_generation: u64,
    /// Timestamp of the last outbound desktop `State` frame so timer ticks stay deduplicated.
    last_state_published: Option<Instant>,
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
        settings: Entity<AppSettings>,
        io: Io,
        cx: &mut Context<Self>,
    ) -> Self {
        let transport =
            ConnectStore::load().map(|store| ConnectHandle::spawn_on(&io.handle(), store));
        Self::with_transport(session, playback, queue, settings, io, transport, cx)
    }

    fn with_transport(
        session: Entity<Session>,
        playback: Entity<Playback>,
        queue: Entity<Queue>,
        settings: Entity<AppSettings>,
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
            if let Some(pending) = &this.pending_transfer
                && pending.previous_remote.is_none()
                && pending.origin_track_id.is_some()
                && this.playback.read(cx).track().and_then(|t| t.id.clone())
                    != pending.origin_track_id
            {
                this.cancel_pending_transfer();
            }
            this.sync_ticker(cx);
            if this.any_connected() && this.remote_peer.is_none() && !this.handoff_in_flight() {
                this.publish_queue(false, cx);
                this.publish_state(cx);
            }
        })
        .detach();

        let ticks = playback.read(cx).ticks().clone();
        cx.observe(&ticks, |this, _, cx| {
            if this.any_connected()
                && this.remote_peer.is_none()
                && !this.handoff_in_flight()
                && this.playback.read(cx).track().is_some()
            {
                this.publish_state(cx);
            }
        })
        .detach();

        cx.observe(&queue, |this, _, cx| {
            this.refresh_apple_window(cx);
            if this.any_connected() && this.remote_peer.is_none() && !this.handoff_in_flight() {
                this.publish_queue(false, cx);
                this.publish_state(cx);
            }
        })
        .detach();

        cx.observe(&session, |this, _, cx| {
            this.settle_pending_load(cx);
            if this.any_connected() && this.remote_peer.is_none() && !this.handoff_in_flight() {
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
            settings,
            scrobbling: None,
            devices: None,
            io,
            connected_peers: Vec::new(),
            paired_phones: Vec::new(),
            active_qr: None,
            pairing_code: None,
            remote_peer: None,
            disconnected_speaker: None,
            pending_transfer: None,
            transfer_prepare: None,
            transfer_generation: 0,
            last_error,
            panel_open: false,
            last_queue_uids: Vec::new(),
            fallback_youtube_ids: HashMap::new(),
            matched_origin_ids: HashMap::new(),
            last_queue_sig: None,
            pending_load: None,
            settling_handoff: false,
            load_task: None,
            load_generation: 0,
            handoff_started: Instant::now(),
            matched_around: None,
            apple_slots: HashMap::new(),
            bg_match_task: None,
            bg_match_generation: 0,
            last_state_published: None,
            ticker: None,
            _events: events,
        }
    }

    /// Registers `Devices` so local handoffs clear remote phone ownership synchronously before
    /// staging scrobble handoffs and starting local playback.
    pub(crate) fn set_devices(&mut self, devices: WeakEntity<Devices>) {
        self.devices = Some(devices);
    }

    /// Connects `Scrobbling` so transfers and take-backs exchange scrobble handoff progress,
    /// and republishes `State` immediately when Sonora credits a service for the active play.
    pub(crate) fn set_scrobbling(
        &mut self,
        scrobbling: Entity<Scrobbling>,
        cx: &mut Context<Self>,
    ) {
        cx.observe(&scrobbling, |this, _, cx| {
            if this.any_connected() && this.remote_peer.is_none() && !this.handoff_in_flight() {
                this.publish_state(cx);
            }
        })
        .detach();
        self.scrobbling = Some(scrobbling);
    }

    fn handoff_in_flight(&self) -> bool {
        self.pending_load.is_some() || self.settling_handoff || self.load_task.is_some()
    }

    fn clear_devices_phone(&self, cx: &mut App) {
        if let Some(devices) = self.devices.as_ref().and_then(|d| d.upgrade()) {
            devices.update(cx, |devices, _| devices.clear_phone_quietly());
        }
    }

    fn notify_scrobbling_remote_takeover(&self, cx: &mut App) {
        if let Some(scrobbling) = &self.scrobbling {
            scrobbling.update(cx, |scrobbling, _| scrobbling.on_remote_takeover());
        }
    }

    fn cancel_pending_transfer(&mut self) {
        self.transfer_generation = self.transfer_generation.wrapping_add(1);
        self.pending_transfer = None;
        self.transfer_prepare = None;
    }

    fn cancel_transfers_for_peer(&mut self, peer_id: &str) {
        if self
            .pending_transfer
            .as_ref()
            .is_some_and(|pending| pending.peer_id == peer_id)
            || self
                .transfer_prepare
                .as_ref()
                .is_some_and(|active| active.peer_id.as_deref() == Some(peer_id))
        {
            self.cancel_pending_transfer();
        }
    }

    fn peer_name(&self, peer_id: &str) -> String {
        self.connected_peers
            .iter()
            .find(|peer| peer.id == peer_id)
            .map(|peer| peer.name.clone())
            .or_else(|| {
                self.paired_phones
                    .iter()
                    .find(|phone| phone.id == peer_id)
                    .map(|phone| phone.name.clone())
            })
            .unwrap_or_else(|| "Phone".to_owned())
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
            self.clear_devices_phone(cx);
        }
        if self.disconnected_speaker.as_ref() == Some(&peer_id) {
            self.disconnected_speaker = None;
        }
        self.cancel_loads_for_peer(&peer_id);
        self.cancel_transfers_for_peer(&peer_id);
        self.connected_peers.retain(|peer| peer.id != peer_id);
        self.sync_ticker(cx);
        cx.notify();
    }

    /// Exports the current portable queue and requests playback handoff to `peer_id`.
    ///
    /// When transferring an Apple Music desktop track that lacks a YouTube fallback ID, Sonora
    /// attaches fallback metadata within a bounded budget while desktop playback keeps running.
    /// Desktop playback is paused and remote ownership switches only after `peer_id` confirms
    /// playback, preserving desktop audio if the phone rejects or cannot play the track.
    pub fn transfer_to_phone(&mut self, peer_id: String, cx: &mut Context<Self>) {
        if self.handle.is_none() {
            return;
        }
        if !self.is_connected(&peer_id) {
            Toasts::show(Outcome::Failed, "toast-bitchord-not-connected", cx);
            return;
        }
        let previous = self.remote_peer.clone();
        if previous.as_deref() == Some(peer_id.as_str()) {
            return;
        }
        self.cancel_pending_transfer();

        if let Some(old_id) = previous {
            let Some(load) = self.resume_load(&old_id) else {
                Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
                return;
            };
            self.dispatch_outbound_transfer(peer_id, Some(old_id), load, cx);
            return;
        }

        let offline = self.settings.read(cx).offline_mode();
        if let Some((tracks, index, _)) = self.build_portable_queue(cx) {
            let current_wire = tracks[index as usize].clone();
            let raw_apple_id = parse_apple_id(&current_wire.id).map(str::to_owned);
            let needs_yt_fallback =
                raw_apple_id.is_some() && valid_youtube_fallback(&current_wire).is_none();
            let needs_apple_meta = raw_apple_id.is_some()
                && (current_wire.isrc.is_none()
                    || current_wire.album.is_none()
                    || current_wire.duration_ms.unwrap_or(0) <= 0);
            let (yt_provider, apple_client) = {
                let session = self.session.read(cx);
                let yt = (!offline && needs_yt_fallback)
                    .then(|| session.stored_provider(YOUTUBE_SLUG))
                    .flatten();
                let apple = (!offline && needs_apple_meta && settled_on(session, APPLE_SLUG))
                    .then(|| session.client())
                    .flatten();
                (yt, apple)
            };
            if yt_provider.is_some() || apple_client.is_some() {
                let expected_track_id = self.playback.read(cx).track().and_then(|t| t.id.clone());
                self.prepare_apple_transfer_fallback(
                    peer_id,
                    current_wire,
                    raw_apple_id,
                    expected_track_id,
                    yt_provider,
                    apple_client,
                    cx,
                );
                return;
            }
            let load = self.snapshot_desktop_load(tracks, index, cx);
            self.dispatch_outbound_transfer(peer_id, None, load, cx);
            return;
        }

        // Non-portable track (for example an Apple Music personal library upload `i.*`): attempt
        // a bounded conservative YouTube lookup before giving up, preserving PC playback either way.
        let current = self.playback.read(cx).track().cloned();
        let yt_provider = (!offline)
            .then(|| self.session.read(cx).stored_provider(YOUTUBE_SLUG))
            .flatten();
        if let (Some(track), Some(yt_provider)) = (current, yt_provider)
            && let Some(song) = song_ref_for_track(&track)
        {
            self.prepare_non_portable_transfer_fallback(peer_id, track, song, yt_provider, cx);
            return;
        }

        Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
    }

    fn snapshot_desktop_load(&self, tracks: Vec<ConnectTrack>, index: i32, cx: &App) -> Load {
        let playback = self.playback.read(cx);
        let scrobble = self
            .scrobbling
            .as_ref()
            .and_then(|s| s.read(cx).export_handoff(cx));
        Load {
            tracks,
            index,
            position_ms: playback.live_position().as_millis() as i64,
            playing: is_playing_or_starting(playback),
            repeat: repeat_to_wire(playback.repeat(cx)).to_owned(),
            shuffle: self.queue.read(cx).shuffle(),
            scrobble,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_apple_transfer_fallback(
        &mut self,
        peer_id: String,
        mut current_wire: ConnectTrack,
        raw_apple_id: Option<String>,
        expected_track_id: Option<TrackId>,
        yt_provider: Option<Arc<dyn music::MusicProvider>>,
        apple_client: Option<Arc<dyn MusicApi>>,
        cx: &mut Context<Self>,
    ) {
        self.transfer_generation = self.transfer_generation.wrapping_add(1);
        let generation = self.transfer_generation;
        let task_peer = Some(peer_id.clone());

        let handle = self.io.spawn(async move {
            let deadline = Instant::now() + TRANSFER_FALLBACK_BUDGET;
            let mut enriched_isrc = current_wire.isrc.clone();
            let mut enriched_album = current_wire.album.clone();
            let mut enriched_duration_ms = current_wire.duration_ms;
            let mut enriched_thumb = current_wire.thumbnail.clone();

            if let (Some(client), Some(raw_id)) = (apple_client, raw_apple_id.as_deref())
                && let Some(remaining) = remaining_budget(deadline)
                && let Ok(Ok(full)) = tokio::time::timeout(remaining, client.track(raw_id)).await
            {
                if enriched_isrc.is_none() {
                    enriched_isrc = full
                        .meta
                        .isrc
                        .as_deref()
                        .and_then(Isrc::read)
                        .map(String::from);
                }
                if enriched_album.is_none() && !full.album.is_empty() {
                    enriched_album = Some(full.album.to_string());
                }
                if enriched_duration_ms.unwrap_or(0) <= 0 && !full.duration.is_zero() {
                    enriched_duration_ms = Some(full.duration.as_millis() as i64);
                }
                if enriched_thumb.is_none() {
                    enriched_thumb = full.cover.as_deref().map(str::to_owned);
                }
            }
            current_wire.isrc = enriched_isrc.clone();
            current_wire.album = enriched_album.clone();
            current_wire.duration_ms = enriched_duration_ms;
            current_wire.thumbnail = enriched_thumb.clone();

            let yt_fallback = match (yt_provider, song_ref_for_connect_track(&current_wire)) {
                (Some(provider), Some(song)) => {
                    match_youtube_fallback_until(&song, provider, deadline).await
                }
                _ => None,
            };
            (
                yt_fallback,
                enriched_isrc,
                enriched_album,
                enriched_duration_ms,
                enriched_thumb,
            )
        });
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            let enriched = handle.await.ok();
            this.update(cx, |this, cx| {
                if this.transfer_generation != generation {
                    return;
                }
                this.transfer_prepare = None;
                if !this.is_connected(&peer_id) || this.remote_peer.is_some() {
                    return;
                }
                if expected_track_id.is_some()
                    && this.playback.read(cx).track().and_then(|t| t.id.clone())
                        != expected_track_id
                {
                    return;
                }
                let Some((mut tracks, index, _)) = this.build_portable_queue(cx) else {
                    Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
                    return;
                };
                if let Some((yt_fb, isrc, album, duration_ms, thumb)) = enriched
                    && let Some(target) = tracks.get_mut(index as usize)
                {
                    if let Some(yt_id) = yt_fb {
                        this.fallback_youtube_ids
                            .insert(target.id.clone(), yt_id.clone());
                        target.fallback_youtube_id = Some(yt_id);
                    }
                    if target.isrc.is_none() {
                        target.isrc = isrc;
                    }
                    if target.album.is_none() {
                        target.album = album;
                    }
                    if target.duration_ms.unwrap_or(0) <= 0 {
                        target.duration_ms = duration_ms;
                    }
                    if target.thumbnail.is_none() {
                        target.thumbnail = thumb;
                    }
                }
                let load = this.snapshot_desktop_load(tracks, index, cx);
                this.dispatch_outbound_transfer(peer_id, None, load, cx);
            })
            .ok();
        });
        self.transfer_prepare = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
    }

    fn prepare_non_portable_transfer_fallback(
        &mut self,
        peer_id: String,
        track: Track,
        song: music::SongRef,
        yt_provider: Arc<dyn music::MusicProvider>,
        cx: &mut Context<Self>,
    ) {
        self.transfer_generation = self.transfer_generation.wrapping_add(1);
        let generation = self.transfer_generation;
        let expected_track_id = track.id.clone();
        let task_peer = Some(peer_id.clone());

        let handle = self.io.spawn(async move {
            let deadline = Instant::now() + TRANSFER_FALLBACK_BUDGET;
            match_youtube_fallback_until(&song, yt_provider, deadline).await
        });
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            let yt_id = handle.await.ok().flatten();
            this.update(cx, |this, cx| {
                if this.transfer_generation != generation {
                    return;
                }
                this.transfer_prepare = None;
                if !this.is_connected(&peer_id) || this.remote_peer.is_some() {
                    return;
                }
                if expected_track_id.is_some()
                    && this.playback.read(cx).track().and_then(|t| t.id.clone())
                        != expected_track_id
                {
                    return;
                }
                let Some(yt_id) = yt_id else {
                    Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
                    return;
                };
                let session = this.session.read(cx);
                let fallback_track = ConnectTrack {
                    id: yt_id,
                    title: track.name.clone(),
                    artist: track.artists.to_string(),
                    artist_id: None,
                    album: (!track.album.is_empty()).then(|| track.album.to_string()),
                    album_id: None,
                    duration_ms: (!track.duration.is_zero())
                        .then_some(track.duration.as_millis() as i64),
                    thumbnail: track
                        .cover
                        .as_deref()
                        .filter(|_| {
                            !track.id.as_ref().is_some_and(TrackId::is_local)
                                && session.public_art()
                        })
                        .map(str::to_owned),
                    explicit: track.explicit,
                    video: false,
                    fallback_youtube_id: None,
                    isrc: track
                        .meta
                        .isrc
                        .as_deref()
                        .and_then(Isrc::read)
                        .map(String::from),
                };
                let load = this.snapshot_desktop_load(vec![fallback_track], 0, cx);
                this.dispatch_outbound_transfer(peer_id, None, load, cx);
            })
            .ok();
        });
        self.transfer_prepare = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
    }

    fn dispatch_outbound_transfer(
        &mut self,
        peer_id: String,
        previous_remote: Option<String>,
        load: Load,
        cx: &mut Context<Self>,
    ) {
        let Some(handle) = self.handle.clone() else {
            return;
        };
        if !self.is_connected(&peer_id) {
            Toasts::show(Outcome::Failed, "toast-bitchord-not-connected", cx);
            return;
        }
        let Some(expected_track) = load.tracks.get(load.index as usize).cloned() else {
            Toasts::show(Outcome::Warning, "toast-bitchord-no-portable-track", cx);
            return;
        };
        if let Some(yt_id) = valid_youtube_fallback(&expected_track) {
            self.fallback_youtube_ids
                .entry(expected_track.id.clone())
                .or_insert_with(|| yt_id.to_owned());
        }

        self.transfer_generation = self.transfer_generation.wrapping_add(1);
        let generation = self.transfer_generation;
        let timeout_peer = peer_id.clone();
        let timeout = cx.spawn(async move |this, cx| {
            cx.background_executor()
                .timer(OUTBOUND_TRANSFER_TIMEOUT)
                .await;
            this.update(cx, |this, cx| {
                if this
                    .pending_transfer
                    .as_ref()
                    .is_some_and(|pending| pending.generation == generation)
                {
                    this.pending_transfer = None;
                    let name = this.peer_name(&timeout_peer);
                    log::warn!(
                        "bitchord: outbound transfer to {name} timed out; keeping desktop playback"
                    );
                    this.last_error = Some(format!("{name} did not accept the playback handoff"));
                    Toasts::about(Outcome::Failed, "toast-bitchord-transfer-failed", name, cx);
                    cx.notify();
                }
            })
            .ok();
        });

        let origin_track_id = previous_remote
            .is_none()
            .then(|| self.playback.read(cx).track().and_then(|t| t.id.clone()))
            .flatten();
        self.pending_transfer = Some(PendingOutboundTransfer {
            generation,
            peer_id: peer_id.clone(),
            previous_remote,
            origin_track_id,
            expected_track,
            expected_playing: load.playing,
            _timeout: timeout,
        });
        handle.send_load(&peer_id, load);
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
            peer.estimated_scrobble_handoff(),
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
                let dropped_transfer = self
                    .pending_transfer
                    .as_ref()
                    .is_some_and(|pending| pending.peer_id == peer_id);
                self.cancel_transfers_for_peer(&peer_id);
                let peer_name = self.peer_name(&peer_id);
                self.connected_peers.retain(|peer| peer.id != peer_id);
                if self
                    .pairing_code
                    .as_ref()
                    .is_some_and(|(id, _, _)| id == &peer_id)
                {
                    self.pairing_code = None;
                }
                let was_remote = self.remote_peer.as_deref() == Some(peer_id.as_str());
                if was_remote {
                    self.disconnected_speaker = self.remote_peer.take();
                    self.clear_devices_phone(cx);
                }
                if dropped_transfer {
                    Toasts::about(
                        Outcome::Failed,
                        "toast-bitchord-transfer-failed",
                        peer_name,
                        cx,
                    );
                }
                self.sync_ticker(cx);
                if was_remote && self.any_connected() && !self.handoff_in_flight() {
                    self.publish_queue(true, cx);
                    self.publish_state(cx);
                }
                cx.notify();
            }
            ConnectEvent::PeerState { peer_id, state } => {
                let state = *state;
                if !self.is_connected(&peer_id) {
                    return;
                }
                let confirmed_transfer = self.pending_transfer.as_ref().is_some_and(|pending| {
                    pending.peer_id == peer_id
                        && pending.confirmed_by(
                            &state,
                            &self.fallback_youtube_ids,
                            &self.matched_origin_ids,
                        )
                });
                if confirmed_transfer && let Some(transfer) = self.pending_transfer.take() {
                    if let Some(old) = transfer.previous_remote {
                        if old != peer_id
                            && let Some(handle) = &self.handle
                        {
                            handle.send_release(old, Release { stop: true });
                        }
                    } else {
                        self.playback
                            .update(cx, |p, cx| p.locally(cx, |p, cx| p.pause(cx)));
                    }
                    self.remote_peer = Some(peer_id.clone());
                    self.disconnected_speaker = None;
                    self.notify_scrobbling_remote_takeover(cx);
                    if let Some(peer) = self
                        .connected_peers
                        .iter_mut()
                        .find(|peer| peer.id == peer_id)
                    {
                        peer.state = Some(state);
                        peer.state_at = Some(Instant::now());
                    }
                    self.sync_ticker(cx);
                    cx.notify();
                    return;
                }

                let selected = self.remote_peer.as_ref() == Some(&peer_id);
                let reconnect = self.disconnected_speaker.as_ref() == Some(&peer_id);
                let playback = self.playback.read(cx);
                let busy = self.remote_peer.is_some()
                    || is_playing_or_starting(playback)
                    || playback.steered(cx).is_some()
                    || self.load_task.is_some()
                    || self.pending_load.is_some()
                    || self.pending_transfer.is_some()
                    || self.transfer_prepare.is_some();
                let follow = phone::follows(&state, selected || (reconnect && !busy), busy);
                if reconnect {
                    self.disconnected_speaker = None;
                }
                let mut released_selection = false;
                if follow {
                    let newly_following = self.remote_peer.as_deref() != Some(peer_id.as_str());
                    self.remote_peer = Some(peer_id.clone());
                    if newly_following {
                        self.notify_scrobbling_remote_takeover(cx);
                    }
                } else if selected {
                    self.remote_peer = None;
                    self.clear_devices_phone(cx);
                    released_selection = true;
                }
                if let Some(peer) = self
                    .connected_peers
                    .iter_mut()
                    .find(|peer| peer.id == peer_id)
                {
                    peer.state = Some(state);
                    peer.state_at = Some(Instant::now());
                }
                self.sync_ticker(cx);
                if released_selection && !self.handoff_in_flight() {
                    self.publish_queue(true, cx);
                    self.publish_state(cx);
                }
                cx.notify();
            }
            ConnectEvent::PeerQueue { peer_id, queue } => {
                if queue.edit {
                    let peer_independent = self
                        .connected_peers
                        .iter()
                        .find(|peer| peer.id == peer_id)
                        .and_then(|peer| peer.state.as_ref())
                        .is_some_and(|state| state.independent);
                    if self.remote_peer.is_none()
                        && self.is_connected(&peer_id)
                        && !peer_independent
                    {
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
            ConnectEvent::PeerControl { peer_id, control } => {
                self.handle_control(Some(peer_id), control, cx);
            }
            ConnectEvent::PeerLoad { peer_id, mut load } => {
                // If the peer did not attach scrobble handoff directly on Load, recover any live
                // scrobble progress already reported on its latest State for the same track.
                if load.scrobble.is_none()
                    && let Some(target) = load.tracks.get(load.index as usize)
                    && let Some(peer) = self.connected_peers.iter().find(|p| p.id == peer_id)
                    && peer
                        .state
                        .as_ref()
                        .and_then(|s| s.track.as_ref())
                        .is_some_and(|t| {
                            wire_id_matches(
                                &t.id,
                                &target.id,
                                &self.fallback_youtube_ids,
                                &self.matched_origin_ids,
                            )
                        })
                {
                    load.scrobble = peer.estimated_scrobble_handoff();
                }
                self.cancel_pending_transfer();
                // Android has already stopped its local output for this handoff.
                self.remote_peer = None;
                self.disconnected_speaker = None;
                self.clear_devices_phone(cx);
                self.handle_load(load, Some(peer_id), cx);
                cx.notify();
            }
            ConnectEvent::PeerRelease { peer_id, release } => {
                self.cancel_loads_for_peer(&peer_id);
                self.cancel_transfers_for_peer(&peer_id);
                if self.remote_peer.as_deref() == Some(peer_id.as_str()) {
                    self.remote_peer = None;
                    self.clear_devices_phone(cx);
                }
                if release.stop {
                    self.playback
                        .update(cx, |playback, cx| playback.locally(cx, |p, cx| p.pause(cx)));
                }
                self.sync_ticker(cx);
                if !self.handoff_in_flight() {
                    self.publish_queue(true, cx);
                    self.publish_state(cx);
                }
                cx.notify();
            }
            ConnectEvent::PeerError {
                peer_id,
                code,
                message,
            } => {
                let detail = message.unwrap_or_else(|| code.clone());
                log::warn!("bitchord: peer {peer_id} reported error ({code}): {detail}");
                let rejected_transfer = self
                    .pending_transfer
                    .as_ref()
                    .is_some_and(|pending| pending.peer_id == peer_id);
                if rejected_transfer {
                    self.cancel_transfers_for_peer(&peer_id);
                    let peer_name = self.peer_name(&peer_id);
                    Toasts::about(
                        Outcome::Failed,
                        "toast-bitchord-transfer-failed",
                        peer_name,
                        cx,
                    );
                }
                self.last_error = Some(detail);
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
            &self.matched_origin_ids,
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

    fn handle_control(
        &mut self,
        peer_id: Option<String>,
        control: WireControl,
        cx: &mut Context<Self>,
    ) {
        if control.action == "transferHere" {
            // A stale tap must never transfer the next track or a different speaker.
            if self.remote_peer.is_none()
                && !self.handoff_in_flight()
                && let Some(peer) = peer_id
                && let Some((queue, index, _)) = self.build_portable_queue(cx)
                && queue
                    .get(index as usize)
                    .is_some_and(|t| control.id.as_ref() == Some(&t.id))
            {
                self.transfer_to_phone(peer, cx);
            }
            return;
        }
        if control.action == "sync" {
            if self.remote_peer.is_none() && !self.handoff_in_flight() {
                self.publish_queue(true, cx);
                self.publish_state(cx);
            } else if self.remote_peer.is_some()
                && let Some(handle) = &self.handle
            {
                handle.send_state(WireState::default());
            }
            return;
        }
        if self.remote_peer.is_some() {
            if self.playback.read(cx).track().is_none()
                && !matches!(control.action.as_str(), "volume" | "repeat" | "shuffle")
            {
                return;
            }
            self.remote_peer = None;
            self.clear_devices_phone(cx);
        }

        let mut republish_queue = false;
        match control.action.as_str() {
            "play" => {
                self.remote_peer = None;
                self.playback.update(cx, |playback, cx| {
                    playback.locally(cx, |p, cx| p.resume(cx))
                });
            }
            "pause" => {
                self.playback
                    .update(cx, |playback, cx| playback.locally(cx, |p, cx| p.pause(cx)));
            }
            "toggle" => {
                self.remote_peer = None;
                self.playback.update(cx, |playback, cx| {
                    playback.locally(cx, |p, cx| p.toggle_play(cx))
                });
            }
            "seek" => {
                if let Some(ms) = control.position_ms {
                    let target = Duration::from_millis(ms.max(0) as u64);
                    self.playback.update(cx, |playback, cx| {
                        playback.locally(cx, |p, cx| p.seek(target, cx))
                    });
                }
            }
            "next" => {
                self.remote_peer = None;
                self.playback
                    .update(cx, |playback, cx| playback.locally(cx, |p, cx| p.next(cx)));
                republish_queue = true;
            }
            "previous" => {
                self.remote_peer = None;
                self.playback.update(cx, |playback, cx| {
                    playback.locally(cx, |p, cx| p.previous(cx))
                });
                republish_queue = true;
            }
            "jump" => {
                let uid = resolve_jump_uid(
                    &self.last_queue_uids,
                    control.id.as_deref(),
                    control.index,
                    &self.fallback_youtube_ids,
                    &self.matched_origin_ids,
                );
                if let Some(uid) = uid {
                    self.remote_peer = None;
                    if !self.try_lazy_apple_jump(&uid, peer_id, cx) {
                        self.playback.update(cx, |playback, cx| {
                            playback.locally(cx, |p, cx| p.play_queue(&uid, cx))
                        });
                        republish_queue = true;
                    }
                }
            }
            "volume" => {
                if let Some(volume) = control.volume {
                    self.playback.update(cx, |playback, cx| {
                        playback.locally(cx, |p, cx| p.set_volume(volume, cx))
                    });
                }
            }
            "repeat" => {
                if let Some(repeat) = control.repeat.as_deref() {
                    self.playback.update(cx, |playback, cx| {
                        playback.locally(cx, |p, cx| p.set_repeat(repeat_from_wire(repeat), cx))
                    });
                    republish_queue = true;
                }
            }
            "shuffle" => {
                if let Some(shuffle) = control.shuffle {
                    self.playback.update(cx, |playback, cx| {
                        playback.locally(cx, |p, cx| p.set_shuffle(shuffle, cx))
                    });
                    republish_queue = true;
                }
            }
            "stop" => {
                self.playback.update(cx, |playback, cx| {
                    playback.locally(cx, |p, cx| {
                        p.pause(cx);
                        p.seek(Duration::ZERO, cx);
                    });
                });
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
        cx.notify();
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
        if self
            .bg_match_task
            .as_ref()
            .is_some_and(|active| active.peer_id.as_deref() == Some(peer_id))
        {
            self.bg_match_generation = self.bg_match_generation.wrapping_add(1);
            self.bg_match_task = None;
        }
    }

    fn clear_apple_bg_matching(&mut self) {
        self.bg_match_generation = self.bg_match_generation.wrapping_add(1);
        self.bg_match_task = None;
        self.apple_slots.clear();
        self.matched_around = None;
    }

    fn report_load_error(&self, peer_id: Option<&str>, message: impl Into<String>) {
        if let (Some(handle), Some(peer_id)) = (&self.handle, peer_id) {
            handle.send_error(peer_id, "unplayable", Some(message.into()));
        }
    }

    fn handle_load(&mut self, load: Load, peer_id: Option<String>, cx: &mut Context<Self>) {
        self.handoff_started = Instant::now();
        self.load_generation = self.load_generation.wrapping_add(1);
        self.pending_load = None;
        self.load_task = None;
        let fallbacks = collect_fallback_ids(&load);
        self.start_load_with_fallbacks(load, peer_id, fallbacks, HashMap::new(), false, cx);
    }

    fn start_load_with_fallbacks(
        &mut self,
        load: Load,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        matched_origins: HashMap<String, String>,
        tried_apple_match: bool,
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

        let offline = self.settings.read(cx).offline_mode();
        if offline && self.session.read(cx).client().is_none() {
            Toasts::show(Outcome::Failed, "toast-offline-mode", cx);
            self.report_load_error(peer_id.as_deref(), "Sonora is in offline mode");
            return;
        }

        let prefer_apple = self.settings.read(cx).prefer_apple_over_youtube();
        {
            let session = self.session.read(cx);
            // Actual Navidrome tracks sent from Aria must always use signed-in Navidrome (even
            // when the Apple preference is off), verified before disturbing the active session so
            // unreachable/missing tracks honestly fall back or reject without tearing down desktop
            // playback.
            if target_slug == SUBSONIC_SLUG && !offline {
                let subsonic_providers = session.stored_providers(SUBSONIC_SLUG);
                if !subsonic_providers.is_empty() {
                    self.resolve_navidrome_handoff_load(
                        load,
                        raw_idx,
                        peer_id,
                        fallbacks,
                        matched_origins,
                        tried_apple_match,
                        subsonic_providers,
                        cx,
                    );
                    return;
                }
            }
            // When the user opted into Apple Music AAC over YouTube:
            // - If YouTube is unavailable, or this is a single-track load while already settled on
            //   Apple Music, match the selected track directly onto Apple Music (one bounded
            //   lookup, no blocking neighbor queries; any remaining queue rows stay preserved and
            //   are upgraded in the background / lazily on jump).
            // - For multi-track YouTube queues when YouTube IS stored, keep the full original
            //   queue on YouTube and let Playback's per-track priority override resolve every
            //   track via Navidrome > Apple Music AAC > YouTube with instant runtime fallback.
            if target_slug == YOUTUBE_SLUG
                && prefer_apple
                && !offline
                && !tried_apple_match
                && can_use_provider(session, APPLE_SLUG)
                && (!can_use_provider(session, YOUTUBE_SLUG)
                    || (settled_on(session, APPLE_SLUG) && load.tracks.len() == 1))
            {
                self.try_apple_match_load(load, raw_idx, peer_id, fallbacks, matched_origins, cx);
                return;
            }
        }

        let session = self.session.read(cx);
        if settled_on(session, target_slug) && session.client().is_some() {
            self.pending_load = None;
            self.resolve_and_play_load(
                target_slug,
                load,
                peer_id,
                fallbacks,
                matched_origins,
                tried_apple_match,
                None,
                cx,
            );
            return;
        }

        let stored_target = session.stored_provider(target_slug);
        let switch_slug = stored_target
            .as_ref()
            .map(|provider| provider.slug())
            .unwrap_or(target_slug);
        let Some((name, stored)) = stored_target
            .as_ref()
            .map(|provider| (provider.name(), true))
            .or_else(|| session.account(target_slug))
        else {
            if self.try_fallback_load(
                target_slug,
                &load,
                raw_idx,
                peer_id.clone(),
                &fallbacks,
                &matched_origins,
                tried_apple_match,
                cx,
            ) {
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
            if self.try_fallback_load(
                target_slug,
                &load,
                raw_idx,
                peer_id.clone(),
                &fallbacks,
                &matched_origins,
                tried_apple_match,
                cx,
            ) {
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
            target_account_slug: Some(switch_slug),
            target_name: name,
            peer_id,
            load,
            fallbacks,
            matched_origins,
            tried_apple_match,
            resolved_track: None,
            started_at: self.handoff_started,
        });
        self.session
            .update(cx, |session, cx| session.switch(switch_slug, cx));
    }

    /// Probes every signed-in Subsonic/Navidrome account for an incoming `navidrome:<id>` track
    /// before touching the active session. Works regardless of `prefer_apple_over_youtube`.
    ///
    /// When Sonora is already on YouTube and the queue can stay on YouTube without losing any
    /// fallback-less Navidrome neighbors, the resolved Navidrome track plays directly on the
    /// auxiliary Subsonic engine (keeping YouTube session and mixed queues intact with instant
    /// runtime fallback). Otherwise Sonora switches cleanly to the verified Subsonic account.
    #[allow(clippy::too_many_arguments)]
    fn resolve_navidrome_handoff_load(
        &mut self,
        load: Load,
        raw_idx: usize,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        matched_origins: HashMap<String, String>,
        tried_apple_match: bool,
        subsonic_providers: Vec<Arc<dyn music::MusicProvider>>,
        cx: &mut Context<Self>,
    ) {
        let Some(raw_id) = parse_navidrome_id(&load.tracks[raw_idx].id).map(str::to_owned) else {
            Toasts::show(Outcome::Warning, "toast-bitchord-unsupported-track", cx);
            self.report_load_error(peer_id.as_deref(), "That track cannot be played on Sonora");
            return;
        };
        let song = song_ref_for_connect_track(&load.tracks[raw_idx]);
        let active_subsonic = {
            let session = self.session.read(cx);
            (settled_on(session, SUBSONIC_SLUG))
                .then(|| {
                    Some((
                        session.provider_slug()?,
                        session.client()?,
                        session.playback()?,
                    ))
                })
                .flatten()
        };

        self.load_generation = self.load_generation.wrapping_add(1);
        let generation = self.load_generation;
        let task_peer = peer_id.clone();

        let handle = self.io.spawn(async move {
            let deadline = Instant::now() + HANDOFF_TRACK_TIMEOUT;
            if let Some((slug, client, playback)) = active_subsonic
                && let Some(remaining) = remaining_budget(deadline)
                && let Ok(Ok(track)) = tokio::time::timeout(remaining, client.track(&raw_id)).await
                && track.playable
            {
                return Some(ResolvedAlternative {
                    kind: SUBSONIC_SLUG,
                    slug,
                    track,
                    api: client,
                    playback,
                });
            }
            resolve_navidrome_track_until(
                None,
                subsonic_providers,
                &raw_id,
                song.as_ref(),
                deadline,
            )
            .await
        });
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            let resolved = handle.await.ok().flatten();
            this.update(cx, |this, cx| {
                if this.load_generation != generation {
                    return;
                }
                this.load_task = None;
                if this.handoff_started.elapsed() >= HANDOFF_SWITCH_BUDGET {
                    this.report_load_error(peer_id.as_deref(), "Handoff timed out");
                    return;
                }
                let Some(mut resolved) = resolved else {
                    if this.try_fallback_load(
                        SUBSONIC_SLUG,
                        &load,
                        raw_idx,
                        peer_id.clone(),
                        &fallbacks,
                        &matched_origins,
                        tried_apple_match,
                        cx,
                    ) {
                        return;
                    }
                    Toasts::show(Outcome::Failed, "toast-bitchord-load-failed", cx);
                    this.report_load_error(
                        peer_id.as_deref(),
                        "Could not find that Navidrome track on Sonora",
                    );
                    return;
                };

                // Preserve wire ISRC if the Subsonic server omitted it.
                if resolved.track.meta.isrc.is_none()
                    && let Some(isrc) = load.tracks[raw_idx]
                        .isrc
                        .as_deref()
                        .and_then(Isrc::read)
                        .map(String::from)
                {
                    resolved.track.meta.edit(|meta| meta.isrc = Some(isrc));
                }

                let settled_same_subsonic = {
                    let session = this.session.read(cx);
                    session.provider_slug() == Some(resolved.slug)
                        && matches!(
                            session.state(),
                            SessionState::SignedIn(_) | SessionState::Offline(_)
                        )
                        && session.client().is_some()
                };
                if settled_same_subsonic {
                    let Some((mut tracks, start_index, pending_slots)) =
                        portable_window_for_load(&load.tracks, raw_idx, SUBSONIC_SLUG, generation)
                    else {
                        Toasts::show(Outcome::Warning, "toast-bitchord-unsupported-track", cx);
                        this.report_load_error(
                            peer_id.as_deref(),
                            "That track cannot be played on Sonora",
                        );
                        return;
                    };
                    tracks[start_index] = resolved.track;
                    this.start_resolved_handoff(
                        SUBSONIC_SLUG,
                        &load,
                        raw_idx,
                        peer_id,
                        fallbacks,
                        matched_origins,
                        tracks,
                        start_index,
                        pending_slots,
                        HashMap::new(),
                        None,
                        cx,
                    );
                    return;
                }

                let can_override_on_youtube = {
                    let session = this.session.read(cx);
                    settled_on(session, YOUTUBE_SLUG)
                        && session.client().is_some()
                        && valid_youtube_fallback(&load.tracks[raw_idx]).is_some()
                        && queue_has_non_navidrome_youtube(&load.tracks, raw_idx)
                        && !queue_has_fallbackless_navidrome(&load.tracks, raw_idx)
                };
                if can_override_on_youtube
                    && let Some(yt_id) =
                        valid_youtube_fallback(&load.tracks[raw_idx]).map(str::to_owned)
                    && let Some((mut tracks, start_index, pending_slots)) =
                        portable_window_for_load(&load.tracks, raw_idx, YOUTUBE_SLUG, generation)
                {
                    let original_id = TrackId::Provider(yt_id);
                    let target = &mut tracks[start_index];
                    target.id = Some(original_id.clone());
                    target.playable = true;
                    if target.name.is_empty() {
                        target.name = resolved.track.name.clone();
                    }
                    if target.artists.is_empty() {
                        target.artists = resolved.track.artists.clone();
                    }
                    if target.album.is_empty() {
                        target.album = resolved.track.album.clone();
                    }
                    if target.duration.is_zero() {
                        target.duration = resolved.track.duration;
                    }
                    if target.meta.isrc.is_none()
                        && let Some(isrc) = resolved.track.meta.isrc.clone()
                    {
                        target.meta.edit(|meta| meta.isrc = Some(isrc));
                    }
                    let explicit_navidrome = collect_explicit_navidrome_ids(&load.tracks);
                    this.start_resolved_handoff(
                        YOUTUBE_SLUG,
                        &load,
                        raw_idx,
                        peer_id,
                        fallbacks,
                        matched_origins,
                        tracks,
                        start_index,
                        pending_slots,
                        explicit_navidrome,
                        Some((original_id, resolved)),
                        cx,
                    );
                    return;
                }

                if this.session.read(cx).is_pending() {
                    Toasts::show(Outcome::Warning, "toast-bitchord-provider-busy", cx);
                    this.report_load_error(
                        peer_id.as_deref(),
                        "Another sign-in is in progress on Sonora",
                    );
                    return;
                }

                this.pending_load = Some(PendingLoad {
                    target_slug: SUBSONIC_SLUG,
                    target_account_slug: Some(resolved.slug),
                    target_name: "Navidrome",
                    peer_id,
                    load,
                    fallbacks,
                    matched_origins,
                    tried_apple_match,
                    resolved_track: Some(resolved.track),
                    started_at: this.handoff_started,
                });
                let switch_slug = resolved.slug;
                this.session
                    .update(cx, |session, cx| session.switch(switch_slug, cx));
            })
            .ok();
        });
        self.load_task = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn try_fallback_load(
        &mut self,
        failed_slug: &'static str,
        load: &Load,
        raw_idx: usize,
        peer_id: Option<String>,
        fallbacks: &HashMap<String, String>,
        matched_origins: &HashMap<String, String>,
        tried_apple_match: bool,
        cx: &mut Context<Self>,
    ) -> bool {
        let prefer_apple = self.settings.read(cx).prefer_apple_over_youtube();
        let session = self.session.read(cx);
        if failed_slug == SUBSONIC_SLUG
            && prefer_apple
            && !tried_apple_match
            && can_use_provider(session, APPLE_SLUG)
            && (!can_use_provider(session, YOUTUBE_SLUG)
                || valid_youtube_fallback(&load.tracks[raw_idx]).is_none()
                || (settled_on(session, APPLE_SLUG) && load.tracks.len() == 1))
        {
            self.try_apple_match_load(
                load.clone(),
                raw_idx,
                peer_id,
                fallbacks.clone(),
                matched_origins.clone(),
                cx,
            );
            return true;
        }
        if matches!(failed_slug, SUBSONIC_SLUG | APPLE_SLUG) {
            return self.try_youtube_fallback(
                load,
                raw_idx,
                peer_id,
                fallbacks,
                matched_origins,
                cx,
            );
        }
        false
    }

    fn try_youtube_fallback(
        &mut self,
        load: &Load,
        raw_idx: usize,
        peer_id: Option<String>,
        fallbacks: &HashMap<String, String>,
        matched_origins: &HashMap<String, String>,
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
        self.start_load_with_fallbacks(
            fallback,
            peer_id,
            fallbacks.clone(),
            matched_origins.clone(),
            true,
            cx,
        );
        true
    }

    /// Matches an incoming YouTube or Navidrome fallback queue onto the signed-in Apple Music
    /// provider (checking protected playback readiness first), then falls back to the original
    /// track if Apple Music is unavailable or no conservative match is found.
    fn try_apple_match_load(
        &mut self,
        load: Load,
        raw_idx: usize,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        matched_origins: HashMap<String, String>,
        cx: &mut Context<Self>,
    ) {
        let (active_client, active_isrc, apple_provider) = {
            let session = self.session.read(cx);
            let active = (settled_on(session, APPLE_SLUG))
                .then(|| {
                    Some((
                        session.client()?,
                        session
                            .features_of(Shelf::Streaming)
                            .get::<dyn IsrcLookup>(),
                    ))
                })
                .flatten();
            let provider = session.stored_provider(APPLE_SLUG);
            match active {
                Some((client, isrc)) => (Some(client), isrc, provider),
                None => (None, None, provider),
            }
        };

        self.load_generation = self.load_generation.wrapping_add(1);
        let generation = self.load_generation;
        let task_peer = peer_id.clone();
        let load_for_task = load.clone();
        let fallbacks_for_task = fallbacks.clone();
        let origins_for_task = matched_origins.clone();

        let handle = self.io.spawn(async move {
            let deadline = Instant::now() + CONNECT_APPLE_MATCH_BUDGET;
            let (client, isrc) = match (active_client, apple_provider) {
                (Some(client), Some(provider)) => {
                    let remaining = remaining_budget(deadline)?;
                    if !tokio::time::timeout(remaining, provider_playback_ready(&provider))
                        .await
                        .unwrap_or(false)
                    {
                        return None;
                    }
                    (client, active_isrc)
                }
                (Some(client), None) => (client, active_isrc),
                (None, Some(provider)) => restore_provider_client_until(provider, deadline).await?,
                (None, None) => return None,
            };
            match_load_on_apple(
                load_for_task,
                raw_idx,
                client,
                isrc,
                fallbacks_for_task,
                origins_for_task,
                deadline,
            )
            .await
        });
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            let matched = handle.await.ok().flatten();
            this.update(cx, |this, cx| {
                if this.load_generation != generation {
                    return;
                }
                this.load_task = None;
                if this.handoff_started.elapsed() >= HANDOFF_SWITCH_BUDGET {
                    this.report_load_error(peer_id.as_deref(), "Handoff timed out");
                    return;
                }
                if let Some((apple_load, next_fallbacks, next_origins)) = matched {
                    log::info!(
                        "bitchord: matched {} onto Apple Music {}",
                        load.tracks[raw_idx].id,
                        apple_load.tracks[raw_idx].id
                    );
                    this.start_load_with_fallbacks(
                        apple_load,
                        peer_id,
                        next_fallbacks,
                        next_origins,
                        true,
                        cx,
                    );
                } else {
                    log::info!(
                        "bitchord: no Apple Music match for {}, falling back to original track",
                        load.tracks[raw_idx].id
                    );
                    this.start_load_with_fallbacks(
                        load,
                        peer_id,
                        fallbacks,
                        matched_origins,
                        true,
                        cx,
                    );
                }
            })
            .ok();
        });
        self.load_task = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
    }

    fn settle_pending_load(&mut self, cx: &mut Context<Self>) {
        let session = self.session.read(cx);
        if session.is_pending() {
            return;
        }
        let Some(pending) = self.pending_load.take() else {
            return;
        };
        if pending.started_at.elapsed() >= HANDOFF_SWITCH_BUDGET {
            log::warn!(
                "bitchord: dropping expired pending load for {} after {:?}",
                pending.target_slug,
                pending.started_at.elapsed()
            );
            self.report_load_error(
                pending.peer_id.as_deref(),
                format!("Timed out switching Sonora to {}", pending.target_name),
            );
            return;
        }
        let account_matches = pending
            .target_account_slug
            .is_none_or(|slug| session.provider_slug() == Some(slug));
        if settled_on(session, pending.target_slug) && account_matches && session.client().is_some()
        {
            self.resolve_and_play_load(
                pending.target_slug,
                pending.load,
                pending.peer_id,
                pending.fallbacks,
                pending.matched_origins,
                pending.tried_apple_match,
                pending.resolved_track,
                cx,
            );
        } else {
            let raw_idx = pending
                .load
                .index
                .clamp(0, pending.load.tracks.len().saturating_sub(1) as i32)
                as usize;
            if self.try_fallback_load(
                pending.target_slug,
                &pending.load,
                raw_idx,
                pending.peer_id.clone(),
                &pending.fallbacks,
                &pending.matched_origins,
                pending.tried_apple_match,
                cx,
            ) {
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

    #[allow(clippy::too_many_arguments)]
    fn resolve_and_play_load(
        &mut self,
        target_slug: &'static str,
        load: Load,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        matched_origins: HashMap<String, String>,
        tried_apple_match: bool,
        pre_resolved: Option<Track>,
        cx: &mut Context<Self>,
    ) {
        let raw_idx = load
            .index
            .clamp(0, load.tracks.len().saturating_sub(1) as i32) as usize;
        let Some(client) = self.session.read(cx).client() else {
            if self.try_fallback_load(
                target_slug,
                &load,
                raw_idx,
                peer_id.clone(),
                &fallbacks,
                &matched_origins,
                tried_apple_match,
                cx,
            ) {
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

        self.load_generation = self.load_generation.wrapping_add(1);
        let generation = self.load_generation;
        let Some((mut tracks, start_index, pending_slots)) =
            portable_window_for_load(&load.tracks, raw_idx, target_slug, generation)
        else {
            Toasts::show(Outcome::Warning, "toast-bitchord-unsupported-track", cx);
            self.report_load_error(peer_id.as_deref(), "That track cannot be played on Sonora");
            return;
        };

        if let Some(resolved_track) = pre_resolved {
            tracks[start_index] = resolved_track;
            let explicit_navidrome = if target_slug == YOUTUBE_SLUG {
                collect_explicit_navidrome_ids(&load.tracks)
            } else {
                HashMap::new()
            };
            // Defer one turn so `Playback` processes `SessionEvent::SignedIn` (`start_engine` and
            // `adopt`) before `start_resolved_handoff` replaces the queue and starts playback.
            self.settling_handoff = true;
            let this = cx.weak_entity();
            cx.defer(move |cx| {
                this.update(cx, |this, cx| {
                    this.settling_handoff = false;
                    if this.load_generation != generation {
                        return;
                    }
                    this.start_resolved_handoff(
                        target_slug,
                        &load,
                        raw_idx,
                        peer_id,
                        fallbacks,
                        matched_origins,
                        tracks,
                        start_index,
                        pending_slots,
                        explicit_navidrome,
                        None,
                        cx,
                    );
                })
                .ok();
            });
            return;
        }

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
                if this.handoff_started.elapsed() >= HANDOFF_SWITCH_BUDGET {
                    this.report_load_error(peer_id.as_deref(), "Handoff timed out");
                    return;
                }
                let Some((tracks, resolved_start)) = result else {
                    if this.try_fallback_load(
                        target_slug,
                        &load,
                        raw_idx,
                        peer_id.clone(),
                        &fallbacks,
                        &matched_origins,
                        tried_apple_match,
                        cx,
                    ) {
                        return;
                    }
                    Toasts::show(Outcome::Failed, "toast-bitchord-load-failed", cx);
                    this.report_load_error(
                        peer_id.as_deref(),
                        "Could not resolve that track on Sonora",
                    );
                    return;
                };
                let explicit_navidrome = if target_slug == YOUTUBE_SLUG {
                    collect_explicit_navidrome_ids(&load.tracks)
                } else {
                    HashMap::new()
                };
                this.start_resolved_handoff(
                    target_slug,
                    &load,
                    raw_idx,
                    peer_id,
                    fallbacks,
                    matched_origins,
                    tracks,
                    resolved_start,
                    pending_slots,
                    explicit_navidrome,
                    None,
                    cx,
                );
            })
            .ok();
        });
        self.load_task = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn start_resolved_handoff(
        &mut self,
        target_slug: &'static str,
        load: &Load,
        raw_idx: usize,
        peer_id: Option<String>,
        fallbacks: HashMap<String, String>,
        matched_origins: HashMap<String, String>,
        tracks: Vec<Track>,
        resolved_start: usize,
        pending_slots: Vec<(usize, TrackId, ConnectTrack)>,
        explicit_navidrome: HashMap<TrackId, String>,
        staged_override: Option<(TrackId, ResolvedAlternative)>,
        cx: &mut Context<Self>,
    ) {
        let mut position = Duration::from_millis(load.position_ms.max(0) as u64);
        let mut playing = load.playing;
        let repeat = repeat_from_wire(&load.repeat);
        let shuffle = load.shuffle;
        let mut handoff = load.scrobble.clone();
        if let Some(remote) = &self.remote_peer {
            if Some(remote) != peer_id.as_ref() {
                return;
            }
            let Some(latest) = self.resume_load(remote) else {
                return;
            };
            let latest_track = &latest.tracks[latest.index as usize];
            let target_id = load.tracks[raw_idx].id.as_str();
            if !wire_id_matches(&latest_track.id, target_id, &fallbacks, &matched_origins)
                && valid_youtube_fallback(latest_track) != Some(target_id)
            {
                return;
            }
            position = Duration::from_millis(latest.position_ms.max(0) as u64);
            playing = latest.playing;
            if latest.scrobble.is_some() {
                handoff = latest.scrobble;
            }
            if let Some(handle) = &self.handle {
                handle.send_release(remote, Release { stop: true });
            }
        }
        // Clear remote ownership synchronously before staging scrobble handoff and starting local
        // playback so Scrobbling never observes a stale remote owner and discards the handoff.
        self.remote_peer = None;
        self.clear_devices_phone(cx);
        self.fallback_youtube_ids = fallbacks;
        self.matched_origin_ids = matched_origins;
        self.clear_apple_bg_matching();
        for (_, placeholder, wire) in &pending_slots {
            self.apple_slots.insert(
                placeholder.clone(),
                AppleQueueSlot {
                    wire: wire.clone(),
                    unmatched: false,
                },
            );
        }
        if let Some(scrobbling) = &self.scrobbling {
            match (
                handoff,
                tracks.get(resolved_start).and_then(|t| t.id.clone()),
            ) {
                (Some(handoff), Some(track_id)) => {
                    scrobbling.update(cx, |s, _| s.stage_handoff(track_id, handoff));
                }
                _ => {
                    scrobbling.update(cx, |s, _| s.clear_pending_handoff());
                }
            }
        }
        let window = shuffle.then(|| remote_rows(tracks.clone(), resolved_start));
        self.playback.update(cx, |playback, cx| {
            playback.set_explicit_navidrome(explicit_navidrome);
            if let Some((original_id, alt)) = staged_override {
                playback.stage_override(original_id, alt);
            }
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
            self.queue.update(cx, |q, cx| {
                q.replace_remote(past, current, next, Reach::Handed, cx)
            });
        }
        if target_slug == APPLE_SLUG && !pending_slots.is_empty() {
            self.refresh_apple_window(cx);
        }
        self.sync_ticker(cx);
        self.publish_queue(true, cx);
        self.publish_state(cx);
        cx.notify();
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
                            let recently_sent = this
                                .last_state_published
                                .is_some_and(|at| at.elapsed() < MIN_TICK_PUBLISH_GAP);
                            if !recently_sent && !this.handoff_in_flight() {
                                this.publish_state(cx);
                            }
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
        self.last_state_published = Some(Instant::now());
        let playback = self.playback.read(cx);
        let session = self.session.read(cx);
        let active_override = playback.active_override();
        let mut track = playback.track().and_then(|track| {
            to_connect_track(track, session, &self.fallback_youtube_ids, active_override)
                .or_else(|| to_display_connect_track(track, session))
        });
        if let Some(wire) = &track
            && let Some(yt_id) = wire.fallback_youtube_id.as_deref()
        {
            self.fallback_youtube_ids
                .entry(wire.id.clone())
                .or_insert_with(|| yt_id.to_owned());
        }
        let duration_ms = track
            .as_ref()
            .and_then(|wire| wire.duration_ms)
            .filter(|&ms| ms > 0)
            .or_else(|| {
                playback
                    .track()
                    .map(|track| track.duration.as_millis() as i64)
                    .filter(|&ms| ms > 0)
            })
            .or_else(|| {
                self.queue
                    .read(cx)
                    .current()
                    .map(|track| track.duration.as_millis() as i64)
                    .filter(|&ms| ms > 0)
            })
            .unwrap_or(0);
        if let Some(wire) = track.as_mut()
            && duration_ms > 0
            && wire.duration_ms.unwrap_or(0) <= 0
        {
            wire.duration_ms = Some(duration_ms);
        }
        let mut position_ms = playback.live_position().as_millis().min(i64::MAX as u128) as i64;
        if duration_ms > 0 {
            position_ms = position_ms.min(duration_ms);
        }
        let source = playback
            .track()
            .and_then(|track| readable_source_name(track, session, active_override));
        let quality = match playback.state() {
            PlaybackState::Idle | PlaybackState::Failed(_) => None,
            _ => playback
                .track_signal()
                .flatten()
                .and_then(format_proven_quality),
        };
        let scrobble = self
            .scrobbling
            .as_ref()
            .and_then(|s| s.read(cx).export_handoff(cx));
        let state = WireState {
            active: track.is_some(),
            playing: is_playing_or_starting(playback),
            buffering: matches!(playback.state(), PlaybackState::Loading),
            ended: matches!(playback.state(), PlaybackState::Idle) && playback.track().is_none(),
            track,
            position_ms,
            duration_ms,
            volume: playback.volume().clamp(0.0, 1.0),
            repeat: repeat_to_wire(playback.repeat(cx)).to_owned(),
            shuffle: self.queue.read(cx).shuffle(),
            rate: 1.0,
            scrobble,
            source,
            quality,
            independent: false,
            can_request_transfer: true,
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
        let override_sig = self
            .playback
            .read(cx)
            .active_override()
            .and_then(override_wire_id);
        let sig = (
            self.queue.read(cx).revision(),
            self.session.read(cx).provider_slug(),
            override_sig,
        );
        if !force && self.last_queue_sig.as_ref() == Some(&sig) {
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
        for track in &tracks {
            if let Some(yt_id) = track.fallback_youtube_id.as_deref() {
                self.fallback_youtube_ids
                    .entry(track.id.clone())
                    .or_insert_with(|| yt_id.to_owned());
            }
        }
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
        let active_override = self.playback.read(cx).active_override();
        let current_track = queue.current()?;
        let current_wire = to_connect_track(
            current_track,
            session,
            &self.fallback_youtube_ids,
            active_override,
        )?;
        let current_uid = queue.current_uid().map(str::to_owned).unwrap_or_default();

        let past_len = queue.past().len();
        let skip_past = past_len.saturating_sub(QUEUE_BEHIND);
        let mut tracks = Vec::new();
        let mut uids = Vec::new();

        for (uid, track) in queue.past_uids().zip(queue.past()).skip(skip_past) {
            if let Some(wire) = self.wire_for_queue_track(track, session, None) {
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
            if let Some(wire) = self.wire_for_queue_track(track, session, None) {
                uids.push((uid.to_owned(), wire.id.clone()));
                tracks.push(wire);
            }
        }

        Some((tracks, current_index, uids))
    }

    fn wire_for_queue_track(
        &self,
        track: &Track,
        session: &Session,
        active_override: Option<&ActiveOverride>,
    ) -> Option<ConnectTrack> {
        if let Some(id) = track.id.as_ref()
            && let Some(slot) = self.apple_slots.get(id)
        {
            return Some(slot.wire.clone());
        }
        to_connect_track(track, session, &self.fallback_youtube_ids, active_override)
    }

    /// Follow the playhead, including shuffle and local skips. Refreshing a resolved
    /// row also notifies queue observers, so only start a batch on a new occurrence.
    fn refresh_apple_window(&mut self, cx: &mut Context<Self>) {
        if self.apple_slots.is_empty() || self.remote_peer.is_some() {
            return;
        }
        let queue = self.queue.read(cx);
        let current = queue.current_uid().map(str::to_owned);
        if current == self.matched_around {
            return;
        }
        self.matched_around = current;
        let index = queue.past().len();
        let pending = queue
            .past()
            .chain(queue.current())
            .chain(queue.upcoming())
            .enumerate()
            .filter_map(|(i, track)| {
                if i == index || i.abs_diff(index) > APPLE_BG_MATCH_LIMIT {
                    return None;
                }
                let id = track.id.as_ref()?;
                let slot = self.apple_slots.get(id)?;
                (!slot.unmatched).then(|| (i, id.clone(), slot.wire.clone()))
            })
            .collect();
        self.spawn_apple_neighbor_matching(pending, index, None, cx);
    }

    /// Up-to-[`APPLE_BG_MATCH_LIMIT`] neighboring placeholders from an Apple-only handoff are
    /// matched closest-first (`+1, -1, +2, -2, ...`) in the background after the selected track
    /// starts playing, refreshing matched rows in place so `Next`/`Previous`/positions stay intact.
    fn spawn_apple_neighbor_matching(
        &mut self,
        mut pending_slots: Vec<(usize, TrackId, ConnectTrack)>,
        raw_idx: usize,
        peer_id: Option<String>,
        cx: &mut Context<Self>,
    ) {
        if self.settings.read(cx).offline_mode() {
            return;
        }
        let (client, isrc) = {
            let session = self.session.read(cx);
            if !settled_on(session, APPLE_SLUG) {
                return;
            }
            let Some(client) = session.client() else {
                return;
            };
            let isrc = session
                .features_of(Shelf::Streaming)
                .get::<dyn IsrcLookup>();
            (client, isrc)
        };

        // Order closest-first, favoring upcoming (`raw_idx + 1`) ahead of past (`raw_idx - 1`).
        pending_slots.sort_by_key(|(idx, _, _)| (idx.abs_diff(raw_idx), *idx < raw_idx));
        pending_slots.truncate(APPLE_BG_MATCH_LIMIT);
        if pending_slots.is_empty() {
            return;
        }

        self.bg_match_generation = self.bg_match_generation.wrapping_add(1);
        let generation = self.bg_match_generation;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(TrackId, Option<Track>)>();
        let handle = self.io.spawn(async move {
            let deadline = Instant::now() + APPLE_BG_TOTAL_BUDGET;
            for (_, placeholder, wire) in pending_slots {
                let Some(remaining) = remaining_budget(deadline) else {
                    break;
                };
                let matched = match song_ref_for_connect_track(&wire) {
                    Some(song) => tokio::time::timeout(
                        remaining.min(APPLE_BG_TRACK_TIMEOUT),
                        match_on_client(&song, APPLE_SLUG, &client, isrc.as_ref()),
                    )
                    .await
                    .ok()
                    .flatten()
                    .map(|hit| hit.track),
                    None => None,
                };
                if tx.send((placeholder, matched)).is_err() {
                    break;
                }
            }
        });
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            while let Some((placeholder, matched)) = rx.recv().await {
                let keep_going = this
                    .update(cx, |this, cx| {
                        if this.bg_match_generation != generation {
                            return false;
                        }
                        this.apply_apple_slot_result(&placeholder, matched, cx);
                        true
                    })
                    .unwrap_or(false);
                if !keep_going {
                    break;
                }
            }
            let _ = this.update(cx, |this, _| {
                if this.bg_match_generation == generation {
                    this.bg_match_task = None;
                }
            });
        });
        self.bg_match_task = Some(ActiveLoad {
            peer_id,
            _task: task,
            abort,
        });
    }

    fn apply_apple_slot_result(
        &mut self,
        placeholder: &TrackId,
        matched: Option<Track>,
        cx: &mut Context<Self>,
    ) -> bool {
        let Some(slot) = self.apple_slots.get(placeholder).cloned() else {
            return false;
        };
        let Some(track) = matched else {
            log::info!(
                "bitchord: no Apple Music match for queued track '{}' ({})",
                slot.wire.title,
                slot.wire.id
            );
            if let Some(entry) = self.apple_slots.get_mut(placeholder) {
                entry.unmatched = true;
            }
            return false;
        };
        let Some(apple_wire_id) = track.provider_id().and_then(apple_track_id) else {
            if let Some(entry) = self.apple_slots.get_mut(placeholder) {
                entry.unmatched = true;
            }
            return false;
        };
        self.apple_slots.remove(placeholder);
        let original_id = slot.wire.id.clone();
        if is_youtube_id(&original_id) {
            self.fallback_youtube_ids
                .insert(apple_wire_id.clone(), original_id.clone());
        } else if let Some(yt) = valid_youtube_fallback(&slot.wire) {
            self.fallback_youtube_ids
                .insert(apple_wire_id.clone(), yt.to_owned());
        }
        if original_id != apple_wire_id {
            self.matched_origin_ids.insert(apple_wire_id, original_id);
        }
        self.queue.update(cx, |queue, cx| {
            queue.refresh(|id| (id == placeholder).then_some(&track), cx);
        });
        self.publish_queue(true, cx);
        true
    }

    /// Handles `jump` targeting an Apple-only placeholder row: reports unmatchable songs safely
    /// without breaking playback, and lazily matches still-pending rows on demand.
    fn try_lazy_apple_jump(
        &mut self,
        uid: &str,
        peer_id: Option<String>,
        cx: &mut Context<Self>,
    ) -> bool {
        let placeholder = {
            let queue = self.queue.read(cx);
            queue
                .past_uids()
                .zip(queue.past())
                .chain(queue.upcoming_uids().zip(queue.upcoming()))
                .find(|(row, _)| *row == uid)
                .and_then(|(_, track)| track.id.clone())
        };
        let Some(placeholder) = placeholder else {
            return false;
        };
        let Some(slot) = self.apple_slots.get(&placeholder).cloned() else {
            return false;
        };
        if slot.unmatched {
            Toasts::about(
                Outcome::Failed,
                "toast-track-unavailable",
                slot.wire.title.clone(),
                cx,
            );
            self.report_load_error(
                peer_id.as_deref(),
                format!("'{}' is not available on Apple Music", slot.wire.title),
            );
            return true;
        }
        if self.settings.read(cx).offline_mode() {
            Toasts::show(Outcome::Failed, "toast-offline-mode", cx);
            self.report_load_error(peer_id.as_deref(), "Sonora is in offline mode");
            return true;
        }
        let (client, isrc) = {
            let session = self.session.read(cx);
            let Some(client) = session.client().filter(|_| settled_on(session, APPLE_SLUG)) else {
                self.report_load_error(peer_id.as_deref(), "Apple Music is unavailable on Sonora");
                return true;
            };
            let isrc = session
                .features_of(Shelf::Streaming)
                .get::<dyn IsrcLookup>();
            (client, isrc)
        };
        let Some(song) = song_ref_for_connect_track(&slot.wire) else {
            if let Some(entry) = self.apple_slots.get_mut(&placeholder) {
                entry.unmatched = true;
            }
            self.report_load_error(
                peer_id.as_deref(),
                "That track is not available on Apple Music",
            );
            return true;
        };

        self.load_generation = self.load_generation.wrapping_add(1);
        let generation = self.load_generation;
        let uid = uid.to_owned();
        let task_peer = peer_id.clone();
        let handle = self.io.spawn(async move {
            tokio::time::timeout(
                CONNECT_APPLE_MATCH_BUDGET,
                match_on_client(&song, APPLE_SLUG, &client, isrc.as_ref()),
            )
            .await
            .ok()
            .flatten()
            .map(|hit| hit.track)
        });
        let abort = handle.abort_handle();
        let task = cx.spawn(async move |this, cx| {
            let matched = handle.await.ok().flatten();
            this.update(cx, |this, cx| {
                if this.load_generation != generation {
                    return;
                }
                this.load_task = None;
                // Background matching may have resolved this same occurrence first.
                if this.apply_apple_slot_result(&placeholder, matched, cx)
                    || (!this.apple_slots.contains_key(&placeholder)
                        && this.queue.read(cx).position(&uid).is_some())
                {
                    this.playback
                        .update(cx, |playback, cx| playback.play_queue(&uid, cx));
                    this.publish_queue(true, cx);
                    this.publish_state(cx);
                } else {
                    Toasts::about(
                        Outcome::Failed,
                        "toast-track-unavailable",
                        slot.wire.title.clone(),
                        cx,
                    );
                    this.report_load_error(
                        peer_id.as_deref(),
                        format!("'{}' is not available on Apple Music", slot.wire.title),
                    );
                }
            })
            .ok();
        });
        self.load_task = Some(ActiveLoad {
            peer_id: task_peer,
            _task: task,
            abort,
        });
        true
    }
}

/// Matches only the selected track of an incoming queue onto Apple Music within `deadline` so
/// current playback starts promptly without blocking behind neighbor searches. Returns `None` if
/// the selected track has no conservative match or the budget expires.
async fn match_load_on_apple(
    load: Load,
    raw_idx: usize,
    client: Arc<dyn MusicApi>,
    isrc: Option<Arc<dyn IsrcLookup>>,
    mut fallbacks: HashMap<String, String>,
    mut origins: HashMap<String, String>,
    deadline: Instant,
) -> Option<(Load, HashMap<String, String>, HashMap<String, String>)> {
    let target = load.tracks.get(raw_idx)?;
    let target_song = song_ref_for_connect_track(target)?;
    let remaining = remaining_budget(deadline)?;
    let target_hit = tokio::time::timeout(
        remaining,
        match_on_client(&target_song, APPLE_SLUG, &client, isrc.as_ref()),
    )
    .await
    .ok()
    .flatten()?;
    let mut tracks = load.tracks;
    apply_apple_match(
        &mut tracks[raw_idx],
        &target_hit.track,
        &mut fallbacks,
        &mut origins,
    )?;

    Some((
        Load {
            tracks,
            index: raw_idx as i32,
            position_ms: load.position_ms,
            playing: load.playing,
            repeat: load.repeat,
            shuffle: load.shuffle,
            scrobble: load.scrobble,
        },
        fallbacks,
        origins,
    ))
}

fn apply_apple_match(
    slot: &mut ConnectTrack,
    matched: &Track,
    fallbacks: &mut HashMap<String, String>,
    origins: &mut HashMap<String, String>,
) -> Option<()> {
    let apple_id = apple_track_id(matched.provider_id()?)?;
    let original_id = slot.id.clone();
    let yt_fallback = if is_youtube_id(&original_id) {
        Some(original_id.clone())
    } else {
        valid_youtube_fallback(slot).map(str::to_owned)
    };
    if let Some(yt) = &yt_fallback {
        fallbacks.insert(apple_id.clone(), yt.clone());
    }
    if original_id != apple_id {
        origins.insert(apple_id.clone(), original_id);
    }
    slot.id = apple_id;
    slot.fallback_youtube_id = yt_fallback;
    if let Some(isrc) = matched
        .meta
        .isrc
        .as_deref()
        .and_then(Isrc::read)
        .map(String::from)
    {
        slot.isrc = Some(isrc);
    }
    if !matched.name.is_empty() {
        slot.title = matched.name.clone();
    }
    if !matched.artists.is_empty() {
        slot.artist = matched.artists.to_string();
    }
    if !matched.album.is_empty() {
        slot.album = Some(matched.album.to_string());
    }
    if !matched.duration.is_zero() {
        slot.duration_ms = Some(matched.duration.as_millis() as i64);
    }
    if let Some(cover) = matched.cover.as_deref() {
        slot.thumbnail = Some(cover.to_owned());
    }
    slot.explicit = matched.explicit;
    Some(())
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
        || session.stored_provider(slug).is_some()
}

fn valid_youtube_fallback(track: &ConnectTrack) -> Option<&str> {
    track
        .fallback_youtube_id
        .as_deref()
        .filter(|id| is_youtube_id(id))
}

fn collect_fallback_ids(load: &Load) -> HashMap<String, String> {
    load.tracks
        .iter()
        .filter(|track| {
            parse_navidrome_id(&track.id).is_some() || parse_apple_id(&track.id).is_some()
        })
        .filter_map(|track| {
            valid_youtube_fallback(track).map(|yt_id| (track.id.clone(), yt_id.to_owned()))
        })
        .collect()
}

/// Rewrites a `navidrome:` or `apple:` load onto YouTube when the target track carries a valid
/// fallback id, preserving `isrc` and other track metadata.
fn build_fallback_load(load: &Load, raw_idx: usize) -> Option<Load> {
    let target = load.tracks.get(raw_idx)?;
    if parse_navidrome_id(&target.id).is_none() && parse_apple_id(&target.id).is_none() {
        return None;
    }
    valid_youtube_fallback(target)?;
    let tracks = load
        .tracks
        .iter()
        .map(|track| {
            let mut next = track.clone();
            if (parse_navidrome_id(&next.id).is_some() || parse_apple_id(&next.id).is_some())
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
        scrobble: load.scrobble.clone(),
    })
}

fn wire_id_matches(
    entry_wire_id: &str,
    wanted_id: &str,
    fallback_youtube_ids: &HashMap<String, String>,
    matched_origin_ids: &HashMap<String, String>,
) -> bool {
    if entry_wire_id == wanted_id {
        return true;
    }
    let entry_fb = fallback_youtube_ids.get(entry_wire_id).map(String::as_str);
    let wanted_fb = fallback_youtube_ids.get(wanted_id).map(String::as_str);
    if wanted_fb == Some(entry_wire_id)
        || entry_fb == Some(wanted_id)
        || (entry_fb.is_some() && entry_fb == wanted_fb)
    {
        return true;
    }
    matched_origin_ids
        .get(entry_wire_id)
        .is_some_and(|origin| origin == wanted_id)
        || matched_origin_ids
            .get(wanted_id)
            .is_some_and(|origin| origin == entry_wire_id)
}

/// Resolves a `jump` control against the last published `(uid, wire_id)` window without trusting
/// a stale `index` when an `id` is supplied.
fn resolve_jump_uid(
    queue_uids: &[(String, String)],
    control_id: Option<&str>,
    control_index: Option<i32>,
    fallback_youtube_ids: &HashMap<String, String>,
    matched_origin_ids: &HashMap<String, String>,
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
        && wire_id_matches(wire_id, wanted, fallback_youtube_ids, matched_origin_ids)
    {
        return Some(uid.clone());
    }
    let matches = queue_uids.iter().enumerate().filter(|(_, (_, wire_id))| {
        wire_id_matches(wire_id, wanted, fallback_youtube_ids, matched_origin_ids)
    });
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
    } else if parse_apple_id(wire_id).is_some() {
        Some(APPLE_SLUG)
    } else if is_youtube_id(wire_id) {
        Some(YOUTUBE_SLUG)
    } else {
        None
    }
}

fn provider_label(slug: &'static str) -> &'static str {
    match slug {
        SUBSONIC_SLUG => "Subsonic / Navidrome",
        APPLE_SLUG => "Apple Music",
        YOUTUBE_SLUG => "YouTube Music",
        other => other,
    }
}

fn provider_id_for_slug(wire_id: &str, slug: &str) -> Option<String> {
    match music::credentials::kind(slug) {
        SUBSONIC_SLUG => parse_navidrome_id(wire_id).map(str::to_owned),
        APPLE_SLUG => parse_apple_id(wire_id).map(str::to_owned),
        YOUTUBE_SLUG => is_youtube_id(wire_id).then(|| wire_id.to_owned()),
        _ => None,
    }
}

fn override_wire_id(ov: &ActiveOverride) -> Option<String> {
    let raw_id = ov.substitute.provider_id()?;
    match ov.kind {
        APPLE_SLUG => apple_track_id(raw_id),
        SUBSONIC_SLUG => Some(navidrome_track_id(raw_id)),
        _ => None,
    }
}

/// Like [`portable_window`], and on `APPLE_SLUG` also preserves non-Apple portable neighbor rows
/// as `playable = false` placeholders so original positions and `Next`/`Previous` survive until
/// background or lazy matching upgrades them to Apple catalog tracks.
#[allow(clippy::type_complexity)]
fn portable_window_for_load(
    songs: &[ConnectTrack],
    index: usize,
    slug: &str,
    generation: u64,
) -> Option<(Vec<Track>, usize, Vec<(usize, TrackId, ConnectTrack)>)> {
    let apple = music::credentials::kind(slug) == APPLE_SLUG;
    let mut tracks = Vec::new();
    let mut start = None;
    let mut pending = Vec::new();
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
        } else if track.id.is_none() && apple && i != index && is_portable_id(&song.id) {
            let placeholder = TrackId::Provider(format!("connect-apple-slot-{generation}-{i}"));
            track.id = Some(placeholder.clone());
            track.playable = false;
            pending.push((i, placeholder, song.clone()));
        }
        if track.id.is_some() {
            if i == index {
                start = Some(tracks.len());
            }
            tracks.push(track);
        }
    }
    Some((tracks, start?, pending))
}

/// Keep every portable neighbor, including repeated occurrences, without waiting
/// for a network lookup per row. Only the selected track needs resolving now.
fn portable_window(
    songs: &[ConnectTrack],
    index: usize,
    slug: &str,
) -> Option<(Vec<Track>, usize)> {
    let (tracks, start, _) = portable_window_for_load(songs, index, slug, 0)?;
    Some((tracks, start))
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
    tracks: Vec<Track>,
    index: usize,
) -> Option<(Vec<Track>, usize)> {
    resolve_handoff_tracks_with_timeout(client, tracks, index, HANDOFF_TRACK_TIMEOUT).await
}

async fn resolve_handoff_tracks_with_timeout(
    client: std::sync::Arc<dyn MusicApi>,
    mut tracks: Vec<Track>,
    index: usize,
    timeout: Duration,
) -> Option<(Vec<Track>, usize)> {
    let wire_isrc = tracks.get(index)?.meta.isrc.clone();
    let id = tracks.get(index)?.provider_id()?;
    let resolved = match tokio::time::timeout(timeout, client.track(id)).await {
        Ok(result) => result.ok(),
        Err(_) => {
            log::warn!(
                "bitchord: timed out resolving track {id} within {}s handoff budget",
                timeout.as_secs()
            );
            return None;
        }
    };
    let mut target = resolved.filter(|track| track.playable)?;
    // Preserve ISRC sent on the Connect wire when the target provider's track metadata omits it
    // (for example YouTube tracks that will subsequently be matched onto Apple Music).
    if target.meta.isrc.is_none()
        && let Some(isrc) = wire_isrc
    {
        target.meta.edit(|meta| meta.isrc = Some(isrc));
    }
    tracks[index] = target;
    Some((tracks, index))
}

fn to_connect_track(
    track: &Track,
    session: &Session,
    fallback_youtube_ids: &HashMap<String, String>,
    active_override: Option<&ActiveOverride>,
) -> Option<ConnectTrack> {
    let id = track.id.as_ref()?;
    if id.is_local() {
        return None;
    }
    let raw_id = TrackId::provider(id)?;

    if let Some(ov) = active_override.filter(|ov| &ov.original_id == id)
        && let Some(wire_id) = override_wire_id(ov)
    {
        let sub = &ov.substitute;
        let artist_id = sub
            .artist_refs
            .first()
            .and_then(|artist| artist.id.as_ref())
            .filter(|id| Shelf::of(id) == Shelf::Streaming)
            .map(|id| id.as_str().to_owned());
        let album = (!sub.album.is_empty())
            .then(|| sub.album.to_string())
            .or_else(|| (!track.album.is_empty()).then(|| track.album.to_string()));
        let album_id = sub
            .album_id
            .as_ref()
            .filter(|id| Shelf::of(id) == Shelf::Streaming)
            .map(|id| id.as_str().to_owned());
        let duration = if !sub.duration.is_zero() {
            sub.duration
        } else {
            track.duration
        };
        let duration_ms = (!duration.is_zero()).then_some(duration.as_millis() as i64);
        let thumbnail = match ov.kind {
            APPLE_SLUG => sub.cover.as_deref().map(str::to_owned),
            _ => None,
        }
        .or_else(|| {
            track
                .cover
                .as_deref()
                .filter(|_| session.public_art())
                .map(str::to_owned)
        });
        let fallback_youtube_id = if is_youtube_id(raw_id) {
            Some(raw_id.to_owned())
        } else {
            fallback_youtube_ids.get(&wire_id).cloned()
        };
        let isrc = sub
            .meta
            .isrc
            .as_deref()
            .or(track.meta.isrc.as_deref())
            .and_then(Isrc::read)
            .map(String::from);
        return Some(ConnectTrack {
            id: wire_id,
            title: if sub.name.is_empty() {
                track.name.clone()
            } else {
                sub.name.clone()
            },
            artist: if sub.artists.is_empty() {
                track.artists.to_string()
            } else {
                sub.artists.to_string()
            },
            artist_id,
            album,
            album_id,
            duration_ms,
            thumbnail,
            explicit: sub.explicit || track.explicit,
            video: false,
            fallback_youtube_id,
            isrc,
        });
    }

    let wire_id = match music::credentials::kind(session.provider_slug()?) {
        SUBSONIC_SLUG => navidrome_track_id(raw_id),
        APPLE_SLUG => apple_track_id(raw_id)?,
        YOUTUBE_SLUG if is_youtube_id(raw_id) => raw_id.to_owned(),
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
    let isrc = track
        .meta
        .isrc
        .as_deref()
        .and_then(Isrc::read)
        .map(String::from);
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
        isrc,
    })
}

fn build_resume_load(
    track: ConnectTrack,
    queue: Option<WireQueue>,
    position_ms: i64,
    scrobble: Option<ScrobbleHandoff>,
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
            scrobble,
        };
    }
    Load {
        tracks: vec![track],
        index: 0,
        position_ms,
        playing: state.playing && !state.ended,
        repeat: state.repeat.clone(),
        shuffle: state.shuffle,
        scrobble,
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

/// Display-only `ConnectTrack` for playing desktop tracks whose provider is not portable across
/// devices (such as local files, Apple personal library uploads `i.*`, Spotify, or Tidal), so a
/// paired phone still receives accurate track metadata, duration, and seek position without
/// exposing local filesystem paths or falsely marking the track portable.
fn to_display_connect_track(track: &Track, session: &Session) -> Option<ConnectTrack> {
    let id = track.id.as_ref()?;
    let wire_id = match id {
        TrackId::Local(raw) => format!("local:{:016x}", fnv1a_64(raw.to_string_lossy().as_bytes())),
        TrackId::Provider(raw) => {
            let kind = session
                .provider_slug()
                .map(music::credentials::kind)
                .unwrap_or("track");
            format!("{kind}:{raw}")
        }
        TrackId::Station(raw) => format!("station:{:016x}", fnv1a_64(raw.as_bytes())),
    };
    let album = (!track.album.is_empty()).then(|| track.album.to_string());
    let duration_ms = (!track.duration.is_zero()).then_some(track.duration.as_millis() as i64);
    let thumbnail = track
        .cover
        .as_deref()
        .filter(|_| !id.is_local() && session.public_art())
        .map(str::to_owned);
    let isrc = track
        .meta
        .isrc
        .as_deref()
        .and_then(Isrc::read)
        .map(String::from);
    Some(ConnectTrack {
        id: wire_id,
        title: track.name.clone(),
        artist: track.artists.to_string(),
        artist_id: None,
        album,
        album_id: None,
        duration_ms,
        thumbnail,
        explicit: track.explicit,
        video: false,
        fallback_youtube_id: None,
        isrc,
    })
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Human-readable provider name for the actual serving audio source (never server URLs, account
/// labels, or secrets).
fn readable_source_name(
    track: &Track,
    session: &Session,
    active_override: Option<&ActiveOverride>,
) -> Option<String> {
    let id = track.id.as_ref()?;
    if id.is_local() {
        return Some("Local Files".to_owned());
    }
    if id.is_station() {
        return Some("Radio".to_owned());
    }
    if let Some(ov) = active_override.filter(|ov| &ov.original_id == id) {
        return Some(readable_provider_kind(ov.kind).to_owned());
    }
    if let Some(slug) = session.provider_slug() {
        return Some(readable_provider_kind(music::credentials::kind(slug)).to_owned());
    }
    session.provider_name().map(str::to_owned)
}

fn readable_provider_kind(kind: &str) -> &'static str {
    match kind {
        SUBSONIC_SLUG => "Navidrome",
        YOUTUBE_SLUG => "YouTube",
        APPLE_SLUG => "Apple Music",
        "spotify" => "Spotify",
        "tidal" => "Tidal",
        "deezer" => "Deezer",
        "jellyfin" => "Jellyfin",
        "plex" => "Plex",
        "soundcloud" => "SoundCloud",
        "local" => "Local Files",
        _ => "Streaming",
    }
}

/// Formats ONLY proven current decoder format/codec from [`TrackSignal`], returning `None` when
/// unknown or unrecognized (never guessed from provider or track metadata).
fn format_proven_quality(signal: &TrackSignal) -> Option<String> {
    let encoding = signal.encoding?;
    match encoding {
        Encoding::Flac { depth, rate } => {
            let eff_rate = if rate > 0 { rate } else { signal.rate };
            Some(format_lossless("FLAC", depth, eff_rate))
        }
        Encoding::Alac { depth } => Some(format_lossless("ALAC", depth, signal.rate)),
        Encoding::Pcm { depth } => Some(format_lossless("PCM", depth, signal.rate)),
        Encoding::Aac { kbps } => Some(format_lossy("AAC", kbps)),
        Encoding::Opus { kbps } => Some(format_lossy("Opus", kbps)),
        Encoding::Vorbis { kbps } => Some(format_lossy("Vorbis", kbps)),
        Encoding::Mp3 { kbps } => Some(format_lossy("MP3", kbps)),
        Encoding::Other => None,
    }
}

fn format_lossless(codec: &str, depth: u8, rate: u32) -> String {
    let mut parts = vec![codec.to_owned()];
    if depth > 0 {
        parts.push(format!("{depth}-bit"));
    }
    if let Some(khz) = format_khz(rate) {
        parts.push(khz);
    }
    parts.join(" · ")
}

fn format_lossy(codec: &str, kbps: u32) -> String {
    match kbps > 0 {
        true => format!("{codec} · {kbps} kbps"),
        false => codec.to_owned(),
    }
}

fn format_khz(rate: u32) -> Option<String> {
    if rate == 0 {
        return None;
    }
    Some(match rate % 1000 {
        0 => format!("{} kHz", rate / 1000),
        _ => format!("{:.1} kHz", f64::from(rate) / 1000.0),
    })
}

fn collect_explicit_navidrome_ids(tracks: &[ConnectTrack]) -> HashMap<TrackId, String> {
    tracks
        .iter()
        .filter_map(|track| {
            let navi_id = parse_navidrome_id(&track.id)?;
            let yt_id = valid_youtube_fallback(track)?;
            Some((TrackId::Provider(yt_id.to_owned()), navi_id.to_owned()))
        })
        .collect()
}

fn queue_has_non_navidrome_youtube(tracks: &[ConnectTrack], index: usize) -> bool {
    tracks
        .iter()
        .enumerate()
        .take(index.saturating_add(QUEUE_AHEAD + 1))
        .skip(index.saturating_sub(QUEUE_BEHIND))
        .any(|(_, track)| parse_navidrome_id(&track.id).is_none() && is_youtube_id(&track.id))
}

fn queue_has_fallbackless_navidrome(tracks: &[ConnectTrack], index: usize) -> bool {
    tracks
        .iter()
        .enumerate()
        .take(index.saturating_add(QUEUE_AHEAD + 1))
        .skip(index.saturating_sub(QUEUE_BEHIND))
        .any(|(_, track)| {
            parse_navidrome_id(&track.id).is_some() && valid_youtube_fallback(track).is_none()
        })
}

fn normalized_track_identity_matches(a: &ConnectTrack, b: &ConnectTrack) -> bool {
    let title_a = a.title.trim().to_ascii_lowercase();
    let title_b = b.title.trim().to_ascii_lowercase();
    if title_a.is_empty() || title_a != title_b {
        return false;
    }
    let clean = |s: &str| {
        let s = s.trim();
        let s = if s.len() > 8 && s[s.len() - 8..].eq_ignore_ascii_case(" - topic") {
            s[..s.len() - 8].trim_end()
        } else {
            s
        };
        s.to_ascii_lowercase()
    };
    let artist_a = clean(&a.artist);
    let artist_b = clean(&b.artist);
    !artist_a.is_empty() && artist_a == artist_b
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
            isrc: None,
        }
    }

    #[test]
    fn additional_accounts_keep_their_provider_track_ids() {
        assert_eq!(
            provider_id_for_slug("navidrome:42", "subsonic-2").as_deref(),
            Some("42")
        );
        assert_eq!(provider_id_for_slug("navidrome:42", "youtube-3"), None);
        assert_eq!(
            provider_id_for_slug("apple:1440857781", "apple").as_deref(),
            Some("1440857781")
        );
        assert_eq!(provider_id_for_slug("apple:i.abc", "apple"), None);
        assert_eq!(provider_id_for_slug("apple:1440857781", "youtube"), None);
        assert_eq!(target_provider_slug("apple:1440857781"), Some(APPLE_SLUG));
        assert_eq!(target_provider_slug("apple:i.abc"), None);
    }

    #[test]
    fn build_fallback_load_rewrites_navidrome_and_apple_tracks_preserving_isrc() {
        let mut navi = track("navidrome:1", Some("dQw4w9WgXcQ"));
        navi.isrc = Some("GBARL9300135".into());
        let mut apple_t = track("apple:1440857781", Some("dQw4w9WgXcQ"));
        apple_t.isrc = Some("GBARL9300135".into());
        let load = Load {
            tracks: vec![
                navi,
                track("navidrome:2", None),
                track("navidrome:3", Some("navidrome:99")),
                track("abc_123-XYZ", None),
                apple_t,
                track("apple:999", Some("apple:888")),
            ],
            index: 0,
            position_ms: 4200,
            playing: true,
            repeat: "all".into(),
            shuffle: true,
            scrobble: Some(ScrobbleHandoff {
                listened_ms: 84_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec!["lastfm".into()],
            }),
        };
        let fallbacks = collect_fallback_ids(&load);
        assert_eq!(fallbacks.len(), 2);
        assert_eq!(
            fallbacks.get("navidrome:1").map(String::as_str),
            Some("dQw4w9WgXcQ")
        );
        assert_eq!(
            fallbacks.get("apple:1440857781").map(String::as_str),
            Some("dQw4w9WgXcQ")
        );

        let rewritten = build_fallback_load(&load, 0).expect("fallback load");
        assert_eq!(rewritten.index, 0);
        assert_eq!(rewritten.position_ms, 4200);
        assert_eq!(rewritten.tracks[0].id, "dQw4w9WgXcQ");
        assert_eq!(rewritten.tracks[0].fallback_youtube_id, None);
        assert_eq!(rewritten.tracks[0].isrc.as_deref(), Some("GBARL9300135"));
        assert_eq!(rewritten.tracks[1].id, "navidrome:2");
        assert_eq!(rewritten.tracks[2].id, "navidrome:3");
        assert_eq!(rewritten.tracks[3].id, "abc_123-XYZ");
        assert_eq!(rewritten.tracks[4].id, "dQw4w9WgXcQ");
        assert_eq!(rewritten.tracks[4].isrc.as_deref(), Some("GBARL9300135"));
        assert_eq!(rewritten.tracks[5].id, "apple:999");

        let rewritten_apple = build_fallback_load(&load, 4).expect("apple fallback load");
        assert_eq!(rewritten_apple.index, 4);
        assert_eq!(rewritten_apple.tracks[4].id, "dQw4w9WgXcQ");
        assert_eq!(
            rewritten_apple.tracks[4].isrc.as_deref(),
            Some("GBARL9300135")
        );

        let (tracks, start) =
            portable_window(&rewritten.tracks, 0, YOUTUBE_SLUG).expect("filtered");
        let ids: Vec<_> = tracks.iter().filter_map(Track::provider_id).collect();
        assert_eq!(ids, vec!["dQw4w9WgXcQ", "abc_123-XYZ", "dQw4w9WgXcQ"]);
        assert_eq!(tracks[0].meta.isrc.as_deref(), Some("GBARL9300135"));
        assert_eq!(start, 0);

        assert!(build_fallback_load(&load, 1).is_none());
        assert!(build_fallback_load(&load, 2).is_none());
        assert!(build_fallback_load(&load, 3).is_none());
        assert!(build_fallback_load(&load, 5).is_none());
    }

    #[test]
    fn resolve_jump_uid_guards_against_shifted_indices_and_supports_fallbacks() {
        let queue = vec![
            ("u0".into(), "apple:1440857781".into()),
            ("u1".into(), "abc_123-XYZ".into()),
            ("u2".into(), "dQw4w9WgXcQ".into()),
            ("u3".into(), "apple:999999".into()),
        ];
        let mut fallbacks = HashMap::new();
        fallbacks.insert("navidrome:1".into(), "dQw4w9WgXcQ".into());
        fallbacks.insert("apple:1440857781".into(), "dQw4w9WgXcQ".into());
        let mut origins = HashMap::new();
        origins.insert("apple:999999".into(), "navidrome:2".into());

        // Exact match at index.
        assert_eq!(
            resolve_jump_uid(&queue, Some("abc_123-XYZ"), Some(1), &fallbacks, &origins),
            Some("u1".into())
        );
        // Shifted index finds closest matching wire id (including apple <-> youtube alias).
        assert_eq!(
            resolve_jump_uid(&queue, Some("dQw4w9WgXcQ"), Some(3), &fallbacks, &origins),
            Some("u2".into())
        );
        // Matches across 3-way navidrome <-> youtube <-> apple aliases.
        assert_eq!(
            resolve_jump_uid(&queue, Some("navidrome:1"), Some(0), &fallbacks, &origins),
            Some("u0".into())
        );
        assert_eq!(
            resolve_jump_uid(&queue, Some("navidrome:1"), Some(3), &fallbacks, &origins),
            Some("u2".into())
        );
        assert_eq!(
            resolve_jump_uid(
                &queue,
                Some("apple:1440857781"),
                Some(0),
                &fallbacks,
                &origins
            ),
            Some("u0".into())
        );
        // Matches via matched_origin_ids even when there is no YouTube fallback.
        assert_eq!(
            resolve_jump_uid(&queue, Some("navidrome:2"), Some(3), &fallbacks, &origins),
            Some("u3".into())
        );
        // Does not blindly trust index when id does not exist.
        assert_eq!(
            resolve_jump_uid(&queue, Some("missing_123"), Some(1), &fallbacks, &origins),
            None
        );
        // Empty string id is still Some(""), so do not jump blindly to index.
        assert_eq!(
            resolve_jump_uid(&queue, Some(""), Some(1), &fallbacks, &origins),
            None
        );
        // Falls back to raw index only when id is None.
        assert_eq!(
            resolve_jump_uid(&queue, None, Some(1), &fallbacks, &origins),
            Some("u1".into())
        );
        assert_eq!(
            resolve_jump_uid(&queue, None, Some(-1), &fallbacks, &origins),
            None
        );
        assert_eq!(
            resolve_jump_uid(&queue, None, Some(9), &fallbacks, &origins),
            None
        );
    }

    #[test]
    fn paused_handoff_preserves_the_second_occurrence_and_the_whole_window() {
        let tracks: Vec<_> = (0..100).map(|_| track("abc_123-XYZ", None)).collect();
        let queue = WireQueue {
            tracks: tracks.clone(),
            index: 12,
            edit: false,
        };
        let load = build_resume_load(
            tracks[12].clone(),
            Some(queue),
            4800,
            None,
            &WireState::default(),
        );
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
            scrobble: None,
            ..WireState::default()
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

    #[test]
    fn estimated_scrobble_handoff_extrapolates_clamps_and_freezes_when_not_playing() {
        let base_time = Instant::now();
        let later = base_time + Duration::from_millis(5_000);
        let mut phone = ConnectedPhone {
            id: "peer-a".into(),
            name: "Phone".into(),
            platform: "android".into(),
            form: "phone".into(),
            host: "127.0.0.1".into(),
            port: 47231,
            state: Some(WireState {
                active: true,
                playing: true,
                buffering: false,
                ended: false,
                track: Some(track("dQw4w9WgXcQ", None)),
                position_ms: 84_000,
                duration_ms: 90_000,
                volume: 1.0,
                repeat: "off".into(),
                shuffle: false,
                rate: 1.0,
                scrobble: Some(ScrobbleHandoff {
                    listened_ms: 84_000,
                    started_at_ms: 1_700_000_000_000,
                    credited: vec!["lastfm".into()],
                }),
                ..WireState::default()
            }),
            state_at: Some(base_time),
            queue: None,
        };

        let extrapolated = phone.estimated_scrobble_handoff_at(later).unwrap();
        assert_eq!(extrapolated.listened_ms, 89_000);
        assert_eq!(extrapolated.started_at_ms, 1_700_000_000_000);
        assert_eq!(extrapolated.credited, vec!["lastfm"]);

        // Clamps to duration_ms when elapsed exceeds remaining track length.
        let clamped = phone
            .estimated_scrobble_handoff_at(base_time + Duration::from_millis(20_000))
            .unwrap();
        assert_eq!(clamped.listened_ms, 90_000);

        // Buffering, paused, and ended freeze listened_ms without extrapolating.
        phone.state.as_mut().unwrap().buffering = true;
        assert_eq!(
            phone
                .estimated_scrobble_handoff_at(later)
                .unwrap()
                .listened_ms,
            84_000
        );
        phone.state.as_mut().unwrap().buffering = false;
        phone.state.as_mut().unwrap().playing = false;
        assert_eq!(
            phone
                .estimated_scrobble_handoff_at(later)
                .unwrap()
                .listened_ms,
            84_000
        );
        phone.state.as_mut().unwrap().playing = true;
        phone.state.as_mut().unwrap().ended = true;
        assert_eq!(
            phone
                .estimated_scrobble_handoff_at(later)
                .unwrap()
                .listened_ms,
            84_000
        );

        // Empty handoff (0ms listened and no credits) returns None.
        phone.state.as_mut().unwrap().scrobble = Some(ScrobbleHandoff {
            listened_ms: 0,
            started_at_ms: 0,
            credited: vec![],
        });
        assert!(phone.estimated_scrobble_handoff_at(later).is_none());
    }

    #[test]
    fn fallback_and_resume_loads_preserve_scrobble_handoff() {
        let handoff = ScrobbleHandoff {
            listened_ms: 84_000,
            started_at_ms: 1_700_000_000_000,
            credited: vec!["lastfm".into()],
        };
        let original = Load {
            tracks: vec![track("navidrome:42", Some("dQw4w9WgXcQ"))],
            index: 0,
            position_ms: 84_000,
            playing: true,
            repeat: "off".into(),
            shuffle: false,
            scrobble: Some(handoff.clone()),
        };
        let fallback = build_fallback_load(&original, 0).expect("fallback load");
        assert_eq!(fallback.scrobble, Some(handoff.clone()));

        let state = WireState {
            active: true,
            playing: true,
            scrobble: Some(handoff.clone()),
            ..WireState::default()
        };
        let resumed = build_resume_load(
            track("dQw4w9WgXcQ", None),
            None,
            84_000,
            Some(handoff.clone()),
            &state,
        );
        assert_eq!(resumed.scrobble, Some(handoff));
    }

    #[test]
    fn format_proven_quality_formats_known_codecs_and_returns_none_for_unknown() {
        let signal = |encoding: Option<Encoding>, rate: u32| TrackSignal {
            encoding,
            converted: None,
            rate,
            channels: 2,
            normalisation: music::Normalisation::Off,
            direct: false,
        };
        assert_eq!(
            format_proven_quality(&signal(
                Some(Encoding::Flac {
                    depth: 24,
                    rate: 96_000
                }),
                96_000
            ))
            .as_deref(),
            Some("FLAC · 24-bit · 96 kHz")
        );
        assert_eq!(
            format_proven_quality(&signal(
                Some(Encoding::Flac {
                    depth: 16,
                    rate: 44_100
                }),
                44_100
            ))
            .as_deref(),
            Some("FLAC · 16-bit · 44.1 kHz")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Alac { depth: 24 }), 48_000)).as_deref(),
            Some("ALAC · 24-bit · 48 kHz")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Pcm { depth: 16 }), 44_100)).as_deref(),
            Some("PCM · 16-bit · 44.1 kHz")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Aac { kbps: 256 }), 44_100)).as_deref(),
            Some("AAC · 256 kbps")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Opus { kbps: 128 }), 48_000)).as_deref(),
            Some("Opus · 128 kbps")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Opus { kbps: 0 }), 48_000)).as_deref(),
            Some("Opus")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Mp3 { kbps: 320 }), 44_100)).as_deref(),
            Some("MP3 · 320 kbps")
        );
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Vorbis { kbps: 160 }), 44_100)).as_deref(),
            Some("Vorbis · 160 kbps")
        );
        // Unknown or unrecognized decoder format must always be None (null on wire), never faked.
        assert_eq!(
            format_proven_quality(&signal(Some(Encoding::Other), 44_100)),
            None
        );
        assert_eq!(format_proven_quality(&signal(None, 96_000)), None);
    }
}

#[cfg(test)]
mod transport_test;

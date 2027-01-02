//! Scrobbling
//!
//! One entity drives every service at once. [`Scrobbling`] holds a [`ScrobbleRow`] per service, follows
//! [`Playback`] and fans the same listen out to whichever rows are linked and turned on. The
//! provider the track came from hears about it too, so a server such as Navidrome keeps its own
//! play counts and now-playing list. A listen waits in a backlog until its service takes it, so
//! one made offline is sent once the service can be reached.

use std::collections::BTreeSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use archive::backlog::{self, Backlog, Submit};
use bitchord_connect::ScrobbleHandoff;
use futures::future::join_all;
use gpui::{App, Context, Entity, SharedString, Task};
use logic::connect::collection_of;
use logic::heard::Heard;
use music::connect::Collection;
use music::{Cause, MusicApi, Report, Stream, Track, TrackId};
use scrobble::relay::{
    BEAT, NEAR_END, Now, Reported, Told, Verdict, played, send_reports, source, tell,
};
use scrobble::{self, Account, KeyRefused, Link, Play, Secret, Service, Source};
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle};

use storage::Database;

use crate::playback::PlaybackEvent;
use crate::{
    AppSettings, Io, Library, LibraryEvent, Network, Outcome, Playback, PlaybackState,
    QueuePosition, Reconnected, Reloaded, Session, SessionEvent, Shelf, Toast, Toasts, join,
};

/// How long a staged cross-device handoff remains valid waiting for its matching track to start.
const HANDOFF_TTL: Duration = Duration::from_secs(30);
/// Earliest plausible wall-clock start timestamp (2002-10-01 UTC) accepted from a handoff.
const MIN_HANDOFF_STARTED_AT_MS: i64 = 1_033_430_400_000;
/// Maximum listened duration accepted from a handoff when track duration is unknown.
const MAX_UNKNOWN_DURATION_HANDOFF_MS: u64 = 24 * 60 * 60 * 1000;

/// One-shot cross-device scrobble handoff waiting for the matching transferred track to start.
#[derive(Clone, Debug)]
struct PendingHandoff {
    track: TrackId,
    handoff: ScrobbleHandoff,
    staged_at: Instant,
}

/// Identifies one local play instance so pause/resume and seek+rebuffer reuse the same listen,
/// while selecting the same track again or advancing to a second queue copy starts a new listen.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PlayIdentity {
    track: TrackId,
    queue_uid: Option<String>,
    starts: u64,
}

/// Outcome of attempting to consume a staged cross-device handoff when a fresh play begins.
#[derive(Clone, Debug, PartialEq, Eq)]
struct AppliedHandoff {
    listened: Duration,
    started: SystemTime,
    credited: BTreeSet<String>,
}

/// Pure play-ownership and elapsed-listen tracker used by [`Scrobbling`].
///
/// Tracks only actual local playback stretches (seeks and pauses add nothing), drops active state
/// immediately when a remote device becomes the playback owner, distinguishes a pause/resume from
/// a legitimate repeat listen via [`PlayIdentity`], and imports a matching cross-device handoff
/// at most once.
#[derive(Debug, Default)]
struct PlaySession {
    identity: Option<PlayIdentity>,
    listened: Duration,
    since: Option<Instant>,
    reported: bool,
    pending_handoff: Option<PendingHandoff>,
    // Preserve credits across round trips, even for services absent on this device.
    inherited_credits: BTreeSet<String>,
}

impl PlaySession {
    fn current(&self) -> Option<&TrackId> {
        self.identity.as_ref().map(|id| &id.track)
    }

    fn matches(&self, candidate: &PlayIdentity) -> bool {
        self.identity.as_ref() == Some(candidate)
    }

    /// Stages a one-shot handoff for `track`. Empty handoffs (no listened time and no credited
    /// services) clear any previous staged handoff instead.
    fn stage_handoff(&mut self, track: TrackId, handoff: ScrobbleHandoff, now: Instant) {
        if handoff.listened_ms <= 0 && handoff.credited.is_empty() {
            self.pending_handoff = None;
            return;
        }
        self.pending_handoff = Some(PendingHandoff {
            track,
            handoff,
            staged_at: now,
        });
    }

    fn clear_pending_handoff(&mut self) {
        self.pending_handoff = None;
    }

    /// Starts or resumes `candidate`. Returns `(resumed, applied_handoff)`.
    ///
    /// A staged handoff is consumed at most once on a fresh, non-resumed start whose track matches
    /// within [`HANDOFF_TTL`]. Any non-matching or expired staged handoff is discarded immediately
    /// so it can never leak onto an unrelated song, seek, or later repeat.
    fn begin_with_handoff(
        &mut self,
        candidate: PlayIdentity,
        track_duration: Duration,
        now_instant: Instant,
        now_wall: SystemTime,
    ) -> (bool, Option<AppliedHandoff>) {
        if self.matches(&candidate) {
            return (true, None);
        }
        let pending = self.pending_handoff.take();
        let applied = pending.and_then(|pending| {
            let fresh = now_instant.saturating_duration_since(pending.staged_at) <= HANDOFF_TTL;
            if !fresh || pending.track != candidate.track {
                return None;
            }
            let max_ms = if !track_duration.is_zero() {
                track_duration.as_millis() as u64
            } else {
                MAX_UNKNOWN_DURATION_HANDOFF_MS
            };
            let listened_ms = (pending.handoff.listened_ms.max(0) as u64).min(max_ms);
            let started = parse_handoff_started_at(pending.handoff.started_at_ms, now_wall);
            let services = scrobble::services();
            let credited = pending
                .handoff
                .credited
                .into_iter()
                .filter(|slug| {
                    matches!(slug.as_str(), "navidrome" | "resonance")
                        || services.iter().any(|service| service.id() == slug)
                })
                .collect::<BTreeSet<_>>();
            Some(AppliedHandoff {
                listened: Duration::from_millis(listened_ms),
                started,
                credited,
            })
        });

        self.inherited_credits = applied
            .as_ref()
            .map(|a| a.credited.clone())
            .unwrap_or_default();
        self.identity = Some(candidate);
        self.listened = applied.as_ref().map_or(Duration::ZERO, |a| a.listened);
        self.since = None;
        self.reported = false;
        (false, applied)
    }

    /// Opens or closes the active local listening stretch at `now`.
    fn follow(&mut self, playing: bool, now: Instant) {
        match (playing, self.since) {
            (true, None) => self.since = Some(now),
            (false, Some(since)) => {
                self.listened += now.saturating_duration_since(since);
                self.since = None;
            }
            _ => {}
        }
    }

    /// Total local playback duration accumulated for the current play at `now`.
    fn elapsed(&self, now: Instant) -> Duration {
        self.listened
            + self
                .since
                .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
    }

    /// Clears the active play (on track end, sign-out, or handoff to a remote playback owner).
    fn clear(&mut self) {
        self.identity = None;
        self.inherited_credits.clear();
        self.listened = Duration::ZERO;
        self.since = None;
        self.reported = false;
    }

    /// Builds a privacy-safe [`ScrobbleHandoff`] snapshot (never containing account names/tokens).
    fn export_handoff(
        &self,
        now: Instant,
        started: SystemTime,
        credited_services: impl IntoIterator<Item = String>,
    ) -> Option<ScrobbleHandoff> {
        self.identity.as_ref()?;
        let listened_ms = self.elapsed(now).as_millis().min(i64::MAX as u128) as i64;
        let credited: Vec<String> = credited_services
            .into_iter()
            .chain(self.inherited_credits.iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if listened_ms <= 0 && credited.is_empty() {
            return None;
        }
        let started_at_ms = started
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
            .unwrap_or(0);
        Some(ScrobbleHandoff {
            listened_ms,
            started_at_ms,
            credited,
        })
    }
}

fn parse_handoff_started_at(started_at_ms: i64, fallback: SystemTime) -> SystemTime {
    if started_at_ms < MIN_HANDOFF_STARTED_AT_MS {
        return fallback;
    }
    let candidate = UNIX_EPOCH + Duration::from_millis(started_at_ms as u64);
    // Reject implausibly far-future timestamps (> 5 minutes ahead of wall clock).
    let max_wall = fallback + Duration::from_secs(5 * 60);
    if candidate > max_wall {
        fallback
    } else {
        candidate
    }
}

/// Whether another device (such as a paired BitChord phone or Spotify Connect speaker) owns
/// playback. A local Soloist Jam (`ours == true`) is not treated as a remote owner.
fn is_remote_owner(steered: Option<&crate::Elsewhere>) -> bool {
    steered.is_some_and(|remote| !remote.ours)
}

/// Whether direct submissions to a specific linked scrobbling service should be muted for `track`.
/// Local files always pass through; streaming tracks follow both the legacy per-provider mute-all
/// switch and per-service opt-outs keyed by the effective playing provider slug (including a
/// matched Navidrome override).
fn direct_scrobble_muted(
    track: Option<&TrackId>,
    provider_scrobbles_service: Option<bool>,
) -> bool {
    let Some(id) = track else {
        return false;
    };
    !id.is_local() && provider_scrobbles_service == Some(false)
}

/// What the settings row says when a link did not go through. The failure itself is in the log.
const FAILED: &str = "settings-scrobble-failed";
/// What the settings row says when the service refused the API key while linking.
const KEY_REFUSED: &str = "settings-scrobble-key-refused";
/// How long each retry of a favorite change waits after a temporary failure. The changes behind it
/// wait too, and it is dropped after the last one.
const FAVORITE_RETRIES: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(10),
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
    Duration::from_secs(15 * 60),
];

/// One service's link as the settings screen sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScrobbleState {
    Off,
    Linking,
    On(SharedString),
    /// Linked, but the service refuses the stored API key, so no listen gets through until the
    /// key's owner fixes it upstream or the account is linked again with another key.
    Refused,
    Failed(&'static str),
}

/// A service, its link and the sender that link produced.
pub struct ScrobbleRow {
    service: Arc<dyn Service>,
    /// The account stored in the accounts folder, blank when the service was never linked.
    account: Account,
    /// Whether settings leave this service switched on.
    enabled: bool,
    /// Whether settings opt this service in to receiving favorite changes.
    forward_favorites: bool,
    state: ScrobbleState,
    /// Whether the current play has already gone to this service. Per row, so one service being
    /// down never costs another its listen.
    sent: bool,
    /// Whether the service refused the stored key on its last answer. Submissions go on, so the
    /// row recovers by itself once the key is accepted again.
    refused: bool,
    /// Whether the service was last told that something plays, so a pause, an end or a quit
    /// has a status to take back.
    shown: bool,
    /// The tasks that serve the service, started the first time it has an account.
    lines: Option<Lines>,
    /// Sends the favorite changes, one worker for as long as the row lives. Its changes never enter
    /// the backlog of listens.
    favorites: Option<Favorites>,
    /// The account the sender was last handed, `None` while it holds the listens back.
    handed: Option<Account>,
}

/// The two queues a linked service is served through, each with a task behind it. Dropping them
/// lets both tasks finish what was queued and end.
struct Lines {
    /// The queue that tells this service what plays. See [`tell`].
    now: mpsc::UnboundedSender<Told>,
    /// Keeps this service's listens and sends them.
    submit: backlog::Sender,
}

/// One queued favorite change tagged with the generation and account that created it.
struct FavoriteChange {
    generation: u64,
    account: Account,
    play: Play,
    saved: bool,
}

/// One service's favorite changes, sent one at a time in order so an already started request
/// completes before a newer change runs and a retried like cannot undo a later unlike.
struct Favorites {
    sender: mpsc::UnboundedSender<FavoriteChange>,
    generation: watch::Sender<u64>,
}

impl Favorites {
    fn new(io: &Io, service: Arc<dyn Service>) -> Self {
        let (sender, mut queued) = mpsc::unbounded_channel::<FavoriteChange>();
        let (generation, mut current) = watch::channel(0u64);
        io.spawn(async move {
            while let Some(change) = queued.recv().await {
                if change.generation != *current.borrow_and_update() {
                    continue;
                }
                let mut waits = FAVORITE_RETRIES.into_iter();
                while let Some(Err(error)) = share(&*service, &mut current, &change).await {
                    let wait = waits
                        .next()
                        .filter(|_| scrobble::Temporary::in_error(&error));
                    let Some(wait) = wait else {
                        log::warn!(
                            "scrobble: cannot share favorite with {}: {error:#}",
                            service.id()
                        );
                        break;
                    };
                    if unless_superseded(&mut current, change.generation, tokio::time::sleep(wait))
                        .await
                        .is_none()
                    {
                        break;
                    }
                }
            }
        });
        Self { sender, generation }
    }

    /// Discards queued changes and cancels any lookup or pending retry without aborting an in-flight
    /// `Service::favorite`.
    fn clear(&self) {
        self.generation
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    /// Queues a favorite change under the active generation.
    fn send(&self, account: Account, play: Play, saved: bool) {
        let generation = *self.generation.borrow();
        self.sender
            .send(FavoriteChange {
                generation,
                account,
                play,
                saved,
            })
            .ok();
    }
}

impl Drop for Favorites {
    fn drop(&mut self) {
        self.clear();
    }
}

/// What a row needs to start its tasks once its service is linked.
struct Wiring {
    runtime: Handle,
    backlog: Backlog,
    verdicts: mpsc::UnboundedSender<Verdict>,
}

impl ScrobbleRow {
    fn new(service: Arc<dyn Service>) -> Self {
        Self {
            service,
            account: Account::default(),
            enabled: true,
            forward_favorites: false,
            state: ScrobbleState::Off,
            sent: false,
            refused: false,
            shown: false,
            lines: None,
            favorites: None,
            handed: None,
        }
    }

    pub fn id(&self) -> &'static str {
        self.service.id()
    }

    pub fn link(&self) -> Link {
        self.service.link()
    }

    /// The second way to link, for a service that has one.
    pub fn alternative(&self) -> Option<Link> {
        self.service.alternative()
    }

    pub fn signup(&self) -> Option<&'static str> {
        self.service.signup()
    }

    pub fn state(&self) -> &ScrobbleState {
        &self.state
    }

    pub fn linked(&self) -> bool {
        matches!(self.state, ScrobbleState::On(_) | ScrobbleState::Refused)
    }

    pub fn linking(&self) -> bool {
        matches!(self.state, ScrobbleState::Linking)
    }

    /// Whether listens are being submitted. A linked service the user switched off stays linked.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Whether the service keeps likes, so whether sharing them can be offered.
    pub fn keeps_favorites(&self) -> bool {
        self.service.favorites()
    }

    /// Whether the listener opted in to sharing favorite changes with the service. Nothing is
    /// sent while the service is unlinked or switched off.
    pub fn forward_favorites(&self) -> bool {
        self.forward_favorites
    }

    /// The stored account, which the link dialog fills its fields from.
    pub fn account(&self) -> &Account {
        &self.account
    }

    /// Whether listens go to this service right now.
    fn live(&self) -> bool {
        self.account.linked() && self.enabled
    }

    /// Whether favorite changes go to this service right now.
    fn forwards(&self) -> bool {
        self.live() && self.forward_favorites
    }

    /// Discard pending changes even when the listener relinks the same account.
    fn replace_account(&mut self, account: Account) {
        if let Some(favorites) = &self.favorites {
            favorites.clear();
        }
        self.account = account;
    }

    /// Keeps the worker running across toggles so a re-enabled change waits for any request
    /// already in flight, while disabling or opting out discards queued changes and retries.
    fn configure(&mut self, io: &Io, enabled: bool, forward_favorites: bool) {
        self.enabled = enabled;
        self.forward_favorites = forward_favorites;
        if self.forwards() {
            self.favorites
                .get_or_insert_with(|| Favorites::new(io, self.service.clone()));
        } else if let Some(favorites) = &self.favorites {
            favorites.clear();
        }
    }

    /// A library change has its own track, independent of the current play.
    fn favorite(&self, track: &Track, saved: bool) {
        if self.forwards()
            && let Some(queue) = &self.favorites
            && let Some(play) = played(track, SystemTime::now(), None)
        {
            queue.send(self.account.clone(), play, saved);
        }
    }

    /// Starts the tasks that serve this service once it has an account, so a service that was
    /// never linked costs no task at all. They outlive an unlink, so a quick relink queues behind
    /// what the unlink still sends rather than racing it.
    fn start(&mut self, wiring: &Wiring) {
        if self.lines.is_some() || !self.account.linked() {
            return;
        }
        let service = &self.service;
        self.lines = Some(Lines {
            now: tell(&wiring.runtime, service.clone(), wiring.verdicts.clone()),
            submit: backlog::Sender::new(
                &wiring.runtime,
                service.clone(),
                wiring.backlog.clone(),
                wiring.verdicts.clone(),
            ),
        });
    }

    /// Queues what the service should show as playing.
    fn tell(&mut self, now: Now) {
        let Some(lines) = &self.lines else {
            return;
        };
        self.shown = matches!(now, Now::Playing(..));
        lines.now.send((self.account.clone(), now)).ok();
    }

    /// Takes back a status this service still shows.
    fn hide(&mut self) {
        if self.shown {
            self.tell(Now::Stopped);
        }
    }

    /// Hands the sender the account while the service is live, or holds the listens back while
    /// it is not. The sender hears only a change, unless `again` asks it to try what waits now.
    fn hand(&mut self, again: bool) {
        let account = self.live().then(|| self.account.clone());
        if !again && account == self.handed {
            return;
        }
        self.handed = account.clone();
        let submit = match account {
            Some(account) => Submit::Account(account),
            None => Submit::Hold,
        };
        if let Some(lines) = &self.lines {
            lines.submit.ask(submit);
        }
    }
}

pub struct Scrobbling {
    playback: Entity<Playback>,
    session: Entity<Session>,
    settings: Entity<AppSettings>,
    io: Io,
    rows: Vec<ScrobbleRow>,
    play: Option<Play>,
    /// Tracks active local play identity, actual elapsed listen time, and provider-report state.
    /// Seeks and pauses add nothing, and handoff to a remote owner clears it immediately.
    active: PlaySession,
    started: SystemTime,
    /// The parts of the track the current play was heard in.
    heard: Heard,
    /// Last observed per-row mute state so toggling provider or per-service switches updates
    /// now-playing immediately without re-sending on unrelated settings edits.
    was_muted: Vec<bool>,
    /// Where the current track was last heard, for the report that says it stopped.
    position: Duration,
    /// The current track's length, which tells a track that played out from one left early.
    length: Duration,
    /// Why the current play began, and why the one before it ended, which is what the next
    /// play begins with.
    began: Cause,
    left: Cause,
    /// The collection the current play was queued from and whether shuffle was on, read when it
    /// began, since the queue may already point elsewhere by the time it ends.
    context: Option<Collection>,
    shuffle: bool,
    /// When the provider last heard a report, so the next [`BEAT`] counts from a start, a pause
    /// or a seek.
    told: Instant,
    /// The queue that sends state reports one at a time, started by the first report. A segue
    /// puts a stop and the next start back to back, and the start has to land last or the server
    /// forgets the new track.
    reports: Option<mpsc::UnboundedSender<Reported>>,
    /// What a row starts its tasks with once its service is linked.
    wiring: Wiring,
    /// Applies what the services' answers say about the stored key. `wiring` holds a sender, so
    /// it runs as long as this entity does.
    _hearing: Task<()>,
    link: Option<Task<()>>,
    waiting: Option<AbortHandle>,
}

impl Scrobbling {
    pub fn new(
        playback: Entity<Playback>,
        session: Entity<Session>,
        settings: Entity<AppSettings>,
        library: &Entity<Library>,
        network: &Entity<Network>,
        database: Database,
        cx: &mut Context<Self>,
    ) -> Self {
        let io = Io::global(cx);
        // a service taken off the list by hand drops the changes already queued for it
        cx.subscribe(&settings, |this, _, _: &Reloaded, cx| this.rebuild(cx))
            .detach();
        cx.observe(&settings, |this, _, cx| this.sync_mute(cx))
            .detach();
        cx.subscribe(library, |this, _, event, _| {
            if let LibraryEvent::TrackFavoriteChanged(track, saved) = event {
                for row in &this.rows {
                    row.favorite(track, *saved);
                }
            }
        })
        .detach();
        // the network coming back is the likeliest moment for waiting listens to get through
        cx.subscribe(network, |this, _, _: &Reconnected, _| {
            this.rows.iter_mut().for_each(|row| row.hand(true))
        })
        .detach();
        cx.subscribe(&playback, |this, _, event, cx| match event {
            PlaybackEvent::StartedPlayback => this.begin(cx),
            PlaybackEvent::EndedPlayback => this.end(cx),
            PlaybackEvent::Paused | PlaybackEvent::Seeked => this.moved(cx),
        })
        .detach();
        // the next account's client may already be in place, so the play cannot be handed over
        cx.subscribe(&session, |this, _, event, _| {
            let streaming = this.active.current().is_some_and(|id| !id.is_local());
            if matches!(event, SessionEvent::SignedOut) && streaming {
                this.left = Cause::Listener;
                this.forget();
            }
        })
        .detach();
        cx.observe(&playback, |this, _, cx| this.tick(cx)).detach();
        // whether a play has earned its listen is checked on every position report
        let ticks = playback.read(cx).ticks().clone();
        cx.observe(&ticks, |this, _, cx| this.tick(cx)).detach();
        cx.on_app_quit(|this, cx| this.quit(cx)).detach();

        let (verdicts, mut heard) = mpsc::unbounded_channel::<Verdict>();
        let hearing = cx.spawn(async move |this, cx| {
            while let Some(verdict) = heard.recv().await {
                let applied = this.update(cx, |this, cx| this.judged(verdict, cx));
                if applied.is_err() {
                    break;
                }
            }
        });

        let rows = scrobble::services()
            .into_iter()
            .map(ScrobbleRow::new)
            .collect();

        let mut scrobbling = Self {
            playback,
            session,
            settings,
            io: io.clone(),
            rows,
            play: None,
            active: PlaySession::default(),
            started: SystemTime::now(),
            heard: Heard::default(),
            was_muted: Vec::new(),
            position: Duration::ZERO,
            length: Duration::ZERO,
            began: Cause::Listener,
            left: Cause::Listener,
            context: None,
            shuffle: false,
            told: Instant::now(),
            reports: None,
            wiring: Wiring {
                runtime: io.handle(),
                backlog: Backlog::new(database),
                verdicts,
            },
            _hearing: hearing,
            link: None,
            waiting: None,
        };
        scrobbling.load();
        scrobbling.rebuild(cx);
        scrobbling
    }

    /// Hermetic test constructor that exercises the real `Scrobbling` state machine without
    /// loading real user scrobbler credentials from disk or contacting external services.
    #[cfg(test)]
    pub(crate) fn new_for_test(
        playback: Entity<Playback>,
        session: Entity<Session>,
        settings: Entity<AppSettings>,
        library: &Entity<Library>,
        network: &Entity<Network>,
        database: Database,
        cx: &mut Context<Self>,
    ) -> Self {
        let io = Io::global(cx);
        cx.subscribe(&settings, |this, _, _: &Reloaded, cx| this.rebuild(cx))
            .detach();
        cx.observe(&settings, |this, _, cx| this.sync_mute(cx))
            .detach();
        cx.subscribe(library, |this, _, event, _| {
            if let LibraryEvent::TrackFavoriteChanged(track, saved) = event {
                for row in &this.rows {
                    row.favorite(track, *saved);
                }
            }
        })
        .detach();
        cx.subscribe(network, |this, _, _: &Reconnected, _| {
            this.rows.iter_mut().for_each(|row| row.hand(true))
        })
        .detach();
        cx.subscribe(&playback, |this, _, event, cx| match event {
            PlaybackEvent::StartedPlayback => this.begin(cx),
            PlaybackEvent::EndedPlayback => this.end(cx),
            PlaybackEvent::Paused | PlaybackEvent::Seeked => this.moved(cx),
        })
        .detach();
        cx.subscribe(&session, |this, _, event, _| {
            let streaming = this.active.current().is_some_and(|id| !id.is_local());
            if matches!(event, SessionEvent::SignedOut) && streaming {
                this.left = Cause::Listener;
                this.forget();
            }
        })
        .detach();
        cx.observe(&playback, |this, _, cx| this.tick(cx)).detach();
        let ticks = playback.read(cx).ticks().clone();
        cx.observe(&ticks, |this, _, cx| this.tick(cx)).detach();

        let (verdicts, mut heard) = mpsc::unbounded_channel::<Verdict>();
        let hearing = cx.spawn(async move |this, cx| {
            while let Some(verdict) = heard.recv().await {
                if this
                    .update(cx, |this, cx| this.judged(verdict, cx))
                    .is_err()
                {
                    break;
                }
            }
        });
        let rows = scrobble::services()
            .into_iter()
            .map(ScrobbleRow::new)
            .collect();
        let mut scrobbling = Self {
            playback,
            session,
            settings,
            io: io.clone(),
            rows,
            play: None,
            active: PlaySession::default(),
            started: SystemTime::now(),
            heard: Heard::default(),
            was_muted: Vec::new(),
            position: Duration::ZERO,
            length: Duration::ZERO,
            began: Cause::Listener,
            left: Cause::Listener,
            context: None,
            shuffle: false,
            told: Instant::now(),
            reports: None,
            wiring: Wiring {
                runtime: io.handle(),
                backlog: Backlog::new(database),
                verdicts,
            },
            _hearing: hearing,
            link: None,
            waiting: None,
        };
        scrobbling.rebuild(cx);
        scrobbling
    }

    pub fn rows(&self) -> &[ScrobbleRow] {
        &self.rows
    }

    /// One service's stored account, blank when it was never linked.
    pub fn account(&self, service: &str) -> Account {
        self.rows
            .iter()
            .find(|row| row.id() == service)
            .map(|row| row.account.clone())
            .unwrap_or_default()
    }

    /// Turns submissions to one service on or off. The link survives either way, and a service
    /// switched off stops showing the current track.
    pub fn set_enabled(&mut self, service: &str, enabled: bool, cx: &mut Context<Self>) {
        if !enabled && let Some(row) = self.rows.iter_mut().find(|row| row.id() == service) {
            row.hide();
        }
        self.settings.update(cx, |settings, cx| {
            settings.set_scrobbling(service, enabled, cx)
        });
        self.rebuild(cx);
    }

    /// Turns sharing favorite changes with one service on or off. Changes still waiting to be
    /// sent are dropped when it is turned off.
    pub fn set_forward_favorites(&mut self, service: &str, on: bool, cx: &mut Context<Self>) {
        self.settings.update(cx, |settings, cx| {
            settings.set_forwards_favorites(service, on, cx)
        });
        self.rebuild(cx);
    }

    /// Runs one service's link. A `Link::Browser` or `Link::Keys` service opens the browser from
    /// inside the task, so the row sits in `Linking` until the user comes back or the wait ends.
    pub fn connect(&mut self, service: &str, secret: Secret, cx: &mut Context<Self>) {
        let Some(index) = self.rows.iter().position(|row| row.id() == service) else {
            return;
        };

        self.stop();
        let service = self.rows[index].service.clone();
        self.rows[index].state = ScrobbleState::Linking;
        cx.notify();

        let connecting = self.io.spawn(async move {
            let account = service.connect(secret).await?;
            scrobble::store(service.id(), &account)?;
            anyhow::Ok(account)
        });
        self.waiting = Some(connecting.abort_handle());

        self.link = Some(cx.spawn(async move |this, cx| {
            let linked = join(connecting).await;

            this.update(cx, |this, cx| {
                this.link = None;
                this.waiting = None;
                match linked {
                    Ok(account) => {
                        let id = this.rows[index].id();
                        this.rows[index].hide();
                        this.rows[index].replace_account(account);
                        this.rows[index].start(&this.wiring);
                        this.rows[index].state = ScrobbleState::Off;
                        this.rows[index].refused = false;
                        this.settings
                            .update(cx, |settings, cx| settings.set_scrobbling(id, true, cx));
                        this.rebuild(cx);
                    }
                    Err(error) => {
                        log::warn!("scrobble: cannot link {}: {error:#}", this.rows[index].id());
                        this.rows[index].state =
                            ScrobbleState::Failed(match KeyRefused::in_error(&error) {
                                true => KEY_REFUSED,
                                false => FAILED,
                            });
                    }
                }
                cx.notify();
            })
            .ok();
        }));
    }

    /// Forgets one service's account and the listens still waiting for it, taking back its status
    /// first while the account can still sign the request. A link still running is dropped first.
    pub fn disconnect(&mut self, service: &str, cx: &mut Context<Self>) {
        self.stop();
        scrobble::forget(service);
        if let Some(row) = self.rows.iter_mut().find(|row| row.id() == service) {
            row.hide();
            if let Some(lines) = &row.lines {
                lines.submit.ask(Submit::Forget);
            }
            row.handed = None;
            row.replace_account(Account::default());
            row.refused = false;
        }
        self.settings.update(cx, |settings, cx| {
            settings.set_scrobbling(service, true, cx);
            // the next account may be somebody else's
            settings.set_forwards_favorites(service, false, cx);
        });
        self.rebuild(cx);
    }

    /// Gives up on a link that is still waiting, so the user is not stuck watching a browser tab
    /// they already closed. The row falls back to whatever is stored for it.
    pub fn cancel(&mut self, cx: &mut Context<Self>) {
        self.stop();
        for row in &mut self.rows {
            if row.linking() {
                row.state = ScrobbleState::Off;
            }
        }
        self.rebuild(cx);
    }

    /// Drops the running link and its task. The task owns the callback listener, so this frees
    /// the port too.
    fn stop(&mut self) {
        self.link = None;
        if let Some(waiting) = self.waiting.take() {
            waiting.abort();
        }
    }

    /// Reads every service's account from the accounts folder.
    fn load(&mut self) {
        for row in &mut self.rows {
            row.replace_account(scrobble::load(row.id()));
            row.start(&self.wiring);
        }
    }

    /// Rereads which services are switched on and rebuilds each row's state. A row in the middle
    /// of a link keeps its state, so turning another service off cannot wipe the one the user is
    /// waiting on.
    fn rebuild(&mut self, cx: &mut Context<Self>) {
        let settings = self.settings.read(cx);

        for row in &mut self.rows {
            row.configure(
                &self.io,
                settings.scrobbling_on(row.id()),
                settings.forwards_favorites(row.id()),
            );
            row.hand(false);
            if row.linking() {
                continue;
            }
            row.state = match (row.account.linked(), row.refused) {
                (true, true) => ScrobbleState::Refused,
                (true, false) => ScrobbleState::On(SharedString::from(row.account.name.clone())),
                (false, _) => ScrobbleState::Off,
            };
        }
        cx.notify();
    }

    /// Applies what a service said about the stored key. The first refusal in a run of them
    /// posts a toast, since a listener rarely looks at the settings row while music plays.
    fn judged(&mut self, verdict: Verdict, cx: &mut Context<Self>) {
        let Verdict {
            service,
            session,
            refused,
        } = verdict;
        let Some(row) = self.rows.iter_mut().find(|row| row.id() == service) else {
            return;
        };
        if row.refused == refused || !row.account.linked() || row.account.session != session {
            return;
        }
        row.refused = refused;
        if refused {
            log::warn!("scrobble: {service} refuses the stored api key");
            let name = i18n::lookup(&format!("settings-{service}"), None);
            Toasts::post(
                Toast::new(Outcome::Warning, "toast-scrobble-key-refused")
                    .name(name)
                    .note("toast-scrobble-key-refused-note"),
                cx,
            );
        }
        self.rebuild(cx);
    }

    /// Stages a one-shot cross-device scrobble handoff for `track` arriving over Connect.
    pub(crate) fn stage_handoff(&mut self, track: TrackId, handoff: ScrobbleHandoff) {
        self.active.stage_handoff(track, handoff, Instant::now());
    }

    /// Clears any unconsumed cross-device handoff (for example if an incoming load is cancelled).
    pub(crate) fn clear_pending_handoff(&mut self) {
        self.active.clear_pending_handoff();
    }

    /// Drops local scrobble ownership immediately when a remote speaker takes over playback.
    pub(crate) fn on_remote_takeover(&mut self) {
        self.active.clear_pending_handoff();
        if self.active.current().is_some() {
            self.forget();
        }
    }

    /// Exports the active local play's scrobble progress and canonical credited service slugs for
    /// Connect `State` and `Load`. Never exports while mirroring a remote device, and never
    /// includes account identifiers, usernames, keys, or tokens.
    pub(crate) fn export_handoff(&self, cx: &App) -> Option<ScrobbleHandoff> {
        if self.remote_owns(cx) || self.active.current().is_none() {
            return None;
        }
        let mut credited: Vec<String> = self
            .rows
            .iter()
            .filter(|row| row.sent)
            .map(|row| row.id().to_owned())
            .collect();
        let effective_slug = self.playback.read(cx).effective_provider_slug(cx);
        let is_subsonic = effective_slug
            .map(music::credentials::kind)
            .is_some_and(|kind| kind == crate::source_priority::SUBSONIC_SLUG);
        if self.active.reported && is_subsonic {
            credited.push("navidrome".to_owned());
            for row in &self.rows {
                if self.service_muted(row.id(), cx) {
                    credited.push(row.id().to_owned());
                }
            }
        }
        self.active
            .export_handoff(Instant::now(), self.started, credited)
    }

    /// Whether another device currently owns playback, so this desktop is only a remote/mirror.
    fn remote_owns(&self, cx: &App) -> bool {
        is_remote_owner(self.playback.read(cx).steered(cx).as_ref())
    }

    /// Reads the current local play's identity from `Playback`.
    fn current_identity(&self, track: &Track, cx: &App) -> Option<PlayIdentity> {
        let track_id = track.id.clone()?;
        let playback = self.playback.read(cx);
        Some(PlayIdentity {
            track: track_id,
            queue_uid: playback.queue_uid(QueuePosition::Current, cx),
            starts: playback.starts(),
        })
    }

    fn current_mute_mask(&self, cx: &App) -> Vec<bool> {
        self.rows
            .iter()
            .map(|row| self.service_muted(row.id(), cx))
            .collect()
    }

    /// Updates now-playing visibility when the user toggles the per-provider or per-service
    /// scrobble switch mid-track, without re-sending on unrelated settings edits.
    fn sync_mute(&mut self, cx: &App) {
        let mask = self.current_mute_mask(cx);
        if mask == self.was_muted {
            return;
        }
        let any_muted = mask.iter().any(|&muted| muted);
        self.was_muted = mask;
        if self.active.current().is_none() || self.remote_owns(cx) {
            return;
        }
        if any_muted || *self.playback.read(cx).state() == PlaybackState::Playing {
            self.show(cx);
        }
    }

    /// Starts a play and reports it to every live service. A pause and resume of the same track
    /// keeps the original start time, so the listen is timed from when it really began.
    fn begin(&mut self, cx: &mut Context<Self>) {
        if self.remote_owns(cx) {
            self.active.clear_pending_handoff();
            if self.active.current().is_some() {
                self.forget();
            }
            return;
        }
        // a station's song is only what its note says, so no service hears of it, and the song
        // it took over from stops showing as playing
        if self.playback.read(cx).listen_mode().live() {
            self.active.clear_pending_handoff();
            if self.active.current().is_some() {
                self.end(cx);
            }
            return;
        }
        let Some(track) = self.playback.read(cx).track().cloned() else {
            return;
        };
        let Some(identity) = self.current_identity(&track, cx) else {
            return;
        };
        let resumed = self.active.matches(&identity);
        let mut applied_handoff = false;
        if !resumed {
            if self.active.current().is_some() {
                self.stream(Cause::Skipped, cx);
            }
            let playback = self.playback.read(cx);
            self.context = playback.origin(cx).and_then(collection_of);
            self.shuffle = playback.shown_shuffle(cx);
            self.began = self.left;
            self.length = track.duration;
            let is_subsonic = playback
                .effective_provider_slug(cx)
                .map(music::credentials::kind)
                .is_some_and(|kind| kind == crate::source_priority::SUBSONIC_SLUG);
            let now_instant = Instant::now();
            let now_wall = SystemTime::now();
            let (_, applied) =
                self.active
                    .begin_with_handoff(identity, track.duration, now_instant, now_wall);
            self.started = applied.as_ref().map_or(now_wall, |a| a.started);
            self.heard = Heard::default();
            if let Some(applied) = applied {
                applied_handoff = true;
                if is_subsonic && applied.credited.contains("navidrome") {
                    self.active.reported = true;
                }
                for row in &mut self.rows {
                    row.sent = applied.credited.contains(row.id());
                }
            } else {
                for row in &mut self.rows {
                    row.sent = false;
                }
            }
        }
        let source_override = self
            .playback
            .read(cx)
            .active_override()
            .is_some_and(|ov| ov.kind == crate::source_priority::SUBSONIC_SLUG);
        self.play = played(
            &track,
            self.started,
            (!source_override)
                .then(|| streamed_from(&track, self.session.read(cx)))
                .flatten(),
        );
        self.position = self.playback.read(cx).position();
        self.was_muted = self.current_mute_mask(cx);
        self.listening(true);
        self.report(Report::Playing, cx);
        self.show(cx);
        if applied_handoff {
            self.submit_earned(cx);
        }
    }

    /// Tells every live service that the current play is playing from the last position heard.
    /// A service that should not hear it takes back whatever it still shows.
    fn show(&mut self, cx: &App) {
        let remote = self.remote_owns(cx);
        let mask = self.current_mute_mask(cx);
        for (index, row) in self.rows.iter_mut().enumerate() {
            let muted = remote || mask.get(index).copied().unwrap_or(false);
            match (&self.play, muted || !row.live()) {
                (Some(play), false) => {
                    row.tell(Now::Playing(Box::new(play.clone()), self.position))
                }
                _ => row.hide(),
            }
        }
    }

    /// Reports a pause or a landed seek to the provider, for the track `begin` saw start. A
    /// pause takes the status back from the services, and a seek moves it to the new position.
    /// A track restored paused at launch was never reported, so it stays quiet until it plays.
    fn moved(&mut self, cx: &mut Context<Self>) {
        if self.remote_owns(cx) {
            if self.active.current().is_some() {
                self.forget();
            }
            return;
        }
        let playback = self.playback.read(cx);
        let matches = playback
            .track()
            .and_then(|track| self.current_identity(track, cx))
            .is_some_and(|identity| self.active.matches(&identity));
        if !matches {
            return;
        }
        let playing = *playback.state() == PlaybackState::Playing;
        self.position = playback.position();
        self.listening(playing);
        match playing {
            true => {
                self.report(Report::Playing, cx);
                self.show(cx);
            }
            false => {
                self.report(Report::Paused, cx);
                self.rows.iter_mut().for_each(ScrobbleRow::hide);
            }
        }
    }

    /// Tells the provider the track stopped where it was last heard, since `Playback` has
    /// already reset its position by the time the end arrives, and takes the status back from
    /// the services. The next track, if one follows, shows its own a moment later.
    fn end(&mut self, cx: &mut Context<Self>) {
        if self.remote_owns(cx) {
            self.forget();
            return;
        }
        if self.active.current().is_some() {
            self.stream(Cause::Listener, cx);
        }
        self.report(Report::Stopped, cx);
        self.forget();
    }

    /// Drops the current play without telling its provider, and takes the status back from the
    /// services.
    fn forget(&mut self) {
        self.play = None;
        self.active.clear();
        self.heard = Heard::default();
        self.was_muted.clear();
        for row in &mut self.rows {
            row.sent = false;
            row.hide();
        }
    }

    /// Opens or closes the stretch of listening as playback starts, stops or jumps, from the last
    /// position heard.
    fn listening(&mut self, playing: bool) {
        self.heard.follow(playing, self.position, SystemTime::now());
        self.active.follow(playing, Instant::now());
    }

    /// Hands the provider the current play as one finished stream. A play left within
    /// [`NEAR_END`] of its end counts as played out, whatever moved playback on. The cause is
    /// kept, since the next play begins with it. The returned task is the hand-over, for a quit
    /// to wait on.
    fn stream(&mut self, left: Cause, cx: &App) -> Option<JoinHandle<()>> {
        let finished = !self.length.is_zero() && self.position + NEAR_END >= self.length;
        self.left = match finished {
            true => Cause::Finished,
            false => left,
        };
        let (client, track_id) = self.provider(cx)?;
        let stream = Stream {
            track_id,
            context: self.context.clone(),
            started: self.started,
            ended: SystemTime::now(),
            played: self.time_listened(),
            stretches: std::mem::take(&mut self.heard).finish(),
            began: self.began,
            stopped: self.left,
            shuffle: self.shuffle,
        };
        Some(self.io.spawn(async move {
            if let Err(error) = client.streamed(stream).await {
                log::warn!("scrobble: cannot hand the stream to its provider: {error:#}");
            }
        }))
    }

    /// How long the current play has actually played, the running stretch included.
    fn time_listened(&self) -> Duration {
        self.active.elapsed(Instant::now())
    }

    /// Takes back every status still shown and hands the provider the play cut short, for the
    /// app to wait on as it quits. The wait is short, so a slow service keeps the track until its
    /// status runs out by itself.
    fn quit(&mut self, cx: &App) -> impl Future<Output = ()> + use<> {
        let streamed = match self.active.current().is_some() && !self.remote_owns(cx) {
            true => self.stream(Cause::Listener, cx),
            false => None,
        };
        let io = &self.io;
        let stopping: Vec<_> = self
            .rows
            .iter_mut()
            .filter(|row| row.shown)
            .map(|row| {
                row.shown = false;
                let (service, account) = (row.service.clone(), row.account.clone());
                io.spawn(async move {
                    if let Err(error) = service.stopped(&account).await {
                        log::warn!(
                            "scrobble: cannot take the status back from {}: {error:#}",
                            service.id()
                        );
                    }
                })
            })
            .chain(streamed)
            .collect();
        async move {
            join_all(stopping).await;
        }
    }

    /// Repeats the position to the provider every [`BEAT`] while the track plays, and submits
    /// the play to every service that has not had it yet, once it has played long enough.
    fn tick(&mut self, cx: &mut Context<Self>) {
        if self.remote_owns(cx) {
            self.active.clear_pending_handoff();
            if self.active.current().is_some() {
                self.forget();
            }
            return;
        }
        if self.play.is_none() && self.active.current().is_none() {
            return;
        }
        let playback = self.playback.read(cx);
        let current = playback
            .track()
            .and_then(|track| self.current_identity(track, cx))
            .is_some_and(|identity| self.active.matches(&identity));
        let playing = current && *playback.state() == PlaybackState::Playing;
        if current {
            self.position = playback.position();
        }
        self.listening(playing);
        if playing && self.told.elapsed() >= BEAT {
            self.report(Report::Progress, cx);
        }
        if !playing {
            return;
        }
        self.submit_earned(cx);
    }

    /// Submits the active play to its provider and any eligible uncredited services once the
    /// listen threshold has been met, notifying observers (such as BitChord Connect) whenever
    /// credited state changes.
    fn submit_earned(&mut self, cx: &mut Context<Self>) {
        let played = self.time_listened();
        let threshold = self.settings.read(cx).scrobble_threshold();
        let Some(play) = self.play.as_ref() else {
            return;
        };
        if !play.earned(played, threshold) {
            return;
        }

        let mut credited_changed = false;
        if !self.active.reported
            && let Some((client, id)) = self.provider(cx)
        {
            self.active.reported = true;
            credited_changed = true;
            let at = play.at;
            self.io.spawn(async move {
                if let Err(error) = client.played(&id, at).await {
                    log::warn!("scrobble: cannot submit the track to its provider: {error:#}");
                }
            });
        }

        let mask = self.current_mute_mask(cx);
        for (index, row) in self.rows.iter_mut().enumerate() {
            let muted = mask.get(index).copied().unwrap_or(false);
            if muted || row.sent || !row.live() || !row.service.earned(play, played, threshold) {
                continue;
            }
            row.sent = true;
            credited_changed = true;
            if let Some(lines) = &row.lines {
                lines.submit.play(row.account.clone(), play.clone());
            }
        }
        if credited_changed {
            cx.notify();
        }
    }

    /// Whether the current track came from a provider whose plays the user asked to keep out of
    /// `service` (via either the legacy mute-all switch or per-service opt-out). Checks the actual
    /// playing override provider (for example Navidrome or Apple Music) when playback substituted
    /// a higher-priority source. Local files always go through, and the provider itself still
    /// hears the play.
    fn service_muted(&self, service: &str, cx: &App) -> bool {
        let provider_scrobbles = self
            .playback
            .read(cx)
            .effective_provider_slug(cx)
            .map(|provider| self.settings.read(cx).scrobbles_service(provider, service));
        direct_scrobble_muted(self.active.current(), provider_scrobbles)
    }

    /// Sends the provider the current track's state at the last position heard.
    fn report(&mut self, report: Report, cx: &App) {
        self.told = Instant::now();
        let Some((client, id)) = self.provider(cx) else {
            return;
        };
        self.reports
            .get_or_insert_with(|| send_reports(&self.io.handle()))
            .send((client, id, report, self.position))
            .ok();
    }

    /// The client that serves the current track, and the track's id on it. Local files go to
    /// the local client, which keeps no record and ignores the report. A radio station belongs
    /// to no provider, so none hears of it. When playback substituted a higher-priority override
    /// provider (such as Navidrome or Apple Music), reports reach that provider instead.
    fn provider(&self, cx: &App) -> Option<(Arc<dyn MusicApi>, String)> {
        let id = self.active.current().filter(|id| !id.is_station())?;
        if id.is_local() {
            return Some((self.session.read(cx).local_client()?, id.to_string()));
        }
        if let Some(override_provider) = self.playback.read(cx).effective_streaming_provider() {
            return Some(override_provider);
        }
        Some((self.session.read(cx).client()?, id.to_string()))
    }
}

/// Where `track` played, read from the streaming account in use.
fn streamed_from(track: &Track, session: &Session) -> Option<Source> {
    let client = session.client_of(Shelf::Streaming)?;
    let features = session.features_of(Shelf::Streaming);
    source(track, &*client, features, session.provider_name())
}

/// Shares one favorite change, or returns `None` when it was superseded before its request went
/// out. The lookup before the request is given up at once, while the request itself always
/// finishes, so a later change cannot overtake it.
async fn share(
    service: &dyn Service,
    current: &mut watch::Receiver<u64>,
    change: &FavoriteChange,
) -> Option<anyhow::Result<()>> {
    let found = unless_superseded(
        current,
        change.generation,
        service.find_favorite(&change.play),
    )
    .await?;
    if let Err(error) = found {
        return Some(Err(error));
    }
    let sent = service
        .favorite(&change.account, &change.play, change.saved)
        .await;
    Some(sent)
}

/// Waits for `work`, or returns `None` once `generation` is superseded or its queue is dropped.
async fn unless_superseded<T>(
    current: &mut watch::Receiver<u64>,
    generation: u64,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(work);
    loop {
        if *current.borrow_and_update() != generation {
            return None;
        }
        tokio::select! {
            biased;
            changed = current.changed() => changed.ok()?,
            done = &mut work => return Some(done),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
    use tokio::sync::oneshot;

    const WAIT: Duration = Duration::from_secs(5);
    const SETTLE: Duration = Duration::from_millis(100);
    const PROMPT: Duration = Duration::from_millis(400);

    /// One `Service::favorite` call held open until the test lets it finish.
    struct FavoriteCall {
        session: String,
        title: String,
        saved: bool,
        finish: oneshot::Sender<anyhow::Result<()>>,
    }

    /// Deterministic fake service that pauses each favorite call until the test releases it.
    struct Controlled {
        started: Sender<FavoriteCall>,
        completed: Sender<(String, String, bool)>,
    }

    #[async_trait::async_trait]
    impl Service for Controlled {
        fn id(&self) -> &'static str {
            "controlled"
        }

        fn link(&self) -> Link {
            Link::Token
        }

        async fn connect(&self, _: Secret) -> anyhow::Result<Account> {
            unreachable!()
        }

        async fn scrobble(&self, _: &Account, _: &[Play]) -> anyhow::Result<()> {
            panic!("a favorite must never submit a listen")
        }

        async fn favorite(
            &self,
            account: &Account,
            play: &Play,
            saved: bool,
        ) -> anyhow::Result<()> {
            let (finish, wait) = oneshot::channel();
            self.started
                .send(FavoriteCall {
                    session: account.session.clone(),
                    title: play.title.clone(),
                    saved,
                    finish,
                })
                .ok();
            let Ok(result) = wait.await else {
                return Ok(());
            };
            self.completed
                .send((account.session.clone(), play.title.clone(), saved))
                .ok();
            result
        }
    }

    type Completed = Receiver<(String, String, bool)>;

    fn controlled_row() -> (ScrobbleRow, Receiver<FavoriteCall>, Completed) {
        let (started_tx, started_rx) = channel();
        let (completed_tx, completed_rx) = channel();
        let service = Controlled {
            started: started_tx,
            completed: completed_tx,
        };
        (
            ScrobbleRow::new(Arc::new(service)),
            started_rx,
            completed_rx,
        )
    }

    fn account(session: &str) -> Account {
        Account {
            session: session.into(),
            ..Account::default()
        }
    }

    /// Fails the first favorite and records every attempt, including its outcome.
    struct Fake {
        attempts: Sender<(String, u8, bool)>,
        fail: AtomicBool,
    }

    #[async_trait::async_trait]
    impl Service for Fake {
        fn id(&self) -> &'static str {
            "fake"
        }

        fn link(&self) -> Link {
            Link::Token
        }

        async fn connect(&self, _: Secret) -> anyhow::Result<Account> {
            unreachable!()
        }

        async fn scrobble(&self, _: &Account, _: &[Play]) -> anyhow::Result<()> {
            panic!("a favorite must never submit a listen")
        }

        async fn favorite(&self, _: &Account, play: &Play, saved: bool) -> anyhow::Result<()> {
            let failed = self.fail.swap(false, Ordering::SeqCst);
            self.attempts
                .send((play.title.clone(), u8::from(saved), !failed))
                .unwrap();
            if failed {
                return Err(scrobble::Temporary("offline".into()).into());
            }
            Ok(())
        }
    }

    fn fake_row() -> (ScrobbleRow, Receiver<(String, u8, bool)>) {
        let (attempts, received) = channel();
        let service = Fake {
            attempts,
            fail: AtomicBool::new(true),
        };
        (ScrobbleRow::new(Arc::new(service)), received)
    }

    fn track(name: &str) -> Track {
        Track {
            name: name.into(),
            artists: "Artist".into(),
            ..Track::default()
        }
    }

    #[test]
    fn only_live_opted_in_rows_forward_changes_and_retry_in_order() {
        let io = Io::new().unwrap();
        let (mut row, attempts) = fake_row();
        row.configure(&io, true, true);
        row.favorite(&track("unlinked"), true);
        row.replace_account(Account {
            session: "linked".into(),
            ..Account::default()
        });
        row.configure(&io, false, true);
        row.favorite(&track("disabled"), true);
        row.configure(&io, true, false);
        row.favorite(&track("not chosen"), true);

        row.configure(&io, true, true);
        row.favorite(&track("unplayed"), true);
        row.favorite(&track("unplayed"), false);
        for (score, delivered) in [(1, false), (1, true), (0, true)] {
            assert_eq!(
                attempts.recv_timeout(Duration::from_secs(5)).unwrap(),
                ("unplayed".into(), score, delivered)
            );
        }
    }

    #[test]
    fn disconnect_cancels_the_retry_and_queued_changes() {
        let io = Io::new().unwrap();
        let (mut row, attempts) = fake_row();
        row.replace_account(Account {
            session: "linked".into(),
            ..Account::default()
        });
        row.configure(&io, true, true);
        row.favorite(&track("song"), true);
        row.favorite(&track("song"), false);
        assert_eq!(
            attempts.recv_timeout(Duration::from_secs(5)).unwrap(),
            ("song".into(), 1, false)
        );
        row.replace_account(Account::default());
        assert_eq!(
            attempts.recv_timeout(FAVORITE_RETRIES[0] * 2),
            Err(RecvTimeoutError::Timeout)
        );
    }

    #[test]
    fn disable_and_reenable_keeps_in_flight_favorite_ordered_and_discards_old_queued_changes() {
        let io = Io::new().unwrap();
        let (mut row, started, completed) = controlled_row();
        row.replace_account(account("alice"));
        row.configure(&io, true, true);

        row.favorite(&track("song"), true);
        row.favorite(&track("queued"), true);
        let like = started.recv_timeout(WAIT).unwrap();
        assert_eq!(
            (like.session.as_str(), like.title.as_str(), like.saved),
            ("alice", "song", true)
        );

        row.configure(&io, false, true);
        row.favorite(&track("while-disabled"), true);
        row.configure(&io, true, true);
        row.favorite(&track("song"), false);

        assert!(
            !like.finish.is_closed(),
            "already started request must not be aborted"
        );
        assert!(
            matches!(started.recv_timeout(SETTLE), Err(RecvTimeoutError::Timeout)),
            "new unlike must wait until already started like completes"
        );

        like.finish.send(Ok(())).unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("alice".into(), "song".into(), true)
        );

        let unlike = started.recv_timeout(WAIT).unwrap();
        assert_eq!(
            (unlike.session.as_str(), unlike.title.as_str(), unlike.saved),
            ("alice", "song", false)
        );
        unlike.finish.send(Ok(())).unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("alice".into(), "song".into(), false)
        );
        assert!(matches!(
            started.recv_timeout(SETTLE),
            Err(RecvTimeoutError::Timeout)
        ));
    }

    #[tokio::test]
    async fn disconnect_interrupts_an_active_retry_wait() {
        let (generation, mut current) = watch::channel(1);
        let retry = unless_superseded(&mut current, 1, std::future::pending::<()>());
        tokio::pin!(retry);
        assert!(futures::poll!(&mut retry).is_pending());

        generation.send(2).unwrap();
        assert_eq!(futures::poll!(&mut retry), std::task::Poll::Ready(None));
    }

    /// Never finishes a lookup, as when MusicBrainz is slow.
    struct Searching(Sender<()>);

    #[async_trait::async_trait]
    impl Service for Searching {
        fn id(&self) -> &'static str {
            "searching"
        }

        fn link(&self) -> Link {
            Link::Token
        }

        async fn connect(&self, _: Secret) -> anyhow::Result<Account> {
            unreachable!()
        }

        async fn scrobble(&self, _: &Account, _: &[Play]) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn find_favorite(&self, _: &Play) -> anyhow::Result<()> {
            self.0.send(()).unwrap();
            std::future::pending().await
        }

        async fn favorite(&self, _: &Account, _: &Play, _: bool) -> anyhow::Result<()> {
            panic!("nothing is shared before the lookup ends")
        }
    }

    #[test]
    fn switching_off_gives_up_the_lookup_under_way() {
        let io = Io::new().unwrap();
        let (searching, searches) = channel();
        let mut row = ScrobbleRow::new(Arc::new(Searching(searching)));
        row.replace_account(account("alice"));
        row.configure(&io, true, true);
        row.favorite(&track("first"), true);
        searches.recv_timeout(WAIT).unwrap();

        row.configure(&io, true, false);
        row.configure(&io, true, true);
        row.favorite(&track("second"), true);
        searches
            .recv_timeout(WAIT)
            .expect("the next change waits for a lookup nobody needs");
    }

    #[test]
    fn disconnect_cancels_retry_promptly_and_prevents_cross_account_misdelivery() {
        let io = Io::new().unwrap();
        let (mut row, started, completed) = controlled_row();
        row.replace_account(account("alice"));
        row.configure(&io, true, true);

        row.favorite(&track("stale"), true);
        row.favorite(&track("queued"), false);
        let first = started.recv_timeout(WAIT).unwrap();
        assert_eq!(
            (first.session.as_str(), first.title.as_str(), first.saved),
            ("alice", "stale", true)
        );
        first
            .finish
            .send(Err(scrobble::Temporary("offline".into()).into()))
            .unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("alice".into(), "stale".into(), true)
        );

        row.replace_account(Account::default());
        row.favorite(&track("while-disconnected"), true);
        row.replace_account(account("bob"));
        row.configure(&io, true, true);
        row.favorite(&track("for-bob"), true);

        let next = started.recv_timeout(PROMPT).unwrap();
        assert_eq!(
            (next.session.as_str(), next.title.as_str(), next.saved),
            ("bob", "for-bob", true)
        );
        next.finish.send(Ok(())).unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("bob".into(), "for-bob".into(), true)
        );
        assert!(matches!(
            started.recv_timeout(SETTLE),
            Err(RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn account_switch_keeps_in_flight_for_old_account_and_never_misdelivers() {
        let io = Io::new().unwrap();
        let (mut row, started, completed) = controlled_row();
        row.replace_account(account("alice"));
        row.configure(&io, true, true);

        row.favorite(&track("alice-in-flight"), true);
        row.favorite(&track("alice-queued"), true);
        let first = started.recv_timeout(WAIT).unwrap();
        assert_eq!(
            (first.session.as_str(), first.title.as_str(), first.saved),
            ("alice", "alice-in-flight", true)
        );

        row.replace_account(account("bob"));
        row.configure(&io, true, true);
        row.favorite(&track("bob-song"), true);

        assert!(
            !first.finish.is_closed(),
            "already started request must not be aborted"
        );
        assert!(
            matches!(started.recv_timeout(SETTLE), Err(RecvTimeoutError::Timeout)),
            "new account favorite must wait until previous in-flight request completes"
        );

        first
            .finish
            .send(Err(scrobble::Temporary("offline".into()).into()))
            .unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("alice".into(), "alice-in-flight".into(), true)
        );

        let bob = started.recv_timeout(PROMPT).unwrap();
        assert_eq!(
            (bob.session.as_str(), bob.title.as_str(), bob.saved),
            ("bob", "bob-song", true)
        );
        bob.finish.send(Ok(())).unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("bob".into(), "bob-song".into(), true)
        );
        assert!(matches!(
            started.recv_timeout(SETTLE),
            Err(RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn opt_out_honors_setting_and_discards_queued_and_retried_changes() {
        let io = Io::new().unwrap();
        let (mut row, started, completed) = controlled_row();
        row.replace_account(account("alice"));
        row.configure(&io, true, false);
        row.favorite(&track("never-opted-in"), true);
        assert!(matches!(
            started.recv_timeout(SETTLE),
            Err(RecvTimeoutError::Timeout)
        ));

        row.configure(&io, true, true);
        row.favorite(&track("song"), true);
        row.favorite(&track("queued"), true);
        let like = started.recv_timeout(WAIT).unwrap();
        assert_eq!(
            (like.session.as_str(), like.title.as_str(), like.saved),
            ("alice", "song", true)
        );

        row.configure(&io, true, false);
        row.favorite(&track("while-opted-out"), true);
        assert!(
            !like.finish.is_closed(),
            "already started request must not be aborted"
        );

        like.finish
            .send(Err(scrobble::Temporary("offline".into()).into()))
            .unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("alice".into(), "song".into(), true)
        );

        row.configure(&io, true, true);
        row.favorite(&track("song"), false);
        let unlike = started.recv_timeout(PROMPT).unwrap();
        assert_eq!(
            (unlike.session.as_str(), unlike.title.as_str(), unlike.saved),
            ("alice", "song", false)
        );
        unlike.finish.send(Ok(())).unwrap();
        assert_eq!(
            completed.recv_timeout(WAIT).unwrap(),
            ("alice".into(), "song".into(), false)
        );
        assert!(matches!(
            started.recv_timeout(SETTLE),
            Err(RecvTimeoutError::Timeout)
        ));
    }

    fn identity(id: &str, uid: Option<&str>, starts: u64) -> PlayIdentity {
        PlayIdentity {
            track: TrackId::Provider(id.into()),
            queue_uid: uid.map(str::to_owned),
            starts,
        }
    }

    fn elsewhere(ours: bool) -> crate::Elsewhere {
        crate::Elsewhere {
            device: music::connect::Device {
                id: "peer-1".into(),
                name: "Aria".into(),
                kind: music::connect::DeviceKind::Phone,
                volume: 1.0,
            },
            state: Arc::new(music::connect::Snapshot::default()),
            ours,
        }
    }

    #[test]
    fn remote_owner_suppresses_local_scrobbling_and_clears_stale_session() {
        assert!(!is_remote_owner(None));
        assert!(is_remote_owner(Some(&elsewhere(false))));
        assert!(!is_remote_owner(Some(&elsewhere(true))));

        let t0 = Instant::now();
        let w0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut session = PlaySession::default();
        assert!(
            !session
                .begin_with_handoff(
                    identity("song-1", Some("q-1"), 1),
                    Duration::from_secs(240),
                    t0,
                    w0
                )
                .0
        );
        session.follow(true, t0);
        // Played 90s locally before handing off to paired phone.
        assert_eq!(
            session.elapsed(t0 + Duration::from_secs(90)),
            Duration::from_secs(90)
        );

        // Handoff to remote clears accumulated elapsed time and identity so returning later
        // cannot combine pre-transfer elapsed time with post-transfer remainder.
        session.clear();
        assert!(session.current().is_none());
        assert_eq!(
            session.elapsed(t0 + Duration::from_secs(200)),
            Duration::ZERO
        );
    }

    #[test]
    fn pause_resume_and_seek_rebuffer_keep_same_play_without_crediting_skipped_time() {
        let t0 = Instant::now();
        let w0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let id = identity("song-1", Some("q-1"), 3);
        let mut session = PlaySession::default();
        assert!(
            !session
                .begin_with_handoff(id.clone(), Duration::from_secs(240), t0, w0)
                .0
        );
        session.follow(true, t0);
        // Pause after 40s.
        session.follow(false, t0 + Duration::from_secs(40));
        // Resume 5 minutes later (same track, queue_uid, starts) -> same play, paused gap ignored.
        assert!(
            session
                .begin_with_handoff(
                    id.clone(),
                    Duration::from_secs(240),
                    t0 + Duration::from_secs(340),
                    w0
                )
                .0
        );
        session.follow(true, t0 + Duration::from_secs(340));
        // Rebuffer after seek (Loading -> Playing) emits StartedPlayback with identical identity.
        assert!(
            session
                .begin_with_handoff(
                    id,
                    Duration::from_secs(240),
                    t0 + Duration::from_secs(360),
                    w0
                )
                .0
        );
        session.follow(true, t0 + Duration::from_secs(360));
        assert_eq!(
            session.elapsed(t0 + Duration::from_secs(360)),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn legitimate_repeat_listens_start_a_new_play_instance() {
        let t0 = Instant::now();
        let w0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut session = PlaySession::default();
        assert!(
            !session
                .begin_with_handoff(
                    identity("song-1", Some("q-1"), 1),
                    Duration::from_secs(240),
                    t0,
                    w0
                )
                .0
        );
        session.follow(true, t0);
        session.follow(false, t0 + Duration::from_secs(120));
        session.reported = true;

        // Second occurrence of the same song in the queue (different queue_uid).
        assert!(
            !session
                .begin_with_handoff(
                    identity("song-1", Some("q-2"), 1),
                    Duration::from_secs(240),
                    t0 + Duration::from_secs(125),
                    w0
                )
                .0
        );
        assert!(!session.reported);
        assert_eq!(
            session.elapsed(t0 + Duration::from_secs(125)),
            Duration::ZERO
        );

        // Re-selecting the same track from the UI increments `starts`.
        session.reported = true;
        assert!(
            !session
                .begin_with_handoff(
                    identity("song-1", Some("q-2"), 2),
                    Duration::from_secs(240),
                    t0 + Duration::from_secs(130),
                    w0
                )
                .0
        );
        assert!(!session.reported);

        // Repeat-one calls `clear()` on EndedPlayback, then starts the same track again.
        session.reported = true;
        session.clear();
        assert!(
            !session
                .begin_with_handoff(
                    identity("song-1", Some("q-2"), 2),
                    Duration::from_secs(240),
                    t0 + Duration::from_secs(135),
                    w0
                )
                .0
        );
        assert!(!session.reported);
    }

    #[test]
    fn split_play_35_plus_35_handoff_earns_once_with_original_start_time() {
        let t0 = Instant::now();
        let orig_wall = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let later_wall = orig_wall + Duration::from_secs(90);
        let duration = Duration::from_secs(240); // 50% = 120s; 35% = 84s

        let mut session = PlaySession::default();
        session.stage_handoff(
            TrackId::Provider("song-1".into()),
            ScrobbleHandoff {
                listened_ms: 84_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec![],
            },
            t0,
        );
        let (resumed, applied) = session.begin_with_handoff(
            identity("song-1", Some("q-1"), 1),
            duration,
            t0 + Duration::from_secs(1),
            later_wall,
        );
        assert!(!resumed);
        let applied = applied.expect("matching handoff should apply");
        assert_eq!(applied.listened, Duration::from_secs(84));
        assert_eq!(applied.started, orig_wall);
        assert!(applied.credited.is_empty());

        session.follow(true, t0 + Duration::from_secs(1));
        // After 35% more locally (84s), total is 168s >= 120s threshold.
        let total = session.elapsed(t0 + Duration::from_secs(85));
        assert_eq!(total, Duration::from_secs(168));
        let play = Play {
            artist: "Artist".into(),
            title: "Song".into(),
            album: None,
            duration,
            at: applied.started,
            isrc: None,
            artists: vec![],
            track_number: None,
            disc_number: None,
            source: None,
        };
        assert!(play.earned(total, scrobble::Threshold::default()));

        // Genuine repeat listen afterwards does NOT re-import the consumed handoff.
        session.clear();
        let (resumed2, applied2) = session.begin_with_handoff(
            identity("song-1", Some("q-1"), 1),
            duration,
            t0 + Duration::from_secs(200),
            later_wall + Duration::from_secs(200),
        );
        assert!(!resumed2);
        assert!(applied2.is_none());
        assert_eq!(
            session.elapsed(t0 + Duration::from_secs(200)),
            Duration::ZERO
        );
    }

    #[test]
    fn long_track_handoff_preserves_per_service_credits_and_allows_uncredited_services() {
        let t0 = Instant::now();
        let orig_wall = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let duration = Duration::from_secs(600); // 10 min track, 4 min cap = 240s

        let mut session = PlaySession::default();
        // Sender played 250s (>= 240s) with Last.fm + Navidrome enabled, but NOT ListenBrainz.
        session.stage_handoff(
            TrackId::Provider("long-1".into()),
            ScrobbleHandoff {
                listened_ms: 250_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec!["lastfm".into(), "navidrome".into()],
            },
            t0,
        );
        let (_, applied) = session.begin_with_handoff(
            identity("long-1", Some("q-1"), 1),
            duration,
            t0 + Duration::from_secs(1),
            orig_wall + Duration::from_secs(250),
        );
        let applied = applied.expect("handoff applies");
        assert!(applied.credited.contains("lastfm"));
        assert!(applied.credited.contains("navidrome"));
        assert!(!applied.credited.contains("listenbrainz"));
        assert_eq!(applied.listened, Duration::from_secs(250));

        // Exporting handoff carries no account tokens/usernames, only canonical slugs.
        let exported = session
            .export_handoff(
                t0 + Duration::from_secs(1),
                applied.started,
                ["listenbrainz".to_owned()],
            )
            .expect("export");
        assert_eq!(exported.listened_ms, 250_000);
        assert_eq!(exported.started_at_ms, 1_700_000_000_000);
        assert_eq!(
            exported.credited,
            vec!["lastfm", "listenbrainz", "navidrome"]
        );
    }

    #[test]
    fn stale_or_mismatched_handoff_is_rejected_and_cleared() {
        let t0 = Instant::now();
        let w0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut session = PlaySession::default();

        // Expired past HANDOFF_TTL.
        session.stage_handoff(
            TrackId::Provider("song-1".into()),
            ScrobbleHandoff {
                listened_ms: 90_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec!["lastfm".into()],
            },
            t0,
        );
        let (_, expired) = session.begin_with_handoff(
            identity("song-1", Some("q-1"), 1),
            Duration::from_secs(240),
            t0 + HANDOFF_TTL + Duration::from_secs(1),
            w0,
        );
        assert!(expired.is_none());
        assert_eq!(
            session.elapsed(t0 + HANDOFF_TTL + Duration::from_secs(1)),
            Duration::ZERO
        );

        // Mismatched track clears the pending handoff so it cannot leak to a later play of song-1.
        session.stage_handoff(
            TrackId::Provider("song-1".into()),
            ScrobbleHandoff {
                listened_ms: 90_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec!["lastfm".into()],
            },
            t0,
        );
        let (_, wrong) = session.begin_with_handoff(
            identity("song-other", Some("q-2"), 2),
            Duration::from_secs(240),
            t0 + Duration::from_secs(1),
            w0,
        );
        assert!(wrong.is_none());

        let (_, leaked) = session.begin_with_handoff(
            identity("song-1", Some("q-3"), 3),
            Duration::from_secs(240),
            t0 + Duration::from_secs(2),
            w0,
        );
        assert!(leaked.is_none());
    }

    #[test]
    fn provider_mute_skips_direct_scrobble_for_streaming_tracks_but_keeps_local_files() {
        let subsonic_track = TrackId::Provider("nav-42".into());
        let local_track = TrackId::Local("file:///music/track.flac".into());

        assert!(direct_scrobble_muted(Some(&subsonic_track), Some(false)));
        assert!(!direct_scrobble_muted(Some(&subsonic_track), Some(true)));
        assert!(!direct_scrobble_muted(Some(&subsonic_track), None));
        assert!(!direct_scrobble_muted(Some(&local_track), Some(false)));
        assert!(!direct_scrobble_muted(None, Some(false)));
    }

    #[test]
    fn duplicate_callbacks_and_arbitrary_seek_do_not_reimport_or_double_count_handoff() {
        let t0 = Instant::now();
        let orig_wall = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let duration = Duration::from_secs(240);

        let mut session = PlaySession::default();
        session.stage_handoff(
            TrackId::Provider("song-1".into()),
            ScrobbleHandoff {
                listened_ms: 80_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec!["lastfm".into()],
            },
            t0,
        );
        let (resumed, applied) = session.begin_with_handoff(
            identity("song-1", Some("q-1"), 1),
            duration,
            t0,
            orig_wall + Duration::from_secs(80),
        );
        assert!(!resumed);
        assert!(applied.is_some());
        session.follow(true, t0);

        // Duplicate follow(true) and duplicate begin_with_handoff for same PlayIdentity are no-ops.
        session.follow(true, t0 + Duration::from_secs(10));
        let (resumed_dup, applied_dup) = session.begin_with_handoff(
            identity("song-1", Some("q-1"), 1),
            duration,
            t0 + Duration::from_secs(10),
            orig_wall + Duration::from_secs(90),
        );
        assert!(resumed_dup);
        assert!(applied_dup.is_none());

        // Simulated seek + rebuffer pause/resume adds zero playhead jump time.
        session.follow(false, t0 + Duration::from_secs(10));
        session.follow(true, t0 + Duration::from_secs(15));
        assert_eq!(
            session.elapsed(t0 + Duration::from_secs(25)),
            Duration::from_secs(100) // 80s handoff + 10s + 10s, NOT 105s or 180s
        );
    }

    #[test]
    fn provider_mute_follows_matched_navidrome_override_per_service() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("settings.toml");
        std::fs::write(
            &path,
            "[scrobbling]\nskip_provider_services = ['subsonic:lastfm']\n",
        )
        .unwrap();
        let settings =
            AppSettings::load_for_test(path, Database::at(root.path().join("state.sqlite")));

        // Effective provider slug is "subsonic" when a YouTube track is substituted by a
        // matched Navidrome override, and "youtube" when falling back to YouTube.
        let yt_track = TrackId::Provider("dQw4w9WgXcQ".into());
        assert!(direct_scrobble_muted(
            Some(&yt_track),
            Some(settings.scrobbles_service("subsonic", "lastfm"))
        ));
        assert!(!direct_scrobble_muted(
            Some(&yt_track),
            Some(settings.scrobbles_service("subsonic", "listenbrainz"))
        ));
        assert!(!direct_scrobble_muted(
            Some(&yt_track),
            Some(settings.scrobbles_service("youtube", "lastfm"))
        ));
        assert!(!direct_scrobble_muted(
            Some(&yt_track),
            Some(settings.scrobbles_service("youtube", "listenbrainz"))
        ));
    }
}

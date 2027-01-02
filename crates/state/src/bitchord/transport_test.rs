//! Drive the same Playback entity used by the player bar, with the network
//! boundary replaced by in-memory channels. No provider login or phone needed.
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bitchord_connect::ConnectCommand;
use gpui::{AppContext as _, TestAppContext, TestBackgroundExecutorExt as _};
use music::features::IsrcLookup;
use music::{
    Album, AlbumDetail, Artist, ArtistProfile, ArtistRef, Credit, Encoding, Features, InputSource,
    Isrc, MediaKind, MusicApi, MusicProvider, Normalisation, PlaybackConfig,
    PlaybackEvent as BackendEvent, PlaybackEvents, PlaybackFactory, Player, Playlist,
    PlaylistDetail, PromptSink, ProviderSession, SavedArtist, Shape, SignIn, Track, TrackId,
    TrackSignal, Unplayable, UserProfile,
};
use tokio::sync::mpsc;

use super::*;
use crate::{AppSettings, Devices, Equalizer, Library, Network, QueuePosition, Scrobbling};

struct Offline(&'static str);

#[async_trait]
impl MusicProvider for Offline {
    fn name(&self) -> &'static str {
        self.0
    }
    fn slug(&self) -> &'static str {
        self.0
    }
    fn sign_in_options(&self) -> Vec<SignIn> {
        vec![]
    }
    fn stored(&self) -> bool {
        true
    }
    async fn restore(&self) -> anyhow::Result<Option<ProviderSession>> {
        Ok(None)
    }
    async fn sign_in(
        &self,
        _: SignIn,
        _: PromptSink,
        _: InputSource,
    ) -> anyhow::Result<ProviderSession> {
        anyhow::bail!("offline")
    }
    fn sign_out(&self) {}
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PlayerAction {
    Load(String, Duration),
    Seek(Duration),
    Play,
    Pause,
    Stop,
}

struct EngineLog {
    actions: Mutex<Vec<PlayerAction>>,
    fail_ids: Mutex<HashSet<String>>,
    emit_signal: Mutex<bool>,
    events_tx: Mutex<Option<mpsc::UnboundedSender<BackendEvent>>>,
}

impl Default for EngineLog {
    fn default() -> Self {
        Self {
            actions: Mutex::new(Vec::new()),
            fail_ids: Mutex::new(HashSet::new()),
            emit_signal: Mutex::new(true),
            events_tx: Mutex::new(None),
        }
    }
}

impl EngineLog {
    fn record(&self, action: PlayerAction) {
        self.actions.lock().unwrap().push(action);
    }

    fn take(&self) -> Vec<PlayerAction> {
        std::mem::take(&mut *self.actions.lock().unwrap())
    }

    fn take_loads(&self) -> Vec<(String, Duration)> {
        self.take()
            .into_iter()
            .filter_map(|action| match action {
                PlayerAction::Load(id, at) => Some((id, at)),
                _ => None,
            })
            .collect()
    }

    fn fail_on(&self, id: &str) {
        self.fail_ids.lock().unwrap().insert(id.to_owned());
    }

    fn suppress_signal(&self) {
        *self.emit_signal.lock().unwrap() = false;
    }

    fn emit_event(&self, event: BackendEvent) {
        if let Some(tx) = self.events_tx.lock().unwrap().as_ref() {
            let _ = tx.send(event);
        }
    }
}

struct FakePlayer {
    log: Arc<EngineLog>,
    events: mpsc::UnboundedSender<BackendEvent>,
    current: Mutex<Option<TrackId>>,
    encoding: Encoding,
}

impl Player for FakePlayer {
    fn load(&self, track_id: &TrackId, at: Duration, _seamless: bool) -> anyhow::Result<()> {
        let raw = track_id.to_string();
        self.log.record(PlayerAction::Load(raw.clone(), at));
        *self.current.lock().unwrap() = Some(track_id.clone());
        if self.log.fail_ids.lock().unwrap().contains(&raw) {
            let _ = self.events.send(BackendEvent::Unavailable {
                id: Some(track_id.clone()),
                cause: Unplayable::Failed,
            });
            return Ok(());
        }
        if *self.log.emit_signal.lock().unwrap() {
            let rate = match self.encoding {
                Encoding::Flac { rate, .. } if rate > 0 => rate,
                _ => 44_100,
            };
            let _ = self.events.send(BackendEvent::Signal {
                id: track_id.clone(),
                track: TrackSignal {
                    encoding: Some(self.encoding),
                    converted: None,
                    rate,
                    channels: 2,
                    normalisation: Normalisation::Off,
                    direct: false,
                },
            });
        }
        let _ = self.events.send(BackendEvent::Playing {
            id: Some(track_id.clone()),
            at,
        });
        Ok(())
    }

    fn load_paused_at(&self, track_id: &TrackId, at: Duration) -> anyhow::Result<()> {
        *self.current.lock().unwrap() = Some(track_id.clone());
        let _ = self.events.send(BackendEvent::Paused {
            id: Some(track_id.clone()),
            at,
        });
        Ok(())
    }

    fn preload(&self, _track_id: &TrackId, _segue: bool) -> anyhow::Result<()> {
        Ok(())
    }

    fn play(&self) {
        self.log.record(PlayerAction::Play);
        if let Some(id) = self.current.lock().unwrap().clone() {
            let _ = self.events.send(BackendEvent::Playing {
                id: Some(id),
                at: Duration::ZERO,
            });
        }
    }

    fn pause(&self) {
        self.log.record(PlayerAction::Pause);
        if let Some(id) = self.current.lock().unwrap().clone() {
            let _ = self.events.send(BackendEvent::Paused {
                id: Some(id),
                at: Duration::ZERO,
            });
        }
    }

    fn stop(&self) {
        self.log.record(PlayerAction::Stop);
    }

    fn seek(&self, position: Duration) {
        self.log.record(PlayerAction::Seek(position));
        if let Some(id) = self.current.lock().unwrap().clone() {
            let _ = self.events.send(BackendEvent::Seeked {
                id: Some(id),
                at: position,
            });
        }
    }

    fn set_gain(&self, _gain: f32) {}
}

struct FakeEvents(mpsc::UnboundedReceiver<BackendEvent>);

#[async_trait]
impl PlaybackEvents for FakeEvents {
    async fn next(&mut self) -> Option<BackendEvent> {
        self.0.recv().await
    }
}

struct FakeFactory {
    log: Arc<EngineLog>,
    encoding: Encoding,
}

impl PlaybackFactory for FakeFactory {
    fn start(&self, _config: PlaybackConfig) -> (Box<dyn Player>, Box<dyn PlaybackEvents>) {
        let (tx, rx) = mpsc::unbounded_channel();
        *self.log.events_tx.lock().unwrap() = Some(tx.clone());
        (
            Box::new(FakePlayer {
                log: self.log.clone(),
                events: tx,
                current: Mutex::new(None),
                encoding: self.encoding,
            }),
            Box::new(FakeEvents(rx)),
        )
    }
}

struct FakeApi {
    tracks: HashMap<String, Track>,
    isrc_map: HashMap<String, Vec<Track>>,
    search_results: Vec<Track>,
}

impl FakeApi {
    fn new(tracks: Vec<Track>) -> Self {
        let mut by_id = HashMap::new();
        let mut by_isrc: HashMap<String, Vec<Track>> = HashMap::new();
        for track in &tracks {
            if let Some(id) = track.provider_id() {
                by_id.insert(id.to_owned(), track.clone());
            }
            if let Some(isrc) = track.meta.isrc.as_deref().and_then(Isrc::read) {
                by_isrc
                    .entry(isrc.as_str().to_owned())
                    .or_default()
                    .push(track.clone());
            }
        }
        Self {
            tracks: by_id,
            isrc_map: by_isrc,
            search_results: tracks,
        }
    }
}

#[async_trait]
impl IsrcLookup for FakeApi {
    async fn by_isrc(&self, isrc: &Isrc) -> anyhow::Result<Vec<Track>> {
        Ok(self
            .isrc_map
            .get(isrc.as_str())
            .cloned()
            .unwrap_or_default())
    }
}

#[async_trait]
impl MusicApi for FakeApi {
    fn share_url(&self, _kind: MediaKind, _id: &str) -> Option<String> {
        None
    }
    async fn profile(&self) -> anyhow::Result<UserProfile> {
        Ok(UserProfile {
            id: "user".into(),
            display_name: "User".into(),
            ..UserProfile::default()
        })
    }
    async fn artist(&self, _artist_id: &str) -> anyhow::Result<Artist> {
        anyhow::bail!("unused")
    }
    async fn artist_profile(&self, _artist_id: &str) -> anyhow::Result<ArtistProfile> {
        anyhow::bail!("unused")
    }
    async fn artist_images(&self, _ids: Vec<String>) -> anyhow::Result<HashMap<String, String>> {
        Ok(HashMap::new())
    }
    async fn saved_tracks(&self) -> anyhow::Result<Vec<Track>> {
        Ok(Vec::new())
    }
    async fn set_track_saved(&self, _track_id: &str, _saved: bool) -> anyhow::Result<()> {
        Ok(())
    }
    async fn track(&self, track_id: &str) -> anyhow::Result<Track> {
        if track_id == "slow-lookup" {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        self.tracks
            .get(track_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing track {track_id}"))
    }
    async fn credits(&self, _track_id: &str) -> anyhow::Result<Vec<Credit>> {
        Ok(Vec::new())
    }
    async fn playlists(&self) -> anyhow::Result<Vec<Playlist>> {
        Ok(Vec::new())
    }
    async fn create_playlist(&self, _name: &str) -> anyhow::Result<String> {
        anyhow::bail!("unused")
    }
    async fn rename_playlist(&self, _playlist_id: &str, _name: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn delete_playlist(&self, _playlist_id: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn remove_playlist_from_library(&self, _playlist_id: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn add_playlist_to_library(&self, _playlist_id: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn add_track_to_playlist(
        &self,
        _playlist_id: &str,
        _track_id: &str,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn remove_track_from_playlist(
        &self,
        _playlist_id: &str,
        _track_id: &str,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn saved_albums(&self) -> anyhow::Result<Vec<Album>> {
        Ok(Vec::new())
    }
    async fn set_album_saved(&self, _album_id: &str, _saved: bool) -> anyhow::Result<()> {
        Ok(())
    }
    async fn saved_artists(&self) -> anyhow::Result<Vec<SavedArtist>> {
        Ok(Vec::new())
    }
    async fn set_artist_saved(&self, _artist_id: &str, _saved: bool) -> anyhow::Result<()> {
        Ok(())
    }
    async fn album(&self, _album_id: &str) -> anyhow::Result<AlbumDetail> {
        anyhow::bail!("unused")
    }
    async fn album_tracks(&self, _album_id: &str) -> anyhow::Result<Vec<Track>> {
        Ok(Vec::new())
    }
    async fn playlist(&self, _playlist_id: &str) -> anyhow::Result<PlaylistDetail> {
        anyhow::bail!("unused")
    }
    async fn playlist_tracks(&self, _playlist_id: &str) -> anyhow::Result<Vec<Track>> {
        Ok(Vec::new())
    }
    async fn playlist_covers(
        &self,
        _playlist_id: &str,
        _wanted: usize,
    ) -> anyhow::Result<Vec<String>> {
        Ok(Vec::new())
    }
    async fn search(&self, _query: &str) -> anyhow::Result<Vec<Track>> {
        Ok(self.search_results.clone())
    }
}

struct FakeProvider {
    slug: &'static str,
    name: &'static str,
    stored: bool,
    public_art: bool,
    supports_isrc: bool,
    api: Arc<FakeApi>,
    factory: Arc<FakeFactory>,
}

impl FakeProvider {
    fn new(
        slug: &'static str,
        name: &'static str,
        stored: bool,
        supports_isrc: bool,
        encoding: Encoding,
        tracks: Vec<Track>,
    ) -> (Arc<Self>, Arc<EngineLog>) {
        let log = Arc::new(EngineLog::default());
        let provider = Arc::new(Self {
            slug,
            name,
            stored,
            public_art: slug != SUBSONIC_SLUG,
            supports_isrc,
            api: Arc::new(FakeApi::new(tracks)),
            factory: Arc::new(FakeFactory {
                log: log.clone(),
                encoding,
            }),
        });
        (provider, log)
    }
}

#[async_trait]
impl MusicProvider for FakeProvider {
    fn name(&self) -> &'static str {
        self.name
    }
    fn slug(&self) -> &'static str {
        self.slug
    }
    fn sign_in_options(&self) -> Vec<SignIn> {
        vec![]
    }
    fn stored(&self) -> bool {
        self.stored
    }
    fn public_art(&self) -> bool {
        self.public_art
    }
    async fn restore(&self) -> anyhow::Result<Option<ProviderSession>> {
        if !self.stored {
            return Ok(None);
        }
        let mut features = Features::default();
        if self.supports_isrc {
            features = features.with::<dyn IsrcLookup>(self.api.clone());
        }
        Ok(Some(ProviderSession {
            profile: UserProfile {
                id: format!("user-{}", self.slug),
                display_name: self.name.to_owned(),
                ..UserProfile::default()
            },
            api: self.api.clone(),
            playback: self.factory.clone(),
            shape: Shape::Saved,
            authenticated: true,
            features,
        }))
    }
    async fn sign_in(
        &self,
        _: SignIn,
        _: PromptSink,
        _: InputSource,
    ) -> anyhow::Result<ProviderSession> {
        anyhow::bail!("unused")
    }
    fn sign_out(&self) {}
}

fn catalog_track(id: &str, title: &str, artist: &str, secs: u64, isrc: Option<&str>) -> Track {
    let mut meta = music::Meta::default();
    if let Some(isrc) = isrc {
        meta.edit(|m| m.isrc = Some(isrc.to_owned()));
    }
    Track {
        id: Some(TrackId::Provider(id.to_owned())),
        name: title.to_owned(),
        playable: true,
        artists: artist.into(),
        artist_refs: vec![ArtistRef {
            name: artist.to_owned(),
            ..ArtistRef::default()
        }]
        .into(),
        duration: Duration::from_secs(secs),
        cover: Some("https://example.com/art.jpg".into()),
        meta,
        ..Track::default()
    }
}

fn wire_track(
    id: &str,
    title: &str,
    artist: &str,
    secs: u64,
    fallback_youtube_id: Option<&str>,
    isrc: Option<&str>,
) -> ConnectTrack {
    ConnectTrack {
        id: id.into(),
        title: title.into(),
        artist: artist.into(),
        artist_id: None,
        album: None,
        album_id: None,
        duration_ms: Some((secs * 1000) as i64),
        thumbnail: None,
        explicit: false,
        video: false,
        fallback_youtube_id: fallback_youtube_id.map(str::to_owned),
        isrc: isrc.map(str::to_owned),
    }
}

fn drain_async(cx: &mut TestAppContext) {
    for _ in 0..10 {
        std::thread::sleep(Duration::from_millis(15));
        cx.executor().advance_clock(Duration::from_millis(35));
        cx.run_until_parked();
    }
}

struct Harness {
    _root: tempfile::TempDir,
    settings: Entity<AppSettings>,
    session: Entity<Session>,
    playback: Entity<Playback>,
    devices: Entity<Devices>,
    scrobbling: Entity<Scrobbling>,
    _connect: Entity<BitChordConnect>,
    events: mpsc::UnboundedSender<ConnectEvent>,
    commands: mpsc::UnboundedReceiver<ConnectCommand>,
}

impl Harness {
    fn new(
        initial_provider: &'static str,
        prefer_apple: bool,
        providers: Vec<Arc<dyn MusicProvider>>,
        cx: &mut TestAppContext,
    ) -> Self {
        Self::build(initial_provider, prefer_apple, providers, true, cx)
    }

    fn disconnected(
        initial_provider: &'static str,
        prefer_apple: bool,
        providers: Vec<Arc<dyn MusicProvider>>,
        cx: &mut TestAppContext,
    ) -> Self {
        Self::build(initial_provider, prefer_apple, providers, false, cx)
    }

    fn build(
        initial_provider: &'static str,
        prefer_apple: bool,
        providers: Vec<Arc<dyn MusicProvider>>,
        connect_phone: bool,
        cx: &mut TestAppContext,
    ) -> Self {
        cx.executor().allow_parking();
        let _ = rustls::crypto::ring::default_provider().install_default();
        let root = tempfile::tempdir().unwrap();
        let io = Io::new().unwrap();
        cx.update(|cx| cx.set_global(io.clone()));
        let settings = cx.new(|cx| {
            let mut settings = AppSettings::kept_in(root.path());
            settings.set_provider(Some(initial_provider), cx);
            settings.set_prefer_apple_over_youtube(prefer_apple, cx);
            settings
        });
        let session = cx.new(|cx| {
            Session::new(
                providers,
                Arc::new(Offline("local")),
                settings.clone(),
                io.clone(),
                cx,
            )
        });
        let network = cx.new(|cx| Network::new(session.clone(), settings.clone(), io.clone(), cx));
        let library = cx.new(|cx| {
            Library::new(
                session.clone(),
                io.clone(),
                storage::Cache::at(root.path().join("cache.sqlite")),
                cx,
            )
        });
        let queue = cx.new(|cx| Queue::new(session.clone(), settings.clone(), cx));
        let eq = cx.new(|cx| Equalizer::new(settings.clone(), cx));
        let playback =
            cx.new(|cx| Playback::new(session.clone(), queue.clone(), settings.clone(), &eq, cx));
        let devices = cx.new(|cx| {
            Devices::new(
                playback.clone(),
                queue.clone(),
                library.clone(),
                settings.clone(),
                session.clone(),
                io.clone(),
                cx,
            )
        });
        let scrobbling = cx.new(|cx| {
            Scrobbling::new_for_test(
                playback.clone(),
                session.clone(),
                settings.clone(),
                &library,
                &network,
                storage::Database::at(root.path().join("scrobble.sqlite")),
                cx,
            )
        });
        let (handle, commands) = ConnectHandle::channel();
        let (events, rx) = mpsc::unbounded_channel();
        let connect = cx.new(|cx| {
            BitChordConnect::with_transport(
                session.clone(),
                playback.clone(),
                queue,
                settings.clone(),
                io,
                Ok((handle, rx)),
                cx,
            )
        });
        connect.update(cx, |c, cx| c.set_scrobbling(scrobbling.clone(), cx));
        devices.update(cx, |d, cx| d.follow_phone(&connect, cx));
        session.update(cx, |s, cx| s.restore(cx));
        drain_async(cx);
        if connect_phone {
            events
                .send(ConnectEvent::Connected {
                    peer_id: "phone".into(),
                    peer_name: "Aria".into(),
                    platform: "android".into(),
                    form: "phone".into(),
                    host: "127.0.0.1".into(),
                    port: 47231,
                })
                .unwrap();
            drain_async(cx);
        }
        Self {
            _root: root,
            settings,
            session,
            playback,
            devices,
            scrobbling,
            _connect: connect,
            events,
            commands,
        }
    }

    fn drain_commands(&mut self) -> Vec<ConnectCommand> {
        let mut out = Vec::new();
        while let Ok(cmd) = self.commands.try_recv() {
            out.push(cmd);
        }
        out
    }
}

#[gpui::test]
fn main_player_steers_one_phone_across_seeks_and_track_changes(cx: &mut TestAppContext) {
    cx.executor().allow_parking();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let root = tempfile::tempdir().unwrap();
    let settings = cx.new(|cx| {
        let mut settings = AppSettings::kept_in(root.path());
        settings.set_provider(Some(YOUTUBE_SLUG), cx);
        settings.set_offline_mode(true, cx);
        settings
    });
    let io = Io::new().unwrap();
    let session = cx.new(|cx| {
        Session::new(
            vec![Arc::new(Offline(YOUTUBE_SLUG))],
            Arc::new(Offline("local")),
            settings.clone(),
            io.clone(),
            cx,
        )
    });
    let queue = cx.new(|cx| Queue::new(session.clone(), settings.clone(), cx));
    let eq = cx.new(|cx| Equalizer::new(settings.clone(), cx));
    let playback =
        cx.new(|cx| Playback::new(session.clone(), queue.clone(), settings.clone(), &eq, cx));
    let library = cx.new(|cx| {
        Library::new(
            session.clone(),
            io.clone(),
            storage::Cache::at(root.path().join("cache.sqlite")),
            cx,
        )
    });
    let devices = cx.new(|cx| {
        Devices::new(
            playback.clone(),
            queue.clone(),
            library,
            settings.clone(),
            session.clone(),
            io.clone(),
            cx,
        )
    });
    let (handle, mut commands) = ConnectHandle::channel();
    let (events, rx) = mpsc::unbounded_channel();
    let connect = cx.new(|cx| {
        BitChordConnect::with_transport(
            session,
            playback.clone(),
            queue,
            settings,
            io,
            Ok((handle, rx)),
            cx,
        )
    });
    devices.update(cx, |d, cx| d.follow_phone(&connect, cx));
    let connected = ConnectEvent::Connected {
        peer_id: "phone".into(),
        peer_name: "Phone".into(),
        platform: "android".into(),
        form: "phone".into(),
        host: "localhost".into(),
        port: 47231,
    };
    events.send(connected.clone()).unwrap();
    cx.run_until_parked();
    while commands.try_recv().is_ok() {}
    let songs =
        ["song0000001", "song0000002", "song0000001"].map(|id| super::tests::track(id, None));
    let report = |i: usize, playing, position_ms| ConnectEvent::PeerState {
        peer_id: "phone".into(),
        state: Box::new(WireState {
            active: true,
            playing,
            track: Some(songs[i].clone()),
            position_ms,
            duration_ms: 180000,
            ..WireState::default()
        }),
    };
    let order = |index| ConnectEvent::PeerQueue {
        peer_id: "phone".into(),
        queue: WireQueue {
            tracks: songs.to_vec(),
            index,
            edit: false,
        },
    };
    events.send(report(0, true, 1000)).unwrap();
    events.send(order(0)).unwrap();
    cx.run_until_parked();
    playback.update(cx, |p, cx| {
        assert!(!p.shown_queue(cx).editable());
        assert_eq!(
            p.shown_track(cx).unwrap().provider_id(),
            Some("song0000001")
        );
        p.seek_fraction(0.5, cx);
        p.next(cx);
    });
    let receive = |commands: &mut mpsc::UnboundedReceiver<ConnectCommand>| {
        let ConnectCommand::SendControl { peer_id, control } = commands.try_recv().unwrap() else {
            panic!("expected phone control")
        };
        assert_eq!(peer_id, "phone");
        control
    };
    assert_eq!(receive(&mut commands).position_ms, Some(90000));
    assert_eq!(receive(&mut commands).action, "next");
    events.send(order(1)).unwrap();
    events.send(report(1, false, 1234)).unwrap();
    cx.run_until_parked();
    playback.update(cx, |p, cx| {
        assert_eq!(p.shown_time(cx).0, Duration::from_millis(1234));
        let pick = p
            .shown_queue(cx)
            .remote_pick(QueuePosition::Upcoming(0), cx)
            .unwrap();
        p.jump_remote_queue(&pick, cx);
    });
    let jump = receive(&mut commands);
    assert_eq!((jump.action.as_str(), jump.index), ("jump", Some(2)));
    events.send(report(2, true, 0)).unwrap();
    events.send(order(2)).unwrap();
    cx.run_until_parked();
    playback.update(cx, |p, cx| {
        let tracks = songs
            .iter()
            .map(|s| phone::metadata(s, Some(YOUTUBE_SLUG)))
            .collect();
        p.start(tracks, 1, None, cx);
    });
    let ConnectCommand::SendLoad { peer_id, load } = commands.try_recv().unwrap() else {
        panic!("expected selection on phone")
    };
    assert_eq!(peer_id, "phone");
    assert_eq!(load.tracks[0].id, songs[1].id);
    events
        .send(ConnectEvent::Disconnected {
            peer_id: "phone".into(),
            reason: "sleep".into(),
        })
        .unwrap();
    cx.run_until_parked();
    playback.update(cx, |p, cx| assert!(p.steered(cx).is_none()));
    events.send(connected).unwrap();
    events.send(report(1, false, 35200)).unwrap();
    cx.run_until_parked();
    playback.update(cx, |p, cx| {
        assert_eq!(p.shown_time(cx).0, Duration::from_millis(35200))
    });
}

#[gpui::test]
fn connect_youtube_queue_respects_opt_in_and_preserves_seek_control_and_fallback(
    cx: &mut TestAppContext,
) {
    let yt_matched = catalog_track(
        "dQw4w9WgXcQ",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        None,
    );
    let yt_unmatched = catalog_track(
        "abc_123-XYZ",
        "Never Gonna Give You Up (Nightcore Remix)",
        "Rick Astley",
        170,
        None,
    );
    let apple_song = catalog_track(
        "1440857781",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        Some("GBARL9300135"),
    );

    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_matched, yt_unmatched],
    );
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song],
    );

    // 1. With opt-in OFF, incoming YouTube queue plays directly on YouTube (Apple untouched).
    let mut h = Harness::new(YOUTUBE_SLUG, false, vec![yt, apple], cx);
    h.drain_commands();
    let load = Load {
        tracks: vec![
            wire_track(
                "dQw4w9WgXcQ",
                "Never Gonna Give You Up",
                "Rick Astley - Topic",
                213,
                None,
                Some("GBARL9300135"),
            ),
            wire_track(
                "abc_123-XYZ",
                "Never Gonna Give You Up (Nightcore Remix)",
                "Rick Astley",
                170,
                None,
                None,
            ),
        ],
        index: 0,
        position_ms: 42_000,
        playing: true,
        repeat: "off".into(),
        shuffle: false,
        scrobble: None,
    };
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: load.clone(),
        })
        .unwrap();
    drain_async(cx);
    assert!(yt_log.take().contains(&PlayerAction::Load(
        "dQw4w9WgXcQ".into(),
        Duration::from_secs(42)
    )));
    assert!(apple_log.take().is_empty());

    // 2. Turn opt-in ON: incoming YouTube load upgrades to Apple Music AAC preserving position,
    //    publishes apple:<digits> + fallbackYoutubeId + isrc, and forwards seek/pause/play!
    h.settings
        .update(cx, |s, cx| s.set_prefer_apple_over_youtube(true, cx));
    h.drain_commands();
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load,
        })
        .unwrap();
    drain_async(cx);
    assert!(apple_log.take().contains(&PlayerAction::Load(
        "1440857781".into(),
        Duration::from_secs(42)
    )));
    assert!(yt_log.take_loads().is_empty());

    let published = h.drain_commands();
    let latest_state = published.iter().rev().find_map(|cmd| match cmd {
        ConnectCommand::SendState(state) => Some(state),
        _ => None,
    });
    let state_track = latest_state
        .and_then(|s| s.track.as_ref())
        .expect("published state track");
    assert_eq!(state_track.id, "apple:1440857781");
    assert_eq!(
        state_track.fallback_youtube_id.as_deref(),
        Some("dQw4w9WgXcQ")
    );
    assert_eq!(state_track.isrc.as_deref(), Some("GBARL9300135"));

    // Signal path reports Apple AAC 256 kbps for the substituted track.
    h.playback.read_with(cx, |p, _| {
        let signal = p.track_signal().flatten().expect("aac signal");
        assert_eq!(signal.encoding, Some(Encoding::Aac { kbps: 256 }));
    });

    // Remote seek and pause from Aria control the Apple engine directly.
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                position_ms: Some(90_000),
                ..WireControl::action("seek")
            },
        })
        .unwrap();
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl::action("pause"),
        })
        .unwrap();
    drain_async(cx);
    let actions = apple_log.take();
    assert!(actions.contains(&PlayerAction::Seek(Duration::from_secs(90))));
    assert!(actions.contains(&PlayerAction::Pause));

    // 3. Jump to the unmatched Nightcore remix in the same queue -> falls back cleanly to YouTube!
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                id: Some("abc_123-XYZ".into()),
                index: Some(1),
                ..WireControl::action("jump")
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(
        yt_log
            .take()
            .contains(&PlayerAction::Load("abc_123-XYZ".into(), Duration::ZERO))
    );
    assert!(
        !apple_log
            .take()
            .iter()
            .any(|a| matches!(a, PlayerAction::Load(..)))
    );
}

#[gpui::test]
fn runtime_apple_playback_failure_falls_back_to_youtube_at_position(cx: &mut TestAppContext) {
    let yt_song = catalog_track(
        "dQw4w9WgXcQ",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        None,
    );
    let apple_song = catalog_track(
        "1440857781",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        Some("GBARL9300135"),
    );

    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_song],
    );
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song],
    );
    // Simulate Widevine/stream failure when Apple engine attempts to play the matched track.
    apple_log.fail_on("1440857781");

    let mut h = Harness::new(YOUTUBE_SLUG, true, vec![yt, apple], cx);
    h.drain_commands();
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "dQw4w9WgXcQ",
                    "Never Gonna Give You Up",
                    "Rick Astley",
                    213,
                    None,
                    Some("GBARL9300135"),
                )],
                index: 0,
                position_ms: 30_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);

    // Apple attempted to load, failed, and Playback fell back seamlessly to YouTube at 30s.
    assert!(apple_log.take().contains(&PlayerAction::Load(
        "1440857781".into(),
        Duration::from_secs(30)
    )));
    assert!(yt_log.take().contains(&PlayerAction::Load(
        "dQw4w9WgXcQ".into(),
        Duration::from_secs(30)
    )));
    h.playback.read_with(cx, |p, _| {
        assert_eq!(*p.state(), PlaybackState::Playing);
        assert!(p.active_override().is_none());
    });
}

#[gpui::test]
fn navidrome_beats_apple_and_falls_back_through_apple_to_youtube(cx: &mut TestAppContext) {
    let navi_song = catalog_track("42", "Blue Monday", "New Order", 447, Some("GBAAP0300011"));
    let apple_song = catalog_track(
        "90001",
        "Blue Monday",
        "New Order",
        447,
        Some("GBAAP0300011"),
    );
    let yt_song = catalog_track("ytBlueMon01", "Blue Monday", "New Order", 447, None);
    let yt_only = catalog_track("ytOnly00001", "Obscure Bootleg", "Unknown", 180, None);

    // Case 1: Navidrome IS signed in -> incoming navidrome:42 plays on Navidrome, never Apple.
    let (navi_on, navi_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic / Navidrome",
        true,
        false,
        Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        vec![navi_song],
    );
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song.clone()],
    );
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_song.clone(), yt_only.clone()],
    );

    let h = Harness::new(YOUTUBE_SLUG, true, vec![navi_on, apple, yt], cx);
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "navidrome:42",
                    "Blue Monday",
                    "New Order",
                    447,
                    Some("ytBlueMon01"),
                    Some("GBAAP0300011"),
                )],
                index: 0,
                position_ms: 10_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(
        navi_log
            .take()
            .contains(&PlayerAction::Load("42".into(), Duration::from_secs(10)))
    );
    assert!(apple_log.take().is_empty());
    assert!(yt_log.take().is_empty());

    // Case 2: Navidrome NOT signed in -> navidrome:42 falls back to Apple Music AAC (Priority 2),
    //         while unmatched navidrome:99 with fallbackYoutubeId falls back to YouTube (Priority 3).
    let (navi_off, _) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic / Navidrome",
        false,
        false,
        Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        vec![],
    );
    let (apple2, apple2_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song],
    );
    let (yt2, yt2_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_song, yt_only],
    );
    let h2 = Harness::new(YOUTUBE_SLUG, true, vec![navi_off, apple2, yt2], cx);
    h2.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![
                    wire_track(
                        "navidrome:42",
                        "Blue Monday",
                        "New Order",
                        447,
                        Some("ytBlueMon01"),
                        Some("GBAAP0300011"),
                    ),
                    wire_track(
                        "navidrome:99",
                        "Obscure Bootleg",
                        "Unknown",
                        180,
                        Some("ytOnly00001"),
                        None,
                    ),
                ],
                index: 0,
                position_ms: 15_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(
        apple2_log
            .take()
            .contains(&PlayerAction::Load("90001".into(), Duration::from_secs(15)))
    );
    assert!(yt2_log.take_loads().is_empty());

    // Jump to unmatched navidrome:99 -> plays YouTube fallback.
    h2.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                id: Some("navidrome:99".into()),
                index: Some(1),
                ..WireControl::action("jump")
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(
        yt2_log
            .take()
            .contains(&PlayerAction::Load("ytOnly00001".into(), Duration::ZERO))
    );
}

#[gpui::test]
fn native_apple_tracks_publish_to_connect_and_accept_remote_control(cx: &mut TestAppContext) {
    let apple_1 = catalog_track(
        "1440857781",
        "Track One",
        "Artist A",
        200,
        Some("GBARL9300135"),
    );
    let apple_2 = catalog_track(
        "1440857782",
        "Track Two",
        "Artist B",
        180,
        Some("USRC17607839"),
    );
    let apple_upload = catalog_track("i.personalUpload", "Home Demo", "Me", 120, None);
    let yt_fallback = catalog_track("dQw4w9WgXcQ", "Track One", "Artist A", 200, None);

    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_1.clone(), apple_2.clone(), apple_upload.clone()],
    );
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_fallback],
    );

    let mut h = Harness::new(APPLE_SLUG, false, vec![apple, yt.clone()], cx);
    h.drain_commands();
    h.playback.update(cx, |p, cx| {
        p.start(vec![apple_1, apple_upload, apple_2], 0, None, cx);
    });
    drain_async(cx);

    let cmds = h.drain_commands();
    let state = cmds
        .iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("apple state published");
    let current = state.track.as_ref().expect("current apple track");
    assert_eq!(current.id, "apple:1440857781");
    assert_eq!(current.isrc.as_deref(), Some("GBARL9300135"));

    // Personal upload (non-numeric library id i.*) is excluded from portable queue; catalog tracks kept.
    let queue = cmds
        .iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendQueue(q) => Some(q),
            _ => None,
        })
        .expect("apple queue published");
    let ids: Vec<&str> = queue.tracks.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, vec!["apple:1440857781", "apple:1440857782"]);

    // Aria controls native Apple playback: seek + jump to apple:1440857782.
    apple_log.take();
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                position_ms: Some(55_000),
                ..WireControl::action("seek")
            },
        })
        .unwrap();
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                id: Some("apple:1440857782".into()),
                index: Some(1),
                ..WireControl::action("jump")
            },
        })
        .unwrap();
    drain_async(cx);
    let actions = apple_log.take();
    assert!(actions.contains(&PlayerAction::Seek(Duration::from_secs(55))));
    assert!(actions.contains(&PlayerAction::Load("1440857782".into(), Duration::ZERO)));

    // Incoming apple:<digits> load when Apple is NOT signed in falls back to fallbackYoutubeId.
    let (apple_off, _) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        false,
        true,
        Encoding::Aac { kbps: 256 },
        vec![],
    );
    let h2 = Harness::new(YOUTUBE_SLUG, false, vec![apple_off, yt], cx);
    h2.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "apple:1440857781",
                    "Track One",
                    "Artist A",
                    200,
                    Some("dQw4w9WgXcQ"),
                    Some("GBARL9300135"),
                )],
                index: 0,
                position_ms: 12_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(yt_log.take().contains(&PlayerAction::Load(
        "dQw4w9WgXcQ".into(),
        Duration::from_secs(12)
    )));
}

#[gpui::test]
fn local_sonora_youtube_playback_honors_navidrome_then_apple_then_youtube(cx: &mut TestAppContext) {
    let yt_1 = catalog_track("ytTrack0001", "Blue Monday", "New Order", 447, None);
    let yt_2 = catalog_track(
        "ytTrack0002",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        None,
    );
    let yt_3 = catalog_track("ytTrack0003", "YouTube Exclusive Mix", "DJ Demo", 300, None);
    let navi_1 = catalog_track("navi-bm", "Blue Monday", "New Order", 447, None);
    let apple_1 = catalog_track("10001", "Blue Monday", "New Order", 447, None);
    let apple_2 = catalog_track("10002", "Never Gonna Give You Up", "Rick Astley", 213, None);

    let (navi, navi_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic / Navidrome",
        true,
        false,
        Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        vec![navi_1],
    );
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_1, apple_2],
    );
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_1.clone(), yt_2.clone(), yt_3.clone()],
    );

    let h = Harness::new(YOUTUBE_SLUG, true, vec![navi, apple, yt], cx);

    // Track 1 exists in BOTH Navidrome and Apple -> Navidrome wins without leaving YouTube session!
    h.playback
        .update(cx, |p, cx| p.start(vec![yt_1, yt_2, yt_3], 0, None, cx));
    drain_async(cx);
    let actions = navi_log.take();
    assert!(
        actions.contains(&PlayerAction::Load("navi-bm".into(), Duration::ZERO)),
        "expected navi load, got navi={actions:?}, apple={:?}, yt={:?}, state={:?}, session={:?}",
        apple_log.take(),
        yt_log.take(),
        h.playback.read_with(cx, |p, _| p.state().clone()),
        h.session
            .read_with(cx, |s, _| (s.provider_slug(), s.state().clone())),
    );
    assert!(apple_log.take_loads().is_empty());
    assert!(yt_log.take_loads().is_empty());
    assert_eq!(
        h.session.read_with(cx, |s, _| s.provider_slug()),
        Some(YOUTUBE_SLUG)
    );

    // Track 2 exists only on Apple (not Navidrome) -> Apple AAC wins!
    h.playback.update(cx, |p, cx| p.next(cx));
    drain_async(cx);
    assert!(
        apple_log
            .take()
            .contains(&PlayerAction::Load("10002".into(), Duration::ZERO))
    );
    assert!(navi_log.take_loads().is_empty());
    assert!(yt_log.take_loads().is_empty());

    // Track 3 exists only on YouTube -> falls back to YouTube!
    h.playback.update(cx, |p, cx| p.next(cx));
    drain_async(cx);
    assert!(
        yt_log
            .take()
            .contains(&PlayerAction::Load("ytTrack0003".into(), Duration::ZERO))
    );
    assert!(apple_log.take_loads().is_empty());
    assert!(navi_log.take_loads().is_empty());
}

#[gpui::test]
fn connect_youtube_queue_matches_directly_on_apple_when_youtube_not_signed_in(
    cx: &mut TestAppContext,
) {
    let apple_song = catalog_track(
        "1440857781",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        Some("GBARL9300135"),
    );
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song],
    );
    let (yt_off, _) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        false,
        false,
        Encoding::Opus { kbps: 128 },
        vec![],
    );

    let h = Harness::new(APPLE_SLUG, true, vec![apple, yt_off], cx);
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![
                    wire_track(
                        "dQw4w9WgXcQ",
                        "Never Gonna Give You Up",
                        "Rick Astley",
                        213,
                        None,
                        Some("GBARL9300135"),
                    );
                    26
                ],
                index: 0,
                position_ms: 20_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(apple_log.take().contains(&PlayerAction::Load(
        "1440857781".into(),
        Duration::from_secs(20)
    )));
    assert_eq!(
        h.session.read_with(cx, |s, _| s.provider_slug()),
        Some(APPLE_SLUG)
    );

    // Repeated tracks are distinct queue occurrences even beyond the first batch.
    for _ in 0..22 {
        h.playback.update(cx, |p, cx| p.next(cx));
        cx.run_until_parked();
        std::thread::sleep(Duration::from_millis(5));
        cx.run_until_parked();
    }
    drain_async(cx);
    h._connect.read_with(cx, |c, cx| {
        let queue = c.queue.read(cx);
        assert_eq!(queue.past().len(), 22);
        assert_eq!(queue.current().unwrap().provider_id(), Some("1440857781"));
        assert_eq!(queue.upcoming().count(), 3);
    });
}

#[gpui::test]
fn signed_in_apple_session_prefers_navidrome_and_continues_to_apple_on_failure(
    cx: &mut TestAppContext,
) {
    let navi_song = catalog_track(
        "navi-42",
        "Blue Monday",
        "New Order",
        447,
        Some("GBAAP0300011"),
    );
    let apple_song = catalog_track(
        "90001",
        "Blue Monday",
        "New Order",
        447,
        Some("GBAAP0300011"),
    );

    // Case 1: Active session is Apple Music with opt-in ON -> Navidrome plays first.
    let (navi, navi_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic / Navidrome",
        true,
        false,
        Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        vec![navi_song.clone()],
    );
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song.clone()],
    );

    let h = Harness::new(APPLE_SLUG, true, vec![apple, navi], cx);
    h.playback
        .update(cx, |p, cx| p.start(vec![apple_song.clone()], 0, None, cx));
    drain_async(cx);
    assert!(
        navi_log
            .take()
            .contains(&PlayerAction::Load("navi-42".into(), Duration::ZERO))
    );
    assert!(apple_log.take_loads().is_empty());
    // Effective provider slug reflects the actual Navidrome override so per-provider scrobble
    // muting applies to Navidrome rather than Apple Music.
    h.settings
        .update(cx, |s, cx| s.set_scrobbles(SUBSONIC_SLUG, false, cx));
    h.playback.read_with(cx, |p, cx| {
        let slug = p.effective_provider_slug(cx).expect("effective slug");
        assert_eq!(slug, SUBSONIC_SLUG);
        assert!(!h.settings.read(cx).scrobbles(slug));
    });

    // Case 2: Navidrome override fails at runtime -> continues cleanly to Apple Music AAC!
    let (navi_fail, navi_fail_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic / Navidrome",
        true,
        false,
        Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        vec![navi_song],
    );
    navi_fail_log.fail_on("navi-42");
    let (apple2, apple2_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song.clone()],
    );
    let h2 = Harness::new(APPLE_SLUG, true, vec![apple2, navi_fail], cx);
    h2.playback
        .update(cx, |p, cx| p.start(vec![apple_song], 0, None, cx));
    drain_async(cx);
    assert!(
        navi_fail_log
            .take()
            .contains(&PlayerAction::Load("navi-42".into(), Duration::ZERO))
    );
    assert!(
        apple2_log
            .take()
            .contains(&PlayerAction::Load("90001".into(), Duration::ZERO))
    );
    h2.playback.read_with(cx, |p, cx| {
        assert_eq!(*p.state(), PlaybackState::Playing);
        assert_eq!(p.effective_provider_slug(cx), Some(APPLE_SLUG));
    });
}

#[gpui::test]
fn navidrome_runtime_failure_on_youtube_continues_to_apple_before_youtube(cx: &mut TestAppContext) {
    let yt_song = catalog_track(
        "ytBlueMon01",
        "Blue Monday",
        "New Order",
        447,
        Some("GBAAP0300011"),
    );
    let navi_song = catalog_track(
        "navi-42",
        "Blue Monday",
        "New Order",
        447,
        Some("GBAAP0300011"),
    );
    let apple_song = catalog_track(
        "90001",
        "Blue Monday",
        "New Order",
        447,
        Some("GBAAP0300011"),
    );

    let (navi, navi_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic / Navidrome",
        true,
        false,
        Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        vec![navi_song],
    );
    navi_log.fail_on("navi-42");
    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song],
    );
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_song.clone()],
    );

    let h = Harness::new(YOUTUBE_SLUG, true, vec![navi, apple, yt], cx);
    h.settings.update(cx, |s, cx| {
        s.set_scrobbles(SUBSONIC_SLUG, false, cx);
        s.set_scrobbles(APPLE_SLUG, true, cx);
    });
    h.playback
        .update(cx, |p, cx| p.start(vec![yt_song], 0, None, cx));
    drain_async(cx);

    // Navidrome attempted first, failed, then continued to Apple Music AAC (YouTube stayed unused).
    assert!(
        navi_log
            .take()
            .contains(&PlayerAction::Load("navi-42".into(), Duration::ZERO))
    );
    assert!(
        apple_log
            .take()
            .contains(&PlayerAction::Load("90001".into(), Duration::ZERO))
    );
    assert!(yt_log.take_loads().is_empty());
    h.playback.read_with(cx, |p, cx| {
        assert_eq!(*p.state(), PlaybackState::Playing);
        assert_eq!(p.effective_provider_slug(cx), Some(APPLE_SLUG));
        assert!(h.settings.read(cx).scrobbles(APPLE_SLUG));
    });
}

#[test]
fn expired_handoff_drops_slow_provider_result() {
    let track = catalog_track("slow-lookup", "Fixture", "Artist", 180, None);
    let api = Arc::new(FakeApi::new(vec![track.clone()]));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            resolve_handoff_tracks_with_timeout(api, vec![track], 0, Duration::from_millis(10)),
        )
        .await
        .expect("the shorter handoff deadline must win");
        assert!(result.is_none());
    });
}

#[gpui::test]
fn navidrome_track_from_aria_uses_signed_in_navidrome_even_with_apple_preference_off(
    cx: &mut TestAppContext,
) {
    let navi_song = catalog_track("42", "Blue Monday", "New Order", 447, Some("GBAAP0300011"));
    let yt_fallback = catalog_track("ytBlueMon01", "Blue Monday", "New Order", 447, None);
    let yt_only = catalog_track("ytOnly00001", "YouTube Exclusive", "Artist X", 180, None);

    // Case A: Pure Navidrome track while Sonora active provider is YouTube and Apple preference
    // is OFF -> uses signed-in Navidrome and publishes honest source + proven FLAC quality.
    let (navi, navi_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic",
        true,
        false,
        Encoding::Flac {
            depth: 24,
            rate: 96_000,
        },
        vec![navi_song.clone()],
    );
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_fallback.clone(), yt_only.clone()],
    );

    let mut h = Harness::new(YOUTUBE_SLUG, false, vec![yt, navi], cx);
    h.drain_commands();
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "navidrome:42",
                    "Blue Monday",
                    "New Order",
                    447,
                    None,
                    Some("GBAAP0300011"),
                )],
                index: 0,
                position_ms: 10_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);

    assert!(
        navi_log
            .take()
            .contains(&PlayerAction::Load("42".into(), Duration::from_secs(10)))
    );
    assert!(yt_log.take_loads().is_empty());
    let cmds = h.drain_commands();
    let latest_state = cmds
        .iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("state published");
    assert_eq!(latest_state.source.as_deref(), Some("Navidrome"));
    assert_eq!(
        latest_state.quality.as_deref(),
        Some("FLAC · 24-bit · 96 kHz")
    );
    assert_eq!(latest_state.duration_ms, 447_000);
    assert!(latest_state.position_ms >= 10_000);

    // Case B: Mixed queue [navidrome:42 (fallback ytBlueMon01), ytOnly00001] on YouTube with
    // Apple preference OFF -> plays 42 on Navidrome override (honest FLAC), then advances to
    // ytOnly00001 on YouTube (honest Opus, never fake FLAC).
    let (navi2, navi2_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic",
        true,
        false,
        Encoding::Flac {
            depth: 24,
            rate: 96_000,
        },
        vec![navi_song],
    );
    let (yt2, yt2_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_fallback.clone(), yt_only.clone()],
    );
    let mut h2 = Harness::new(YOUTUBE_SLUG, false, vec![yt2, navi2], cx);
    h2.drain_commands();
    h2.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![
                    wire_track(
                        "navidrome:42",
                        "Blue Monday",
                        "New Order",
                        447,
                        Some("ytBlueMon01"),
                        Some("GBAAP0300011"),
                    ),
                    wire_track(
                        "ytOnly00001",
                        "YouTube Exclusive",
                        "Artist X",
                        180,
                        None,
                        None,
                    ),
                ],
                index: 0,
                position_ms: 5_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(
        navi2_log
            .take()
            .contains(&PlayerAction::Load("42".into(), Duration::from_secs(5)))
    );
    assert!(yt2_log.take_loads().is_empty());
    let state_navi = h2
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("navidrome override state");
    assert_eq!(state_navi.source.as_deref(), Some("Navidrome"));
    assert_eq!(
        state_navi.quality.as_deref(),
        Some("FLAC · 24-bit · 96 kHz")
    );

    h2.playback.update(cx, |p, cx| p.next(cx));
    drain_async(cx);
    assert!(
        yt2_log
            .take()
            .contains(&PlayerAction::Load("ytOnly00001".into(), Duration::ZERO))
    );
    let state_yt = h2
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("youtube state");
    assert_eq!(state_yt.source.as_deref(), Some("YouTube"));
    assert_eq!(state_yt.quality.as_deref(), Some("Opus · 128 kbps"));

    // Case C: Missing Navidrome track WITH YouTube fallback -> honest YouTube fallback (Opus,
    // never fake FLAC). Missing Navidrome track WITHOUT fallback -> explicit unplayable error
    // while preserving existing YouTube playback.
    let (navi3, _) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic",
        true,
        false,
        Encoding::Flac {
            depth: 24,
            rate: 96_000,
        },
        vec![],
    );
    let (yt3, yt3_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_fallback, yt_only],
    );
    let mut h3 = Harness::new(YOUTUBE_SLUG, false, vec![yt3, navi3], cx);
    h3.drain_commands();
    h3.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "navidrome:missing-1",
                    "Missing Song",
                    "Ghost",
                    447,
                    Some("ytBlueMon01"),
                    None,
                )],
                index: 0,
                position_ms: 8_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(yt3_log.take().contains(&PlayerAction::Load(
        "ytBlueMon01".into(),
        Duration::from_secs(8)
    )));
    let fb_state = h3
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("fallback state");
    assert_eq!(fb_state.source.as_deref(), Some("YouTube"));
    assert_eq!(fb_state.quality.as_deref(), Some("Opus · 128 kbps"));

    // Now send an impossible Navidrome track with NO fallback -> explicit error, PC stays playing.
    h3.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "navidrome:missing-2",
                    "Gone Forever",
                    "Nobody",
                    200,
                    None,
                    None,
                )],
                index: 0,
                position_ms: 0,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    let err_cmds = h3.drain_commands();
    assert!(err_cmds.iter().any(|cmd| matches!(
        cmd,
        ConnectCommand::SendError { peer_id, error } if peer_id == "phone" && error.code == "unplayable"
    )));
    h3.playback.read_with(cx, |p, _| {
        assert_eq!(*p.state(), PlaybackState::Playing);
        assert_eq!(p.track().and_then(Track::provider_id), Some("ytBlueMon01"));
    });

    // Case D: Decoder never proves format -> quality MUST be None (never guessed FLAC).
    let (navi4, navi4_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Subsonic",
        true,
        false,
        Encoding::Flac {
            depth: 24,
            rate: 96_000,
        },
        vec![catalog_track("42", "Blue Monday", "New Order", 447, None)],
    );
    navi4_log.suppress_signal();
    let mut h4 = Harness::new(SUBSONIC_SLUG, false, vec![navi4], cx);
    h4.drain_commands();
    h4.playback.update(cx, |p, cx| {
        p.start(
            vec![catalog_track("42", "Blue Monday", "New Order", 447, None)],
            0,
            None,
            cx,
        );
    });
    drain_async(cx);
    let unproven = h4
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("unproven state");
    assert_eq!(unproven.source.as_deref(), Some("Navidrome"));
    assert_eq!(unproven.quality, None);
}

#[gpui::test]
fn apple_desktop_transfer_carries_fallback_metadata_and_preserves_pc_on_rejection(
    cx: &mut TestAppContext,
) {
    let mut apple_song = catalog_track(
        "1440857781",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        Some("GBARL9300135"),
    );
    apple_song.album = "Whenever You Need Somebody".into();
    let yt_song = catalog_track(
        "dQw4w9WgXcQ",
        "Never Gonna Give You Up",
        "Rick Astley",
        213,
        Some("GBARL9300135"),
    );

    let (apple, apple_log) = FakeProvider::new(
        APPLE_SLUG,
        "Apple Music",
        true,
        true,
        Encoding::Aac { kbps: 256 },
        vec![apple_song.clone()],
    );
    let (yt, _) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![yt_song],
    );

    let mut h = Harness::new(APPLE_SLUG, false, vec![apple, yt], cx);
    h.playback
        .update(cx, |p, cx| p.start(vec![apple_song], 0, None, cx));
    drain_async(cx);
    apple_log.take();
    h.drain_commands();

    // Transfer Apple Music desktop track to Aria.
    h._connect
        .update(cx, |c, cx| c.transfer_to_phone("phone".into(), cx));
    drain_async(cx);

    let cmds = h.drain_commands();
    let sent_load = cmds
        .iter()
        .find_map(|c| match c {
            ConnectCommand::SendLoad { peer_id, load } if peer_id == "phone" => Some(load),
            _ => None,
        })
        .expect("load sent to phone");
    let track = &sent_load.tracks[sent_load.index as usize];
    assert_eq!(track.id, "apple:1440857781");
    assert_eq!(track.fallback_youtube_id.as_deref(), Some("dQw4w9WgXcQ"));
    assert_eq!(track.isrc.as_deref(), Some("GBARL9300135"));
    assert_eq!(track.album.as_deref(), Some("Whenever You Need Somebody"));
    assert_eq!(track.duration_ms, Some(213_000));

    // Before phone accepts, PC must remain playing and NOT paused.
    assert!(!apple_log.take().contains(&PlayerAction::Pause));
    h.playback.read_with(cx, |p, _| {
        assert_eq!(*p.state(), PlaybackState::Playing);
    });
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), None);
    });

    // Phone rejects the transfer -> PC stays playing and uninterrupted!
    h.events
        .send(ConnectEvent::PeerError {
            peer_id: "phone".into(),
            code: "unplayable".into(),
            message: Some("Cannot play Apple Music track".into()),
        })
        .unwrap();
    drain_async(cx);
    assert!(!apple_log.take().contains(&PlayerAction::Pause));
    h.playback.read_with(cx, |p, _| {
        assert_eq!(*p.state(), PlaybackState::Playing);
    });
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), None);
        assert!(c.last_error().is_some());
    });

    // Retry transfer and this time phone confirms playback via fallback YouTube ID -> PC pauses
    // and hands off remote ownership cleanly.
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                id: Some("apple:1440857781".into()),
                ..WireControl::action("transferHere")
            },
        })
        .unwrap();
    drain_async(cx);
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                buffering: false,
                track: Some(wire_track(
                    "dQw4w9WgXcQ",
                    "Never Gonna Give You Up",
                    "Rick Astley",
                    213,
                    None,
                    Some("GBARL9300135"),
                )),
                position_ms: 5_000,
                duration_ms: 213_000,
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    assert!(apple_log.take().contains(&PlayerAction::Pause));
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), Some("phone"));
    });
}

#[gpui::test]
fn paired_phone_receives_desktop_state_on_connect_start_track_change_seek_and_tick(
    cx: &mut TestAppContext,
) {
    let song_1 = catalog_track("dQw4w9WgXcQ", "First Song", "Artist A", 213, None);
    let mut song_2 = catalog_track("abc_123-XYZ", "Second Song", "Artist B", 0, None);
    song_2.duration = Duration::ZERO;

    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![song_1.clone(), song_2.clone()],
    );

    // Start playing on PC BEFORE any phone connects (zero phone playback).
    let mut h = Harness::disconnected(YOUTUBE_SLUG, false, vec![yt], cx);
    h.playback
        .update(cx, |p, cx| p.start(vec![song_1, song_2], 0, None, cx));
    drain_async(cx);
    h.drain_commands();

    // 1. On connect: phone immediately receives active desktop state with real duration & quality.
    h.events
        .send(ConnectEvent::Connected {
            peer_id: "phone".into(),
            peer_name: "Aria".into(),
            platform: "android".into(),
            form: "phone".into(),
            host: "127.0.0.1".into(),
            port: 47231,
        })
        .unwrap();
    drain_async(cx);
    let on_connect = h
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("state sent on connect");
    assert!(on_connect.active);
    assert!(on_connect.playing);
    assert_eq!(on_connect.duration_ms, 213_000);
    assert_eq!(
        on_connect.track.as_ref().and_then(|t| t.duration_ms),
        Some(213_000)
    );
    assert_eq!(on_connect.source.as_deref(), Some("YouTube"));
    assert_eq!(on_connect.quality.as_deref(), Some("Opus · 128 kbps"));

    // 2. On engine Position tick: phone receives updated position and non-zero duration.
    yt_log.emit_event(BackendEvent::Position {
        id: Some(TrackId::Provider("dQw4w9WgXcQ".into())),
        at: Duration::from_secs(25),
    });
    drain_async(cx);
    let on_tick = h
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("state sent on engine position tick");
    assert_eq!(on_tick.duration_ms, 213_000);
    assert!(
        on_tick.position_ms >= 25_000,
        "expected >= 25000ms, got {}",
        on_tick.position_ms
    );

    // 3. On desktop seek: phone immediately receives new seek position and duration.
    h.playback
        .update(cx, |p, cx| p.seek(Duration::from_secs(90), cx));
    drain_async(cx);
    let on_seek = h
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("state sent on seek");
    assert_eq!(on_seek.duration_ms, 213_000);
    assert!(on_seek.position_ms >= 90_000);

    // 4. On remote seek from phone: desktop seeks and republishes updated position.
    h.events
        .send(ConnectEvent::PeerControl {
            peer_id: "phone".into(),
            control: WireControl {
                position_ms: Some(120_000),
                ..WireControl::action("seek")
            },
        })
        .unwrap();
    drain_async(cx);
    let on_remote_seek = h
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("state sent on remote seek");
    assert_eq!(on_remote_seek.duration_ms, 213_000);
    assert!(on_remote_seek.position_ms >= 120_000);

    // 5. On track change + late BackendEvent::Length: phone receives new track and updated length
    //    (fixing 0:00 / -0:00 when metadata initially lacked duration).
    h.playback.update(cx, |p, cx| p.next(cx));
    drain_async(cx);
    h.drain_commands();
    yt_log.emit_event(BackendEvent::Length {
        id: Some(TrackId::Provider("abc_123-XYZ".into())),
        duration: Duration::from_secs(185),
    });
    drain_async(cx);
    let on_length = h
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|c| match c {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("state sent after length update");
    assert_eq!(
        on_length.track.as_ref().map(|t| t.id.as_str()),
        Some("abc_123-XYZ")
    );
    assert_eq!(on_length.duration_ms, 185_000);
    assert_eq!(
        on_length.track.as_ref().and_then(|t| t.duration_ms),
        Some(185_000)
    );
}

#[gpui::test]
fn independent_mode_prevents_auto_follow_preserves_desktop_playback_and_allows_rejoin(
    cx: &mut TestAppContext,
) {
    let song_a = catalog_track("dQw4w9WgXcQ", "Desktop Song", "Artist A", 213, None);
    let song_b = catalog_track("abc_123-XYZ", "Phone Song", "Artist B", 180, None);
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![song_a.clone(), song_b],
    );

    let mut h = Harness::new(YOUTUBE_SLUG, false, vec![yt], cx);

    // 1. Desktop plays Song A; phone plays Song B with independent = true -> desktop keeps playing.
    h.playback
        .update(cx, |p, cx| p.start(vec![song_a], 0, None, cx));
    drain_async(cx);
    yt_log.take();
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                independent: true,
                track: Some(wire_track(
                    "abc_123-XYZ",
                    "Phone Song",
                    "Artist B",
                    180,
                    None,
                    None,
                )),
                position_ms: 15_000,
                duration_ms: 180_000,
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    assert!(!yt_log.take().contains(&PlayerAction::Pause));
    h.playback.read_with(cx, |p, _| {
        assert_eq!(*p.state(), PlaybackState::Playing);
        assert_eq!(p.track().and_then(Track::provider_id), Some("dQw4w9WgXcQ"));
    });
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), None);
    });
    h.devices.read_with(cx, |d, _| {
        assert!(d.steered().is_none());
    });

    // 2. Desktop pauses Song A; phone still sends independent = true -> desktop does NOT auto-follow!
    h.playback.update(cx, |p, cx| p.pause(cx));
    drain_async(cx);
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                independent: true,
                track: Some(wire_track(
                    "abc_123-XYZ",
                    "Phone Song",
                    "Artist B",
                    180,
                    None,
                    None,
                )),
                position_ms: 20_000,
                duration_ms: 180_000,
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), None);
    });
    h.devices.read_with(cx, |d, _| {
        assert!(d.steered().is_none());
    });

    // 3. Phone leaves independent mode (independent = false) while desktop is paused -> desktop
    //    follows phone cleanly.
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                independent: false,
                track: Some(wire_track(
                    "abc_123-XYZ",
                    "Phone Song",
                    "Artist B",
                    180,
                    None,
                    None,
                )),
                position_ms: 25_000,
                duration_ms: 180_000,
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), Some("phone"));
    });
    h.devices.read_with(cx, |d, _| {
        assert!(d.steered().is_some());
    });

    // 4. Phone re-enters independent = true while previously followed -> desktop releases
    //    following immediately and republishes desktop state!
    h.drain_commands();
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                independent: true,
                track: Some(wire_track(
                    "abc_123-XYZ",
                    "Phone Song",
                    "Artist B",
                    180,
                    None,
                    None,
                )),
                position_ms: 30_000,
                duration_ms: 180_000,
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), None);
    });
    h.devices.read_with(cx, |d, _| {
        assert!(d.steered().is_none());
    });
    let after_release = h.drain_commands();
    assert!(
        after_release
            .iter()
            .any(|cmd| matches!(cmd, ConnectCommand::SendState(_))),
        "expected desktop state republish after leaving follow"
    );

    // 5. Explicit handover from phone to desktop works cleanly after independent mode.
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![wire_track(
                    "abc_123-XYZ",
                    "Phone Song",
                    "Artist B",
                    180,
                    None,
                    None,
                )],
                index: 0,
                position_ms: 35_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert!(yt_log.take().contains(&PlayerAction::Load(
        "abc_123-XYZ".into(),
        Duration::from_secs(35)
    )));
    h._connect.read_with(cx, |c, _| {
        assert_eq!(c.remote_peer(), None);
    });
}

#[gpui::test]
fn scrobbling_follows_actual_playback_owner_across_transfers_and_independent_mode(
    cx: &mut TestAppContext,
) {
    let song_a = catalog_track("dQw4w9WgXcQ", "Desktop Song", "Artist A", 240, None);
    let (yt, _) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![song_a.clone()],
    );

    let mut h = Harness::new(YOUTUBE_SLUG, false, vec![yt], cx);

    // 1. Desktop owns playback -> Scrobbling tracks active play and exports handoff.
    h.playback
        .update(cx, |p, cx| p.start(vec![song_a], 0, None, cx));
    drain_async(cx);
    std::thread::sleep(Duration::from_millis(25));
    let desktop_handoff = h.scrobbling.read_with(cx, |s, cx| s.export_handoff(cx));
    assert!(
        desktop_handoff.as_ref().is_some_and(|h| h.listened_ms > 0),
        "desktop playback owner must accumulate scrobble time"
    );

    // 2. Phone plays a different track in independent mode -> desktop keeps owning & scrobbling.
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                independent: true,
                track: Some(wire_track(
                    "abc_123-XYZ",
                    "Phone Song",
                    "Artist B",
                    180,
                    None,
                    None,
                )),
                position_ms: 10_000,
                duration_ms: 180_000,
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    let still_desktop = h.scrobbling.read_with(cx, |s, cx| s.export_handoff(cx));
    assert!(
        still_desktop.as_ref().is_some_and(|h| h.listened_ms > 0),
        "independent phone playback must not suppress desktop scrobbling"
    );

    // 3. Desktop transfers to phone -> Load carries scrobble handoff; once phone confirms,
    //    desktop immediately relinquishes scrobble ownership (export_handoff becomes None).
    h.drain_commands();
    h._connect
        .update(cx, |c, cx| c.transfer_to_phone("phone".into(), cx));
    drain_async(cx);
    let sent_load = h
        .drain_commands()
        .into_iter()
        .find_map(|c| match c {
            ConnectCommand::SendLoad { load, .. } => Some(load),
            _ => None,
        })
        .expect("transfer load");
    assert!(
        sent_load
            .scrobble
            .as_ref()
            .is_some_and(|s| s.listened_ms > 0),
        "outbound transfer must carry scrobble progress"
    );
    h.events
        .send(ConnectEvent::PeerState {
            peer_id: "phone".into(),
            state: Box::new(WireState {
                active: true,
                playing: true,
                buffering: false,
                track: Some(wire_track(
                    "dQw4w9WgXcQ",
                    "Desktop Song",
                    "Artist A",
                    240,
                    None,
                    None,
                )),
                position_ms: 84_000,
                duration_ms: 240_000,
                scrobble: Some(ScrobbleHandoff {
                    listened_ms: 84_000,
                    started_at_ms: 1_700_000_000_000,
                    credited: vec!["lastfm".into()],
                }),
                ..WireState::default()
            }),
        })
        .unwrap();
    drain_async(cx);
    assert!(
        h.scrobbling
            .read_with(cx, |s, cx| s.export_handoff(cx))
            .is_none(),
        "desktop must not scrobble while phone owns playback"
    );

    // 4. Take back from phone to desktop -> Devices clears phone ownership BEFORE stage_handoff,
    //    so desktop preserves listened_ms, started_at_ms, and already-credited services cleanly.
    h._connect.update(cx, |c, cx| c.take_back(cx));
    drain_async(cx);
    let resumed_handoff = h
        .scrobbling
        .read_with(cx, |s, cx| s.export_handoff(cx))
        .expect("desktop must resume scrobble ownership with imported handoff");
    assert!(
        resumed_handoff.listened_ms >= 84_000,
        "expected >= 84000ms preserved across take_back, got {}",
        resumed_handoff.listened_ms
    );
    assert_eq!(resumed_handoff.started_at_ms, 1_700_000_000_000);
    assert!(
        resumed_handoff.credited.iter().any(|s| s == "lastfm"),
        "already-credited services must survive take_back without double scrobbling"
    );
}

#[gpui::test]
fn explicit_flac_handoff_while_youtube_is_playing(cx: &mut TestAppContext) {
    // A mixed queue carries a portable YouTube alias. The listener explicitly
    // chose a Navidrome track, even with optional Apple upgrades switched off.
    let old = catalog_track("oldTrack001", "First", "Fixture", 120, None);
    let other = catalog_track("newTrack002", "Second", "Fixture", 180, None);
    let owned = catalog_track("vm2", "Second", "Fixture", 180, None);
    let (yt, yt_log) = FakeProvider::new(
        YOUTUBE_SLUG,
        "YouTube Music",
        true,
        false,
        Encoding::Opus { kbps: 128 },
        vec![old.clone(), other],
    );
    let (navi, navi_log) = FakeProvider::new(
        SUBSONIC_SLUG,
        "Navidrome",
        true,
        false,
        Encoding::Flac {
            depth: 24,
            rate: 96_000,
        },
        vec![owned],
    );
    let mut h = Harness::new(YOUTUBE_SLUG, false, vec![navi, yt], cx);
    h.playback
        .update(cx, |p, cx| p.start(vec![old], 0, None, cx));
    drain_async(cx);
    assert!(!yt_log.take_loads().is_empty());
    h.drain_commands();
    h.events
        .send(ConnectEvent::PeerLoad {
            peer_id: "phone".into(),
            load: Load {
                tracks: vec![
                    wire_track("oldTrack001", "First", "Fixture", 120, None, None),
                    wire_track(
                        "navidrome:vm2",
                        "Second",
                        "Fixture",
                        180,
                        Some("newTrack002"),
                        None,
                    ),
                ],
                index: 1,
                position_ms: 52_000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: None,
            },
        })
        .unwrap();
    drain_async(cx);
    assert_eq!(
        navi_log.take_loads(),
        vec![("vm2".to_string(), Duration::from_secs(52))]
    );
    assert!(yt_log.take_loads().is_empty());
    let state = h
        .drain_commands()
        .into_iter()
        .rev()
        .find_map(|cmd| match cmd {
            ConnectCommand::SendState(s) => Some(s),
            _ => None,
        })
        .expect("phone receives the active decoder's state");
    assert_eq!(state.track.unwrap().id, "navidrome:vm2");
    assert_eq!(state.source.as_deref(), Some("Navidrome"));
    assert_eq!(state.quality.as_deref(), Some("FLAC · 24-bit · 96 kHz"));
}

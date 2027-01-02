//! Cross-provider playback priority (`Navidrome > Apple Music AAC > YouTube`) and conservative
//! track matching using ISRC or metadata + duration.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitchord_connect::{ConnectTrack, apple_track_id, is_youtube_id};
use logic::matching::{Here, Proof};
use music::features::IsrcLookup;
use music::{Isrc, MusicApi, MusicProvider, PlaybackFactory, SongRef, Track};
use tokio::sync::Mutex;

/// Provider kind slug for Navidrome / Subsonic accounts.
pub(crate) const SUBSONIC_SLUG: &str = "subsonic";
/// Provider kind slug for Apple Music accounts.
pub(crate) const APPLE_SLUG: &str = "apple";
/// Provider kind slug for YouTube Music accounts.
pub(crate) const YOUTUBE_SLUG: &str = "youtube";

/// Upper bound on cached cross-provider match outcomes per session.
const MAX_CACHE_ENTRIES: usize = 512;
/// Aggregate time budget for automatic priority resolution across candidate providers so playback
/// and Connect handoffs (phone timeout: 12s) always fall back promptly.
pub(crate) const PRIORITY_LOOKUP_BUDGET: Duration = Duration::from_millis(2500);

/// A restored auxiliary provider kept ready for background lookups and override playback.
#[derive(Clone)]
pub(crate) struct CachedProvider {
    pub(crate) slug: &'static str,
    pub(crate) api: Arc<dyn MusicApi>,
    pub(crate) isrc: Option<Arc<dyn IsrcLookup>>,
    pub(crate) playback: Arc<dyn PlaybackFactory>,
}

/// A higher-priority track resolved to stand in for a lower-priority one.
#[derive(Clone)]
pub(crate) struct ResolvedAlternative {
    pub(crate) kind: &'static str,
    pub(crate) slug: &'static str,
    pub(crate) track: Track,
    pub(crate) api: Arc<dyn MusicApi>,
    pub(crate) playback: Arc<dyn PlaybackFactory>,
}

/// Result of matching a song on a single provider client.
pub(crate) struct MatchedHit {
    pub(crate) track: Track,
    pub(crate) proof: Proof,
}

/// Caches restored auxiliary provider sessions, conservative match results, and runtime playback
/// failures so repeated loads, seeks, and fallbacks stay fast and never retry-loop.
#[derive(Default)]
pub(crate) struct PriorityCache {
    sessions: HashMap<&'static str, CachedProvider>,
    matches: HashMap<(String, &'static str), Option<Track>>,
    failed: HashSet<(String, &'static str)>,
}

impl PriorityCache {
    pub(crate) fn clear_all(&mut self) {
        self.sessions.clear();
        self.matches.clear();
        self.failed.clear();
    }

    pub(crate) fn clear_kind(&mut self, kind: &str) {
        self.sessions
            .retain(|slug, _| music::credentials::kind(slug) != kind);
        self.matches.retain(|(_, k), _| *k != kind);
        self.failed.retain(|(_, k)| *k != kind);
    }

    pub(crate) fn mark_failed(&mut self, original_key: &str, kind: &'static str) {
        self.failed.insert((original_key.to_owned(), kind));
        self.matches.insert((original_key.to_owned(), kind), None);
    }

    pub(crate) fn is_failed(&self, original_key: &str, kind: &'static str) -> bool {
        self.failed.contains(&(original_key.to_owned(), kind))
    }

    fn cached_session(&self, slug: &'static str) -> Option<CachedProvider> {
        let cached = self.sessions.get(slug)?;
        (cached.slug == slug && cached.api.alive()).then(|| cached.clone())
    }

    fn store_session(&mut self, slug: &'static str, session: CachedProvider) {
        self.sessions.insert(slug, session);
    }

    fn cached_match(&self, original_key: &str, kind: &'static str) -> Option<Option<Track>> {
        self.matches.get(&(original_key.to_owned(), kind)).cloned()
    }

    fn store_match(&mut self, original_key: String, kind: &'static str, found: Option<Track>) {
        if self.matches.len() >= MAX_CACHE_ENTRIES {
            self.matches.clear();
        }
        self.matches.insert((original_key, kind), found);
    }
}

/// Builds a normalized [`SongRef`] from a Sonora [`Track`], cleaning YouTube auto-generated
/// `" - Topic"` artist suffixes and redundant `"Artist - Title"` prefixes.
pub(crate) fn song_ref_for_track(track: &Track) -> Option<SongRef> {
    let mut song = SongRef::of(track)?;
    song.artists = song
        .artists
        .into_iter()
        .map(|artist| clean_artist(&artist))
        .filter(|artist| !artist.is_empty())
        .collect();
    if let Some(lead) = song.artists.first() {
        let stripped = strip_artist_prefix(&song.title, lead);
        if stripped.len() != song.title.len() {
            song.title = stripped.to_owned();
        }
    }
    Some(song)
}

/// Builds a normalized [`SongRef`] from an incoming BitChord Connect [`ConnectTrack`].
pub(crate) fn song_ref_for_connect_track(track: &ConnectTrack) -> Option<SongRef> {
    let raw_title = track.title.trim();
    if raw_title.is_empty() {
        return None;
    }
    let artist = clean_artist(&track.artist);
    let title = match artist.is_empty() {
        true => raw_title.to_owned(),
        false => strip_artist_prefix(raw_title, &artist).to_owned(),
    };
    let artists = match artist.is_empty() {
        true => Vec::new(),
        false => vec![artist],
    };
    let duration = track
        .duration_ms
        .filter(|&ms| ms > 0)
        .map_or(Duration::ZERO, |ms| Duration::from_millis(ms as u64));
    Some(SongRef {
        title,
        artists,
        album: track.album.as_deref().unwrap_or_default().trim().to_owned(),
        duration,
        isrc: track.isrc.as_deref().and_then(Isrc::read),
        explicit: track.explicit,
    })
}

/// Whether `provider` can actually decrypt and play audio on this machine without changing DRM
/// configuration. Unprotected providers are always ready; protected ones require an existing
/// Widevine CDM reported by `music::drm::available()`.
pub(crate) async fn provider_playback_ready(provider: &Arc<dyn MusicProvider>) -> bool {
    if !provider.protected() {
        return true;
    }
    tokio::task::spawn_blocking(music::drm::available)
        .await
        .unwrap_or(false)
}

/// Matches `song` conservatively against `api` (and optional `isrc` lookup) using
/// [`logic::matching::find`]. For Apple Music, accepts only playable numeric catalog tracks.
pub(crate) async fn match_on_client(
    song: &SongRef,
    kind: &'static str,
    api: &Arc<dyn MusicApi>,
    isrc: Option<&Arc<dyn IsrcLookup>>,
) -> Option<MatchedHit> {
    let here = Here {
        api: api.as_ref(),
        isrc: isrc.map(Arc::as_ref),
    };
    let hit = match logic::matching::find(song, here).await {
        Ok(Some(hit)) => hit,
        Ok(None) => return None,
        Err(error) => {
            log::debug!(
                "priority: {kind} lookup failed for '{}': {error:#}",
                song.title
            );
            return None;
        }
    };
    if !hit.track.playable {
        return None;
    }
    let raw_id = hit.track.provider_id()?;
    if kind == APPLE_SLUG && apple_track_id(raw_id).is_none() {
        return None;
    }
    if kind == YOUTUBE_SLUG && !is_youtube_id(raw_id) {
        return None;
    }
    Some(MatchedHit {
        track: hit.track,
        proof: hit.proof,
    })
}

/// Remaining duration until `deadline`, or `None` once the budget is exhausted.
pub(crate) fn remaining_budget(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
}

async fn restore_cached_provider(
    cache: Option<&Arc<Mutex<PriorityCache>>>,
    kind: &'static str,
    provider: &Arc<dyn MusicProvider>,
    deadline: Instant,
) -> Option<CachedProvider> {
    let Some(remaining) = remaining_budget(deadline) else {
        log::debug!("priority: lookup budget expired before {kind}");
        return None;
    };
    let ready = tokio::time::timeout(remaining, provider_playback_ready(provider))
        .await
        .unwrap_or(false);
    if !ready {
        log::debug!("priority: skipping {kind} (protected playback unavailable or timed out)");
        return None;
    }

    let slug = provider.slug();
    if let Some(cache) = cache {
        let guard = cache.lock().await;
        if let Some(cached) = guard.cached_session(slug) {
            return Some(cached);
        }
    }
    let Some(remaining) = remaining_budget(deadline) else {
        log::debug!("priority: lookup budget expired before restoring {kind}");
        return None;
    };
    match tokio::time::timeout(remaining, provider.restore()).await {
        Ok(Ok(Some(session))) => {
            let entry = CachedProvider {
                slug,
                isrc: session.features.get::<dyn IsrcLookup>(),
                api: session.api,
                playback: session.playback,
            };
            if let Some(cache) = cache {
                cache.lock().await.store_session(slug, entry.clone());
            }
            Some(entry)
        }
        Ok(Ok(None)) => {
            log::debug!("priority: {kind} ({slug}) has no usable stored session");
            None
        }
        Ok(Err(error)) => {
            log::debug!("priority: cannot restore {kind} ({slug}) for fallback: {error:#}");
            None
        }
        Err(_) => {
            log::debug!("priority: timed out restoring {kind} ({slug}) within budget");
            None
        }
    }
}

/// Resolves an explicit Navidrome track ID across every stored Subsonic account within `deadline`,
/// preferring direct `api.track(raw_id)` lookup and falling back to conservative metadata/ISRC
/// matching on those same signed-in Navidrome accounts if the raw ID is absent.
pub(crate) async fn resolve_navidrome_track_until(
    cache: Option<&Arc<Mutex<PriorityCache>>>,
    providers: Vec<Arc<dyn MusicProvider>>,
    raw_id: &str,
    song: Option<&SongRef>,
    deadline: Instant,
) -> Option<ResolvedAlternative> {
    let mut restored = Vec::new();
    for provider in providers {
        let Some(cached) = restore_cached_provider(cache, SUBSONIC_SLUG, &provider, deadline).await
        else {
            continue;
        };
        if let Some(remaining) = remaining_budget(deadline)
            && let Ok(Ok(track)) = tokio::time::timeout(remaining, cached.api.track(raw_id)).await
            && track.playable
        {
            return Some(ResolvedAlternative {
                kind: SUBSONIC_SLUG,
                slug: cached.slug,
                track,
                api: cached.api,
                playback: cached.playback,
            });
        }
        restored.push(cached);
    }

    let song = song?;
    for cached in restored {
        let Some(remaining) = remaining_budget(deadline) else {
            break;
        };
        let matched = tokio::time::timeout(
            remaining,
            match_on_client(song, SUBSONIC_SLUG, &cached.api, cached.isrc.as_ref()),
        )
        .await
        .ok()
        .flatten();
        if let Some(hit) = matched {
            return Some(ResolvedAlternative {
                kind: SUBSONIC_SLUG,
                slug: cached.slug,
                track: hit.track,
                api: cached.api,
                playback: cached.playback,
            });
        }
    }
    None
}

/// Conservatively matches `song` onto a stored YouTube provider within `deadline`, returning a
/// portable 11-character YouTube video ID suitable for `ConnectTrack.fallback_youtube_id`.
pub(crate) async fn match_youtube_fallback_until(
    song: &SongRef,
    provider: Arc<dyn MusicProvider>,
    deadline: Instant,
) -> Option<String> {
    let (api, isrc) = restore_provider_client_until(provider, deadline).await?;
    let remaining = remaining_budget(deadline)?;
    let hit = tokio::time::timeout(
        remaining,
        match_on_client(song, YOUTUBE_SLUG, &api, isrc.as_ref()),
    )
    .await
    .ok()
    .flatten()?;
    let raw_id = hit.track.provider_id()?;
    is_youtube_id(raw_id).then(|| raw_id.to_owned())
}

/// Resolves `song` against `candidates` in priority order (`Navidrome > Apple Music AAC`) within
/// `budget`, returning the first playable match together with its `MusicApi` and `PlaybackFactory`.
#[cfg(test)]
pub(crate) async fn resolve_alternative_with_budget(
    cache: Arc<Mutex<PriorityCache>>,
    original_key: String,
    song: SongRef,
    candidates: Vec<(&'static str, Arc<dyn MusicProvider>)>,
    skip_kinds: HashSet<&'static str>,
    budget: Duration,
) -> Option<ResolvedAlternative> {
    resolve_alternative_with_explicit_and_budget(
        cache,
        original_key,
        song,
        None,
        candidates,
        skip_kinds,
        budget,
    )
    .await
}

/// Like [`resolve_alternative_with_budget`], and when `explicit_navidrome_id` is supplied, probes
/// every signed-in Subsonic candidate by exact track ID first before falling back to metadata
/// matching or lower-priority tiers.
pub(crate) async fn resolve_alternative_with_explicit_and_budget(
    cache: Arc<Mutex<PriorityCache>>,
    original_key: String,
    song: SongRef,
    explicit_navidrome_id: Option<String>,
    candidates: Vec<(&'static str, Arc<dyn MusicProvider>)>,
    skip_kinds: HashSet<&'static str>,
    budget: Duration,
) -> Option<ResolvedAlternative> {
    let deadline = Instant::now() + budget;
    let mut skip_kinds = skip_kinds;

    if let Some(raw_id) = explicit_navidrome_id.as_deref()
        && !skip_kinds.contains(SUBSONIC_SLUG)
        && !cache.lock().await.is_failed(&original_key, SUBSONIC_SLUG)
    {
        let subsonic_providers: Vec<_> = candidates
            .iter()
            .filter(|(kind, _)| *kind == SUBSONIC_SLUG)
            .map(|(_, provider)| provider.clone())
            .collect();
        if !subsonic_providers.is_empty() {
            if let Some(resolved) = resolve_navidrome_track_until(
                Some(&cache),
                subsonic_providers,
                raw_id,
                Some(&song),
                deadline,
            )
            .await
            {
                return Some(resolved);
            }
            skip_kinds.insert(SUBSONIC_SLUG);
        }
    }

    for (kind, provider) in candidates {
        if skip_kinds.contains(kind) {
            continue;
        }
        let already_failed = {
            let guard = cache.lock().await;
            guard.is_failed(&original_key, kind)
        };
        if already_failed {
            continue;
        }
        let Some(cached) = restore_cached_provider(Some(&cache), kind, &provider, deadline).await
        else {
            continue;
        };

        let cache_key = format!("{original_key}@{}", cached.slug);
        let cached_hit = {
            let guard = cache.lock().await;
            guard.cached_match(&cache_key, kind)
        };
        if let Some(cached_hit) = cached_hit {
            if let Some(track) = cached_hit {
                return Some(ResolvedAlternative {
                    kind,
                    slug: cached.slug,
                    track,
                    api: cached.api,
                    playback: cached.playback,
                });
            }
            continue;
        }

        let Some(remaining) = remaining_budget(deadline) else {
            log::debug!("priority: lookup budget expired before matching on {kind}");
            return None;
        };
        let matched = match tokio::time::timeout(
            remaining,
            match_on_client(&song, kind, &cached.api, cached.isrc.as_ref()),
        )
        .await
        {
            Ok(hit) => hit,
            Err(_) => {
                log::debug!(
                    "priority: timed out matching '{}' on {kind} within budget",
                    song.title
                );
                return None;
            }
        };
        let track = matched.as_ref().map(|hit| hit.track.clone());
        {
            let mut guard = cache.lock().await;
            guard.store_match(cache_key, kind, track);
        }
        if let Some(hit) = matched {
            log::info!(
                "priority: matched '{}' onto {kind} ({}) via {}",
                song.title,
                hit.track.provider_id().unwrap_or_default(),
                hit.proof
            );
            return Some(ResolvedAlternative {
                kind,
                slug: cached.slug,
                track: hit.track,
                api: cached.api,
                playback: cached.playback,
            });
        }
    }
    None
}

/// Resolves `song` against `candidates` using [`PRIORITY_LOOKUP_BUDGET`].
pub(crate) async fn resolve_alternative(
    cache: Arc<Mutex<PriorityCache>>,
    original_key: String,
    song: SongRef,
    explicit_navidrome_id: Option<String>,
    candidates: Vec<(&'static str, Arc<dyn MusicProvider>)>,
    skip_kinds: HashSet<&'static str>,
) -> Option<ResolvedAlternative> {
    resolve_alternative_with_explicit_and_budget(
        cache,
        original_key,
        song,
        explicit_navidrome_id,
        candidates,
        skip_kinds,
        PRIORITY_LOOKUP_BUDGET,
    )
    .await
}

/// Restores a stored provider client on demand within `deadline` for Connect-level matching.
pub(crate) async fn restore_provider_client_until(
    provider: Arc<dyn MusicProvider>,
    deadline: Instant,
) -> Option<(Arc<dyn MusicApi>, Option<Arc<dyn IsrcLookup>>)> {
    let remaining = remaining_budget(deadline)?;
    if !tokio::time::timeout(remaining, provider_playback_ready(&provider))
        .await
        .unwrap_or(false)
    {
        return None;
    }
    let remaining = remaining_budget(deadline)?;
    match tokio::time::timeout(remaining, provider.restore()).await {
        Ok(Ok(Some(session))) => Some((session.api, session.features.get::<dyn IsrcLookup>())),
        Ok(Ok(None)) => None,
        Ok(Err(error)) => {
            log::debug!("priority: cannot restore {}: {error:#}", provider.slug());
            None
        }
        Err(_) => {
            log::debug!("priority: timed out restoring {}", provider.slug());
            None
        }
    }
}

/// Strips YouTube's auto-generated `" - Topic"` channel suffix from an artist credit.
fn clean_artist(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() > 8 && trimmed[trimmed.len() - 8..].eq_ignore_ascii_case(" - topic") {
        return trimmed[..trimmed.len() - 8].trim_end().to_owned();
    }
    trimmed.to_owned()
}

/// Strips a redundant leading `"{artist} - "` prefix from a track title when the remainder is
/// non-empty.
fn strip_artist_prefix<'a>(title: &'a str, artist: &str) -> &'a str {
    let trimmed = title.trim();
    let artist = artist.trim();
    if artist.is_empty() {
        return trimmed;
    }
    let Some((prefix, rest)) = trimmed.split_once(" - ") else {
        return trimmed;
    };
    if prefix.trim().eq_ignore_ascii_case(artist) && !rest.trim().is_empty() {
        rest.trim()
    } else {
        trimmed
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use music::{
        Album, AlbumDetail, Artist, ArtistProfile, ArtistRef, Credit, Features, InputSource,
        MediaKind, PlaybackConfig, PlaybackEvent as BackendEvent, PlaybackEvents, Player, Playlist,
        PlaylistDetail, PromptSink, ProviderSession, SavedArtist, Shape, SignIn, TrackId,
        TrackMeta, UserProfile,
    };

    use super::*;

    struct NullPlayer;

    impl Player for NullPlayer {
        fn load(&self, _: &TrackId, _: Duration, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn load_paused_at(&self, _: &TrackId, _: Duration) -> anyhow::Result<()> {
            Ok(())
        }
        fn preload(&self, _: &TrackId, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn play(&self) {}
        fn pause(&self) {}
        fn seek(&self, _: Duration) {}
        fn set_gain(&self, _: f32) {}
    }

    struct NullEvents;

    #[async_trait]
    impl PlaybackEvents for NullEvents {
        async fn next(&mut self) -> Option<BackendEvent> {
            None
        }
    }

    struct NullFactory;

    impl PlaybackFactory for NullFactory {
        fn start(&self, _: PlaybackConfig) -> (Box<dyn Player>, Box<dyn PlaybackEvents>) {
            (Box::new(NullPlayer), Box::new(NullEvents))
        }
    }

    struct StubApi {
        tracks: Vec<Track>,
        delay: Duration,
    }

    #[async_trait]
    impl IsrcLookup for StubApi {
        async fn by_isrc(&self, isrc: &Isrc) -> anyhow::Result<Vec<Track>> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(self
                .tracks
                .iter()
                .filter(|t| t.meta.isrc.as_deref().and_then(Isrc::read).as_ref() == Some(isrc))
                .cloned()
                .collect())
        }
    }

    #[async_trait]
    impl MusicApi for StubApi {
        fn share_url(&self, _: MediaKind, _: &str) -> Option<String> {
            None
        }
        async fn profile(&self) -> anyhow::Result<UserProfile> {
            Ok(UserProfile::default())
        }
        async fn artist(&self, _: &str) -> anyhow::Result<Artist> {
            anyhow::bail!("unused")
        }
        async fn artist_profile(&self, _: &str) -> anyhow::Result<ArtistProfile> {
            anyhow::bail!("unused")
        }
        async fn artist_images(&self, _: Vec<String>) -> anyhow::Result<HashMap<String, String>> {
            Ok(HashMap::new())
        }
        async fn saved_tracks(&self) -> anyhow::Result<Vec<Track>> {
            Ok(Vec::new())
        }
        async fn set_track_saved(&self, _: &str, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        async fn track(&self, _: &str) -> anyhow::Result<Track> {
            anyhow::bail!("unused")
        }
        async fn credits(&self, _: &str) -> anyhow::Result<Vec<Credit>> {
            Ok(Vec::new())
        }
        async fn playlists(&self) -> anyhow::Result<Vec<Playlist>> {
            Ok(Vec::new())
        }
        async fn create_playlist(&self, _: &str) -> anyhow::Result<String> {
            anyhow::bail!("unused")
        }
        async fn rename_playlist(&self, _: &str, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        async fn delete_playlist(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        async fn remove_playlist_from_library(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        async fn add_playlist_to_library(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        async fn add_track_to_playlist(&self, _: &str, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        async fn remove_track_from_playlist(&self, _: &str, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        async fn saved_albums(&self) -> anyhow::Result<Vec<Album>> {
            Ok(Vec::new())
        }
        async fn set_album_saved(&self, _: &str, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        async fn saved_artists(&self) -> anyhow::Result<Vec<SavedArtist>> {
            Ok(Vec::new())
        }
        async fn set_artist_saved(&self, _: &str, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        async fn album(&self, _: &str) -> anyhow::Result<AlbumDetail> {
            anyhow::bail!("unused")
        }
        async fn album_tracks(&self, _: &str) -> anyhow::Result<Vec<Track>> {
            Ok(Vec::new())
        }
        async fn playlist(&self, _: &str) -> anyhow::Result<PlaylistDetail> {
            anyhow::bail!("unused")
        }
        async fn playlist_tracks(&self, _: &str) -> anyhow::Result<Vec<Track>> {
            Ok(Vec::new())
        }
        async fn playlist_covers(&self, _: &str, _: usize) -> anyhow::Result<Vec<String>> {
            Ok(Vec::new())
        }
        async fn search(&self, _: &str) -> anyhow::Result<Vec<Track>> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(self.tracks.clone())
        }
    }

    struct CountingProvider {
        slug: &'static str,
        restores: Arc<AtomicUsize>,
        api: Arc<StubApi>,
        restore_delay: Duration,
    }

    #[async_trait]
    impl MusicProvider for CountingProvider {
        fn name(&self) -> &'static str {
            self.slug
        }
        fn slug(&self) -> &'static str {
            self.slug
        }
        fn sign_in_options(&self) -> Vec<SignIn> {
            vec![]
        }
        fn stored(&self) -> bool {
            true
        }
        async fn restore(&self) -> anyhow::Result<Option<ProviderSession>> {
            if !self.restore_delay.is_zero() {
                tokio::time::sleep(self.restore_delay).await;
            }
            self.restores.fetch_add(1, Ordering::SeqCst);
            Ok(Some(ProviderSession {
                profile: UserProfile::default(),
                api: self.api.clone(),
                playback: Arc::new(NullFactory),
                shape: Shape::Saved,
                authenticated: true,
                features: Features::default().with::<dyn IsrcLookup>(self.api.clone()),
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

    #[test]
    fn cleans_youtube_topic_artist_and_redundant_title_prefix() {
        let track = Track {
            id: Some(TrackId::Provider("dQw4w9WgXcQ".into())),
            name: "Rick Astley - Never Gonna Give You Up (Official Video)".into(),
            artists: "Rick Astley - Topic".into(),
            artist_refs: vec![ArtistRef {
                name: "Rick Astley - Topic".into(),
                ..ArtistRef::default()
            }]
            .into(),
            duration: Duration::from_secs(213),
            playable: true,
            meta: TrackMeta {
                isrc: Some("gb-arl-93-00135".into()),
                ..TrackMeta::default()
            }
            .into(),
            ..Track::default()
        };
        let song = song_ref_for_track(&track).expect("song ref");
        assert_eq!(song.artists, vec!["Rick Astley"]);
        assert_eq!(song.title, "Never Gonna Give You Up (Official Video)");
        assert_eq!(song.isrc.as_ref().map(Isrc::as_str), Some("GBARL9300135"));
    }

    #[test]
    fn connect_track_song_ref_normalizes_isrc_and_duration() {
        let wire = ConnectTrack {
            id: "dQw4w9WgXcQ".into(),
            title: "Air - La Femme d'Argent".into(),
            artist: "Air - Topic".into(),
            artist_id: None,
            album: Some("Moon Safari".into()),
            album_id: None,
            duration_ms: Some(430_000),
            thumbnail: None,
            explicit: false,
            video: false,
            fallback_youtube_id: None,
            isrc: Some("fr-w54-97-00101".into()),
        };
        let song = song_ref_for_connect_track(&wire).expect("song ref");
        assert_eq!(song.title, "La Femme d'Argent");
        assert_eq!(song.artists, vec!["Air"]);
        assert_eq!(song.album, "Moon Safari");
        assert_eq!(song.duration, Duration::from_millis(430_000));
        assert_eq!(song.isrc.as_ref().map(Isrc::as_str), Some("FRW549700101"));
    }

    #[test]
    fn empty_connect_track_title_yields_no_song_ref() {
        let wire = ConnectTrack {
            id: "dQw4w9WgXcQ".into(),
            title: "   ".into(),
            artist: "Artist".into(),
            artist_id: None,
            album: None,
            album_id: None,
            duration_ms: None,
            thumbnail: None,
            explicit: false,
            video: false,
            fallback_youtube_id: None,
            isrc: None,
        };
        assert!(song_ref_for_connect_track(&wire).is_none());
    }

    #[tokio::test]
    async fn first_restore_caches_session_without_deadlock_and_respects_budget() {
        let apple_track = Track {
            id: Some(TrackId::Provider("1440857781".into())),
            name: "Never Gonna Give You Up".into(),
            artists: "Rick Astley".into(),
            artist_refs: vec![ArtistRef {
                name: "Rick Astley".into(),
                ..ArtistRef::default()
            }]
            .into(),
            duration: Duration::from_secs(213),
            playable: true,
            meta: TrackMeta {
                isrc: Some("GBARL9300135".into()),
                ..TrackMeta::default()
            }
            .into(),
            ..Track::default()
        };
        let restores = Arc::new(AtomicUsize::new(0));
        let provider: Arc<dyn MusicProvider> = Arc::new(CountingProvider {
            slug: APPLE_SLUG,
            restores: restores.clone(),
            api: Arc::new(StubApi {
                tracks: vec![apple_track],
                delay: Duration::ZERO,
            }),
            restore_delay: Duration::ZERO,
        });
        let cache = Arc::new(Mutex::new(PriorityCache::default()));
        let song = SongRef {
            title: "Never Gonna Give You Up".into(),
            artists: vec!["Rick Astley".into()],
            album: String::new(),
            duration: Duration::from_secs(213),
            isrc: Isrc::read("GBARL9300135"),
            explicit: false,
        };

        // First call restores the provider and populates both session and match caches.
        let first = resolve_alternative_with_budget(
            cache.clone(),
            "dQw4w9WgXcQ".into(),
            song.clone(),
            vec![(APPLE_SLUG, provider.clone())],
            HashSet::new(),
            Duration::from_secs(1),
        )
        .await
        .expect("first restore matches");
        assert_eq!(first.track.provider_id(), Some("1440857781"));
        assert_eq!(restores.load(Ordering::SeqCst), 1);

        // Second call hits the cached session & match without calling restore() again.
        let second = resolve_alternative_with_budget(
            cache.clone(),
            "dQw4w9WgXcQ".into(),
            song.clone(),
            vec![(APPLE_SLUG, provider)],
            HashSet::new(),
            Duration::from_secs(1),
        )
        .await
        .expect("second call uses cache");
        assert_eq!(second.track.provider_id(), Some("1440857781"));
        assert_eq!(restores.load(Ordering::SeqCst), 1);

        // Slow provider exceeding aggregate time budget returns None promptly.
        let slow: Arc<dyn MusicProvider> = Arc::new(CountingProvider {
            slug: APPLE_SLUG,
            restores: Arc::new(AtomicUsize::new(0)),
            api: Arc::new(StubApi {
                tracks: Vec::new(),
                delay: Duration::from_secs(5),
            }),
            restore_delay: Duration::from_secs(5),
        });
        let started = Instant::now();
        let timed_out = resolve_alternative_with_budget(
            Arc::new(Mutex::new(PriorityCache::default())),
            "slow0000001".into(),
            song,
            vec![(APPLE_SLUG, slow)],
            HashSet::new(),
            Duration::from_millis(80),
        )
        .await;
        assert!(timed_out.is_none());
        assert!(started.elapsed() < Duration::from_millis(500));
    }
}

//! Wire protocol types matching `ConnectProtocol.kt` in BitChord Android.

use serde::{Deserialize, Serialize};

pub const VERSION: u32 = 1;
pub const SERVICE_TYPE: &str = "_bitchord._tcp.local.";
pub const DEFAULT_PORT: u16 = 47231;
pub const PATH: &str = "/connect";

/// Tracks either side sends ahead of the playing one; a queue past it is cut.
pub const QUEUE_AHEAD: usize = 150;
/// Tracks either side sends behind the playing one so "previous" has somewhere to go.
pub const QUEUE_BEHIND: usize = 20;

/// Prefix for portable Navidrome track identifiers.
pub const NAVIDROME_PREFIX: &str = "navidrome:";
/// Prefix for portable Apple Music catalog track identifiers.
pub const APPLE_PREFIX: &str = "apple:";

/// Returns true for 11-char `[A-Za-z0-9_-]` YouTube video IDs.
pub fn is_youtube_id(id: &str) -> bool {
    id.len() == 11
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Returns true for 11-char `[A-Za-z0-9_-]` YouTube video IDs, `navidrome:<non-empty-id>`,
/// and `apple:<digits>` Apple Music catalog IDs.
pub fn is_portable_id(id: &str) -> bool {
    parse_navidrome_id(id).is_some() || parse_apple_id(id).is_some() || is_youtube_id(id)
}

/// Extracts the Navidrome song ID from a `navidrome:<id>` identifier.
pub fn parse_navidrome_id(id: &str) -> Option<&str> {
    id.strip_prefix(NAVIDROME_PREFIX)
        .filter(|rest| !rest.trim().is_empty())
}

/// Formats a Navidrome song ID as a portable Connect track ID.
pub fn navidrome_track_id(song_id: &str) -> String {
    format!("{NAVIDROME_PREFIX}{song_id}")
}

/// Extracts the numeric Apple Music catalog track ID from an `apple:<digits>` identifier.
pub fn parse_apple_id(id: &str) -> Option<&str> {
    id.strip_prefix(APPLE_PREFIX)
        .filter(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

/// Formats a numeric Apple Music catalog track ID as a portable Connect track ID (`apple:<digits>`).
/// Returns `None` for empty or non-numeric IDs (such as personal library IDs `i.*`).
pub fn apple_track_id(catalog_id: &str) -> Option<String> {
    (!catalog_id.is_empty() && catalog_id.bytes().all(|b| b.is_ascii_digit()))
        .then(|| format!("{APPLE_PREFIX}{catalog_id}"))
}

/// Returns the Connect protocol platform string for this build target.
pub fn current_platform() -> &'static str {
    if cfg!(target_os = "windows") {
        "windows"
    } else if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    }
}

/// Returns the Connect protocol form factor string for Sonora Desktop.
pub fn current_form() -> &'static str {
    "desktop"
}

fn default_version() -> u32 {
    VERSION
}

fn default_one_f32() -> f32 {
    1.0
}

fn default_repeat() -> String {
    "off".to_string()
}

fn default_true() -> bool {
    true
}

fn default_addon_kind() -> String {
    "addon".to_string()
}

fn default_alignment() -> String {
    "start".to_string()
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum ConnectMessage {
    #[serde(rename = "hello")]
    Hello(Hello),
    #[serde(rename = "pair")]
    PairOffer(PairOffer),
    #[serde(rename = "ready")]
    Ready(Ready),
    #[serde(rename = "error")]
    ConnectError(ConnectError),
    #[serde(rename = "ping")]
    Ping(Ping),
    #[serde(rename = "pong")]
    Pong(Pong),
    #[serde(rename = "state")]
    State(Box<State>),
    #[serde(rename = "queue")]
    Queue(Queue),
    #[serde(rename = "load")]
    Load(Load),
    #[serde(rename = "control")]
    Control(Control),
    #[serde(rename = "release")]
    Release(Release),
    #[serde(rename = "device")]
    DeviceInfo(DeviceInfo),
    #[serde(rename = "addonsRequest")]
    AddonsRequest,
    #[serde(rename = "addons")]
    Addons(Addons),
    #[serde(rename = "favorite")]
    Favorite(Favorite),
    #[serde(rename = "lyricsRequest")]
    LyricsRequest(LyricsRequest),
    #[serde(rename = "lyrics")]
    LyricsAnswer(LyricsAnswer),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hello {
    #[serde(default = "default_version")]
    pub v: u32,
    pub id: String,
    pub name: String,
    pub platform: String,
    pub form: String,
    #[serde(default)]
    pub app: String,
    pub nonce: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairOffer {
    #[serde(rename = "pub")]
    pub public_key: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ready {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectError {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ping {
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pong {
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectTrack {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artist_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub album: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub album_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumbnail: Option<String>,
    #[serde(default)]
    pub explicit: bool,
    #[serde(default)]
    pub video: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_youtube_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isrc: Option<String>,
}

/// Optional cross-device scrobble handoff state carried on `Load` and `State`.
///
/// Contains only actual listened time, original listen wall-clock start, and canonical service
/// slugs already credited for this play (e.g. `"lastfm"`, `"listenbrainz"`, `"resonance"`,
/// `"navidrome"`). Never carries account identifiers, usernames, keys, or tokens.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScrobbleHandoff {
    #[serde(default)]
    pub listened_ms: i64,
    #[serde(default)]
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub credited: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct State {
    pub active: bool,
    pub playing: bool,
    #[serde(default)]
    pub buffering: bool,
    #[serde(default)]
    pub ended: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track: Option<ConnectTrack>,
    #[serde(default)]
    pub position_ms: i64,
    #[serde(default)]
    pub duration_ms: i64,
    #[serde(default = "default_one_f32")]
    pub volume: f32,
    #[serde(default = "default_repeat")]
    pub repeat: String,
    #[serde(default)]
    pub shuffle: bool,
    #[serde(default = "default_one_f32")]
    pub rate: f32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scrobble: Option<ScrobbleHandoff>,
    /// Actual readable playback source provider name (e.g. `"Navidrome"`, `"YouTube"`,
    /// `"Apple Music"`), or `None` when idle or unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Proven current decoder format/codec (e.g. `"FLAC · 24-bit · 96 kHz"`), or `None` when
    /// unknown or not yet decoded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<String>,
    /// When `true`, this peer is playing independently and must not be auto-followed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub independent: bool,
    /// Accept a track-specific request to prepare a transfer back to Aria.
    #[serde(default, skip_serializing_if = "is_false")]
    pub can_request_transfer: bool,
}

impl Default for State {
    fn default() -> Self {
        Self {
            active: false,
            playing: false,
            buffering: false,
            ended: false,
            track: None,
            position_ms: 0,
            duration_ms: 0,
            volume: 1.0,
            repeat: default_repeat(),
            shuffle: false,
            rate: 1.0,
            scrobble: None,
            source: None,
            quality: None,
            independent: false,
            can_request_transfer: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Queue {
    /// An explicit edit from the controller, as distinct from a speaker report.
    #[serde(default)]
    pub edit: bool,
    pub tracks: Vec<ConnectTrack>,
    pub index: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Load {
    pub tracks: Vec<ConnectTrack>,
    pub index: i32,
    pub position_ms: i64,
    pub playing: bool,
    #[serde(default = "default_repeat")]
    pub repeat: String,
    #[serde(default)]
    pub shuffle: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scrobble: Option<ScrobbleHandoff>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Control {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tracks: Vec<ConnectTrack>,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoplay: Option<bool>,
}

impl Control {
    /// Creates a control command with no optional payload fields.
    pub fn action(action: impl Into<String>) -> Self {
        Self {
            action: action.into(),
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Release {
    #[serde(default = "default_true")]
    pub stop: bool,
}

impl Default for Release {
    fn default() -> Self {
        Self { stop: true }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceInfo {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectAddon {
    pub url: String,
    pub name: String,
    #[serde(default = "default_addon_kind")]
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Addons {
    pub addons: Vec<ConnectAddon>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Favorite {
    pub id: String,
    pub liked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LyricsRequest {
    pub id: String,
    pub title: String,
    pub artist: String,
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub album: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LyricsAnswer {
    pub id: String,
    pub found: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default)]
    pub lines: Vec<WireLyricLine>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireSyllable {
    pub start_ms: i64,
    pub end_ms: i64,
    pub start_char: i32,
    pub end_char: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireLyricWord {
    pub start_ms: i64,
    pub end_ms: i64,
    pub text: String,
    #[serde(default)]
    pub syllables: Vec<WireSyllable>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireLyricLine {
    pub time_ms: i64,
    pub text: String,
    #[serde(default)]
    pub words: Vec<WireLyricWord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sung_until_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<Box<WireLyricLine>>,
    #[serde(default = "default_alignment")]
    pub alignment: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_id_validation() {
        assert!(is_youtube_id("dQw4w9WgXcQ"));
        assert!(is_youtube_id("abc_123-XYZ"));
        assert!(!is_youtube_id("navidrome:42"));
        assert!(!is_youtube_id("apple:12345"));

        assert!(is_portable_id("dQw4w9WgXcQ"));
        assert!(is_portable_id("abc_123-XYZ"));
        assert!(is_portable_id("navidrome:42"));
        assert!(is_portable_id("navidrome:song-abc_99"));
        assert!(is_portable_id("apple:1440857781"));
        assert!(is_portable_id("apple:1"));
        assert_eq!(parse_navidrome_id("navidrome:42"), Some("42"));
        assert_eq!(parse_navidrome_id("navidrome:"), None);
        assert_eq!(parse_navidrome_id("dQw4w9WgXcQ"), None);
        assert_eq!(navidrome_track_id("song1"), "navidrome:song1");

        assert_eq!(parse_apple_id("apple:1440857781"), Some("1440857781"));
        assert_eq!(parse_apple_id("apple:"), None);
        assert_eq!(parse_apple_id("apple:i.abc123"), None);
        assert_eq!(parse_apple_id("apple:123abc"), None);
        assert_eq!(parse_apple_id("apple: 123"), None);
        assert_eq!(parse_apple_id("dQw4w9WgXcQ"), None);
        assert_eq!(
            apple_track_id("1440857781").as_deref(),
            Some("apple:1440857781")
        );
        assert_eq!(apple_track_id(""), None);
        assert_eq!(apple_track_id("i.abc123"), None);

        assert!(!is_portable_id("navidrome:"));
        assert!(!is_portable_id("navidrome:  "));
        assert!(!is_portable_id("apple:"));
        assert!(!is_portable_id("apple:i.abc123"));
        assert!(!is_portable_id("apple:123abc"));
        assert!(!is_portable_id("local:/music/song.flac"));
        assert!(!is_portable_id("src:spotify:123"));
        assert!(!is_portable_id("too_short"));
        assert!(!is_portable_id("way_too_long_id"));
        assert!(!is_portable_id("bad!char?id"));
        assert!(!is_portable_id(""));
    }

    #[test]
    fn connect_track_isrc_is_optional_and_backward_compatible() {
        let legacy_json = r#"{"id":"dQw4w9WgXcQ","title":"Track","artist":"Artist"}"#;
        let legacy: ConnectTrack = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(legacy.isrc, None);
        assert_eq!(legacy.fallback_youtube_id, None);
        assert!(!serde_json::to_string(&legacy).unwrap().contains("isrc"));

        let with_isrc = ConnectTrack {
            id: "apple:1440857781".into(),
            title: "Never Gonna Give You Up".into(),
            artist: "Rick Astley".into(),
            artist_id: None,
            album: Some("Whenever You Need Somebody".into()),
            album_id: None,
            duration_ms: Some(213_000),
            thumbnail: None,
            explicit: false,
            video: false,
            fallback_youtube_id: Some("dQw4w9WgXcQ".into()),
            isrc: Some("GBARL9300135".into()),
        };
        let encoded = serde_json::to_string(&with_isrc).unwrap();
        assert!(encoded.contains(r#""id":"apple:1440857781""#));
        assert!(encoded.contains(r#""fallbackYoutubeId":"dQw4w9WgXcQ""#));
        assert!(encoded.contains(r#""isrc":"GBARL9300135""#));
        let decoded: ConnectTrack = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, with_isrc);
    }

    #[test]
    fn ready_without_name_matches_crypto_vector_json() {
        let msg = ConnectMessage::Ready(Ready::default());
        assert_eq!(serde_json::to_string(&msg).unwrap(), r#"{"t":"ready"}"#);
    }

    #[test]
    fn message_json_round_trips_with_t_tag_and_camelcase() {
        let sample_track = ConnectTrack {
            id: "dQw4w9WgXcQ".into(),
            title: "Track".into(),
            artist: "Artist".into(),
            artist_id: Some("art1".into()),
            album: None,
            album_id: None,
            duration_ms: Some(212_000),
            thumbnail: Some("https://example.com/a.jpg".into()),
            explicit: false,
            video: false,
            fallback_youtube_id: Some("abc_123-XYZ".into()),
            isrc: Some("GBARL9300135".into()),
        };

        let messages = vec![
            ConnectMessage::Hello(Hello {
                v: VERSION,
                id: "pc-1".into(),
                name: "Sonora".into(),
                platform: "linux".into(),
                form: "desktop".into(),
                app: "0.55.2".into(),
                nonce: "AAEC".into(),
                known: Some(true),
            }),
            ConnectMessage::PairOffer(PairOffer {
                public_key: "BEXX".into(),
            }),
            ConnectMessage::Ready(Ready {
                name: Some("Phone".into()),
            }),
            ConnectMessage::ConnectError(ConnectError {
                code: "declined".into(),
                message: Some("nope".into()),
            }),
            ConnectMessage::Ping(Ping { at: 1234 }),
            ConnectMessage::Pong(Pong { at: 1234 }),
            ConnectMessage::State(Box::new(State {
                active: true,
                playing: true,
                track: Some(sample_track.clone()),
                position_ms: 5000,
                duration_ms: 212_000,
                volume: 0.75,
                repeat: "all".into(),
                shuffle: true,
                rate: 1.0,
                ..State::default()
            })),
            ConnectMessage::Queue(Queue {
                edit: false,
                tracks: vec![sample_track.clone()],
                index: 0,
            }),
            ConnectMessage::Load(Load {
                tracks: vec![sample_track],
                index: 0,
                position_ms: 1000,
                playing: true,
                repeat: "off".into(),
                shuffle: false,
                scrobble: Some(ScrobbleHandoff {
                    listened_ms: 84_000,
                    started_at_ms: 1_700_000_000_000,
                    credited: vec!["lastfm".into()],
                }),
            }),
            ConnectMessage::Control(Control {
                action: "seek".into(),
                position_ms: Some(42_000),
                ..Control::default()
            }),
            ConnectMessage::Release(Release { stop: true }),
            ConnectMessage::DeviceInfo(DeviceInfo {
                name: "Desk".into(),
            }),
            ConnectMessage::AddonsRequest,
            ConnectMessage::Addons(Addons {
                addons: vec![ConnectAddon {
                    url: "https://addon.test".into(),
                    name: "Addon".into(),
                    kind: "addon".into(),
                }],
            }),
            ConnectMessage::Favorite(Favorite {
                id: "navidrome:99".into(),
                liked: true,
            }),
            ConnectMessage::LyricsRequest(LyricsRequest {
                id: "dQw4w9WgXcQ".into(),
                title: "Track".into(),
                artist: "Artist".into(),
                duration_ms: 212_000,
                album: Some("Album".into()),
            }),
            ConnectMessage::LyricsAnswer(LyricsAnswer {
                id: "dQw4w9WgXcQ".into(),
                found: true,
                source: Some("musixmatch".into()),
                label: Some("Musixmatch".into()),
                lines: vec![WireLyricLine {
                    time_ms: 1000,
                    text: "hello".into(),
                    words: vec![WireLyricWord {
                        start_ms: 1000,
                        end_ms: 1500,
                        text: "hello".into(),
                        syllables: vec![WireSyllable {
                            start_ms: 1000,
                            end_ms: 1500,
                            start_char: 0,
                            end_char: 5,
                        }],
                    }],
                    sung_until_ms: Some(1500),
                    background: None,
                    alignment: "start".into(),
                }],
            }),
        ];

        for msg in messages {
            let json = serde_json::to_string(&msg).unwrap();
            let decoded: ConnectMessage = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, msg, "round-trip failed for {json}");
        }

        // Verify exact tag names and camelCase keys expected by Kotlin.
        assert_eq!(
            serde_json::to_string(&ConnectMessage::AddonsRequest).unwrap(),
            r#"{"t":"addonsRequest"}"#
        );
        let pair_json = serde_json::to_string(&ConnectMessage::PairOffer(PairOffer {
            public_key: "BEXX".into(),
        }))
        .unwrap();
        assert_eq!(pair_json, r#"{"t":"pair","pub":"BEXX"}"#);
        let control_json = serde_json::to_string(&ConnectMessage::Control(Control {
            action: "seek".into(),
            position_ms: Some(123),
            ..Control::default()
        }))
        .unwrap();
        assert_eq!(
            control_json,
            r#"{"t":"control","action":"seek","positionMs":123}"#
        );
        let state_parsed: ConnectMessage = serde_json::from_str(
            r#"{"t":"state","active":true,"playing":false,"unknownFutureKey":42}"#,
        )
        .unwrap();
        assert!(matches!(
            state_parsed,
            ConnectMessage::State(ref state)
                if state.active && !state.playing && state.scrobble.is_none()
        ));
    }

    #[test]
    fn scrobble_handoff_is_optional_and_backward_compatible() {
        let legacy_load: ConnectMessage = serde_json::from_str(
            r#"{"t":"load","tracks":[],"index":0,"positionMs":12000,"playing":true}"#,
        )
        .unwrap();
        assert!(matches!(
            legacy_load,
            ConnectMessage::Load(Load { scrobble: None, .. })
        ));
        assert!(
            !serde_json::to_string(&legacy_load)
                .unwrap()
                .contains("scrobble")
        );

        let state_with_scrobble = ConnectMessage::State(Box::new(State {
            active: true,
            playing: true,
            scrobble: Some(ScrobbleHandoff {
                listened_ms: 72_000,
                started_at_ms: 1_700_000_000_000,
                credited: vec!["lastfm".into(), "navidrome".into()],
            }),
            ..State::default()
        }));
        let encoded = serde_json::to_string(&state_with_scrobble).unwrap();
        assert!(encoded.contains(r#""scrobble":{"listenedMs":72000,"startedAtMs":1700000000000,"credited":["lastfm","navidrome"]}"#));
        let decoded: ConnectMessage = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, state_with_scrobble);
    }

    #[test]
    fn state_source_quality_and_independent_are_optional_and_backward_compatible() {
        // Legacy state without source, quality, or independent deserializes with safe defaults.
        let legacy: ConnectMessage = serde_json::from_str(
            r#"{"t":"state","active":true,"playing":true,"positionMs":12000,"durationMs":240000}"#,
        )
        .unwrap();
        let ConnectMessage::State(legacy_state) = &legacy else {
            panic!("expected state");
        };
        assert_eq!(legacy_state.source, None);
        assert_eq!(legacy_state.quality, None);
        assert!(!legacy_state.independent);
        let reencoded = serde_json::to_string(&legacy).unwrap();
        assert!(!reencoded.contains("\"source\""));
        assert!(!reencoded.contains("\"quality\""));
        assert!(!reencoded.contains("\"independent\""));

        // Explicit nulls for source/quality deserialize as None.
        let null_fields: ConnectMessage = serde_json::from_str(
            r#"{"t":"state","active":true,"playing":true,"source":null,"quality":null,"independent":false}"#,
        )
        .unwrap();
        let ConnectMessage::State(null_state) = null_fields else {
            panic!("expected state");
        };
        assert_eq!(null_state.source, None);
        assert_eq!(null_state.quality, None);
        assert!(!null_state.independent);

        // Populated top-level camelCase fields round-trip cleanly.
        let rich = ConnectMessage::State(Box::new(State {
            active: true,
            playing: true,
            position_ms: 30_000,
            duration_ms: 210_000,
            source: Some("Navidrome".into()),
            quality: Some("FLAC · 24-bit · 96 kHz".into()),
            independent: true,
            ..State::default()
        }));
        let encoded = serde_json::to_string(&rich).unwrap();
        assert!(encoded.contains(r#""source":"Navidrome""#));
        assert!(encoded.contains(r#""quality":"FLAC · 24-bit · 96 kHz""#));
        assert!(encoded.contains(r#""independent":true"#));
        let decoded: ConnectMessage = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, rich);
    }
}

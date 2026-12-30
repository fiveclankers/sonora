//! BitChord Connect protocol client for pairing and controlling BitChord Android
//! over LAN Wi-Fi, QR code pairing, and manual or Tailscale IP addresses.

pub mod client;
pub mod crypto;
pub mod discovery;
pub mod protocol;
pub mod qr;
pub mod store;

pub use client::{ConnectCommand, ConnectEvent, ConnectHandle};
pub use crypto::Channel;
pub use discovery::DiscoveredPeer;
pub use protocol::{
    Addons, ConnectAddon, ConnectError, ConnectMessage, ConnectTrack, Control, DEFAULT_PORT,
    DeviceInfo, Favorite, Hello, Load, LyricsAnswer, LyricsRequest, NAVIDROME_PREFIX, PATH,
    PairOffer, Ping, Pong, QUEUE_AHEAD, QUEUE_BEHIND, Queue, Ready, Release, SERVICE_TYPE, State,
    VERSION, WireLyricLine, WireLyricWord, WireSyllable, is_portable_id, navidrome_track_id,
    parse_navidrome_id,
};
pub use qr::{KnockEvent, PairingQr, build_pairing_qr, detect_lan_ipv4, start_knock_server};
pub use store::{ConnectStore, ConnectStoreData, PairedPhone, default_store_path, parse_endpoint};

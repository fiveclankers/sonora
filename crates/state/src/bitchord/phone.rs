//! Project the selected Android player onto Sonora's normal remote transport.
//! Keep its metadata separate from the signed-in provider's catalog.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bitchord_connect::{ConnectHandle, ConnectTrack, Control, Load, QUEUE_AHEAD, State};
use music::connect::{Command, Device, DeviceKind, Elsewhere, QueuedTrack, Snapshot, Start};
use music::{Track, TrackId};

use super::{
    ConnectedPhone, provider_id_for_slug, repeat_from_wire, repeat_to_wire, to_connect_track,
};
use crate::Session;

pub(crate) struct PhonePlayback {
    pub remote: Elsewhere,
    pub listed: HashMap<String, Track>,
    handle: ConnectHandle,
}

impl PhonePlayback {
    pub(super) fn new(
        phone: &ConnectedPhone,
        handle: ConnectHandle,
        slug: Option<&str>,
    ) -> Option<Self> {
        let (state, listed) = snapshot(phone, slug)?;
        let remote = Elsewhere {
            device: Device {
                id: phone.id.clone(),
                name: phone.name.clone(),
                kind: if phone.form == "tablet" {
                    DeviceKind::Tablet
                } else {
                    DeviceKind::Phone
                },
                volume: state.volume,
            },
            state: Arc::new(state),
            ours: false,
        };
        Some(Self {
            remote,
            listed,
            handle,
        })
    }

    pub(crate) fn control(&self, command: Command) {
        if let Some(control) = transport(command) {
            self.handle.send_control(&self.remote.device.id, control);
        }
    }

    pub(crate) fn jump(&self, row: &QueuedTrack) {
        // Previous and upcoming are in playback order. Check the occurrence
        // again in case the phone moved on while the menu was open.
        let state = &self.remote.state;
        let Some(index) = state
            .previous
            .iter()
            .chain(&state.track)
            .chain(&state.upcoming)
            .position(|entry| entry == row)
        else {
            return;
        };
        self.handle.send_control(
            &self.remote.device.id,
            Control {
                id: Some(row.id.clone()),
                index: Some(index as i32),
                ..Control::action("jump")
            },
        );
    }

    pub(crate) fn enqueue(&self, tracks: &[Track], session: &Session) -> bool {
        let fallbacks = HashMap::new();
        let portable: Vec<_> = tracks
            .iter()
            .filter_map(|song| to_connect_track(song, session, &fallbacks, None))
            .collect();
        let complete = portable.len() == tracks.len();
        for chunk in portable.chunks(QUEUE_AHEAD) {
            self.handle.send_control(
                &self.remote.device.id,
                Control {
                    tracks: chunk.to_vec(),
                    ..Control::action("enqueue")
                },
            );
        }
        complete
    }

    /// Start a selection on the active speaker, in the order chosen by Playback.
    pub(crate) fn start(&self, start: &Start, tracks: &[Track], session: &Session) -> Option<()> {
        let songs: HashMap<_, _> = tracks
            .iter()
            .filter_map(|track| Some((track.provider_id()?, track)))
            .collect();
        let fallbacks = HashMap::new();
        let portable = |row: &QueuedTrack| {
            to_connect_track(songs.get(row.id.as_str())?, session, &fallbacks, None)
        };
        let first = portable(start.state.track.as_ref()?)?;
        let tracks = std::iter::once(first)
            .chain(
                start
                    .state
                    .upcoming
                    .iter()
                    .filter_map(portable)
                    .take(QUEUE_AHEAD),
            )
            .collect();
        self.handle.send_load(
            &self.remote.device.id,
            Load {
                tracks,
                index: 0,
                position_ms: start.state.position.as_millis() as i64,
                playing: start.state.playing,
                repeat: repeat_to_wire(self.remote.state.repeat.unwrap_or_default()).into(),
                shuffle: self.remote.state.shuffle.unwrap_or_default().shuffles(),
                scrobble: None,
            },
        );
        Some(())
    }
}

/// Map transport commands only. Starting, queueing and jumping require track metadata.
fn transport(command: Command) -> Option<Control> {
    Some(match command {
        Command::Play => Control::action("play"),
        Command::Pause => Control::action("pause"),
        Command::Next => Control::action("next"),
        Command::Previous => Control::action("previous"),
        Command::Seek(at) => Control {
            position_ms: Some(at.as_millis().min(i64::MAX as u128) as i64),
            ..Control::action("seek")
        },
        Command::Volume(level) => Control {
            volume: Some(level.clamp(0., 1.)),
            ..Control::action("volume")
        },
        Command::Repeat(mode) => Control {
            repeat: Some(repeat_to_wire(mode).into()),
            ..Control::action("repeat")
        },
        Command::Shuffle(mode) => Control {
            shuffle: Some(mode.shuffles()),
            ..Control::action("shuffle")
        },
        _ => return None,
    })
}

/// Only expose a provider id when the current account understands it.
pub(super) fn metadata(song: &ConnectTrack, slug: Option<&str>) -> Track {
    let id = slug
        .and_then(|slug| provider_id_for_slug(&song.id, slug))
        .map(TrackId::Provider);
    let mut meta = music::Meta::default();
    if let Some(isrc) = song.isrc.as_deref().and_then(music::Isrc::read) {
        meta.edit(|m| m.isrc = Some(isrc.to_string()));
    }
    Track {
        playable: id.is_some(),
        id,
        name: song.title.clone(),
        artists: song.artist.as_str().into(),
        album: song.album.as_deref().unwrap_or_default().into(),
        duration: Duration::from_millis(song.duration_ms.unwrap_or_default().max(0) as u64),
        cover: song
            .thumbnail
            .as_deref()
            .filter(|url| url.starts_with("https://"))
            .map(Into::into),
        explicit: song.explicit,
        meta,
        ..Track::default()
    }
}

/// State and queue are independent frames. Never show a previous song's
/// neighbors next to a new current track while its queue is in flight.
fn snapshot(
    phone: &ConnectedPhone,
    slug: Option<&str>,
) -> Option<(Snapshot, HashMap<String, Track>)> {
    let state = phone
        .state
        .as_ref()
        .filter(|s| s.active && !s.independent)?;
    let current = state.track.as_ref()?;
    let (tracks, index) = phone
        .queue
        .as_ref()
        .and_then(|queue| {
            let index = usize::try_from(queue.index).ok()?;
            (queue.tracks.get(index)?.id == current.id).then_some((queue.tracks.as_slice(), index))
        })
        .unwrap_or_else(|| (std::slice::from_ref(current), 0));
    let mut listed = HashMap::new();
    let mut rows = Vec::with_capacity(tracks.len());
    for (at, track) in tracks.iter().enumerate() {
        listed.insert(track.id.clone(), metadata(track, slug));
        let mut row = QueuedTrack::new(track.id.clone(), false);
        row.uid = format!("phone-{at}-{}", track.id);
        rows.push(row);
    }
    listed.insert(current.id.clone(), metadata(current, slug));
    let upcoming = rows.split_off(index + 1);
    let track = rows.pop();
    let duration = if state.duration_ms > 0 {
        state.duration_ms
    } else {
        current.duration_ms.unwrap_or_default().max(0)
    };
    Some((
        Snapshot {
            previous: rows,
            track,
            upcoming,
            playing: state.playing && !state.ended,
            position: Duration::from_millis(phone.estimated_position_ms()),
            duration: Duration::from_millis(duration as u64),
            stamp: (!state.buffering).then(SystemTime::now),
            volume: state.volume.clamp(0., 1.),
            repeat: Some(repeat_from_wire(&state.repeat)),
            shuffle: Some(state.shuffle.into()),
            ..Snapshot::default()
        },
        listed,
    ))
}

/// Only an active, sounding, non-independent phone can claim an idle desktop. Once selected,
/// it stays selected through pauses until the speaker changes, enters independent mode, or
/// disconnects.
pub(super) fn follows(state: &State, selected: bool, busy: bool) -> bool {
    !state.independent
        && state.active
        && state.track.is_some()
        && (selected || (!busy && state.playing && !state.ended))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phone_must_be_playing_to_claim_but_can_pause_afterwards() {
        let mut state = State {
            active: true,
            track: Some(super::super::tests::track("abc_123-XYZ", None)),
            ..Default::default()
        };
        assert!(!follows(&state, false, false));
        assert!(follows(&state, true, false));
        state.playing = true;
        assert!(!follows(&state, false, true));
        assert!(follows(&state, false, false));
        state.active = false;
        assert!(!follows(&state, true, false));
    }

    #[test]
    fn independent_phone_never_auto_follows_and_releases_prior_selection() {
        let mut state = State {
            active: true,
            playing: true,
            independent: true,
            track: Some(super::super::tests::track("abc_123-XYZ", None)),
            ..Default::default()
        };
        // Even when desktop is idle/paused (`busy = false`) or previously following (`selected = true`).
        assert!(!follows(&state, false, false));
        assert!(!follows(&state, true, false));
        assert!(!follows(&state, true, true));

        // Leaving independent mode restores normal follow rules.
        state.independent = false;
        assert!(follows(&state, false, false));
        assert!(follows(&state, true, false));
        assert!(!follows(&state, false, true));
    }

    #[test]
    fn controls_carry_absolute_values() {
        assert_eq!(
            transport(Command::Seek(Duration::from_millis(8910)))
                .unwrap()
                .position_ms,
            Some(8910)
        );
        assert_eq!(transport(Command::Volume(2.)).unwrap().volume, Some(1.));
        assert_eq!(
            transport(Command::Shuffle(true.into())).unwrap().shuffle,
            Some(true)
        );
        assert_eq!(transport(Command::Pause).unwrap().action, "pause");
    }
}

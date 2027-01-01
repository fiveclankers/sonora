//! Drive the same Playback entity used by the player bar, with the network
//! boundary replaced by in-memory channels. No provider login or phone needed.
use std::sync::Arc;

use bitchord_connect::ConnectCommand;
use gpui::{AppContext as _, TestAppContext, TestBackgroundExecutorExt as _};
use music::{InputSource, MusicProvider, PromptSink, ProviderSession, SignIn};
use tokio::sync::mpsc;

use super::*;
use crate::{AppSettings, Devices, Equalizer, Library, QueuePosition};

struct Offline(&'static str);

#[async_trait::async_trait]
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
            settings,
            session.clone(),
            io.clone(),
            cx,
        )
    });
    let (handle, mut commands) = ConnectHandle::channel();
    let (events, rx) = mpsc::unbounded_channel();
    let connect = cx.new(|cx| {
        BitChordConnect::with_transport(session, playback.clone(), queue, io, Ok((handle, rx)), cx)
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
        state: WireState {
            active: true,
            playing,
            track: Some(songs[i].clone()),
            position_ms,
            duration_ms: 180000,
            ..WireState::default()
        },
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

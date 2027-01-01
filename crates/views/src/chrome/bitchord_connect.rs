//! BitChord Connect button and pairing/handoff modal. All networking and playback orchestration
//! lives in `state::BitChordConnect`; this module only draws its controls and state.

use std::collections::HashSet;

use gpui::accesskit::Role;
use gpui::prelude::*;
use gpui::{App, Context, Entity, FontWeight, Hsla, Render, SharedString, Window, div, px};
use i18n::t;
use state::{BitChordConnect, BitChordControl, ConnectedPhone, PairingQr, Sonora};
use ui::{
    ActiveTheme as _, Button, Field, Form, Input, Modal, ModalFocus, OtpSlots, Switch, Text, Theme,
    single_line, snapped,
};

use crate::chrome::session::spaced;
use crate::shared::copy_text;
use crate::shared::overlay::Overlay;

/// Width of the BitChord Connect dialog in cover units.
const PANEL_WIDTH: f32 = 3.2;
/// Base size of each QR code module; snapped to device pixels so every edge stays crisp.
const QR_MODULE: gpui::Pixels = px(4.);
/// Blank quiet-zone modules surrounding the QR code matrix.
const QR_QUIET: usize = 3;
/// High-contrast literals required so every phone camera can scan regardless of app theme.
const QR_DARK: Hsla = gpui::black();
const QR_LIGHT: Hsla = gpui::white();
/// Digits per group in the 6-digit pairing verification code.
const CODE_GROUP: usize = 3;
/// Size of the status dot next to each phone name.
const STATUS_DOT: gpui::Pixels = px(8.);

/// Compact button in the player bar that opens the BitChord Connect panel.
pub(crate) struct BitChordConnectButton {
    connect: Entity<BitChordConnect>,
    muted: bool,
}

impl BitChordConnectButton {
    pub(crate) fn new(cx: &mut Context<Self>) -> Self {
        let connect = Sonora::global(cx).bitchord.clone();
        cx.observe(&connect, |_, _, cx| cx.notify()).detach();
        Self {
            connect,
            muted: false,
        }
    }

    pub(crate) fn set_muted(&mut self, muted: bool, cx: &mut Context<Self>) {
        if self.muted != muted {
            self.muted = muted;
            cx.notify();
        }
    }
}

impl Render for BitChordConnectButton {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = *cx.theme();
        let state = self.connect.read(cx);
        let connected = state.any_connected();
        let active = state.panel_shown() || state.remote_peer().is_some();
        let connect = self.connect.clone();

        Button::new("bitchord-connect-button")
            .ghost()
            .small()
            .barred()
            .icon("icons/smartphone.svg")
            .when(self.muted, |button| button.tint(theme.muted_foreground))
            .selected(active)
            .when(connected, |button| button.status(theme.primary))
            .tooltip_above("bitchord-connect-title")
            .on_click(move |_, _, cx| {
                connect.update(cx, |connect, cx| {
                    connect.show_panel(!connect.panel_shown(), cx)
                });
            })
    }
}

/// Dialog listing paired and connected phones, QR pairing with verification code, and manual
/// IP/Tailscale connection.
pub(crate) struct BitChordConnectPanel {
    connect: Entity<BitChordConnect>,
    addr: Entity<Input>,
    focus: ModalFocus,
}

impl BitChordConnectPanel {
    pub(crate) fn new(cx: &mut Context<Self>) -> Self {
        let sonora = Sonora::global(cx);
        let connect = sonora.bitchord.clone();
        let settings = sonora.settings.clone();
        let session = sonora.session.clone();
        cx.observe(&connect, |_, _, cx| cx.notify()).detach();
        cx.observe(&settings, |_, _, cx| cx.notify()).detach();
        cx.observe(&session, |_, _, cx| cx.notify()).detach();
        let addr = cx.new(|cx| Input::new("bitchord-connect-manual-hint", cx));
        cx.observe(&addr, |_, _, cx| cx.notify()).detach();
        Self {
            connect,
            addr,
            focus: ModalFocus::new(cx),
        }
    }

    fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.focus.release(window, cx);
        self.connect
            .update(cx, |connect, cx| connect.show_panel(false, cx));
    }

    fn connect_manual(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        let raw = single_line(self.addr.read(cx).text().trim());
        if raw.is_empty() {
            return;
        }
        self.connect
            .update(cx, |connect, cx| connect.dial_manual(raw, cx));
        self.addr.update(cx, |input, cx| input.set_text("", cx));
    }

    fn phone_row(
        &self,
        row: PhoneRow,
        position: usize,
        total: usize,
        theme: &Theme,
    ) -> impl IntoElement {
        let status_text = match (row.is_remote, row.connected) {
            (true, _) => t!("bitchord-connect-status-remote"),
            (false, true) => t!("bitchord-connect-status-connected"),
            (false, false) => t!("bitchord-connect-status-offline"),
        };
        let row_label = t!(
            "bitchord-connect-phone-row",
            name = row.name.as_str(),
            status = status_text.as_ref()
        );
        let id = row.id.clone();
        let connect_transfer = self.connect.clone();
        let connect_unpair = self.connect.clone();
        let remote_playing = row.remote_playing;

        let mut container = div()
            .id(SharedString::from(format!("bitchord-phone-{id}")))
            .role(Role::ListItem)
            .aria_label(row_label)
            .aria_position_in_set(position)
            .aria_size_of_set(total)
            .flex()
            .flex_col()
            .gap_2()
            .px_3()
            .py_2()
            .rounded(theme.radius)
            .border_1()
            .border_color(match row.is_remote {
                true => theme.primary.opacity(0.5),
                false => theme.border,
            })
            .bg(theme.secondary.opacity(0.5));

        let top = div()
            .flex()
            .items_center()
            .gap_2()
            .child(
                div()
                    .flex_none()
                    .size(STATUS_DOT)
                    .rounded_full()
                    .bg(match row.connected {
                        true => theme.primary,
                        false => theme.muted_foreground.opacity(0.45),
                    }),
            )
            .child(
                div()
                    .flex()
                    .flex_1()
                    .min_w_0()
                    .flex_col()
                    .child(
                        div()
                            .truncate()
                            .text_size(theme.text(Text::Body))
                            .font_weight(FontWeight::MEDIUM)
                            .child(row.name),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .text_size(theme.text(Text::Small))
                            .text_color(theme.muted_foreground)
                            .child(status_text)
                            .when_some(row.endpoint, |this, endpoint| {
                                this.child(div().truncate().child(endpoint))
                            }),
                    ),
            )
            .when(row.is_remote, |this| {
                let connect = connect_transfer.clone();
                this.child(
                    Button::new(SharedString::from(format!("bitchord-take-back-{id}")))
                        .primary()
                        .small()
                        .label(t!("bitchord-connect-take-back"))
                        .on_click(move |_, _, cx| {
                            connect.update(cx, |connect, cx| connect.take_back(cx));
                        }),
                )
            })
            .when(!row.is_remote && row.connected, |this| {
                let connect = connect_transfer.clone();
                let target_id = id.clone();
                this.child(
                    Button::new(SharedString::from(format!("bitchord-play-on-{id}")))
                        .secondary()
                        .small()
                        .label(t!("bitchord-connect-play-on-phone"))
                        .on_click(move |_, _, cx| {
                            connect.update(cx, |connect, cx| {
                                connect.transfer_to_phone(target_id.clone(), cx);
                            });
                        }),
                )
            })
            .child(
                Button::new(SharedString::from(format!("bitchord-unpair-{id}")))
                    .ghost()
                    .small()
                    .icon("icons/trash-2.svg")
                    .tooltip("bitchord-connect-unpair")
                    .on_click(move |_, _, cx| {
                        connect_unpair.update(cx, |connect, cx| {
                            connect.unpair(id.clone(), cx);
                        });
                    }),
            );

        container = container.child(top);

        if row.is_remote {
            let prev = self.connect.clone();
            let toggle = self.connect.clone();
            let next = self.connect.clone();
            let toggle_action = match remote_playing {
                true => "pause",
                false => "play",
            };
            let toggle_icon = match remote_playing {
                true => "icons/pause-filled.svg",
                false => "icons/play-filled.svg",
            };
            let toggle_tip = match remote_playing {
                true => "play-pause",
                false => "play-resume",
            };
            container = container.child(
                div()
                    .flex()
                    .items_center()
                    .justify_center()
                    .gap_2()
                    .pt_1()
                    .child(
                        Button::new("bitchord-remote-prev")
                            .ghost()
                            .small()
                            .icon("icons/skip-back.svg")
                            .tooltip("player-previous")
                            .on_click(move |_, _, cx| {
                                prev.update(cx, |connect, cx| {
                                    connect.send_remote_control(
                                        BitChordControl::action("previous"),
                                        cx,
                                    );
                                });
                            }),
                    )
                    .child(
                        Button::new("bitchord-remote-toggle")
                            .secondary()
                            .small()
                            .icon(toggle_icon)
                            .tooltip(toggle_tip)
                            .on_click(move |_, _, cx| {
                                toggle.update(cx, |connect, cx| {
                                    connect.send_remote_control(
                                        BitChordControl::action(toggle_action),
                                        cx,
                                    );
                                });
                            }),
                    )
                    .child(
                        Button::new("bitchord-remote-next")
                            .ghost()
                            .small()
                            .icon("icons/skip-forward.svg")
                            .tooltip("player-next")
                            .on_click(move |_, _, cx| {
                                next.update(cx, |connect, cx| {
                                    connect
                                        .send_remote_control(BitChordControl::action("next"), cx);
                                });
                            }),
                    ),
            );
        }

        container
    }
}

impl Overlay for BitChordConnectPanel {
    fn open(&self, _: &Window, cx: &App) -> bool {
        self.connect.read(cx).panel_shown()
    }
}

impl Render for BitChordConnectPanel {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let open = self.connect.read(cx).panel_shown();
        if !open {
            self.focus.leave(window, cx);
            return div().into_any_element();
        }
        self.focus.enter(window, cx);

        let theme = *cx.theme();
        let (rows, active_qr, pairing_code, last_error) = {
            let state = self.connect.read(cx);
            (
                collect_phone_rows(state),
                state.active_qr().cloned(),
                state.pairing_code().cloned(),
                state.last_error().map(str::to_owned),
            )
        };
        let addr_empty = self.addr.read(cx).text().trim().is_empty();
        let qr_open = active_qr.is_some();

        let connect_error = self.connect.clone();
        let connect_qr = self.connect.clone();
        let total_rows = rows.len();

        let mut modal = Modal::new("bitchord-connect", t!("bitchord-connect-title"))
            .focus(self.focus.handle())
            .w(theme.metrics.cover * PANEL_WIDTH)
            .detail(t!("bitchord-connect-detail"))
            .close_button();

        if let Some(error) = last_error {
            modal = modal.child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .px_3()
                    .py_2()
                    .rounded(theme.radius)
                    .border_1()
                    .border_color(theme.danger.opacity(0.6))
                    .bg(theme.danger.opacity(0.1))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_size(theme.text(Text::Small))
                            .text_color(theme.danger)
                            .child(error),
                    )
                    .child(
                        Button::new("bitchord-dismiss-error")
                            .ghost()
                            .small()
                            .icon("icons/x.svg")
                            .tooltip("common-dismiss")
                            .on_click(move |_, _, cx| {
                                connect_error.update(cx, |connect, cx| connect.clear_error(cx));
                            }),
                    ),
            );
        }

        if let Some((_, peer_name, code)) = pairing_code {
            let spoken = spaced(&code);
            modal = modal.child(
                div()
                    .flex()
                    .flex_col()
                    .items_center()
                    .gap_2()
                    .p_3()
                    .rounded(theme.radius)
                    .border_1()
                    .border_color(theme.primary.opacity(0.5))
                    .bg(theme.secondary)
                    .child(
                        div()
                            .text_size(theme.text(Text::Body))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(t!(
                                "bitchord-connect-verify-title",
                                name = peer_name.as_str()
                            )),
                    )
                    .child(
                        div()
                            .text_size(theme.text(Text::Small))
                            .text_color(theme.muted_foreground)
                            .child(t!("bitchord-connect-verify-detail")),
                    )
                    .child(
                        div()
                            .id("bitchord-pairing-code")
                            .role(Role::Label)
                            .aria_value(spoken)
                            .pt_1()
                            .child(OtpSlots::new(code).grouped(CODE_GROUP)),
                    ),
            );
        }

        let phones_section = div()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .text_size(theme.text(Text::Small))
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(theme.muted_foreground)
                    .child(t!("bitchord-connect-phones-section")),
            )
            .when(rows.is_empty(), |this| {
                this.child(
                    div()
                        .text_size(theme.text(Text::Small))
                        .text_color(theme.muted_foreground)
                        .child(t!("bitchord-connect-no-phones")),
                )
            })
            .when(!rows.is_empty(), |this| {
                this.child(
                    div()
                        .id("bitchord-phone-list")
                        .role(Role::List)
                        .flex()
                        .flex_col()
                        .gap_2()
                        .children(rows.into_iter().enumerate().map(|(index, row)| {
                            self.phone_row(row, index + 1, total_rows, &theme)
                        })),
                )
            });

        let qr_section = div()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(
                        div()
                            .text_size(theme.text(Text::Small))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.muted_foreground)
                            .child(t!("bitchord-connect-qr-section")),
                    )
                    .child(
                        Button::new("bitchord-qr-toggle")
                            .when(qr_open, Button::ghost)
                            .when(!qr_open, Button::secondary)
                            .small()
                            .icon(match qr_open {
                                true => "icons/x.svg",
                                false => "icons/qr-code.svg",
                            })
                            .label(match qr_open {
                                true => t!("bitchord-connect-hide-qr"),
                                false => t!("bitchord-connect-show-qr"),
                            })
                            .on_click(move |_, _, cx| {
                                connect_qr.update(cx, |connect, cx| match qr_open {
                                    true => connect.stop_qr_pairing(cx),
                                    false => connect.start_qr_pairing(cx),
                                });
                            }),
                    ),
            )
            .when_some(active_qr, |this, qr| {
                let uri = qr.uri.clone();
                let uri_copy = uri.clone();
                this.child(
                    div()
                        .flex()
                        .flex_col()
                        .items_center()
                        .gap_2()
                        .child(render_qr_card(&qr, window, theme.radius * 2.))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap_2()
                                .w_full()
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .truncate()
                                        .px_2()
                                        .py_1()
                                        .rounded(theme.radius)
                                        .bg(theme.secondary)
                                        .text_size(theme.text(Text::Tiny))
                                        .text_color(theme.muted_foreground)
                                        .child(uri),
                                )
                                .child(
                                    Button::new("bitchord-copy-qr-uri")
                                        .secondary()
                                        .small()
                                        .icon("icons/copy.svg")
                                        .label(t!("common-copy"))
                                        .on_click(move |_, _, cx| {
                                            copy_text(uri_copy.clone(), "toast-link-copied", cx);
                                        }),
                                ),
                        ),
                )
            });

        let manual_section = div()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .text_size(theme.text(Text::Small))
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(theme.muted_foreground)
                    .child(t!("bitchord-connect-manual-section")),
            )
            .child(
                Form::new("bitchord-manual-form").field(
                    Field::new(&self.addr, cx).end(
                        Button::new("bitchord-manual-connect")
                            .primary()
                            .h(theme.metrics.field)
                            .disabled(addr_empty)
                            .label(t!("bitchord-connect-connect"))
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.connect_manual(window, cx);
                            })),
                    ),
                ),
            );

        let sonora = Sonora::global(cx);
        let prefer_apple = sonora.settings.read(cx).prefer_apple_over_youtube();
        let apple_account = sonora.session.read(cx).account("apple");
        let settings_entity = sonora.settings.clone();

        let playback_section = apple_account.map(|(_, apple_stored)| {
            let detail = match apple_stored {
                true => t!("bitchord-connect-prefer-apple-detail"),
                false => t!("bitchord-connect-prefer-apple-sign-in"),
            };
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(
                    div()
                        .text_size(theme.text(Text::Small))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(theme.muted_foreground)
                        .child(t!("bitchord-connect-playback-section")),
                )
                .child(
                    div()
                        .flex()
                        .items_center()
                        .justify_between()
                        .gap_3()
                        .px_3()
                        .py_2()
                        .rounded(theme.radius)
                        .border_1()
                        .border_color(theme.border)
                        .bg(theme.secondary.opacity(0.5))
                        .child(
                            div()
                                .flex()
                                .flex_1()
                                .min_w_0()
                                .flex_col()
                                .gap_0p5()
                                .child(
                                    div()
                                        .text_size(theme.text(Text::Body))
                                        .font_weight(FontWeight::MEDIUM)
                                        .child(t!("bitchord-connect-prefer-apple")),
                                )
                                .child(
                                    div()
                                        .text_size(theme.text(Text::Small))
                                        .text_color(theme.muted_foreground)
                                        .child(detail),
                                ),
                        )
                        .child(
                            Switch::new("bitchord-prefer-apple", prefer_apple)
                                .name(t!("bitchord-connect-prefer-apple"))
                                .on_click(move |_, _, cx| {
                                    settings_entity.update(cx, |settings, cx| {
                                        settings.set_prefer_apple_over_youtube(!prefer_apple, cx);
                                    });
                                }),
                        ),
                )
        });

        modal
            .child(phones_section)
            .when_some(playback_section, |modal, section| modal.child(section))
            .child(qr_section)
            .child(manual_section)
            .action(
                Button::new("bitchord-connect-done")
                    .primary()
                    .label(t!("common-dismiss"))
                    .on_click(cx.listener(|this, _, window, cx| this.close(window, cx))),
            )
            .on_dismiss(cx.listener(|this, _, window, cx| this.close(window, cx)))
            .on_submit(cx.listener(|this, _, window, cx| this.connect_manual(window, cx)))
            .into_any_element()
    }
}

struct PhoneRow {
    id: String,
    name: String,
    endpoint: Option<String>,
    connected: bool,
    is_remote: bool,
    remote_playing: bool,
}

fn collect_phone_rows(state: &BitChordConnect) -> Vec<PhoneRow> {
    let remote = state.remote_peer();
    let mut seen = HashSet::new();
    let mut rows = Vec::new();

    for peer in state.connected_peers() {
        seen.insert(peer.id.clone());
        let is_remote = remote == Some(peer.id.as_str());
        rows.push(connected_row(peer, is_remote));
    }
    for phone in state.paired_phones() {
        if seen.contains(&phone.id) {
            continue;
        }
        let endpoint = phone
            .endpoint()
            .map(|(host, port)| format!("{host}:{port}"));
        rows.push(PhoneRow {
            id: phone.id.clone(),
            name: phone.name.clone(),
            endpoint,
            connected: false,
            is_remote: remote == Some(phone.id.as_str()),
            remote_playing: false,
        });
    }
    rows
}

fn connected_row(peer: &ConnectedPhone, is_remote: bool) -> PhoneRow {
    PhoneRow {
        id: peer.id.clone(),
        name: peer.name.clone(),
        endpoint: Some(format!("{}:{}", peer.host, peer.port)),
        connected: true,
        is_remote,
        remote_playing: peer.state.as_ref().is_some_and(|s| s.playing),
    }
}

/// Renders `PairingQr.matrix` as snapped dark/light `div` runs inside a white rounded card so
/// the QR code stays sharp on every DPI and scannable under any theme.
fn render_qr_card(qr: &PairingQr, window: &Window, radius: gpui::Pixels) -> impl IntoElement {
    let module = snapped(QR_MODULE, window);
    let pad = module * QR_QUIET as f32;
    let rows = qr.matrix.iter().map(|row| {
        let mut runs = Vec::new();
        let mut x = 0;
        while x < row.len() {
            let dark = row[x];
            let start = x;
            while x < row.len() && row[x] == dark {
                x += 1;
            }
            let span = module * (x - start) as f32;
            let cell = div().flex_none().w(span).h(module);
            runs.push(match dark {
                true => cell.bg(QR_DARK),
                false => cell,
            });
        }
        div().flex().flex_row().flex_none().children(runs)
    });

    div()
        .id("bitchord-pairing-qr")
        .role(Role::Image)
        .aria_label(t!("bitchord-connect-qr-section"))
        .flex()
        .flex_col()
        .flex_none()
        .p(pad)
        .rounded(radius)
        .bg(QR_LIGHT)
        .children(rows)
}

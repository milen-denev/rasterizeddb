//! The connection screen.
//!
//! It is the first thing the console shows and the only screen that is not a
//! grid, so it carries the identity: the mark, the accent rule, and a plain
//! statement of what the TLS setting will and will not do — which is the one
//! thing on this screen a person can get wrong without finding out.

use iced::widget::{Space, column, container, pick_list, row, rule, scrollable, text};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, Studio};
use crate::model::{Flavor, NativeLogin, PasswordStore, TlsMode, Transport};
use crate::theme;

use super::{field, primary_button, small_button, toggle};

pub fn view(studio: &Studio) -> Element<'_, Message> {
    // Bound rather than inlined: the widget borrows the string it is given, so
    // a temporary here would not outlive the element that reads it.
    let port = studio.form.port.to_string();
    let native = studio.form.effective_transport() == Transport::Native;

    // What protects the link, and how to log in, differ by protocol: the
    // native protocol is always TLS over TCP and logs in by an explicit
    // method; the wire protocol negotiates both.
    let security: Element<'_, Message> = if native {
        labelled(
            "Login",
            pick_list(
                NativeLogin::ALL,
                Some(studio.form.login),
                Message::FormLogin,
            )
            .padding([6, 8])
            .text_size(13)
            .width(Length::Fixed(140.0))
            .into(),
        )
    } else {
        labelled(
            "TLS",
            pick_list(TlsMode::ALL, Some(studio.form.tls), Message::FormTls)
                .padding([6, 8])
                .text_size(13)
                .width(Length::Fixed(140.0))
                .into(),
        )
    };
    let protocol: Element<'_, Message> = if studio.form.flavor == Flavor::Rasterized {
        labelled(
            "Protocol",
            pick_list(
                Transport::ALL,
                Some(studio.form.transport),
                Message::FormTransport,
            )
            .padding([6, 8])
            .text_size(13)
            .width(Length::Fixed(160.0))
            .into(),
        )
    } else {
        Space::new().width(0).into()
    };

    let form = column![
        heading(),
        row![
            column![
                field("Profile name", &studio.form.name, Message::FormName),
                // Native: a path is the socket file (`--rdb-socket`). Wire: a
                // directory such as /run/rasterizeddb reaches the server's
                // unix socket (`--pg-socket-dir`) instead of a host.
                field(
                    if native {
                        "Host or socket file"
                    } else {
                        "Host or socket directory"
                    },
                    &studio.form.host,
                    Message::FormHost,
                ),
                field("Port", &port, Message::FormPort),
            ]
            .spacing(10)
            .width(Fill),
            column![
                field("Database", &studio.form.database, Message::FormDatabase),
                field("User", &studio.form.user, Message::FormUser),
                secret("Password", &studio.form.password),
            ]
            .spacing(10)
            .width(Fill),
        ]
        .spacing(16),
        row![
            labelled(
                "Dialect",
                pick_list(Flavor::ALL, Some(studio.form.flavor), Message::FormFlavor)
                    .padding([6, 8])
                    .text_size(13)
                    .width(Length::Fixed(180.0))
                    .into(),
            ),
            protocol,
            security,
            Space::new().width(Fill),
        ]
        .spacing(16)
        .align_y(iced::alignment::Vertical::Bottom),
        row![
            // As tall as the list beside it, so the two share a line.
            container(toggle("Save password", studio.form.save_password, Message::FormSavePassword))
                .center_y(Length::Fixed(29.0)),
            password_store(studio),
            Space::new().width(Fill),
        ]
        .spacing(16)
        .align_y(iced::alignment::Vertical::Bottom),
        verification(studio),
        note(studio, native),
        row![
            primary_button(
                if studio.connecting { "CONNECTING…" } else { "CONNECT" },
                (!studio.connecting).then_some(Message::Connect),
            ),
            iced::widget::button(text("SAVE PROFILE").size(12).font(theme::MONO))
                .padding([8, 16])
                .style(theme::secondary)
                .on_press(Message::SaveProfile),
            Space::new().width(Fill),
        ]
        .spacing(8)
        .align_y(Center),
        error(studio),
    ]
    .spacing(16)
    .width(Length::Fixed(680.0));

    let screen = row![
        container(form).padding(26).style(theme::panel),
        saved(studio),
    ]
    .spacing(20)
    .padding(28)
    // The saved list fills this, and so ends where the form does.
    .height(Length::Shrink);

    container(screen).center_x(Fill).center_y(Fill).into()
}

fn heading() -> Element<'static, Message> {
    column![
        row![
            text("rdb").size(30).font(theme::MONO).color(theme::RUST),
            text("_studio").size(30).font(theme::MONO).color(theme::TEXT),
        ],
        container(Space::new().height(3)).width(96).style(theme::accent_underline),
        text("RasterizedDB over its native protocol, and PostgreSQL over the wire protocol.")
            .size(13)
            .color(theme::TEXT_DIM),
    ]
    .spacing(8)
    .into()
}

fn secret<'a>(label: &'a str, value: &'a str) -> Element<'a, Message> {
    column![
        text(label).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        iced::widget::text_input("", value)
            .on_input(Message::FormPassword)
            .secure(true)
            .padding([6, 8])
            .size(13)
            .font(theme::MONO)
            .style(theme::input),
    ]
    .spacing(4)
    .into()
}

/// Where a saved password goes, shown only while it is being saved.
fn password_store(studio: &Studio) -> Element<'_, Message> {
    if !studio.form.save_password {
        return Space::new().width(0).into();
    }
    labelled(
        "Keep it in",
        pick_list(
            PasswordStore::ALL,
            Some(studio.form.password_store()),
            Message::FormPasswordStore,
        )
        .padding([6, 8])
        .text_size(13)
        .width(Length::Fixed(200.0))
        .into(),
    )
}

fn labelled<'a>(label: &'a str, control: Element<'a, Message>) -> Element<'a, Message> {
    column![
        text(label).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        control,
    ]
    .spacing(4)
    .into()
}

/// What the chosen protection and login leave open, in one line each, and
/// nothing when they leave nothing: `require` encrypts and does not
/// authenticate the server, since RasterizedDB's own certificate is
/// self-signed, and a console that let anybody believe otherwise would
/// mislead them.
fn note(studio: &Studio, native: bool) -> Element<'static, Message> {
    let form = &studio.form;
    let socket = crate::conn::is_socket_dir(&form.host);
    let mut lines: Vec<(iced::Color, &'static str)> = Vec::new();
    if !socket && !form.verify_server {
        lines.push(match (native, form.tls) {
            (true, _) | (false, TlsMode::Require) => {
                (theme::TEXT_DIM, "Encrypted, but the server does not have to prove who it is.")
            }
            (false, TlsMode::Prefer) => {
                (theme::TEXT_DIM, "Encrypted if the server offers it, in cleartext otherwise.")
            }
            (false, TlsMode::Disable) => {
                (theme::WARN, "Cleartext: everything crosses the network readable, the password included.")
            }
        });
    }
    if native {
        match form.login {
            NativeLogin::Password => {}
            NativeLogin::Peer if socket => {
                lines.push((theme::TEXT_DIM, "Logs in as the system user this console runs as."))
            }
            NativeLogin::Peer => lines.push((theme::WARN, "Peer login needs a unix socket as the host.")),
            NativeLogin::Trust if form.user.trim().is_empty() => lines.push((
                theme::WARN,
                "No role named: once the database has roles, such a login sees only what everybody may.",
            )),
            NativeLogin::Trust => lines.push((
                theme::TEXT_DIM,
                "The server takes the user's name without a password: only for one that asks for none.",
            )),
        }
    }
    if lines.is_empty() {
        return Space::new().height(0).into();
    }
    lines
        .into_iter()
        .fold(column![].spacing(4), |list, (colour, line)| list.push(text(line).size(12).color(colour)))
        .into()
}

/// Whether the server must prove who it is, and against which authority.
/// Nothing to verify over a unix socket, which carries no TLS.
fn verification(studio: &Studio) -> Element<'_, Message> {
    if crate::conn::is_socket_dir(&studio.form.host) {
        return Space::new().height(0).into();
    }
    let mut line = row![toggle(
        "Verify the server's certificate",
        studio.form.verify_server,
        Message::FormVerify
    )]
    .spacing(16)
    .align_y(Center);
    if studio.form.verify_server {
        line = line.push(
            column![
                text("CA file (PEM); empty for the public authorities")
                    .size(11)
                    .font(theme::MONO)
                    .color(theme::TEXT_DIM),
                iced::widget::text_input("/etc/rasterizeddb/ca.pem", &studio.form.ca_file)
                    .on_input(Message::FormCaFile)
                    .padding([6, 8])
                    .size(13)
                    .font(theme::MONO)
                    .style(theme::input),
            ]
            .spacing(4)
            .width(Fill),
        );
    }
    line.into()
}

fn error(studio: &Studio) -> Element<'_, Message> {
    match &studio.connect_error {
        None => Space::new().height(0).into(),
        Some(message) => container(text(message.clone()).size(12).font(theme::MONO))
            .padding(10)
            .width(Fill)
            .style(theme::error_box)
            .into(),
    }
}

fn saved(studio: &Studio) -> Element<'_, Message> {
    let mut list = column![].spacing(2).width(Fill);

    if studio.profiles.is_empty() {
        list = list.push(
            text("Saved connections appear here.")
                .size(12)
                .color(theme::TEXT_FAINT),
        );
    }

    for (index, profile) in studio.profiles.iter().enumerate() {
        let active = profile.name == studio.form.name;
        // Cut to the panel rather than run out of it; the form shows it whole.
        let line = |said: String| {
            let line = text(super::elide(&said, 44).into_owned()).size(11).wrapping(text::Wrapping::None);
            if active { line } else { line.color(theme::TEXT_FAINT) }
        };
        let summary = column![
            text(super::elide(&profile.name, 32).into_owned())
                .size(13)
                .font(theme::MONO)
                .wrapping(text::Wrapping::None),
            line(format!("{}@{}:{}", profile.user, profile.host, profile.port)),
            line(format!("{} · {} · {}", profile.database, profile.flavor, profile.effective_transport())),
        ]
        .spacing(2)
        .clip(true);

        let open = iced::widget::button(summary)
            .width(Fill)
            .padding([6, 8])
            .style(theme::tree_item(active))
            .on_press(Message::LoadProfile(index));
        // Asked in its place: a cross beside every name is easy to hit.
        let entry: Element<'_, Message> = if studio.deleting_profile == Some(index) {
            column![
                open,
                row![
                    text("Delete this profile?").size(12).color(theme::WARN),
                    Space::new().width(Fill),
                    iced::widget::button(text("DELETE").size(11).font(theme::MONO))
                        .padding([5, 10])
                        .style(theme::destructive)
                        .on_press(Message::DeleteProfile(index)),
                    small_button("KEEP", Some(Message::AskDeleteProfile(None))),
                ]
                .spacing(6)
                .padding([0, 8])
                .align_y(Center),
            ]
            .spacing(4)
            .into()
        } else {
            row![open, small_button("×", Some(Message::AskDeleteProfile(Some(index))))]
                .spacing(4)
                .align_y(Center)
                .into()
        };
        list = list.push(entry);
    }

    container(
        column![
            text("SAVED").size(10).font(theme::MONO).color(theme::TEXT_FAINT),
            rule::horizontal(1).style(theme::hairline),
            scrollable(list).spacing(8).height(Fill).style(theme::scroller),
        ]
        .spacing(8)
        .padding(14),
    )
    .width(Length::Fixed(340.0))
    .height(Fill)
    .style(theme::panel)
    .into()
}

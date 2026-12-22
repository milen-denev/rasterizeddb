//! The configuration screen.
//!
//! # Hot reload, and being honest about it
//!
//! Some knobs a running server can change and some it cannot, and the
//! difference is not cosmetic: `batch_size` is read once into a `OnceLock` that
//! every later reader assumes is stable, so there is no safe way to change it
//! mid-flight. The server says which is which — RasterizedDB through
//! `SHOW CONFIG`'s `hot_reload` column, PostgreSQL through `pg_settings.context`
//! — and this screen shows the cold ones with their value, greyed, and the flag
//! or file that actually changes them.
//!
//! The alternative, offering an edit box on everything and relaying the
//! server's refusal, teaches a person that half the screen does not work.
//!
//! A cold setting is editable when the server can *save* it for its next
//! start — PostgreSQL always can, through `ALTER SYSTEM`, and RasterizedDB can
//! from the build whose `SHOW CONFIG` reports `pending`. Its button then says
//! SAVE rather than APPLY, and the row says a restart is waiting until one
//! happens, because a saved value that the running server is not using is
//! exactly the state somebody forgets.
//!
//! # Choices, not spelling
//!
//! A setting with a fixed set of values is a dropdown, so nobody has to know
//! whether this one is spelled `on` or `true`, or that a quorum is written
//! `quorum:2`. A choice that carries a number gets a box for the number
//! beside it. See [`ConfigEntry::choices`] for where the sets come from.

use iced::widget::{Space, column, container, pick_list, row, rule, text, text_input};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, Studio};
use crate::model::{ConfigChoice, ConfigEntry, Flavor, StartupProfile, choice_of};
use crate::theme;

use super::{framed, small_button};

pub fn view(studio: &Studio) -> Element<'_, Message> {
    if studio.operator_refused && studio.config.is_empty() {
        return framed("CONFIGURATION", None, super::restricted());
    }
    let needle = studio.config_filter.to_ascii_lowercase();
    let mut matching: Vec<&ConfigEntry> = studio
        .config
        .iter()
        .filter(|entry| {
            needle.is_empty()
                || entry.qualified().to_ascii_lowercase().contains(&needle)
                || entry.help.to_ascii_lowercase().contains(&needle)
        })
        .collect();

    let hot = matching.iter().filter(|e| e.hot).count();
    let saved = matching.iter().filter(|e| e.restart_settable).count();
    // A save a flag overrides is not waiting for a restart — a restart keeps
    // the flag's value — so it is counted apart, not as one more thing a
    // restart would settle.
    let waiting = matching.iter().filter(|e| e.pending_restart && !e.held_by_flag()).count();
    let held = matching.iter().filter(|e| e.restart_settable && e.held_by_flag()).count();

    let layout = super::GridLayout::new(studio, "config");
    let specs = vec![
        super::GridColumn::new("key", "SETTING", 280.0),
        super::GridColumn::new("value", "VALUE", 280.0),
        super::GridColumn::new("help", "WHAT IT DOES", 520.0),
    ];
    let widths = super::column_widths(&layout, &specs);
    let total = super::grid_total(&widths);

    // Sorting flattens the sections. They are an ordering of their own — the
    // settings arrive grouped and each group is announced by a heading — and
    // keeping them while sorting would produce a page of one-row sections in
    // an order nobody asked for. The heading a sorted list loses is the
    // section name, which is the first half of every key in the column beside
    // it, so nothing is actually hidden.
    let grouped = layout.sort.is_none();
    if grouped {
        // A section's settings together, the sections as they first come.
        let order: Vec<&str> = matching.iter().map(|e| e.section.as_str()).collect();
        let mut first: Vec<&str> = Vec::new();
        for section in order {
            if !first.contains(&section) {
                first.push(section);
            }
        }
        matching.sort_by_key(|e| first.iter().position(|s| *s == e.section));
    }
    super::sort_rows(&layout, &mut matching, |entry, column| match column {
        "value" => super::SortKey::cell(Some(&entry.value)),
        "help" => super::SortKey::text(&entry.help),
        _ => super::SortKey::text(entry.qualified()),
    });

    let mut body = column![].spacing(0);
    let mut current = String::new();
    let mut index = 0usize;

    for entry in &matching {
        if grouped && entry.section != current {
            current = entry.section.clone();
            index = 0;
            body = body.push(
                container(
                    text(current.to_ascii_uppercase())
                        .size(10)
                        .font(theme::MONO)
                        .color(theme::TEXT_FAINT),
                )
                .padding([6, 8])
                .width(Length::Fixed(total)),
            );
        }
        body = body.push(super::grid_stripe(
            index,
            container(line(studio, entry, &widths))
                .width(Length::Fixed(total))
                .into(),
        ));
        index += 1;
    }

    let sections = super::grid_frame(
        &layout,
        &widths,
        super::grid_header(&layout, &specs, &widths),
        body.into(),
    );

    let toolbar = row![
        text_input("filter…", &studio.config_filter)
            .on_input(Message::ConfigFilter)
            .padding([5, 8])
            .size(12)
            .font(theme::MONO)
            .style(theme::input)
            .width(Length::Fixed(260.0)),
        text(format!(
            "{} settings · {} changeable while running · {} changeable at restart{}{}",
            matching.len(),
            hot,
            saved,
            if waiting > 0 { format!(" · {} waiting for a restart", waiting) } else { String::new() },
            if held > 0 { format!(" · {} held by a command-line flag", held) } else { String::new() },
        ))
        .size(11)
        .font(theme::MONO)
        .color(theme::TEXT_FAINT),
        Space::new().width(Fill),
        small_button("REFRESH   F5", Some(Message::SelectTab(crate::app::Tab::Config))),
    ]
    .spacing(10)
    .align_y(Center);

    let body = column![
        toolbar,
        note(studio.flavor(), studio.config.iter().any(|e| e.restart_settable)),
        profiles(&studio.startup_profiles),
        rule::horizontal(1).style(theme::hairline),
        sections,
    ]
    .spacing(8);

    framed("CONFIGURATION", None, body.into())
}

/// The start-up profiles: which one this server runs under, and what it set.
/// A profile is chosen at start (`--profile NAME`), so this is read-only.
fn profiles(list: &[StartupProfile]) -> Element<'_, Message> {
    if list.is_empty() {
        return Space::new().height(0).into();
    }
    let active: Vec<&StartupProfile> = list.iter().filter(|p| p.active).collect();
    let others: Vec<&str> = list.iter().filter(|p| !p.active).map(|p| p.name.as_str()).collect();
    let mut body = column![].spacing(4);
    if active.is_empty() {
        body = body.push(
            text("Started without a profile: every setting is a flag, a saved value or the default.")
                .size(11)
                .color(theme::TEXT_DIM),
        );
    }
    for profile in active {
        body = body.push(
            row![
                text(format!("--profile {}", profile.name)).size(12).font(theme::MONO).color(theme::OK),
                text(&profile.title).size(11).color(theme::TEXT_DIM),
            ]
            .spacing(10),
        );
        if !profile.summary.is_empty() {
            body = body.push(text(&profile.summary).size(11));
        }
        for (flag, value, required, why) in &profile.settings {
            body = body.push(
                row![
                    text(format!("{} {}", flag, value))
                        .size(11)
                        .font(theme::MONO)
                        .width(Length::Fixed(300.0)),
                    text(if *required { "required" } else { "default" })
                        .size(10)
                        .font(theme::MONO)
                        .color(if *required { theme::WARN } else { theme::TEXT_FAINT })
                        .width(Length::Fixed(70.0)),
                    text(why).size(10).color(theme::TEXT_FAINT),
                ]
                .spacing(8),
            );
        }
        if !profile.tradeoff.is_empty() {
            body = body.push(text(format!("Cost: {}", profile.tradeoff)).size(10).color(theme::TEXT_FAINT));
        }
    }
    if !others.is_empty() {
        body = body.push(
            text(format!("Other profiles, chosen with --profile at start: {}", others.join(", ")))
                .size(10)
                .color(theme::TEXT_FAINT),
        );
    }
    container(column![text("START-UP PROFILE").size(10).font(theme::MONO).color(theme::TEXT_DIM), body].spacing(4))
        .padding(8)
        .width(Fill)
        .style(theme::panel_flat)
        .into()
}

fn note(flavor: Flavor, saves_for_restart: bool) -> Element<'static, Message> {
    let text_body = match (flavor, saves_for_restart) {
        (Flavor::Rasterized, true) =>
            "APPLY changes a setting now, through the subsystem that owns it. SAVE keeps a \
             restart-only setting for the next start; until then the row says a restart is \
             waiting. A flag given on the server's command line wins over a saved value.",
        (Flavor::Rasterized, false) =>
            "A change is applied by the subsystem that owns it — the filter surface, the \
             replication surface — so it takes effect immediately and is not written to disk. \
             It is gone after a restart unless the matching flag is added too. Restart-only \
             settings are set by the flags shown beside them: this server cannot save them.",
        (Flavor::Postgres, _) =>
            "A change is written with ALTER SYSTEM SET and followed by pg_reload_conf(), so it \
             lands in postgresql.auto.conf and survives a restart. A postmaster setting is \
             saved the same way and waits for the restart.",
    };
    container(text(text_body).size(11).color(theme::TEXT_DIM))
        .padding(8)
        .width(Fill)
        .style(theme::panel_flat)
        .into()
}

fn line<'a>(
    studio: &'a Studio,
    entry: &'a ConfigEntry,
    widths: &[f32],
) -> Element<'a, Message> {
    let key = entry.qualified();
    let pending = studio.config_edits.get(&key);
    let dirty = pending.is_some_and(|value| value != &entry.value);

    let control: Element<'_, Message> = if entry.editable() {
        let value = pending.cloned().unwrap_or_else(|| entry.value.clone());
        let editor = value_editor(&key, entry, &value);
        let button = small_button(
            if entry.hot { "APPLY" } else { "SAVE" },
            dirty.then_some(Message::ApplyConfig(key.clone())),
        );
        let mut edit = row![editor, button].spacing(6).align_y(Center);
        // Beside the field; a second line only when a save waits, or a flag
        // decides.
        let waits = entry.pending_restart || entry.held_by_flag();
        if !entry.hot && !waits {
            edit = edit.push(super::pill("RESTART", theme::TEXT_FAINT));
        }
        let mut cell = column![edit].spacing(3);
        if let Some(size) = in_words(&entry.key, &value) {
            cell = cell.push(text(size).size(10).font(theme::MONO).color(theme::TEXT_FAINT));
        }
        if !entry.hot && waits {
            cell = cell.push(restart_line(entry));
        }
        container(cell).padding([2, 6]).into()
    } else {
        container(
            row![
                text(if entry.value.is_empty() { "—" } else { &entry.value })
                    .size(12)
                    .font(theme::MONO)
                    .color(theme::TEXT_DIM)
                    .width(Fill),
                super::pill(
                    if !entry.built() {
                        "NOT BUILT"
                    } else if entry.set_with.trim_start().to_ascii_lowercase().starts_with("fixed") { "FIXED" } else { "RESTART" },
                    theme::TEXT_FAINT,
                ),
            ]
            .spacing(6)
            .align_y(Center),
        )
        .padding([4, 6])
        .into()
    };

    super::grid_row(
        widths,
        vec![
            container(
                text(entry.shown_name(studio.flavor()))
                    .size(12)
                    .font(theme::MONO)
                    .color(if entry.editable() { theme::TEXT } else { theme::TEXT_DIM })
                    .width(Fill),
            )
            .padding([5, 6])
            .into(),
            control,
            container(
                column![
                    text(&entry.help).size(11).color(theme::TEXT_FAINT),
                    text(&entry.set_with).size(10).font(theme::MONO).color(theme::TEXT_FAINT),
                ]
                .spacing(1),
            )
            .padding([2, 6])
            .into(),
        ],
    )
    .into()
}

/// `= 64 MiB` for a size written as a bare number of the unit its name ends
/// in.
fn in_words(key: &str, value: &str) -> Option<String> {
    let unit = [("_bytes", 1u64), ("_kb", 1 << 10), ("_mb", 1 << 20)].into_iter().find(|(end, _)| key.ends_with(end))?.1;
    let bytes = value.trim().parse::<u64>().ok()?.checked_mul(unit)?;
    let said = crate::model::bytes(bytes);
    (bytes >= 1024 && said != format!("{value} B")).then(|| format!("= {said}"))
}

/// The edit for one value: a dropdown when the setting takes a fixed set,
/// with a number box beside a choice that carries one, and a text box
/// otherwise.
fn value_editor<'a>(key: &str, entry: &ConfigEntry, value: &str) -> Element<'a, Message> {
    let choices = entry.choices();
    if choices.is_empty() {
        let key = key.to_string();
        let input = text_input("", value)
            .on_input({
                let key = key.clone();
                move |v| Message::ConfigEdit(key.clone(), v)
            })
            .on_submit(Message::ApplyConfig(key))
            .padding([4, 6])
            .size(12)
            .font(theme::MONO)
            .style(theme::input)
            .width(Fill);
        return match entry.range() {
            Some(range) => {
                column![input, text(range.to_string()).size(10).color(theme::TEXT_FAINT)].spacing(2).into()
            }
            None => input.into(),
        };
    }

    let current = choice_of(&choices, value);
    let selected: Option<ConfigChoice> = current.as_ref().map(|(at, _)| choices[*at].clone());
    let number = current.as_ref().map(|(_, n)| n.clone()).unwrap_or_default();

    // Switching to a choice that takes a number keeps the number already
    // there, or starts at 1 — the smallest level, the smallest quorum — so
    // the value is complete the moment it is picked.
    let picked_number = if number.is_empty() { "1".to_string() } else { number.clone() };
    let picker = pick_list(choices, selected.clone(), {
        let key = key.to_string();
        move |choice: ConfigChoice| Message::ConfigEdit(key.clone(), choice.value(&picked_number))
    })
    // A value that is none of the choices is shown, not replaced:
    // `vacuum.enabled` reads `per table` until somebody picks one.
    .placeholder(value.to_string())
    .padding([4, 6])
    .text_size(12)
    .width(Fill);

    match selected.filter(|c| c.numeric) {
        None => picker.into(),
        Some(choice) => row![
            picker,
            text_input("n", &number)
                .on_input({
                    let key = key.to_string();
                    move |v| {
                        let digits: String = v.chars().filter(char::is_ascii_digit).collect();
                        Message::ConfigEdit(key.clone(), choice.value(&digits))
                    }
                })
                .on_submit(Message::ApplyConfig(key.to_string()))
                .padding([4, 6])
                .size(12)
                .font(theme::MONO)
                .style(theme::input)
                .width(Length::Fixed(56.0)),
        ]
        .spacing(4)
        .align_y(Center)
        .into(),
    }
}

/// What a restart-only setting is waiting for, under its edit.
///
/// The edit above shows the value the server is *running*; this says what is
/// saved beside it. A setting held by a command-line flag gets no "waiting
/// for a restart" — a restart would keep the flag's value, and a line that
/// promised otherwise is how a person ends up restarting a server five times
/// for a change that cannot land.
fn restart_line(entry: &ConfigEntry) -> Element<'static, Message> {
    let line = row![super::pill("RESTART", theme::TEXT_FAINT)].spacing(6).align_y(Center);
    if entry.held_by_flag() {
        let status = if entry.pending_restart && !entry.pending.is_empty() {
            format!("saved: {} — not applied at a restart", entry.pending)
        } else if entry.pending_restart {
            "a saved change is not applied at a restart".to_string()
        } else {
            "a save is not applied at a restart".to_string()
        };
        let flag = entry.flag().unwrap_or("its flag");
        return column![
            line.push(text(status).size(10).font(theme::MONO).color(theme::WARN)),
            text(format!(
                "running {} from the server's {flag} flag, which wins at every start: remove the \
                 flag from the server's start command (its systemd unit) for a save to apply",
                display(&entry.value),
            ))
            .size(10)
            .color(theme::WARN)
            .width(Fill),
        ]
        .spacing(2)
        .into();
    }
    let (message, colour) = if entry.pending_restart {
        (
            if entry.pending.is_empty() {
                "a saved change is waiting for a restart".to_string()
            } else {
                format!(
                    "saved: {} — waiting for a restart (running: {})",
                    entry.pending,
                    display(&entry.value)
                )
            },
            theme::WARN,
        )
    } else {
        ("takes effect at the next start".to_string(), theme::TEXT_FAINT)
    };
    line.push(text(message).size(10).font(theme::MONO).color(colour)).into()
}

fn display(value: &str) -> &str {
    if value.is_empty() { "—" } else { value }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every kind of row: a dropdown, a dropdown with a number, a text box,
    /// a saved restart-only value waiting, and one the server cannot save.
    #[test]
    fn every_kind_of_setting_renders() {
        let (mut studio, _) = Studio::new(None);
        let row = |section: &str, key: &str, value: &str, hot: bool| ConfigEntry {
            section: section.into(),
            key: key.into(),
            value: value.into(),
            hot,
            ..ConfigEntry::default()
        };
        studio.config = vec![
            row("wal", "synchronous_commit", "on", true),
            row("replication", "mode", "quorum:2", true),
            row("replication", "compression", "auto:zstd:1", true),
            row("vacuum", "enabled", "per table", true),
            row("wal", "writer_delay_ms", "200", true),
            ConfigEntry {
                restart_settable: true,
                pending: "32000".into(),
                pending_restart: true,
                source: "command line".into(),
                ..row("server", "batch_size", "10000", false)
            },
            row("cache", "enabled", "false", false),
            ConfigEntry {
                restart_settable: true,
                pending: "disk".into(),
                pending_restart: true,
                source: "default".into(),
                ..row("index", "residency", "memory", false)
            },
        ];
        studio.config_edits.insert("replication.mode".into(), "all".into());
        let _ = view(&studio);
    }

    /// The state a user restarted a server five times over: `cache.enabled`
    /// saved false, running true from the unit's `--enable-cache true`. It
    /// is held by the flag, not waiting for a restart, and the flag is named.
    #[test]
    fn a_save_a_flag_overrides_is_not_waiting_for_a_restart() {
        let held = ConfigEntry {
            section: "cache".into(),
            key: "enabled".into(),
            value: "true".into(),
            restart_settable: true,
            set_with: "--enable-cache BOOL (restart)".into(),
            pending: "false".into(),
            pending_restart: true,
            source: "command line".into(),
            ..ConfigEntry::default()
        };
        assert!(held.held_by_flag());
        assert_eq!(held.flag(), Some("--enable-cache"));

        let saved = ConfigEntry { source: "saved".into(), ..held.clone() };
        assert!(!saved.held_by_flag());
        // A hot setting has no source and nothing to hold.
        let hot = ConfigEntry { hot: true, ..held.clone() };
        assert!(!hot.held_by_flag());
        assert_eq!(ConfigEntry { set_with: "fixed: always on".into(), ..held.clone() }.flag(), None);

        let (mut studio, _) = Studio::new(None);
        studio.config = vec![held, saved];
        let _ = view(&studio);
    }
}

//! Backups: what has been stored, how to add to it, and how to get it back.
//!
//! # The three questions
//!
//! 1. **Is there a backup destination at all?** Three states that look the same
//!    from a distance and want completely different things done about them: the
//!    binary was built without the feature, the feature is there but no bucket
//!    was configured, or it is configured. The status query answers all three
//!    rather than returning an empty catalogue for each.
//!
//! 2. **Is it healthy?** A backup destination that stopped working does not
//!    announce itself: the catalogue simply stops growing, and nobody looks at
//!    a catalogue that has always looked fine. `archiving_suspended` is
//!    promoted to a banner for exactly that reason.
//!
//! 3. **What would a restore actually give me?** Every recovery target except
//!    `Latest` deliberately leaves commits out, and the console says which and
//!    how many — before, as a warning, and after, as `records_discarded`.
//!
//! # What this page will not do
//!
//! Restore over the live database. The engine refuses it from SQL because
//! swapping files under open tables leaves every reader looking at storage that
//! no longer describes what it thinks it does. Rather than saying "not
//! supported", the page prints the start-up command that does it, filled in
//! from the destination and the recovery target already chosen — because the
//! moment someone needs that is the worst moment to be reading documentation.
//!
//! # Marks, sealing and reuse (1.2.10)
//!
//! A mark names a point of every database's log at once; the panel under the
//! catalogue lists them, and a press on one aims the restore at it. It is
//! there when `SHOW CLUSTER MARKS` answers.
//!
//! How many earlier snapshots one rests on, and which key it is sealed under,
//! are read out of the `detail` of `SHOW BACKUPS` and the object's name
//! ([`BackupEntry::reuses`], [`BackupEntry::sealed_under`]): its columns say
//! only that it is incremental, or sealed. The columns
//! appear when the status query has an `encryption` row.

use iced::widget::{Space, column, container, pick_list, row, rule, scrollable, text};
use iced::{Center, Element, Fill, Length};

use crate::app::{BackupAction, Message, Studio};
use crate::dialect;
use crate::model::*;
use crate::theme;

use super::{framed, primary_button, section_label, small_button};

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let flavor = studio.flavor();
    let manageable = dialect::backups_are_manageable(flavor);

    let Some(snapshot) = &studio.backup else {
        return framed(
            "BACKUPS",
            Some(small_button("REFRESH   F5", Some(Message::ReloadBackups))),
            container(text("Loading…").size(13).color(theme::TEXT_FAINT))
                .center_x(Fill)
                .center_y(Fill)
                .into(),
        );
    };

    // With marks under it the catalogue needs a height of its own: a small
    // window scrolls the page instead of squeezing it away.
    let body: Element<'_, Message> = if snapshot.marks.is_some() {
        iced::widget::responsive(move |size| page(studio, snapshot, manageable, size.height >= TALL)).into()
    } else {
        page(studio, snapshot, manageable, true)
    };

    framed(
        "BACKUPS",
        Some(small_button("REFRESH   F5", Some(Message::ReloadBackups))),
        body,
    )
}

/// The height from which the catalogue, the marks and the restore form have
/// room under the facts.
const TALL: f32 = 700.0;
/// What they get in a lower window.
const LOWER: f32 = 460.0;

fn page<'a>(studio: &'a Studio, snapshot: &'a BackupSnapshot, manageable: bool, tall: bool) -> Element<'a, Message> {
    let flavor = studio.flavor();
    let state = snapshot.state();
    match &state {
        BackupState::NotCompiled => unavailable(studio, snapshot, false, flavor),
        BackupState::NotConfigured => unavailable(studio, snapshot, true, flavor),
        BackupState::Unreadable(error) => unreadable(studio, snapshot, error.clone()),
        BackupState::Configured | BackupState::ConfiguredWithoutStatus => {
            let entries = snapshot.catalogue.as_deref().unwrap_or(&[]);
            let mut page = column![].spacing(10);

            if state == BackupState::ConfiguredWithoutStatus {
                page = page.push(no_status_note(snapshot));
            } else {
                page = page.push(health(&snapshot.status));
                page = page.push(summary(&snapshot.status, entries));
            }

            page = page.push(actions(studio, snapshot, manageable));
            let mut stored = column![catalogue(studio, snapshot, entries)].spacing(10);
            if let Some(marks) = &snapshot.marks {
                stored = stored.push(marks_panel(studio, marks, manageable));
            }
            let lower = row![
                container(stored).width(Fill),
                container(restore_panel(studio, snapshot, manageable))
                    .width(Length::Fixed(430.0)),
            ]
            .spacing(10);
            if tall {
                page.push(lower.height(Fill)).into()
            } else {
                scrollable(page.push(lower.height(LOWER))).spacing(8).height(Fill).style(theme::scroller).into()
            }
        }
    }
}

/// A server that has backups but cannot describe them.
///
/// This is what a deployment running a build older than `SHOW BACKUP STATUS`
/// looks like. Everything on the page still works — the catalogue is real and
/// the actions are real — so it says what is missing and carries on, rather
/// than claiming the destination does not exist.
fn no_status_note(snapshot: &BackupSnapshot) -> Element<'_, Message> {
    let stored: u64 = snapshot
        .catalogue
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|entry| entry.compressed_bytes)
        .sum();

    column![
        container(
            column![
                text("THIS SERVER DOES NOT REPORT BACKUP STATUS")
                    .size(11)
                    .font(theme::MONO)
                    .color(theme::WARN),
                text(
                    "It answered SHOW BACKUP STATUS as if it were a runtime parameter, which is \
                     what a build from before that statement existed does. The catalogue below is \
                     real and the actions work; what is missing is the health reporting — whether \
                     archiving has suspended itself, how much is staged, how far a restore can \
                     reach. Upgrade the server to get it."
                )
                .size(11)
                .color(theme::TEXT_DIM),
            ]
            .spacing(4),
        )
        .padding(9)
        .width(Fill)
        .style(theme::tile),
        row![
            super::tile(
                "SNAPSHOTS",
                count(
                    snapshot
                        .catalogue
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .filter(|entry| entry.is_snapshot())
                        .count() as u64
                ),
                None,
            ),
            super::tile("STORED", bytes(stored), Some("compressed, in the bucket".into())),
            super::tile(
                "CATALOGUE ENTRIES",
                count(snapshot.catalogue.as_deref().unwrap_or(&[]).len() as u64),
                None,
            ),
        ]
        .spacing(10),
    ]
    .spacing(10)
    .into()
}

/// Neither question could be answered, which is not a state of the backup
/// system and must not be reported as one.
fn unreadable<'a>(
    studio: &'a Studio,
    snapshot: &'a BackupSnapshot,
    error: String,
) -> Element<'a, Message> {
    let mut panel = column![
        text("Backups could not be read").size(15).color(theme::TEXT),
        container(Space::new().height(2)).width(72).style(theme::accent_underline),
        container(text(error).size(12).font(theme::MONO))
            .padding(9)
            .width(Fill)
            .style(theme::error_box),
        text(
            "This is the server refusing or failing the query, not a statement about whether \
             backups exist. Check the role's permissions and the connection before concluding \
             anything about the destination."
        )
        .size(11)
        .color(theme::TEXT_DIM),
    ]
    .spacing(10)
    .max_width(760);

    if !snapshot.status.is_empty() {
        panel = panel.push(rule::horizontal(1).style(theme::hairline));
        panel = panel.push(section_label("WHAT THE SERVER DID SAY"));
        panel = panel.push(
            super::metric_rows(studio, "backup:status", &snapshot.status),
        );
    }

    container(scrollable(panel).spacing(8).height(Fill).style(theme::scroller))
        .padding(10)
        .into()
}

// ---------------------------------------------------------------------------
// Empty states
// ---------------------------------------------------------------------------

fn unavailable<'a>(
    studio: &'a Studio,
    snapshot: &'a BackupSnapshot,
    compiled: bool,
    flavor: Flavor,
) -> Element<'a, Message> {
    let (heading, body): (&str, String) = match (flavor, compiled) {
        (Flavor::Postgres, _) => (
            "WAL archiving is off on this server",
            "PostgreSQL takes backups outside the server — pg_basebackup, pgBackRest, WAL-G — so \
             there is nothing here to drive. Turn on archive_mode and set an archive_command, and \
             this page will report whether archiving is keeping up."
                .to_string(),
        ),
        (Flavor::Rasterized, false) => (
            "This server was built without backup support",
            "Nothing you can do at runtime will change that. Rebuild with \
             `--features s3_backup` and start it with a bucket."
                .to_string(),
        ),
        (Flavor::Rasterized, true) => (
            "No backup destination is configured",
            "The server can back up; it has not been told where to. Start it with a bucket:\n\n\
             rasterizeddb_core --location <PATH> \\\n  \
             --s3-bucket my-backups --s3-region eu-central-1 --s3-prefix prod/orders\n\n\
             Credentials come from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY. \
             --s3-endpoint points it at MinIO, R2, B2 or Wasabi instead of AWS."
                .to_string(),
        ),
    };

    let mut panel = column![
        text(heading).size(15).color(theme::TEXT),
        container(Space::new().height(2)).width(72).style(theme::accent_underline),
        text(body).size(12).font(theme::MONO).color(theme::TEXT_DIM),
    ]
    .spacing(10)
    .max_width(720);

    // Whatever the server *did* say is still worth showing: for PostgreSQL that
    // is the archiver's counters, which say whether anything is being archived
    // even when this console cannot drive it.
    if snapshot.status.len() > 2 {
        panel = panel.push(rule::horizontal(1).style(theme::hairline));
        panel = panel.push(section_label("WHAT THE SERVER REPORTS"));
        panel = panel.push(
            super::metric_rows(studio, "backup:status", &snapshot.status),
        );
    }

    container(scrollable(panel).spacing(8).height(Fill).style(theme::scroller))
        .padding(10)
        .into()
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

/// The warnings that matter, loudest first.
///
/// Each of these is a way of losing data that leaves the catalogue looking
/// healthy, which is why they are banners rather than rows in a metric list
/// nobody reads to the bottom of.
fn health(status: &[Stat]) -> Element<'_, Message> {
    let mut warnings = column![].spacing(6);
    let mut any = false;

    if flag(status, "archiving_suspended").unwrap_or(false) {
        any = true;
        warnings = warnings.push(alarm(
            "ARCHIVING IS SUSPENDED",
            "Log segments are no longer being uploaded, and the log is being discarded so a full \
             staging disk cannot stop the database. Point-in-time recovery has a hole in it from \
             now until uploads work again — a restore will stop at the last bundle that made it. \
             Fix the destination, then take a fresh snapshot.",
        ));
    }

    if value(status, "newest_snapshot").as_deref() == Some("none") {
        any = true;
        warnings = warnings.push(alarm(
            "THERE IS NOTHING TO RESTORE FROM",
            "The catalogue holds no snapshot. Archived log alone cannot rebuild a database — it \
             replays onto a base copy. Take one with BACKUP NOW.",
        ));
    }

    if number(status, "wal_flush_secs") == Some(0) {
        any = true;
        warnings = warnings.push(caution(
            "AUTOMATIC LOG ARCHIVING IS OFF",
            "wal_flush_secs is 0, so the log is uploaded only when ARCHIVE WAL is pressed. \
             Recovery reaches the last time somebody did that, not the last commit.",
        ));
    }

    if number(status, "snapshot_interval_secs") == Some(0) {
        any = true;
        warnings = warnings.push(caution(
            "AUTOMATIC SNAPSHOTS ARE OFF",
            "snapshot_interval_secs is 0. Log bundles keep accumulating against an increasingly \
             old base copy, which makes every restore slower and every pruning decision riskier.",
        ));
    }

    let staged = number(status, "staged_bytes").unwrap_or(0);
    let ceiling = number(status, "staging_max_bytes").unwrap_or(0);
    if ceiling > 0 && staged * 10 > ceiling * 8 {
        any = true;
        warnings = warnings.push(caution(
            "THE STAGING DIRECTORY IS FILLING UP",
            format!(
                "{} of {} staged and not yet uploaded. At the ceiling, archiving suspends itself \
                 and point-in-time coverage stops.",
                bytes(staged),
                bytes(ceiling)
            ),
        ));
    }

    if value(status, "last_copy_outcome").as_deref() == Some("failed") {
        any = true;
        let why = status.iter().find(|s| s.metric == "last_copy_outcome").map_or("", |s| s.detail.as_str());
        warnings = warnings.push(caution(
            "THE SECOND COPY IS NOT BEING MADE",
            format!("The last attempt failed: {why}. The backup itself is not affected."),
        ));
    }

    if !any {
        return Space::new().height(0).into();
    }
    warnings.into()
}

fn alarm(heading: &'static str, body: &'static str) -> Element<'static, Message> {
    container(
        column![
            text(heading).size(12).font(theme::MONO).color(theme::BAD),
            text(body).size(11),
        ]
        .spacing(3),
    )
    .padding(9)
    .width(Fill)
    .style(theme::error_box)
    .into()
}

fn caution(heading: &'static str, body: impl Into<String>) -> Element<'static, Message> {
    container(
        column![
            text(heading).size(11).font(theme::MONO).color(theme::WARN),
            text(body.into()).size(11).color(theme::TEXT_DIM),
        ]
        .spacing(3),
    )
    .padding(9)
    .width(Fill)
    .style(theme::tile)
    .into()
}

// ---------------------------------------------------------------------------
// Summary and actions
// ---------------------------------------------------------------------------

fn summary<'a>(status: &'a [Stat], entries: &'a [BackupEntry]) -> Element<'a, Message> {
    let tile = |label: &'static str, v: String, note: Option<String>| super::tile(label, v, note);

    let stored: u64 = entries.iter().map(|b| b.compressed_bytes).sum();
    let snapshots = entries.iter().filter(|b| b.is_snapshot()).count();

    let mut facts = row![
        labelled("NEWEST SNAPSHOT", value(status, "newest_snapshot").unwrap_or_default()),
        labelled("SOURCE", value(status, "source_directory").unwrap_or_default()),
        labelled("STAGED", bytes(number(status, "staged_bytes").unwrap_or(0))),
    ]
    .spacing(24);
    if let Some(encryption) = value(status, "encryption") {
        facts = facts.push(labelled("ENCRYPTED BEFORE UPLOAD", if encryption == "off" { "no".into() } else { encryption }));
    }
    if let Some(copy) = second_copy(status) {
        facts = facts.push(labelled("SECOND COPY", copy));
    }

    column![
        row![
            tile(
                "DESTINATION",
                format!(
                    "{}/{}",
                    value(status, "bucket").unwrap_or_default(),
                    value(status, "prefix").unwrap_or_default().trim_end_matches('/')
                ),
                value(status, "endpoint"),
            ),
            tile("SNAPSHOTS", count(snapshots as u64), value(status, "retain_snapshots").map(|r| format!("keeping {}", r))),
            tile(
                "LOG BUNDLES",
                count(number(status, "wal_bundles").unwrap_or(0)),
                Some(format!(
                    "flushed every {}s",
                    number(status, "wal_flush_secs").unwrap_or(0)
                )),
            ),
            tile("STORED", bytes(stored), Some("compressed, in the bucket".into())),
            tile(
                "RECOVERABLE TO",
                format!("LSN {}", count(number(status, "recoverable_to_lsn").unwrap_or(0))),
                Some("the furthest a restore can reach".into()),
            ),
        ]
        .spacing(10),
        facts,
    ]
    .spacing(10)
    .into()
}

/// Where the second copy is and whether it is up to date; `None` from a
/// server that does not say.
fn second_copy(status: &[Stat]) -> Option<String> {
    let destination = value(status, "copy_destination")?;
    if destination == "none" {
        return Some(destination);
    }
    Some(match flag(status, "copy_is_behind") {
        Some(true) => format!("{destination} · behind"),
        Some(false) => format!("{destination} · up to date"),
        None => destination,
    })
}

fn labelled(label: &'static str, v: String) -> Element<'static, Message> {
    column![
        text(label).size(10).font(theme::MONO).color(theme::TEXT_FAINT),
        text(if v.is_empty() { "—".to_string() } else { v })
            .size(12)
            .font(theme::MONO),
    ]
    .spacing(2)
    .into()
}

/// How many snapshots the catalogue currently holds.
fn snapshot_count(snapshot: &BackupSnapshot) -> usize {
    snapshot
        .catalogue
        .as_ref()
        .ok()
        .map(|entries| entries.iter().filter(|e| e.is_snapshot()).count())
        .unwrap_or(0)
}

fn actions<'a>(
    studio: &'a Studio,
    snapshot: &'a BackupSnapshot,
    manageable: bool,
) -> Element<'a, Message> {
    let busy = studio.backup_busy.is_some();
    let enabled = manageable && !busy;

    let retention = number(&snapshot.status, "retain_snapshots").unwrap_or(0);

    container(
        row![
            primary_button(
                "BACKUP NOW",
                enabled.then_some(Message::Backup(BackupAction::Snapshot)),
            ),
            small_button(
                "ARCHIVE WAL",
                enabled.then_some(Message::Backup(BackupAction::ArchiveWal)),
            ),
            iced::widget::button(text("PRUNE").size(11).font(theme::MONO))
                .padding([5, 10])
                .style(theme::destructive)
                .on_press_maybe(enabled.then_some(Message::Backup(BackupAction::Prune))),
            // Destructive too, but in a different way from PRUNE: it takes a
            // fresh snapshot first and only then removes what came before, so
            // the bucket ends up holding one self-contained backup rather than
            // a lengthening chain the restore has to replay.
            iced::widget::button(text("FORCE ROLLOVER").size(11).font(theme::MONO))
                .padding([5, 10])
                .style(theme::destructive)
                .on_press_maybe(enabled.then_some(Message::Backup(BackupAction::Rollover))),
            Space::new().width(Fill),
            text(match &studio.backup_busy {
                Some(what) => format!("running {}…", what),
                None => if retention == 0 {
                    "PRUNE deletes nothing: retention is 0, so every snapshot is kept. \
                     FORCE ROLLOVER takes a fresh snapshot and removes everything before it."
                        .to_string()
                } else if snapshot_count(snapshot) <= retention as usize {
                    // The state this screen is usually in, and the one that
                    // makes PRUNE look broken: it only ever removes snapshots
                    // *past* the retention count, so with fewer than that it
                    // reports success and deletes nothing — while the log
                    // bundles keep accumulating. FORCE ROLLOVER is what
                    // actually reclaims them.
                    format!(
                        "PRUNE deletes nothing yet: {} of {} retained snapshots. \
                         FORCE ROLLOVER takes a fresh snapshot and removes everything before it.",
                        snapshot_count(snapshot),
                        retention
                    )
                } else {
                    format!(
                        "BACKUP NOW copies the whole database. PRUNE permanently deletes \
                         everything past the newest {} snapshots.",
                        retention
                    )
                },
            })
            .size(10)
            .color(theme::TEXT_FAINT),
        ]
        .spacing(6)
        .align_y(Center),
    )
    .padding(8)
    .width(Fill)
    .style(theme::header)
    .into()
}

// ---------------------------------------------------------------------------
// Catalogue
// ---------------------------------------------------------------------------

fn catalogue<'a>(
    studio: &'a Studio,
    snapshot: &'a BackupSnapshot,
    entries: &'a [BackupEntry],
) -> Element<'a, Message> {
    if entries.is_empty() {
        return framed(
            "CATALOGUE",
            None,
            container(text("Nothing stored yet.").size(13).color(theme::TEXT_FAINT))
                .center_x(Fill)
                .center_y(Fill)
                .into(),
        );
    }

    let layout = super::GridLayout::new(studio, "backup");
    let sealing = snapshot.reports_sealing();
    let reusing = sealing && entries.iter().any(|e| e.reuses() > 0);
    let mut columns = vec![
        super::GridColumn::new("kind", "KIND", 80.0),
        super::GridColumn::new("id", "ID", 260.0),
        super::GridColumn::new("created", "CREATED", 176.0),
        super::GridColumn::new("lsn", "LSN RANGE", 120.0).right(),
        super::GridColumn::new("stored", "STORED", 90.0).right(),
        super::GridColumn::new("original", "ORIGINAL", 90.0).right(),
        super::GridColumn::new("ratio", "RATIO", 70.0).right(),
        super::GridColumn::new("action", "RESTORE", 104.0).unsortable(),
    ];
    columns.push(super::GridColumn::new("detail", "WHERE", 420.0));
    // Beside the date, where they are seen without scrolling.
    if sealing {
        columns.insert(3, super::GridColumn::new("sealed", "ENCRYPTED", 160.0));
    }
    if reusing {
        columns.insert(3, super::GridColumn::new("reuses", "BUILDS ON", 150.0));
    }
    let widths = super::column_widths(&layout, &columns);

    let count = entries.len();
    let mut entries: Vec<&BackupEntry> = entries.iter().collect();
    super::sort_rows(&layout, &mut entries, |entry, column| match column {
        "id" => super::SortKey::text(&entry.id),
        // By the end of the range, which is what orders two backups in time
        // when they were taken in the same second.
        "lsn" => super::SortKey::number(entry.end_lsn as f64),
        "stored" => super::SortKey::number(entry.compressed_bytes as f64),
        "original" => super::SortKey::number(entry.uncompressed_bytes as f64),
        "ratio" => super::SortKey::number(entry.ratio()),
        "detail" => super::SortKey::text(&entry.detail),
        "reuses" => super::SortKey::number(entry.reuses() as f64),
        "sealed" => super::SortKey::text(entry.sealed_under().unwrap_or_default()),
        "kind" => super::SortKey::text(&entry.kind),
        _ => super::SortKey::text(&entry.created_at),
    });

    let mut body = column![].spacing(0);
    for (index, entry) in entries.into_iter().enumerate() {
        let selected = entry.is_snapshot() && studio.restore_snapshot == entry.id;

        let action: Element<'_, Message> = if entry.is_snapshot() {
            container(small_button(
                if selected { "SELECTED" } else { "RESTORE…" },
                Some(Message::UseSnapshot(entry.id.clone())),
            ))
            .padding([2, 4])
            .into()
        } else {
            Space::new().into()
        };

        let mut cells = vec![
                super::grid_cell(
                    entry.kind.to_uppercase(),
                    false,
                    if entry.is_snapshot() { theme::RUST } else { theme::TEXT_DIM },
                ),
                super::grid_cell(entry.id.clone(), false, theme::TEXT),
                super::grid_cell(entry.created_at.clone(), false, theme::TEXT_DIM),
                super::grid_cell(
                    format!("{}–{}", entry.start_lsn, entry.end_lsn),
                    true,
                    theme::TEXT_DIM,
                ),
                super::grid_cell(bytes(entry.compressed_bytes), true, theme::TEXT),
                super::grid_cell(bytes(entry.uncompressed_bytes), true, theme::TEXT_FAINT),
                super::grid_cell(format!("{:.1}×", entry.ratio()), true, theme::TEXT_FAINT),
                action,
        ];
        cells.push(super::grid_cell(entry.detail.clone(), false, theme::TEXT_FAINT));
        if sealing {
            let key = entry.sealed_under().map_or_else(|| "no".to_string(), |key| format!("key {key}"));
            cells.insert(3, super::grid_cell(key, false, theme::TEXT_DIM));
        }
        if reusing {
            cells.insert(3, super::grid_cell(builds_on(entry), false, theme::TEXT_DIM));
        }
        let line = super::grid_row(&widths, cells);

        let styled = container(line).width(Length::Fixed(super::grid_total(&widths)));
        body = body.push(if selected {
            container(styled).style(theme::tile).into()
        } else {
            super::grid_stripe(index, styled.into())
        });
    }

    framed(
        format!("CATALOGUE · {}", count),
        None,
        super::grid_frame(
            &layout,
            &widths,
            super::grid_header(&layout, &columns, &widths),
            body.into(),
        ),
    )
}

/// Whether a snapshot stands alone, in the catalogue's words.
fn builds_on(entry: &BackupEntry) -> String {
    match (entry.is_snapshot(), entry.reuses()) {
        (false, _) => String::new(),
        (true, 0) => "nothing: full".to_string(),
        (true, 1) => "1 earlier snapshot".to_string(),
        (true, n) => format!("{n} earlier snapshots"),
    }
}

// ---------------------------------------------------------------------------
// Marks
// ---------------------------------------------------------------------------

/// The named points a restore stops at exactly. A press on one aims the
/// restore form at it, and DROP is then for that one.
fn marks_panel<'a>(studio: &'a Studio, marks: &'a [BackupMark], manageable: bool) -> Element<'a, Message> {
    use super::{GridColumn, ListRow, SortKey};
    let picked = marks.iter().find(|m| studio.restore_kind == RestoreKind::Mark && studio.restore_mark.trim() == m.name);
    // A lone server's marks have no shard and no map.
    let sharded = marks.iter().any(|m| m.shard.is_some());

    let mut columns = vec![
        GridColumn::new("name", "MARK", 190.0).flex(110.0),
        GridColumn::new("taken", "TAKEN", 176.0),
        GridColumn::new("state", "LOG", 90.0),
        GridColumn::new("restorable", "RESTORABLE", 100.0),
    ];
    if sharded {
        columns.push(GridColumn::new("shard", "SHARD", 70.0).right());
        columns.push(GridColumn::new("epoch", "MAP EPOCH", 90.0).right());
        columns.push(GridColumn::new("digest", "MAP DIGEST", 150.0));
    }
    columns.push(GridColumn::new("prepared", "PREPARED", 90.0).right());
    columns.push(GridColumn::new("points", "UP TO COMMIT", 220.0).flex(120.0));

    let word = |v: &str, colour| (v.to_string(), colour, SortKey::text(v));
    let number = |v: Option<u64>| {
        (v.map_or_else(String::new, |n| n.to_string()), theme::TEXT_DIM, v.map_or(SortKey::Empty, |n| SortKey::number(n as f64)))
    };
    let rows: Vec<ListRow> = marks
        .iter()
        .map(|m| {
            let mut cells = vec![
                word(&m.name, theme::TEXT),
                word(&m.taken_at, theme::TEXT_DIM),
                if m.archived { word("archived", theme::OK) } else { word("pending", theme::WARN) },
                if m.restorable { word("yes", theme::OK) } else { word("no", theme::WARN) },
            ];
            if sharded {
                cells.push(number(m.shard));
                cells.push(number(m.map_epoch));
                cells.push(word(m.map_digest.as_deref().unwrap_or_default(), theme::TEXT_DIM));
            }
            cells.push(number(Some(m.prepared)));
            cells.push(word(&m.points, theme::TEXT_FAINT));
            ListRow { cells, press: Some(Message::UseMark(m.name.clone())), active: picked == Some(m) }
        })
        .collect();

    let ready = manageable && dialect::take_mark_sql(&studio.mark_name).is_ok();
    let form = row![
        container(
            iced::widget::text_input("a name for this point", &studio.mark_name)
                .on_input(Message::MarkName)
                .padding([5, 8])
                .size(12)
                .font(theme::MONO)
                .style(theme::input),
        )
        .max_width(200.0)
        .width(Fill),
        small_button("TAKE MARK…", ready.then_some(Message::TakeMark)),
        iced::widget::button(text("DROP…").size(11).font(theme::MONO))
            .padding([5, 10])
            .style(theme::destructive)
            .on_press_maybe(picked.filter(|_| manageable).map(|m| Message::DropMark(m.name.clone()))),
    ]
    .spacing(6)
    .align_y(Center);
    let hint = text(if marks.is_empty() {
            "A mark is a point a restore stops at exactly, in every database at once. On a cluster of several shards, \
             `rdb-shard backup --mark` takes one on all of them."
        } else {
            "Press a mark to restore to it, or to drop it. What it needs stays in the bucket until it is dropped."
        })
        .size(10)
        .color(theme::TEXT_FAINT);

    let mut body = column![form, hint].spacing(6);
    if !rows.is_empty() {
        // Five are seen at once; more scroll.
        let height = 26.0 + rows.len().min(5) as f32 * super::ROW_HEIGHT + super::BAR;
        body = body.push(container(super::list_grid(studio, "marks", columns, rows, "")).height(Length::Fixed(height)));
    }
    container(column![section_label(format!("MARKS · {}", marks.len())), body].spacing(4))
        .padding(8)
        .width(Fill)
        .style(theme::panel)
        .into()
}

// ---------------------------------------------------------------------------
// Restore
// ---------------------------------------------------------------------------

fn restore_panel<'a>(
    studio: &'a Studio,
    snapshot: &'a BackupSnapshot,
    manageable: bool,
) -> Element<'a, Message> {
    let target = studio.restore_target();
    let flush = number(&snapshot.status, "wal_flush_secs").unwrap_or(0);

    let mut form = column![
        super::field("Destination directory", &studio.restore_dir, Message::RestoreDir),
        text("A new, empty directory. This is where the rebuilt database is written.")
            .size(10)
            .color(theme::TEXT_FAINT),
        column![
            text("Recover to").size(11).font(theme::MONO).color(theme::TEXT_DIM),
            pick_list(
                RestoreKind::offered(snapshot.marks.is_some()),
                Some(studio.restore_kind),
                Message::RestoreKindChanged,
            )
            .padding([6, 8])
            .text_size(13)
            .width(Fill),
        ]
        .spacing(4),
    ]
    .spacing(8);

    form = match studio.restore_kind {
        RestoreKind::Latest => form.push(
            text("Everything archived is replayed. Nothing is left out.")
                .size(11)
                .color(theme::OK),
        ),
        RestoreKind::Snapshot => form.push(column![
            super::field("Snapshot id", &studio.restore_snapshot, Message::RestoreSnapshot),
            text("Pick one from the catalogue, or paste an id. The copy is that snapshot exactly, \
                  with no log replayed past it.")
                .size(10)
                .color(theme::TEXT_FAINT),
        ]
        .spacing(4)),
        RestoreKind::Lsn => form.push(column![
            super::field("Commit sequence (LSN)", &studio.restore_lsn, Message::RestoreLsn),
            text("Exact: the cut lands on a commit marker, so a transaction is wholly in or \
                  wholly out.")
                .size(10)
                .color(theme::TEXT_FAINT),
        ]
        .spacing(4)),
        RestoreKind::Time => form.push(column![
            super::field("Instant", &studio.restore_time, Message::RestoreTime),
            text(format!(
                "RFC 3339, as in 2026-08-20T10:00:00Z. A server whose log carries commit times \
                 (the default since exact point-in-time recovery) stops at the last commit at or \
                 before that instant. An older one cuts at the end of the last bundle archived \
                 by then, so up to one flush interval — currently {}s — of commits can be missing.",
                flush
            ))
            .size(10)
            .color(theme::TEXT_FAINT),
        ]
        .spacing(4)),
        RestoreKind::Mark => form.push(column![
            super::field("Mark", &studio.restore_mark, Message::RestoreMark),
            mark_note(snapshot, studio.restore_mark.trim()),
        ]
        .spacing(4)),
    };

    // The warning that is always true of a restore, and the one that is only
    // true of a target that names a point in the past.
    form = form.push(
        container(
            column![
                text("BEFORE YOU RUN THIS").size(11).font(theme::MONO).color(theme::WARN),
                text(
                    "The destination is written into. Anything already in that directory can be \
                     overwritten, and there is no undo."
                )
                .size(11),
                text(
                    "The running database is not touched. This makes a copy — for verifying a \
                     backup, cloning, or recovering onto a fresh host."
                )
                .size(11)
                .color(theme::TEXT_DIM),
            ]
            .spacing(4),
        )
        .padding(8)
        .width(Fill)
        .style(theme::tile),
    );

    if target.discards_later_commits() {
        form = form.push(
            container(
                column![
                    text("THIS DISCARDS COMMITS").size(11).font(theme::MONO).color(theme::BAD),
                    text(format!(
                        "You asked for {}. Every commit after that point is deliberately left out \
                         of the copy. The report will say how many.",
                        target.label()
                    ))
                    .size(11),
                ]
                .spacing(3),
            )
            .padding(8)
            .width(Fill)
            .style(theme::error_box),
        );
    }

    form = form.push(
        row![
            primary_button(
                if studio.restore_running { "RESTORING…" } else { "RESTORE" },
                (manageable && !studio.restore_running).then_some(Message::RunRestore),
            ),
            small_button(
                if studio.verify_running { "VERIFYING…" } else { "VERIFY BACKUP" },
                (manageable
                    && studio.flavor() == Flavor::Rasterized
                    && !studio.verify_running
                    && !studio.restore_running)
                    .then_some(Message::RunVerifyBackup),
            ),
            Space::new().width(Fill),
        ]
        .spacing(6),
    );
    form = form.push(
        text(
            "VERIFY BACKUP restores the same target into a scratch directory beside the data \
             directory, reads every value of every table back, checks the indexes and row \
             checksums, and removes the copy. It needs the snapshot's size free on disk; the \
             destination above is not used.",
        )
        .size(10)
        .color(theme::TEXT_FAINT),
    );
    if let Some(report) = &studio.verify_report {
        form = form.push(verify_panel(report));
    }

    form = form.push(rule::horizontal(1).style(theme::hairline));
    form = form.push(in_place(&snapshot.status, &target));

    if let Some(why) = &studio.restore_error {
        form = form.push(rule::horizontal(1).style(theme::hairline));
        form = form.push(text("LAST RESTORE FAILED").size(10).font(theme::MONO).color(theme::BAD));
        form = form.push(
            container(text(why).size(11).font(theme::MONO)).padding(8).width(Fill).style(theme::error_box),
        );
    }
    if let Some(report) = &studio.restore_report {
        form = form.push(rule::horizontal(1).style(theme::hairline));
        form = form.push(report_panel(report));
    }

    framed(
        "RESTORE",
        None,
        scrollable(form).spacing(8).height(Fill).style(theme::scroller).into(),
    )
}

/// What the restore form says of the mark typed or picked.
fn mark_note<'a>(snapshot: &'a BackupSnapshot, name: &str) -> Element<'a, Message> {
    let (said, colour) = match snapshot.mark(name) {
        _ if name.is_empty() => {
            ("Press a mark in the list, or type its name. Every database stops exactly there.".to_string(), theme::TEXT_FAINT)
        }
        None => (format!("No mark \"{name}\" is in the catalogue."), theme::WARN),
        Some(m) if !m.archived => {
            ("Its log is not archived yet: ARCHIVE WAL uploads it, and the mark can then be restored.".to_string(), theme::WARN)
        }
        Some(m) if !m.restorable => ("No snapshot from before this mark is left to restore from.".to_string(), theme::WARN),
        Some(m) => match m.shard {
            Some(shard) => (
                format!(
                    "Shard {shard}'s part of a cluster's mark. For the whole cluster, `rdb-shard restore --mark` checks \
                     every shard's archive and prints the steps."
                ),
                theme::TEXT_DIM,
            ),
            None => (format!("Taken at {}. Every database stops exactly there.", m.taken_at), theme::TEXT_FAINT),
        },
    };
    text(said).size(10).color(colour).into()
}

/// What the last `VERIFY BACKUP` found, one line per table.
fn verify_panel(report: &VerifyBackupReport) -> Element<'_, Message> {
    let mut lines = column![
        text("LAST VERIFY").size(10).font(theme::MONO).color(theme::TEXT_DIM),
        text(&report.statement).size(10).font(theme::MONO).color(theme::TEXT_FAINT),
    ]
    .spacing(2);
    if let Some(failure) = &report.failure {
        return lines
            .push(
                container(text(format!("The backup did not verify: {}", failure)).size(11))
                    .padding(7)
                    .width(Fill)
                    .style(theme::error_box),
            )
            .into();
    }
    if !report.snapshot_id.is_empty() {
        lines = lines.push(pair("snapshot", report.snapshot_id.clone()));
    }
    for table in &report.tables {
        let verdict = format!(
            "{} rows · indexes {} · checksums {} — {}",
            table.rows_decoded, table.indexes, table.checksums, table.result
        );
        lines = lines.push(
            row![
                text(&table.table).size(11).font(theme::MONO).width(Length::FillPortion(2)),
                text(verdict)
                    .size(11)
                    .color(if table.ok() { theme::TEXT_DIM } else { theme::BAD })
                    .width(Length::FillPortion(5)),
            ]
            .spacing(8),
        );
    }
    let bad = report.tables.iter().filter(|t| !t.ok()).count();
    let (summary, style): (String, fn(&iced::Theme) -> container::Style) = if bad == 0 {
        (format!("{} tables restored and read back clean.", report.tables.len()), theme::ok_box)
    } else {
        (format!("{} of {} tables failed.", bad, report.tables.len()), theme::error_box)
    };
    lines
        .push(container(text(summary).size(11)).padding(7).width(Fill).style(style))
        .into()
}

/// The command that replaces the live database, which no statement can do.
fn in_place<'a>(status: &'a [Stat], target: &RestoreTarget) -> Element<'a, Message> {
    let command = dialect::in_place_restore_command(status, target);
    column![
        text("REPLACING THE LIVE DATABASE")
            .size(10)
            .font(theme::MONO)
            .color(theme::TEXT_DIM),
        text(
            "No statement can do it: swapping files under open tables leaves every reader looking \
             at storage that no longer describes what it thinks it does. Stop the server and start \
             it like this — it restores before opening anything, and --restore-replace renames the \
             existing directory aside rather than deleting it."
        )
        .size(10)
        .color(theme::TEXT_FAINT),
        command_box(command),
    ]
    .spacing(5)
    .into()
}

fn report_panel(report: &RestoreReport) -> Element<'_, Message> {
    let lost = report.records_discarded > 0;

    let mut lines = column![
        text("LAST RESTORE").size(10).font(theme::MONO).color(theme::TEXT_DIM),
        pair("into", report.target_dir.clone()),
        pair("from snapshot", report.snapshot_id.clone()),
        pair("recovered to", report.recovered_to_lsn.clone()),
        pair("files", count(report.files_restored)),
        pair("bytes", bytes(report.bytes_restored)),
        pair("log bundles replayed", count(report.segments_replayed)),
        pair("records applied", count(report.records_applied)),
    ]
    .spacing(2);

    if lost {
        lines = lines.push(
            container(
                text(format!(
                    "{} records were discarded — they were past the recovery target, so the \
                     restored copy does not contain them.",
                    count(report.records_discarded)
                ))
                .size(11),
            )
            .padding(7)
            .width(Fill)
            .style(theme::error_box),
        );
    } else {
        lines = lines.push(
            container(text("Nothing was discarded.").size(11))
                .padding(7)
                .width(Fill)
                .style(theme::ok_box),
        );
    }

    let command = format!("rasterizeddb_server --location {}", shell_word(&report.target_dir));
    lines
        .push(Space::new().height(4))
        .push(text("To look at the copy, start a server on it, with a port of its own:").size(11).color(theme::TEXT_DIM))
        .push(command_box(command))
        .into()
}

/// A path as one word of a shell command.
fn shell_word(path: &str) -> String {
    if !path.is_empty() && path.chars().all(|c| c.is_ascii_alphanumeric() || "/._-+:@".contains(c)) {
        path.to_string()
    } else {
        format!("'{}'", path.replace('\'', "'\\''"))
    }
}

/// A command to run elsewhere, and what copies it.
fn command_box<'a>(command: String) -> Element<'a, Message> {
    container(
        row![
            text(command.clone()).size(10).font(theme::MONO).color(theme::TEXT).width(Fill),
            small_button("COPY", Some(Message::CopyText(command, "command copied"))),
        ]
        .spacing(8)
        .align_y(iced::Center),
    )
    .padding(8)
    .width(Fill)
    .style(theme::tile)
    .into()
}

fn pair(label: &'static str, v: String) -> Element<'static, Message> {
    row![
        text(label)
            .size(10)
            .font(theme::MONO)
            .color(theme::TEXT_FAINT)
            .width(Length::Fixed(150.0)),
        text(v).size(10).font(theme::MONO).width(Fill),
    ]
    .spacing(6)
    .into()
}

// ---------------------------------------------------------------------------
// Reading the status result
// ---------------------------------------------------------------------------

fn value(status: &[Stat], metric: &str) -> Option<String> {
    status
        .iter()
        .find(|s| s.metric == metric)
        .map(|s| s.value.clone())
}

fn flag(status: &[Stat], metric: &str) -> Option<bool> {
    value(status, metric).map(|v| matches!(v.trim(), "true" | "t" | "on" | "1" | "yes"))
}

fn number(status: &[Stat], metric: &str) -> Option<u64> {
    value(status, metric)?.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(metric: &str, v: &str) -> Stat {
        Stat { metric: metric.into(), value: v.into(), detail: String::new() }
    }

    /// The three states the page has to tell apart. An absent `configured`
    /// must not read as configured, or a server with no destination shows an
    /// empty catalogue and buttons that fail.
    #[test]
    fn the_status_flags_are_read_conservatively() {
        assert_eq!(flag(&[], "configured"), None);
        assert_eq!(flag(&[stat("configured", "false")], "configured"), Some(false));
        assert_eq!(flag(&[stat("configured", "true")], "configured"), Some(true));
        assert_eq!(flag(&[stat("configured", "t")], "configured"), Some(true));
    }

    /// Nothing is said of a second copy by a server that has no such row.
    #[test]
    fn the_second_copy_is_named_with_its_state() {
        assert_eq!(second_copy(&[]), None);
        assert_eq!(second_copy(&[stat("copy_destination", "none")]).as_deref(), Some("none"));
        let copy = |behind| [stat("copy_destination", "s3://b/p"), stat("copy_is_behind", behind)];
        assert_eq!(second_copy(&copy("true")).as_deref(), Some("s3://b/p · behind"));
        assert_eq!(second_copy(&copy("false")).as_deref(), Some("s3://b/p · up to date"));
    }

    #[test]
    fn a_missing_number_is_absent_rather_than_zero() {
        assert_eq!(number(&[], "wal_flush_secs"), None);
        assert_eq!(number(&[stat("wal_flush_secs", "300")], "wal_flush_secs"), Some(300));
        assert_eq!(number(&[stat("wal_flush_secs", "n/a")], "wal_flush_secs"), None);
    }
}

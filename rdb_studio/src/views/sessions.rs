//! Who is connected, what each is doing, and who waits for whom.

use iced::widget::{Space, column, container, row, text, text_input};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, Studio};
use crate::model::{Flavor, count};
use crate::monitor::{Client, Msg};
use crate::theme;

use super::{GridColumn, ListRow, SortKey, count_of, framed, list_grid, placeholder, small_button, text_of, toggle};

fn time_of(ms: Option<f64>, warn: bool) -> (String, iced::Color, SortKey) {
    match ms {
        None => (String::new(), theme::TEXT_FAINT, SortKey::Empty),
        Some(ms) => (span(ms), if warn { theme::WARN } else { theme::TEXT_DIM }, SortKey::number(ms)),
    }
}

/// Milliseconds up to a minute as the activity page writes them, longer ones
/// in the units people keep.
pub fn span(ms: f64) -> String {
    let seconds = ms / 1000.0;
    if seconds < 60.0 {
        crate::model::timed(ms)
    } else if seconds < 3600.0 {
        format!("{} min", (seconds / 60.0) as u64)
    } else if seconds < 86_400.0 {
        format!("{} h {} min", (seconds / 3600.0) as u64, (seconds % 3600.0 / 60.0) as u64)
    } else {
        format!("{} days", (seconds / 86_400.0) as u64)
    }
}

/// A login without a name, which the server lets in as nobody.
pub const NO_ROLE: &str = "(no role)";

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let send = Message::Monitor;
    let page = &studio.monitor;
    let Some(snapshot) = &page.snapshot else {
        return placeholder("Sessions", "Reading who is connected…");
    };
    let needle = page.filter.trim().to_lowercase();
    let matches = |c: &&Client| {
        (!page.busy_only || c.statement_ms.is_some() || c.transaction_ms.is_some())
            && (needle.is_empty()
                || [&c.pid, &c.role, &c.database, &c.application, &c.client, &c.statement]
                    .iter()
                    .any(|v| v.to_lowercase().contains(&needle)))
    };
    let shown: Vec<&Client> = snapshot.sessions.iter().filter(matches).collect();
    let waiting = snapshot.locks.iter().filter(|l| !l.granted).count();
    let stale = snapshot.sessions.iter().filter(|c| c.stale()).count();

    let bar = row![
        text_input("filter by role, client or statement", &page.filter)
            .on_input(move |v| send(Msg::Filter(v)))
            .padding([5, 8])
            .size(12)
            .font(theme::MONO)
            .style(theme::input)
            .width(Length::Fixed(320.0)),
        toggle("working only", page.busy_only, move |v| send(Msg::BusyOnly(v))),
        toggle("read again every 3 s", page.follow, move |v| send(Msg::Follow(v))),
        Space::new().width(Fill),
        text(format!("{} of {}", shown.len(), snapshot.sessions.len())).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        text(if stale > 0 { format!("{stale} idle in a transaction") } else { String::new() })
            .size(11)
            .font(theme::MONO)
            .color(theme::WARN),
        text(if waiting > 0 { format!("{waiting} waiting for a lock") } else { String::new() })
            .size(11)
            .font(theme::MONO)
            .color(theme::BAD),
        small_button("REFRESH   F5", Some(send(Msg::Reload))),
    ]
    .spacing(12)
    .align_y(Center);

    let mut columns = vec![
        GridColumn::new("pid", "PID", 64.0),
        GridColumn::new("role", "ROLE", 120.0).flex(80.0),
        GridColumn::new("database", "DATABASE", 120.0).flex(80.0),
        GridColumn::new("client", "CLIENT", 150.0).flex(110.0),
        GridColumn::new("application", "APPLICATION", 150.0).flex(90.0),
        GridColumn::new("protocol", "PROTOCOL", 70.0),
        GridColumn::new("state", "STATE", 150.0).flex(80.0),
        GridColumn::new("statement_ms", "STATEMENT", 90.0).right(),
        GridColumn::new("transaction_ms", "TRANSACTION", 100.0).right(),
        GridColumn::new("connected_ms", "CONNECTED", 86.0).right(),
        GridColumn::new("statement", "RUNNING, OR RAN LAST", 460.0).flex(150.0),
    ];
    if studio.flavor() == Flavor::Postgres {
        columns.insert(10, GridColumn::new("waiting", "WAITS FOR", 160.0).flex(90.0));
    }
    let picked = page.picked.as_deref();
    let rows = shown
        .iter()
        .map(|c| {
            let mut cells = vec![
                count_text(&c.pid),
                if c.role.is_empty() { (NO_ROLE.to_string(), if c.database.is_empty() { theme::TEXT_FAINT } else { theme::WARN }, SortKey::text("")) } else { text_of(c.role.clone()) },
                text_of(c.database.clone()),
                text_of(c.client.clone()),
                text_of(if c.own { "this console".to_string() } else { c.application.clone() }),
                text_of(c.protocol.clone()),
                (
                    c.state.clone(),
                    if c.stale() {
                        theme::WARN
                    } else if c.statement_ms.is_some() {
                        theme::OK
                    } else {
                        theme::TEXT_DIM
                    },
                    SortKey::text(&c.state),
                ),
                time_of(c.statement_ms, c.statement_ms.is_some_and(|ms| ms >= 1000.0)),
                time_of(c.transaction_ms, c.stale()),
                time_of(c.connected_ms, false),
                text_of(c.statement.clone()),
            ];
            if studio.flavor() == Flavor::Postgres {
                cells.insert(10, text_of(c.waiting.clone()));
            }
            ListRow { cells, press: Some(send(Msg::Pick(c.pid.clone()))), active: picked == Some(c.pid.as_str()) }
        })
        .collect();
    let sessions: Element<'_, Message> = match &snapshot.sessions_error {
        Some(why) => container(text(why.clone()).size(12).font(theme::MONO)).padding(10).width(Fill).style(theme::error_box).into(),
        None => list_grid(studio, "sessions", columns, rows, "nobody matches"),
    };

    let mut top = column![bar, container(sessions).height(Fill)].spacing(8);
    if let Some(client) = snapshot.sessions.iter().find(|c| picked == Some(c.pid.as_str())) {
        let role = if client.role.is_empty() { NO_ROLE } else { &client.role };
        let who = format!("{role} from {}", client.client);
        // Ending one's own would only break the console.
        let stop = snapshot.can_stop && !client.own;
        top = top.push(
            container(
                column![
                    row![
                        text(format!("{} · {who}", client.pid)).size(12).font(theme::MONO).color(theme::TEXT),
                        Space::new().width(Fill),
                        text(if client.own {
                            "this console's own connection"
                        } else if stop {
                            ""
                        } else {
                            "this server cannot stop another session's statement"
                        })
                            .size(10)
                            .color(theme::TEXT_FAINT),
                        small_button(
                            "CANCEL STATEMENT",
                            (stop && client.statement_ms.is_some()).then(|| send(Msg::Cancel(client.pid.clone()))),
                        ),
                        small_button("END SESSION", stop.then(|| send(Msg::Terminate(client.pid.clone(), who.clone())))),
                        small_button("COPY STATEMENT", Some(send(Msg::Copy(client.statement.clone())))),
                    ]
                    .spacing(6)
                    .align_y(Center),
                    iced::widget::scrollable(
                        text(client.statement.clone()).size(12).font(theme::MONO).color(theme::TEXT_DIM).width(Fill)
                    )
                    .style(theme::scroller),
                ]
                .spacing(6),
            )
            .max_height(150.0)
            .padding(8)
            .width(Fill)
            .style(theme::tile),
        );
    }

    // As tall as what it says, up to a point: the sessions have the rest.
    let lock_height = match (&snapshot.locks_error, snapshot.locks.len()) {
        (Some(_), _) => 130.0,
        (None, 0) => 84.0,
        (None, rows) => (54.0 + 25.0 + super::BAR + super::ROW_HEIGHT * rows as f32).min(280.0),
    };
    let lock_rows = snapshot
        .locks
        .iter()
        .map(|l| {
            let state = if l.granted { ("held".to_string(), theme::OK) } else { ("waits".to_string(), theme::BAD) };
            ListRow {
                cells: vec![
                    count_text(&l.pid),
                    (state.0.clone(), state.1, SortKey::text(&state.0)),
                    text_of(l.kind.clone()),
                    text_of(l.target.clone()),
                    text_of(l.mode.clone()),
                    (l.blocked_by.join(", "), theme::BAD, SortKey::text(l.blocked_by.join(","))),
                ],
                press: Some(send(Msg::Pick(l.pid.clone()))),
                active: picked == Some(l.pid.as_str()),
            }
        })
        .collect();
    let locks: Element<'_, Message> = match &snapshot.locks_error {
        None if snapshot.locks_absent => super::faint("This server does not list its locks (pg_locks); a newer one does."),
        Some(why) => container(text(why.clone()).size(12).font(theme::MONO)).padding(10).width(Fill).style(theme::error_box).into(),
        None => list_grid(
            studio,
            "locks",
            vec![
                GridColumn::new("pid", "PID", 84.0),
                GridColumn::new("state", "STATE", 80.0),
                GridColumn::new("kind", "KIND", 130.0),
                GridColumn::new("target", "LOCKED", 280.0),
                GridColumn::new("mode", "MODE", 210.0),
                GridColumn::new("blocked_by", "WAITS FOR SESSION", 180.0),
            ],
            lock_rows,
            "no lock is held",
        ),
    };
    let rasterized = studio.flavor() == Flavor::Rasterized;
    let listed = !snapshot.locks_absent && snapshot.locks_error.is_none();
    let note = if rasterized && listed {
        "Only advisory locks are listed. A statement that waits for a row or a table does not appear here."
    } else {
        ""
    };
    // No number where the server gave none.
    let title = match (listed, rasterized) {
        (false, _) => "LOCKS".to_string(),
        (true, true) => format!("ADVISORY LOCKS · {}", count(snapshot.locks.len() as u64)),
        (true, false) => format!("LOCKS · {}", count(snapshot.locks.len() as u64)),
    };
    column![
        container(framed("SESSIONS", None, top.into())).height(Fill),
        container(framed(
            title,
            Some(text(note).size(10).color(theme::TEXT_FAINT).into()),
            locks
        ))
        .height(Length::Fixed(lock_height)),
    ]
    .spacing(10)
    .into()
}

/// A number written as the server wrote it, sorted as a number.
fn count_text(value: &str) -> (String, iced::Color, SortKey) {
    let (_, colour, _) = count_of(1);
    (value.to_string(), colour, SortKey::cell(Some(value)))
}

#[cfg(test)]
mod tests {
    use super::span;

    #[test]
    fn a_long_time_is_said_in_long_units() {
        assert_eq!(span(12.0), "12.00 ms");
        assert_eq!(span(12_400.0), "12.4 s");
        assert_eq!(span(90_000.0), "1 min");
        assert_eq!(span(3_900_000.0), "1 h 5 min");
        assert_eq!(span(200_000_000.0), "2 days");
    }
}

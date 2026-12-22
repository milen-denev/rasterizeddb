//! The SQL editor, its tabs and tools, and what came back.
//!
//! What surrounds the text (tabs, snippets, the kept history, the plan, one
//! cell in full) is [`crate::workbench`]'s; this draws it.
//!
//! Several statements can be sent at once and each reports separately. That is
//! not a convenience: a migration whose fourth statement failed needs to say
//! *which*, and a console that collapsed the run into one success or one
//! failure would lose exactly the information being looked for.
//!
//! # About the timings
//!
//! Every figure here is a **round trip** — sent to answered — and is labelled
//! as one. It includes the network and the driver, so it is not the server's
//! execution time and is never presented as one. Over a loopback connection
//! the difference is microseconds; over a link to another continent it is most
//! of the number, and a console that called that "execution time" would have
//! people optimising the wrong thing.
//!
//! Several statements sent together are one exchange, so they get one figure
//! between them rather than a fabricated split.
//!
//! # The editor
//!
//! SQL is coloured as it is typed ([`crate::sqlhl`]) and checked as it is typed
//! ([`crate::sqllint`]); what the checker finds is marked in the text and
//! listed under it, and clicking a finding puts the cursor on it. Findings
//! never stop anything from running: the server is the authority on what is
//! valid, and a warning about a missing `WHERE` is a question, not a veto.
//!
//! The keys, beyond plain typing:
//!
//! | Keys | Does |
//! |---|---|
//! | Ctrl+Enter | runs everything |
//! | Ctrl+Shift+Enter | runs the statement the cursor is in |
//! | Enter | a new line at the same indentation, one deeper after `(` |
//! | Tab / Shift+Tab | the marked suggestion, else indent / unindent — the selected lines, if any |
//! | Ctrl+E / Ctrl+Shift+E | EXPLAIN / EXPLAIN ANALYZE the statement the cursor is in |
//! | Ctrl+T / Ctrl+W | a new tab / closes this one |
//! | Ctrl+/ | comments the lines out, or back in |
//! | Ctrl+Space | completes the table, column or keyword being typed |
//! | Ctrl+Shift+F | formats |
//! | Ctrl+S | saves to a `.sql` file |

use std::collections::HashSet;
use std::sync::Arc;

use iced::widget::text_editor::{Action, Binding, Edit};
use iced::widget::{
    Space, button, column, container, pick_list, row, rule, scrollable, text, text_editor,
};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, RowLimit, Studio, Template};
use crate::export::Format;
use crate::model::{Flavor, Grid, Outcome, age, duration};
use crate::sqlhl;
use crate::sqllint::{self, Diagnostic, Severity};
use crate::theme;
use crate::workbench::{Msg, Side};

use super::{framed, plain_cell, result_grid, small_button};

/// The editor's widget id, so a click on a finding can hand it the focus.
pub fn editor_id() -> iced::widget::Id {
    iced::widget::Id::new("sql-editor")
}

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let (settings, diagnostics) = analyse(studio);
    let suggesting = !studio.completions.is_empty();

    let editor = text_editor(&studio.editor)
        .id(editor_id())
        .placeholder("-- SQL here. Ctrl+Enter runs it all; Ctrl+Shift+Enter, the statement under the cursor.")
        .on_action(Message::EditorAction)
        .font(theme::MONO)
        .size(13)
        .padding(10)
        .height(Fill)
        .style(theme::editor)
        .highlight_with::<sqlhl::Sql>(settings, sqlhl::format)
        .key_binding(move |press| key_binding(press, suggesting));

    let mut panel = column![
        doc_tabs(studio),
        toolbar(studio),
        container(editor).width(Fill).height(Length::FillPortion(if studio.editor_tall { 3 } else { 2 })),
        // One line of one height, whichever it is, so the page does not jump
        // as suggestions come and go.
        container(if suggesting { completion_list(studio) } else { footer(studio, &diagnostics) })
            .height(Length::Fixed(26.0))
            .center_y(Length::Fixed(26.0)),
    ]
    .spacing(6);
    if !diagnostics.is_empty() {
        panel = panel.push(problems(&diagnostics));
    }
    let panel = panel
        .push(rule::horizontal(1).style(theme::hairline))
        .push(container(results(studio)).height(Length::FillPortion(if studio.editor_tall { 1 } else { 3 })));

    let mut page = row![container(panel).padding(10).width(Fill).height(Fill).style(theme::panel)].spacing(10);
    if let Some(cell) = &studio.workbench.cell {
        page = page.push(super::cell::view(cell, None));
    } else {
        match studio.side_shown() {
            Side::History => page = page.push(history(studio)),
            Side::Snippets => page = page.push(snippets(studio)),
            Side::Hidden => {}
        }
    }
    page.into()
}

/// The open tabs, each with what closes it.
fn doc_tabs(studio: &Studio) -> Element<'_, Message> {
    let work = &studio.workbench;
    let mut bar = row![].spacing(2).align_y(Center);
    for (index, doc) in work.docs.iter().enumerate() {
        let active = index == work.active;
        let running = studio.query_cancel.is_some() && work.sent.as_ref().is_some_and(|s| s.doc == doc.id);
        let name = if running { format!("{} (running)", doc.name) } else { doc.name.clone() };
        bar = bar.push(
            row![
                button(text(super::elide(&name, 32).into_owned()).size(11).font(theme::MONO))
                    .padding([4, 10])
                    .style(theme::tree_item(active))
                    .on_press_maybe((!active).then_some(send(Msg::Switch(index)))),
                button(text("×").size(11).font(theme::MONO))
                    .padding([4, 7])
                    .style(theme::tree_item(active))
                    .on_press(send(Msg::Close(index))),
            ]
            .align_y(Center),
        );
    }
    bar = bar.push(button(text("+").size(12).font(theme::MONO)).padding([3, 9]).style(theme::secondary).on_press(send(Msg::New)));
    let side = |label: &'static str, side: Side| {
        super::chip(label, (studio.side_shown() == side).then_some(0), Some(send(Msg::Side(side))))
    };
    row![
        scrollable(bar)
            .direction(scrollable::Direction::Horizontal(scrollable::Scrollbar::new().width(3).scroller_width(3)))
            .style(theme::scroller)
            .width(Fill),
        side("HISTORY", Side::History),
        side("SNIPPETS", Side::Snippets),
    ]
    .spacing(6)
    .align_y(Center)
    .into()
}

// ---------------------------------------------------------------------------
// Editing
// ---------------------------------------------------------------------------

/// The highlighter's settings and the linter's findings, from one pass over
/// the buffer and what the console knows about the database.
fn analyse(studio: &Studio) -> (sqlhl::Settings, Vec<Diagnostic>) {
    let text = studio.editor.text();
    let tables: HashSet<String> = studio.tables.iter().map(|t| t.name.to_lowercase()).collect();
    let columns: HashSet<String> = studio.columns.iter().map(|c| c.name.to_lowercase()).collect();
    let names: HashSet<String> = tables.union(&columns).cloned().collect();

    // Only RasterizedDB's table list is the whole truth: PostgreSQL's leaves
    // out views, and every one of them would be called unknown.
    let authoritative = studio.flavor() == Flavor::Rasterized && !tables.is_empty();
    let diagnostics = sqllint::lint(
        &text,
        sqllint::Context { tables: authoritative.then_some(&tables), names: Some(&names) },
    );

    let settings = sqlhl::Settings {
        tables: Arc::new(tables),
        columns: Arc::new(columns),
        marks: Arc::new(sqlhl::Settings::marks_from(&diagnostics)),
    };
    (settings, diagnostics)
}

fn send(msg: Msg) -> Message {
    Message::Workbench(msg)
}

fn key_binding(press: text_editor::KeyPress, suggesting: bool) -> Option<Binding<Message>> {
    use iced::keyboard::Key;
    use iced::keyboard::key::Named;

    let command = press.modifiers.command() || press.modifiers.control();
    let shift = press.modifiers.shift();

    // Running works wherever the focus is on this screen. A bare Enter has to
    // stay a newline: this is an editor for statements that span lines, and a
    // console that ran on Enter would fire half a statement every time.
    if let Key::Named(Named::Space) = press.key.as_ref()
        && command
        && matches!(press.status, text_editor::Status::Focused { .. })
    {
        return Some(Binding::Custom(Message::Complete));
    }
    if let Key::Named(Named::Enter) = press.key.as_ref() {
        if command && shift {
            return Some(Binding::Custom(Message::RunStatement));
        }
        if command {
            return Some(Binding::Custom(Message::RunQuery));
        }
    }

    // Everything else edits, and only the editor that has the focus: a Tab
    // pressed in the sidebar's filter must not indent the SQL.
    if !matches!(press.status, text_editor::Status::Focused { .. }) {
        return Binding::from_key_press(press);
    }

    let letter = press.key.to_latin(press.physical_key);
    let edit = |edit| Some(Binding::Custom(Message::EditorAction(Action::Edit(edit))));
    match press.key.as_ref() {
        Key::Named(Named::Enter) if !press.modifiers.alt() => {
            Some(Binding::Custom(Message::EditorNewline))
        }
        Key::Named(Named::Tab) if shift => edit(Edit::Unindent),
        // Taken and nothing done here: the window's listener sees it and
        // closes the list, and the editor keeps the focus.
        Key::Named(Named::Escape) if suggesting => Some(Binding::Sequence(Vec::new())),
        Key::Named(Named::ArrowDown) if suggesting && !command && !shift => {
            Some(Binding::Custom(send(Msg::MoveSuggestion(1))))
        }
        Key::Named(Named::ArrowUp) if suggesting && !command && !shift => {
            Some(Binding::Custom(send(Msg::MoveSuggestion(-1))))
        }
        Key::Named(Named::Tab) if !command => Some(Binding::Custom(send(Msg::Accept))),
        Key::Character("/") if command => Some(Binding::Custom(Message::ToggleComment)),
        _ if command && shift && letter == Some('f') => Some(Binding::Custom(Message::FormatSql)),
        _ if command && !shift && letter == Some('s') => {
            Some(Binding::Custom(Message::SaveSqlFile))
        }
        _ if command && letter == Some('e') => Some(Binding::Custom(send(Msg::Explain(shift)))),
        _ if command && !shift && letter == Some('z') => Some(Binding::Custom(send(Msg::Undo))),
        _ if command && ((shift && letter == Some('z')) || (!shift && letter == Some('y'))) => {
            Some(Binding::Custom(send(Msg::Redo)))
        }
        _ if command && !shift && letter == Some('w') => Some(Binding::Custom(send(Msg::CloseThis))),
        // The window's own keys; bare arrows and Esc stay the editor's.
        _ if command || matches!(press.key, Key::Named(Named::F1 | Named::F5)) => {
            match crate::shortcuts::global(&press.key, press.physical_key, press.modifiers) {
                Some(message) => Some(Binding::Custom(message)),
                None => Binding::from_key_press(press),
            }
        }
        _ => Binding::from_key_press(press),
    }
}

/// What the word before the cursor may become. Tab takes the marked one.
fn completion_list(studio: &Studio) -> Element<'_, Message> {
    const SHOWN: usize = 40;
    let mut list = row![].spacing(4).align_y(Center);
    // From the marked one on, so that it is never scrolled out of sight.
    let first = studio.workbench.suggestion.saturating_sub(3);
    for (index, choice) in studio.completions.iter().enumerate().skip(first).take(SHOWN) {
        list = list.push(super::chip(
            choice,
            (index == studio.workbench.suggestion).then_some(0),
            Some(Message::ApplyCompletion(choice.clone())),
        ));
    }
    list = list.push(
        text(format!("{} · Tab takes the marked one, arrows move, Esc closes", studio.completions.len()))
            .size(10)
            .color(theme::TEXT_FAINT),
    );
    scrollable(list)
        .direction(scrollable::Direction::Horizontal(scrollable::Scrollbar::new().width(2).scroller_width(2)))
        .style(theme::scroller)
        .into()
}

/// What the linter found, one clickable line each.
fn problems<'a>(diagnostics: &[Diagnostic]) -> Element<'a, Message> {
    let mut list = column![].spacing(1);
    for diagnostic in diagnostics {
        let (mark, colour) = match diagnostic.severity {
            Severity::Error => ("✗", theme::BAD),
            Severity::Warning => ("▲", theme::WARN),
        };
        list = list.push(
            button(
                row![
                    text(mark).size(10).font(theme::MONO).color(colour),
                    text(format!("{}:{}", diagnostic.line + 1, diagnostic.start + 1))
                        .size(10)
                        .font(theme::MONO)
                        .color(theme::TEXT_FAINT)
                        .width(Length::Fixed(52.0)),
                    text(diagnostic.message.clone()).size(11).color(theme::TEXT),
                ]
                .spacing(8)
                .align_y(Center),
            )
            .width(Fill)
            .padding([2, 8])
            .style(theme::tree_item(false))
            .on_press(Message::JumpTo(diagnostic.line, diagnostic.start)),
        );
    }

    container(scrollable(list).spacing(8).style(theme::scroller))
        .max_height(92.0)
        .width(Fill)
        .padding(2)
        .style(theme::panel)
        .into()
}

// ---------------------------------------------------------------------------
// Tools
// ---------------------------------------------------------------------------

fn toolbar(studio: &Studio) -> Element<'_, Message> {
    let has_table = studio.selected_table.is_some();
    // One run at a time: the editor's connection takes one, and a second
    // would have no way to be cancelled.
    let idle = studio.query_cancel.is_none();

    let table = studio.selected_table.as_deref().unwrap_or("no table");
    let templates = if has_table {
        Template::ALL.iter().map(|t| (t.label(), Message::InsertTemplate(*t))).collect()
    } else {
        Vec::new()
    };

    container(
        column![
            row![
                super::primary_button(
                    if crate::sqllex::statements(&studio.editor.text()).len() > 1 {
                        "RUN ALL   CTRL+ENTER"
                    } else {
                        "RUN   CTRL+ENTER"
                    },
                    idle.then_some(Message::RunQuery),
                ),
                small_button("RUN STATEMENT", idle.then_some(Message::RunStatement)),
                small_button("RUN SELECTION", idle.then_some(Message::RunSelection)),
                small_button(
                    if studio.cancel_sent { "CANCELLING…" } else { "CANCEL" },
                    (!idle && !studio.cancel_sent).then_some(Message::CancelQuery),
                ),
                small_button("EXPLAIN", idle.then_some(send(Msg::Explain(false)))),
                small_button("ANALYZE", idle.then_some(send(Msg::Explain(true)))),
                transaction_pill(studio),
                row![
                    text("keep").size(10).color(theme::TEXT_FAINT),
                    pick_list(&RowLimit::ALL[..], Some(studio.row_limit), Message::SetRowLimit)
                        .text_size(11)
                        .padding([4, 6]),
                ]
                .spacing(6)
                .align_y(Center),
                small_button(
                    if studio.editor_tall { "SHORTER" } else { "TALLER" },
                    Some(Message::ToggleEditorSize),
                ),
                super::menu("STATEMENT FOR", templates),
                text(table).size(10).font(theme::MONO).color(theme::TEXT_FAINT),
                super::menu(
                    "EDIT",
                    vec![
                        ("format", Message::FormatSql),
                        ("comment out, or back in", Message::ToggleComment),
                        ("open a .sql file", Message::OpenSqlFile),
                        ("save as a .sql file", Message::SaveSqlFile),
                    ],
                ),
                small_button("CLEAR", Some(Message::ClearEditor)),
            ]
            .spacing(6)
            .align_y(Center)
            .wrap()
            .vertical_spacing(6),
            session_settings(studio, idle),
        ]
        .spacing(6),
    )
    .padding(8)
    .width(Fill)
    .style(theme::header)
    .into()
}

/// The box for `hnsw.ef_search`, on a database that has a vector to search.
fn session_settings<'a>(studio: &'a Studio, idle: bool) -> Element<'a, Message> {
    let vectors = !studio.vector_columns().is_empty()
        || studio
            .schema
            .tables
            .iter()
            .any(|t| t.columns.iter().any(|c| c.data_type.to_ascii_lowercase().contains("vector")));
    if vectors { ef_search(studio, idle) } else { Space::new().height(0).into() }
}

/// `hnsw.ef_search`: how wide a vector index's graph is walked, so how many
/// true neighbours a `ORDER BY v <-> … LIMIT k` finds against how long it
/// takes. Set on the editor's session, so it holds for what the editor runs.
///
/// Over the native protocol a server keeps no setting between autocommit
/// statements, and the SET would be accepted and forgotten; the box says so
/// rather than offering a control that does nothing.
fn ef_search<'a>(studio: &'a Studio, idle: bool) -> Element<'a, Message> {
    let native = studio
        .session
        .as_ref()
        .is_some_and(|s| s.transport == crate::model::Transport::Native);
    let mut line = row![
        text("hnsw.ef_search").size(10).font(theme::MONO).color(theme::TEXT_DIM),
        iced::widget::text_input("default", &studio.ef_search)
            .on_input(Message::EfSearch)
            .padding([2, 6])
            .size(11)
            .font(theme::MONO)
            .style(theme::input)
            .width(Length::Fixed(70.0)),
        small_button("SET", (idle && !native).then_some(Message::ApplyEfSearch)),
    ]
    .spacing(6)
    .align_y(Center);
    if native {
        line = line.push(
            text("over the PostgreSQL protocol only: native keeps no session setting")
                .size(10)
                .color(theme::TEXT_FAINT),
        );
    }
    line.into()
}

/// Where the editor's own transaction stands, when it is in one: a block left
/// open is easy to forget, and everything run after it is inside it.
fn transaction_pill<'a>(studio: &Studio) -> Element<'a, Message> {
    use rasterizeddb_client::TransactionStatus;
    let (label, colour) = match studio.editor_transaction {
        Some(TransactionStatus::InBlock) => ("IN TRANSACTION", theme::WARN),
        Some(TransactionStatus::Failed) => ("TRANSACTION FAILED — ROLLBACK", theme::BAD),
        _ => return Space::new().width(0).into(),
    };
    container(text(label).size(10).font(theme::MONO).color(colour))
        .padding([2, 6])
        .style(theme::panel)
        .into()
}

fn footer<'a>(studio: &'a Studio, diagnostics: &[Diagnostic]) -> Element<'a, Message> {
    let cursor = studio.editor.cursor().position;
    // The cursor's column is a byte offset; people count characters.
    let column = studio
        .editor
        .line(cursor.line)
        .map(|line| line.text.get(..cursor.column).map_or(cursor.column, |s| s.chars().count()))
        .unwrap_or(0);

    let errors = diagnostics.iter().filter(|d| d.severity == Severity::Error).count();
    let warnings = diagnostics.len() - errors;
    let plural = |n: usize, word: &str| format!("{n} {word}{}", if n == 1 { "" } else { "s" });

    let place = row![
        text(format!("Ln {}, Col {}", cursor.line + 1, column + 1))
            .size(10).wrapping(iced::widget::text::Wrapping::None)
            .font(theme::MONO)
            .color(theme::TEXT_DIM),
        text(format!("· {}", plural(studio.editor.line_count(), "line")))
            .size(10).wrapping(iced::widget::text::Wrapping::None)
            .font(theme::MONO)
            .color(theme::TEXT_FAINT),
        if diagnostics.is_empty() {
            // Nothing to say, and the small window has no room to say it.
            text(String::new()).size(10).wrapping(iced::widget::text::Wrapping::None)
        } else {
            text(format!("· {} · {}", plural(errors, "error"), plural(warnings, "warning")))
                .size(10).wrapping(iced::widget::text::Wrapping::None)
                .font(theme::MONO)
                .color(if errors > 0 { theme::BAD } else { theme::WARN })
        },
        match studio.last_elapsed {
            None => text(String::new()).size(10).wrapping(iced::widget::text::Wrapping::None),
            Some(elapsed) => text(format!("· ran in {}", duration(elapsed)))
                .size(10).wrapping(iced::widget::text::Wrapping::None)
                .font(theme::MONO)
                .color(theme::TEXT_DIM),
        },
    ]
    .spacing(8);
    // Where the two do not fit beside each other, the place is cut: it is one
    // line, and the status bar says how long the run took too.
    row![
        container(place).width(Fill).clip(true),
        small_link("UNDO", studio.workbench.can_undo().then(|| send(Msg::Undo))),
        small_link("REOPEN TAB", (!studio.workbench.closed.is_empty()).then(|| send(Msg::Reopen))),
        super::toggle("suggest", studio.workbench.suggest, |v| send(Msg::Suggest(v))),
    ]
    .spacing(8)
    .align_y(Center)
    .clip(true)
    .into()
}

/// A footer button; nothing at all while it has nothing to do.
fn small_link<'a>(label: &'static str, press: Option<Message>) -> Element<'a, Message> {
    match press {
        None => Space::new().width(0).into(),
        Some(press) => button(text(label).size(10).font(theme::MONO).wrapping(iced::widget::text::Wrapping::None))
            .padding([2, 6])
            .style(theme::secondary)
            .on_press(press)
            .into(),
    }
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

/// What the last run's statements raised as notices, if any did.
fn notices(studio: &Studio) -> Option<Element<'_, Message>> {
    if studio.query_notices.is_empty() {
        return None;
    }
    let mut list = column![].spacing(2);
    for notice in &studio.query_notices {
        list = list.push(
            row![
                text("NOTICE").size(10).font(theme::MONO).color(theme::WARN),
                text(notice.clone()).size(11).font(theme::MONO).color(theme::TEXT),
            ]
            .spacing(8),
        );
    }
    Some(
        container(scrollable(list).spacing(8).style(theme::scroller))
            .max_height(110.0)
            .width(Fill)
            .padding(6)
            .style(theme::panel)
            .into(),
    )
}

fn results(studio: &Studio) -> Element<'_, Message> {
    let body = results_body(studio);
    match notices(studio) {
        Some(notices) => column![notices, body].spacing(8).into(),
        None => body,
    }
}

/// A failed run: what the server said, all of it, and the way to the place.
fn failure<'a>(studio: &'a Studio, error: &'a str) -> Element<'a, Message> {
    let mut panel = column![text(error.to_string()).size(12).font(theme::MONO)].spacing(5);
    let mut foot = row![].spacing(10).align_y(Center);
    if let Some(fault) = &studio.workbench.fault {
        for (label, said) in [("DETAIL", &fault.info.detail), ("HINT", &fault.info.hint)] {
            // The message may hold them already, as one server writes them.
            if let Some(said) = said.as_ref().filter(|said| !error.contains(said.as_str())) {
                panel = panel.push(
                    row![
                        text(label).size(10).font(theme::MONO).color(theme::TEXT_DIM),
                        text(said.clone()).size(12).font(theme::MONO).color(theme::TEXT_DIM),
                    ]
                    .spacing(8),
                );
            }
        }
        if let Some(sqlstate) = &fault.info.sqlstate {
            foot = foot.push(super::pill(format!("SQLSTATE {sqlstate}"), theme::BAD));
        }
        if let Some((line, column)) = fault.at {
            let shown = studio
                .editor
                .line(line)
                .map_or(column, |l| l.text.get(..column).map_or(column, |s| s.chars().count()));
            foot = foot.push(small_button(
                format!("GO TO {}:{}", line + 1, shown + 1),
                Some(Message::JumpTo(line, column)),
            ));
            if fault.guessed {
                foot = foot.push(
                    text("where the name first stands: the server gave no position").size(10).color(theme::TEXT_DIM),
                );
            }
        }
    }
    if let Some(elapsed) = studio.last_elapsed {
        foot = foot.push(text(format!("failed after {}", duration(elapsed))).size(10).color(theme::TEXT_DIM));
    }
    container(panel.push(foot)).padding(10).width(Fill).style(theme::error_box).into()
}

fn results_body(studio: &Studio) -> Element<'_, Message> {
    if let Some(error) = &studio.query_error {
        return failure(studio, error);
    }
    if studio.results.is_empty() {
        return super::faint(if studio.query_cancel.is_some() { "running…" } else { "Nothing run yet." });
    }
    let work = &studio.workbench;
    let index = work.result.min(studio.results.len() - 1);

    // One result at a time, at the height there is: grids stacked down a page
    // scroll inside a page that scrolls.
    let mut tabs = row![].spacing(4).align_y(Center);
    if studio.results.len() > 1 {
        for (at, outcome) in studio.results.iter().enumerate() {
            let label = match outcome {
                Outcome::Rows(grid) => format!(
                    "{} · {} row{}",
                    at + 1,
                    crate::model::count(grid.rows.len() as u64),
                    if grid.rows.len() == 1 { "" } else { "s" }
                ),
                Outcome::Affected { tag, .. } => format!("{} · {}", at + 1, tag),
            };
            tabs = tabs.push(super::chip(&label, (at == index).then_some(0), Some(send(Msg::ShowResult(at)))));
        }
    }
    let shown: Element<'_, Message> = match &studio.results[index] {
        Outcome::Affected { tag, .. } => {
            container(text(tag.clone()).size(12).font(theme::MONO)).padding(8).width(Fill).style(theme::ok_box).into()
        }
        Outcome::Rows(grid) => rows_view(studio, index, grid),
    };
    let mut body = column![].spacing(6);
    if studio.results.len() > 1 {
        body = body.push(
            scrollable(tabs)
                .direction(scrollable::Direction::Horizontal(scrollable::Scrollbar::new().width(3).scroller_width(3)))
                .style(theme::scroller),
        );
    }
    body.push(shown).into()
}

fn rows_view<'a>(studio: &'a Studio, index: usize, grid: &'a Grid) -> Element<'a, Message> {
    let work = &studio.workbench;
    let plan = crate::workbench::parse_plan(grid);
    let heading = match grid.total {
        // The row limit kept the first ones; saying only "1,000 rows" would
        // read as the whole answer.
        Some(total) => text(format!(
            "the first {} of {} rows (the row limit); copies and exports hold these only",
            crate::model::count(grid.rows.len() as u64),
            crate::model::count(total),
        ))
        .color(theme::WARN),
        None if plan.is_some() => text("plan".to_string()).color(theme::TEXT_DIM),
        None => text(format!(
            "{} row{}",
            crate::model::count(grid.rows.len() as u64),
            if grid.rows.len() == 1 { "" } else { "s" }
        ))
        .color(theme::TEXT_DIM),
    };
    let mut head = row![heading.size(11).font(theme::MONO)].spacing(8).align_y(Center);
    if let Some(lines) = &plan {
        head = head
            .push(super::chip("PLAN", work.plan.then_some(0), Some(send(Msg::ShowPlan(true)))))
            .push(super::chip("TEXT", (!work.plan).then_some(0), Some(send(Msg::ShowPlan(false)))))
            .push(Space::new().width(Fill));
        if work.plan {
            let copy = small_button("COPY", Some(Message::CopyResult(index, Format::Tsv)));
            return column![head.push(copy), super::plan::view(lines)].spacing(6).height(Fill).into();
        }
    }
    let shown = work.shown(index, grid, studio.sort.get(super::QUERY_SCOPE));
    head = head.push(
        iced::widget::text_input("find in these rows", &work.find)
            .on_input(|v| send(Msg::Find(v)))
            .padding([3, 8])
            .size(11)
            .font(theme::MONO)
            .style(theme::input)
            .width(Length::Fixed(190.0)),
    );
    if let (false, Some(order)) = (work.find.trim().is_empty(), &shown.order) {
        head = head.push(
            text(format!("{} found", crate::model::count(order.len() as u64))).size(11).font(theme::MONO).color(theme::RUST),
        );
    }
    let usable = !grid.rows.is_empty();
    for (what, act) in
        [("copy", Message::CopyResult as fn(usize, Format) -> Message), ("save", Message::ExportResult)]
    {
        let mut group = row![text(what).size(10).color(theme::TEXT_FAINT)].spacing(4).align_y(Center);
        for format in Format::ALL {
            group = group.push(small_button(format.label(), usable.then(|| act(index, format))));
        }
        head = head.push(group);
    }

    let marked = work.cell.as_ref().map(|c| c.at);
    let numeric = shown.numeric.clone();
    let layout = super::GridLayout::new(studio, super::QUERY_SCOPE)
        .shown(shown)
        .virtualised(work.viewports.get(&index).copied(), |v| send(Msg::Scrolled(v)));
    let grid_view = result_grid(
        grid,
        layout,
        |_| false,
        move |row, column, value| {
            let right = numeric.get(column).copied().unwrap_or(false);
            iced::widget::mouse_area(
                container(plain_cell(value, right)).width(Fill).style(super::cell::mark(marked == Some((row, column)))),
            )
            .interaction(iced::mouse::Interaction::Pointer)
            .on_press(send(Msg::QueryCell(index, row, column)))
            .into()
        },
        None,
    );
    column![
        head.wrap().vertical_spacing(4),
        container(grid_view).height(Fill).width(Fill),
    ]
    .spacing(6)
    .height(Fill)
    .into()
}

// ---------------------------------------------------------------------------
// The panel at the side
// ---------------------------------------------------------------------------

/// The statements kept by name.
fn snippets(studio: &Studio) -> Element<'_, Message> {
    let work = &studio.workbench;
    let mut list = column![].spacing(4);
    for (index, snippet) in work.snippets.iter().enumerate() {
        list = list.push(
            row![
                button(
                    column![
                        text(snippet.name.clone()).size(12).font(theme::MONO),
                        text(super::elide(&snippet.sql, 90).into_owned()).size(10).font(theme::MONO).color(theme::TEXT_FAINT),
                    ]
                    .spacing(2),
                )
                .width(Fill)
                .padding([5, 8])
                .style(theme::tree_item(false))
                .on_press(send(Msg::InsertSnippet(index))),
                button(text("×").size(11).font(theme::MONO))
                    .padding([3, 8])
                    .style(theme::destructive)
                    .on_press(send(Msg::DeleteSnippet(index))),
            ]
            .spacing(4)
            .align_y(Center),
        );
    }
    if work.snippets.is_empty() {
        list = list.push(super::faint("Keep a statement under a name; a click puts it at the cursor. They stay between sessions."));
    }
    container(framed(
        "SNIPPETS",
        None,
        column![
            row![
                iced::widget::text_input("name", &work.snippet_name)
                    .on_input(|v| send(Msg::SnippetName(v)))
                    .on_submit(send(Msg::SaveSnippet))
                    .padding([5, 8])
                    .size(12)
                    .font(theme::MONO)
                    .style(theme::input),
                small_button("KEEP", Some(send(Msg::SaveSnippet))),
            ]
            .spacing(6)
            .align_y(Center),
            text("the selection, or everything in the editor").size(10).color(theme::TEXT_FAINT),
            scrollable(list).spacing(8).height(Fill).style(theme::scroller),
        ]
        .spacing(8)
        .into(),
    ))
    .width(Length::Fixed(330.0))
    .into()
}

fn history(studio: &Studio) -> Element<'_, Message> {
    /// More are kept than are drawn: this is rebuilt at every redraw.
    const DRAWN: usize = 80;
    let work = &studio.workbench;
    let needle = work.history_filter.trim().to_lowercase();
    let mut list = column![].spacing(3);
    // Newest first: the statement someone wants back is almost always the
    // last one they ran.
    let mut found = studio
        .history
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, e)| !work.failed_only || e.outcome.failed())
        .filter(|(_, e)| needle.is_empty() || e.sql.to_lowercase().contains(&needle));
    let mut drawn = 0;
    for (index, entry) in found.by_ref().take(DRAWN) {
        drawn += 1;
        let failed = entry.outcome.failed();
        let summary = row![
            text(if failed { "✗" } else { "✓" })
                .size(10)
                .font(theme::MONO)
                .color(if failed { theme::BAD } else { theme::OK }),
            text(if !failed && entry.sql.trim_start().get(..7).is_some_and(|w| w.eq_ignore_ascii_case("explain")) {
                "plan".to_string()
            } else {
                super::elide(&entry.outcome.summary(), 90).into_owned()
            })
                .size(9)
                .font(theme::MONO)
                .color(if failed { theme::BAD } else { theme::TEXT_FAINT })
                .width(Fill),
            text(duration(entry.elapsed)).size(9).font(theme::MONO).color(theme::TEXT_FAINT),
            text(age(entry.at)).size(9).color(theme::TEXT_FAINT),
        ]
        .spacing(5)
        .align_y(Center);

        // Clicking loads; it deliberately does not run. This list holds the
        // session's DROP and DELETE statements as readily as its SELECTs, and
        // a click that re-ran one would be a loaded gun.
        let body = button(
            column![
                text(super::elide(&entry.sql, 160))
                    .size(11)
                    .font(theme::MONO)
                    .color(if failed { theme::TEXT_DIM } else { theme::TEXT }),
                summary,
            ]
            .spacing(2),
        )
        .width(Fill)
        .padding([4, 6])
        .style(theme::tree_item(false))
        .on_press(Message::LoadHistory(index));

        list = list.push(
            column![
                body,
                row![
                    small_button(
                        if crate::workbench::safe_again(&entry.sql) { "RUN" } else { "OPEN" },
                        Some(Message::RunHistory(index)),
                    ),
                    small_button("COPY", Some(Message::CopyHistory(index))),
                    Space::new().width(Fill),
                    button(text("×").size(11).font(theme::MONO))
                        .padding([3, 8])
                        .style(theme::secondary)
                        .on_press(Message::DeleteHistory(index)),
                ]
                .spacing(4)
                .align_y(Center),
                rule::horizontal(1).style(theme::hairline),
            ]
            .spacing(3),
        );
    }
    let more = found.count();
    if more > 0 {
        list = list.push(super::faint(format!("{more} older: type a part of the statement above")));
    }
    if studio.history.is_empty() {
        list = list.push(super::faint(
            "Every statement — typed or issued by a dialog — appears here with how long it took.",
        ));
    } else if drawn == 0 {
        list = list.push(super::faint("no statement matches"));
    }

    let some = !studio.history.is_empty();
    container(framed(
        format!("HISTORY · {}", studio.history.len()),
        Some(
            row![
                small_button("EXPORT", some.then_some(Message::ExportHistory)),
                button(text("CLEAR ALL").size(11).font(theme::MONO))
                    .padding([5, 10])
                    .style(theme::destructive)
                    .on_press_maybe((some && !work.clearing).then_some(Message::AskClearHistory(true))),
            ]
            .spacing(6)
            .into(),
        ),
        column![
            if work.clearing {
                let kept = if work.keep_history { ", also those kept between sessions" } else { "" };
                Element::from(
                    column![
                        text(format!("Forget all {} statements{kept}?", studio.history.len())).size(12),
                        row![
                            button(text("FORGET THEM").size(11).font(theme::MONO))
                                .padding([5, 10])
                                .style(theme::destructive)
                                .on_press(Message::ClearHistory),
                            small_button("KEEP", Some(Message::AskClearHistory(false))),
                        ]
                        .spacing(6),
                    ]
                    .spacing(6),
                )
            } else {
                Space::new().height(0).into()
            },
            iced::widget::text_input("search", &work.history_filter)
                .on_input(|v| send(Msg::HistoryFilter(v)))
                .padding([5, 8])
                .size(12)
                .font(theme::MONO)
                .style(theme::input),
            row![
                super::toggle("failed only", work.failed_only, |v| send(Msg::FailedOnly(v))),
                super::toggle("keep between sessions", work.keep_history, |v| send(Msg::KeepHistory(v))),
            ]
            .spacing(12),
            scrollable(list).spacing(8).height(Fill).style(theme::scroller),
        ]
        .spacing(8)
        .into(),
    ))
    .width(Length::Fixed(330.0))
    .into()
}

//! The data browser: a page of rows, editable in place.
//!
//! # What makes an edit safe
//!
//! Every write here is addressed by the table's primary key, worked out when
//! the edit begins. A table without a single-column key is shown read-only and
//! says why, because the alternative — matching an `UPDATE` on the row's own
//! values — silently writes to every duplicate of the row that was clicked. A
//! console that did that would corrupt data while reporting success, and it
//! would report `UPDATE 3` in a way nobody reads.

use iced::widget::{Space, column, container, row, text, text_input};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, ModalKind, Studio};
use crate::model::*;
use crate::theme;

use super::{framed, plain_cell, result_grid, small_button};

pub fn view(studio: &Studio) -> Element<'_, Message> {
    // Borrowed from the state rather than cloned: the grid keeps a reference
    // to it for as long as the returned element lives.
    let Some(table) = studio.selected_table.as_deref() else {
        return framed(
            "ROWS",
            None,
            container(text("Pick a table on the left, or press Ctrl+K and type its name.").size(13).color(theme::TEXT_FAINT))
                .center_x(Fill)
                .center_y(Fill)
                .into(),
        );
    };

    let rasterized = studio.flavor() == Flavor::Rasterized;
    let key = studio.row_key();
    let editable = key.is_some();

    let numeric: Vec<bool> = studio
        .data
        .columns
        .iter()
        .map(|name| {
            studio
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
                .is_some_and(ColumnInfo::is_numeric)
        })
        .collect();

    let editing = studio.editing.clone();
    let numeric_for_grid = numeric.clone();
    let shown = studio.workbench.cell.as_ref().map(|c| c.at);

    let grid = result_grid(
        &studio.data,
        // The server did the sorting: this grid holds one page of the table,
        // and reordering the page here would rearrange a hundred arbitrary rows
        // under a heading that claims to order the whole thing.
        super::GridLayout::new(studio, format!("{}{}", super::DATA_SCOPE, table))
            .virtualised(studio.data_viewport, Message::DataScrolled)
            .sorted_by_server(),
        move |index| numeric.get(index).copied().unwrap_or(false),
        move |row_index, column_index, value| {
            let is_editing = editing
                .as_ref()
                .is_some_and(|e| e.row == row_index && e.column == column_index);

            if is_editing {
                let edit = editing.as_ref().unwrap();
                // One line, because the grid is virtualised and every row has
                // to be the same height — a taller editing row would put every
                // row below it in the wrong place. It also stops the grid
                // jumping when a cell is clicked, which the two-line version
                // did.
                return container(
                    row![
                        text_input("", &edit.value)
                            .on_input(Message::EditValue)
                            .on_submit(Message::CommitEdit)
                            .padding([1, 4])
                            .size(11)
                            .font(theme::MONO)
                            .style(theme::input)
                            .width(Fill),
                        iced::widget::button(
                            text("∅").size(10).font(theme::MONO)
                        )
                        .padding([1, 5])
                        .style(if edit.null { theme::primary } else { theme::secondary })
                        .on_press(Message::EditNull(!edit.null)),
                        iced::widget::button(text("✓").size(10).font(theme::MONO))
                            .padding([1, 5])
                            .style(theme::primary)
                            .on_press(Message::CommitEdit),
                        iced::widget::button(text("✗").size(10).font(theme::MONO))
                            .padding([1, 5])
                            .style(theme::secondary)
                            .on_press(Message::CancelEdit),
                    ]
                    .spacing(2)
                    .align_y(Center),
                )
                .padding([1, 2])
                .into();
            }

            let content = plain_cell(
                value,
                numeric_for_grid.get(column_index).copied().unwrap_or(false),
            );

            // One click shows the value in full, two edit it: a click that
            // edited made looking at a long value a way to change it.
            let cell = iced::widget::mouse_area(
                container(content).width(Fill).style(super::cell::mark(shown == Some((row_index, column_index)))),
            )
            .interaction(iced::mouse::Interaction::Pointer)
            .on_press(Message::Workbench(crate::workbench::Msg::DataCell(row_index, column_index)));
            if editable {
                cell.on_double_click(Message::BeginEdit { row: row_index, column: column_index }).into()
            } else {
                cell.into()
            }
        },
        editable.then(|| delete_column()),
    );

    let grid: Element<'_, Message> = if studio.data.columns.is_empty() {
        super::faint(if matches!(studio.status, crate::app::Status::Busy(_)) { "reading…" } else { "nothing read" })
    } else {
        grid
    };
    let mut middle = row![grid].spacing(8).height(Fill);
    if let Some(cell) = &studio.workbench.cell {
        middle = middle.push(super::cell::view(cell, editable.then_some(cell.at)));
    }
    let mut body = column![key_note(&key, studio.columns.is_empty()), filter_bar(studio), refusal(studio), insert_row(studio), middle].spacing(8);
    if studio.data.rows.is_empty() && !studio.data.columns.is_empty() {
        body = body.push(super::faint(if studio.data_shown.filter.is_some() {
            "no row matches the condition"
        } else {
            "the table is empty"
        }));
    }
    let body = body.push(footer(studio));

    use crate::export::Format;
    let mut imports = vec![("rows from a .csv file", Message::ImportCsv)];
    // Labelled for what they are. Exporting page 3 and getting a file called
    // `users.csv` invites someone to think they have the table.
    let mut exports = vec![
        ("this page as CSV", Message::ExportData(Format::Csv)),
        ("this page as JSON", Message::ExportData(Format::Json)),
        ("this page as INSERT statements", Message::ExportData(Format::Inserts)),
    ];
    if rasterized {
        imports.push(("rows from a .crdb file", Message::ImportCrdb));
        // The compressed column file the server writes.
        exports.push(("the whole table as .crdb", Message::ExportCrdb));
    }

    framed(
        format!("ROWS · {}", table),
        Some(
            row![
                // An INSERT names no row, so a table without a key takes one.
                small_button(
                    "INSERT ROW",
                    (!studio.columns.is_empty() && !studio.row_writing).then_some(Message::BeginInsert),
                ),
                small_button("ADD COLUMN", Some(Message::OpenModal(ModalKind::AddColumn))),
                small_button("REFRESH   F5", Some(Message::SelectTable(table.to_string()))),
                super::menu("IMPORT", imports),
                super::menu("EXPORT", exports),
            ]
            .spacing(6)
            .align_y(Center)
            .into(),
        ),
        body.into(),
    )
}

/// Says, once and plainly, whether this table can be edited.
fn key_note<'a>(key: &Option<RowKey>, unread: bool) -> Element<'a, Message> {
    match key {
        Some(key) => container(
            text(key.describe())
                .size(11)
                .font(theme::MONO)
                .color(if key.source == KeySource::PrimaryKey {
                    theme::TEXT_FAINT
                } else {
                    theme::WARN
                }),
        )
        .into(),
        // Not known before the columns are.
        None if unread => Space::new().height(0).into(),
        // A property of the table, not a fault.
        None => text("Read-only: no key, so pages may repeat or skip rows. New rows can still be added.")
            .size(11)
            .color(theme::WARN)
            .into(),
    }
}

/// What the server refused last: a page, or the cell being edited. A new
/// row's refusal is in its form.
fn refusal(studio: &Studio) -> Element<'_, Message> {
    let edit = studio.row_error.as_ref().filter(|_| studio.editing.is_some());
    let said = match (&studio.data_error, edit) {
        (_, Some(e)) => format!("Not written: {e}"),
        (Some(e), None) => format!("Not read, so the rows below are the ones from before: {e}"),
        (None, None) => return Space::new().height(0).into(),
    };
    container(text(said).size(12).font(theme::MONO)).padding(8).width(Fill).style(theme::error_box).into()
}

/// A condition the page is read under, as written after `WHERE`.
fn filter_bar(studio: &Studio) -> Element<'_, Message> {
    let applied = studio.data_filter_applied.as_ref();
    let stale = applied.map(|f| f.text()) != Some(studio.data_filter.trim())
        && !(applied.is_none() && studio.data_filter.trim().is_empty());
    row![
        text("WHERE").size(11).font(theme::MONO).color(if studio.data_shown.filter.is_some() {
            theme::RUST
        } else {
            theme::TEXT_FAINT
        }),
        text_input("a condition, e.g.  status = 'open' AND total > 100", &studio.data_filter)
            .on_input(Message::DataFilter)
            .on_submit(Message::ApplyDataFilter)
            .padding([4, 6])
            .size(12)
            .font(theme::MONO)
            .style(theme::input)
            .width(Fill),
        small_button("FILTER", stale.then_some(Message::ApplyDataFilter)),
        small_button(
            "CLEAR",
            (applied.is_some() || !studio.data_filter.is_empty())
                .then_some(Message::ClearDataFilter),
        ),
    ]
    .spacing(6)
    .align_y(Center)
    .into()
}

fn insert_row(studio: &Studio) -> Element<'_, Message> {
    let Some(values) = &studio.inserting else {
        return Space::new().height(0).into();
    };

    let mut fields = row![].spacing(6);
    for (index, name) in studio.data.columns.iter().enumerate() {
        fields = fields.push(
            column![
                text(name.as_str()).size(10).font(theme::MONO).color(theme::TEXT_DIM),
                text_input("", values.get(index).map(String::as_str).unwrap_or(""))
                    .on_input(move |v| Message::InsertValue(index, v))
                    .padding([4, 6])
                    .size(12)
                    .font(theme::MONO)
                    .style(theme::input)
                    .width(Length::Fixed(140.0)),
            ]
            .spacing(2),
        );
    }

    container(
        column![
            text("NEW ROW — blank fields are left out, so a DEFAULT or a generated key still applies. Type NULL for an explicit null.")
                .size(10)
                .color(theme::TEXT_FAINT),
            iced::widget::scrollable(fields)
                .direction(iced::widget::scrollable::Direction::Horizontal(
                    iced::widget::scrollable::Scrollbar::default().spacing(4),
                ))
                .style(theme::scroller),
            super::error_line(&studio.row_error),
            // Both the same width, and CANCEL actually cancels: it used to
            // send `BeginInsert`, which re-opened the row it was supposed to
            // close — a button that looked like it did nothing.
            row![
                iced::widget::button(
                    text(if studio.row_writing { "RUNNING" } else { "INSERT" })
                        .size(12)
                        .font(theme::MONO)
                        .align_x(iced::alignment::Horizontal::Center)
                        .width(Fill)
                )
                .padding([8, 0])
                .width(Length::Fixed(120.0))
                .style(theme::primary)
                .on_press_maybe((!studio.row_writing).then_some(Message::CommitInsert)),
                iced::widget::button(
                    text("CANCEL")
                        .size(12)
                        .font(theme::MONO)
                        .align_x(iced::alignment::Horizontal::Center)
                        .width(Fill)
                )
                .padding([8, 0])
                .width(Length::Fixed(120.0))
                .style(theme::secondary)
                .on_press(Message::CancelInsert),
            ]
            .spacing(6),
        ]
        .spacing(6),
    )
    .padding(8)
    .width(Fill)
    .style(theme::tile)
    .into()
}

/// Rows to a page.
const PAGE_SIZES: [usize; 5] = [100, 200, 500, 1_000, 5_000];

fn footer(studio: &Studio) -> Element<'_, Message> {
    // What the rows were read with; the page asked for may be the next one.
    let read = &studio.data_shown;
    let size = read.size.unwrap_or(studio.page_size);
    let first = read.page * size;
    let shown = studio.data.rows.len();
    let idle = !studio.data_loading;
    let range = if shown == 0 {
        "no rows".to_string()
    } else {
        format!("rows {}–{}", count(first as u64 + 1), count((first + shown) as u64))
    };

    let total = match (read.total, read.filter.is_some()) {
        (Some(total), false) => format!("of {}", count(total)),
        (Some(total), true) => format!("of {} matching", count(total)),
        (None, _) => String::new(),
    };

    row![
        small_button("◀", (idle && read.page > 0).then_some(Message::PagePrev)),
        small_button(
            "▶",
            (idle && shown == size).then_some(Message::PageNext),
        ),
        text(range).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        text(total).size(11).font(theme::MONO).color(theme::TEXT_FAINT),
        Space::new().width(Fill),
        text("page size").size(10).color(theme::TEXT_FAINT),
        iced::widget::pick_list(&PAGE_SIZES[..], Some(studio.page_size), Message::PageSize)
            .text_size(11)
            .padding([3, 6]),
    ]
    .spacing(8)
    .align_y(Center)
    .into()
}

/// The trailing "delete" cell of each row.
///
/// A free function rather than a closure written inline: the grid wants a
/// `Box<dyn Fn(usize) -> Element<'a, _>>`, and an inline closure has no way to
/// name the lifetime of the elements it produces. Generic over that lifetime
/// rather than `'static`, because a boxed `Fn` returning `Element<'static, _>`
/// is not a subtype of one returning `Element<'a, _>` — trait objects do not
/// vary in their output type.
fn delete_column<'a>() -> Box<dyn Fn(usize) -> Element<'a, Message> + 'a> {
    Box::new(|row_index: usize| {
        container(
            iced::widget::button(text("DEL").size(10).font(theme::MONO))
                .padding([2, 6])
                .style(theme::destructive)
                .on_press(Message::DeleteSelectedRow(row_index)),
        )
        .padding([2, 6])
        .into()
    })
}

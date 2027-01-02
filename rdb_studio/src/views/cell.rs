//! One value in full, beside the grid it is in: JSON indented, `bytea` as a
//! hex dump, long text wrapped, and the whole row name by name.

use iced::widget::{Space, column, container, row, text, text_editor};
use iced::{Center, Element, Fill, Length};

use crate::app::Message;
use crate::theme;
use crate::workbench::{CellShow, CellView, Msg, ValueKind};

use super::{chip, framed, pill, small_button};

/// The background of the cell the panel is about.
pub fn mark(shown: bool) -> impl Fn(&iced::Theme) -> container::Style {
    move |_| container::Style {
        background: shown.then(|| theme::RUST_DIM.into()),
        ..container::Style::default()
    }
}

/// `edit` is the cell's place when it may be changed.
pub fn view(cell: &CellView, edit: Option<(usize, usize)>) -> Element<'_, Message> {
    let send = Message::Workbench;
    let mut shows = row![].spacing(4).align_y(Center);
    let pretty = matches!(cell.kind, ValueKind::Json | ValueKind::Bytes(_));
    let mut choices = Vec::new();
    if pretty {
        choices.push((if cell.kind == ValueKind::Json { "INDENTED" } else { "HEX" }, CellShow::Pretty));
    }
    choices.push(("VALUE", if pretty { CellShow::Raw } else { CellShow::Pretty }));
    choices.push(("ROW", CellShow::Record));
    for (label, show) in choices {
        shows = shows.push(chip(label, (cell.show == show).then_some(0), Some(send(Msg::CellShow(show)))));
    }
    let mut heading = row![
        pill(cell.kind.label(), theme::TEXT_DIM),
        text(cell.place.clone()).size(10).color(theme::TEXT_FAINT).width(Fill),
    ]
    .spacing(8)
    .align_y(Center);
    if let Some((row, column)) = edit {
        heading = heading.push(small_button("EDIT", Some(Message::BeginEdit { row, column })));
    }
    let body: Element<'_, Message> = match (cell.kind, cell.show) {
        (ValueKind::Null, CellShow::Pretty | CellShow::Raw) => super::faint("NULL: there is no value"),
        (ValueKind::Empty, CellShow::Pretty | CellShow::Raw) => super::faint("text of no characters, which is not NULL"),
        _ => {
            // A dump and a row line up in columns; a value is read.
            let aligned = cell.show == CellShow::Record || matches!((cell.kind, cell.show), (ValueKind::Bytes(_), CellShow::Pretty));
            text_editor(&cell.content)
                .on_action(move |action| send(Msg::CellAction(action)))
                .font(theme::MONO)
                .size(if aligned { 10 } else { 12 })
                .padding(8)
                .wrapping(if aligned { iced::widget::text::Wrapping::None } else { iced::widget::text::Wrapping::WordOrGlyph })
                .height(Fill)
                .style(theme::editor)
                .into()
        }
    };
    container(framed(
        cell.column.clone(),
        Some(
            row![
                small_button("COPY", Some(send(Msg::CopyCell))),
                small_button("CLOSE", Some(send(Msg::CloseCell))),
            ]
            .spacing(4)
            .into(),
        ),
        column![heading, shows, body, Space::new().height(0)].spacing(8).into(),
    ))
    .width(Length::Fixed(430.0))
    .height(Fill)
    .into()
}

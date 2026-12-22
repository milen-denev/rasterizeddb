//! The Ctrl+K box over the page.

use iced::widget::{Space, button, column, container, mouse_area, row, scrollable, text, text_input};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, Studio};
use crate::palette::{Msg, SHOWN, input_id};
use crate::theme;

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let Some(palette) = &studio.palette else { return Space::new().into() };
    let send = Message::Palette;
    let entries = studio.palette_entries();
    let mut list = column![].spacing(1);
    for (index, entry) in entries.iter().take(SHOWN).enumerate() {
        list = list.push(
            button(
                row![
                    text(entry.name.clone()).size(13).font(theme::MONO).width(Fill),
                    text(entry.group).size(10).font(theme::MONO).color(theme::TEXT_FAINT),
                ]
                .align_y(Center),
            )
            .width(Fill)
            .padding([5, 10])
            .style(theme::tree_item(index == palette.at))
            .on_press(send(Msg::Pick(index))),
        );
    }
    if entries.is_empty() {
        list = list.push(super::faint("nothing is called that"));
    } else if entries.len() > SHOWN {
        list = list.push(super::faint(format!("{} more: type more of the name", entries.len() - SHOWN)));
    }
    let panel = container(
        column![
            text_input("a page, a table or an action", &palette.typed)
                .id(input_id())
                .on_input(move |v| send(Msg::Typed(v)))
                .on_submit(send(Msg::Run))
                .padding([9, 10])
                .size(14)
                .font(theme::MONO)
                .style(theme::input),
            scrollable(list).spacing(8).style(theme::scroller),
        ]
        .spacing(6),
    )
    .padding(10)
    .width(Length::Fixed(560.0))
    .style(theme::dialog);
    // A press beside the box closes it; one in it stays there.
    mouse_area(
        container(iced::widget::opaque(panel))
            .style(theme::scrim)
            .width(Fill)
            .height(Fill)
            .center_x(Fill)
            .padding(iced::Padding::ZERO.top(96)),
    )
    .on_press(send(Msg::Open))
    .into()
}

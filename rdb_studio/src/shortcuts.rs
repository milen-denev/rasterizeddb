//! The keys that work anywhere in the console, and the list F1 shows.
//!
//! The same table answers for the window ([`global`] in the subscription,
//! for keys no widget took) and for the SQL editor, which takes every key it
//! is given and so has to be asked first.

use iced::keyboard::key::{Named, Physical};
use iced::keyboard::{Key, Modifiers};

use crate::app::{Message, ModalKind, Tab, TabGroup};
use crate::{palette, workbench};

/// What a key does wherever the focus is.
pub fn global(key: &Key, physical: Physical, modifiers: Modifiers) -> Option<Message> {
    let command = modifiers.command() || modifiers.control();
    let shift = modifiers.shift();
    if modifiers.alt() {
        return None;
    }
    if let Key::Named(named) = key {
        return match named {
            Named::Escape => Some(Message::Workbench(workbench::Msg::Dismiss)),
            Named::F1 => Some(Message::OpenModal(ModalKind::Help)),
            Named::F5 => Some(Message::Again),
            Named::Tab if command => Some(Message::Workbench(workbench::Msg::Next(!shift))),
            // Only the open palette listens to these.
            Named::ArrowDown if !command && !shift => Some(Message::Palette(palette::Msg::Move(1))),
            Named::ArrowUp if !command && !shift => Some(Message::Palette(palette::Msg::Move(-1))),
            _ => None,
        };
    }
    if !command {
        return None;
    }
    match (key.to_latin(physical)?, shift) {
        ('k', false) => Some(Message::Palette(palette::Msg::Open)),
        ('t', false) => Some(Message::Workbench(workbench::Msg::New)),
        ('t', true) => Some(Message::Workbench(workbench::Msg::Reopen)),
        ('n', false) => Some(Message::OpenModal(ModalKind::CreateTable)),
        ('o', false) => Some(Message::OpenSqlFile),
        ('q', true) => Some(Message::SelectTab(Tab::Query)),
        (digit @ '1'..='5', false) => {
            Some(Message::SelectGroup(TabGroup::ALL[digit as usize - '1' as usize]))
        }
        _ => None,
    }
}

/// A key pressed in the window. One a widget took is that widget's, but for
/// Esc: a focused box takes it to let go of the focus, and it still closes
/// what is open.
pub fn pressed(event: iced::Event, status: iced::event::Status, _: iced::window::Id) -> Option<Message> {
    let iced::Event::Keyboard(iced::keyboard::Event::KeyPressed { key, physical_key, modifiers, .. }) = event else {
        return None;
    };
    if status == iced::event::Status::Captured && key != Key::Named(Named::Escape) {
        return None;
    }
    global(&key, physical_key, modifiers)
}

/// Every key, by where it works.
pub const LIST: &[(&str, &[(&str, &str)])] = &[
    (
        "ANYWHERE",
        &[
            ("Ctrl+K", "go to a page, a table or an action by name"),
            ("Ctrl+1 … Ctrl+5", "the DATA, QUERY, MONITOR, OPERATE and ADMIN pages"),
            ("Ctrl+T", "a new query tab"),
            ("Ctrl+Shift+T", "open the query tab closed last again"),
            ("Ctrl+Tab, Ctrl+Shift+Tab", "the next or the previous query tab"),
            ("Ctrl+N", "a new table"),
            ("Ctrl+O", "open a .sql file"),
            ("F5", "run the editor; on any other page, read it again"),
            ("Esc", "close the suggestions, the cell panel or the dialog"),
            ("F1", "this list"),
        ],
    ),
    (
        "IN THE SQL EDITOR",
        &[
            ("Ctrl+Enter", "run everything"),
            ("Ctrl+Shift+Enter", "run the statement the cursor is in"),
            ("Ctrl+E", "EXPLAIN the statement the cursor is in"),
            ("Ctrl+Shift+E", "EXPLAIN ANALYZE it, when it only reads"),
            ("Tab", "take the marked suggestion, or indent"),
            ("Ctrl+Space", "suggest, then the next suggestion"),
            ("Ctrl+/", "comment the lines out, or back in"),
            ("Ctrl+Shift+F", "format"),
            ("Ctrl+S", "save to a .sql file"),
            ("Ctrl+Z", "take the last change back"),
            ("Ctrl+Shift+Z, Ctrl+Y", "put it in again"),
            ("Ctrl+W", "close the tab"),
        ],
    ),
    (
        "IN A GRID",
        &[
            ("Click", "the cell in full, at the side"),
            ("Double click", "edit it, on the ROWS page"),
            ("Click a header", "sort; again to reverse, a third time to undo"),
            ("Drag a header's edge", "the column's width; double click for the first one"),
        ],
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use iced::keyboard::key::{Code, NativeCode};

    fn press(key: Key, modifiers: Modifiers) -> Option<Message> {
        global(&key, Physical::Unidentified(NativeCode::Unidentified), modifiers)
    }

    #[test]
    fn a_letter_needs_its_modifier() {
        assert!(press(Key::Character("k".into()), Modifiers::empty()).is_none());
        assert!(matches!(
            press(Key::Character("k".into()), Modifiers::CTRL),
            Some(Message::Palette(palette::Msg::Open))
        ));
        assert!(matches!(
            press(Key::Character("3".into()), Modifiers::CTRL),
            Some(Message::SelectGroup(TabGroup::Monitor))
        ));
        assert!(press(Key::Character("k".into()), Modifiers::CTRL | Modifiers::ALT).is_none());
    }

    /// On a Cyrillic layout the key that is K sends another letter.
    #[test]
    fn a_shortcut_is_the_key_and_not_the_letter() {
        let found = global(&Key::Character("к".into()), Physical::Code(Code::KeyK), Modifiers::CTRL);
        assert!(matches!(found, Some(Message::Palette(palette::Msg::Open))));
    }
}

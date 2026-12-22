//! Ctrl+K: any page, table or action by typing a part of its name.

use iced::Task;

use crate::app::{Message, ModalKind, Studio, Tab};
use crate::model::Flavor;
use crate::workbench;

/// The box that takes what is typed.
pub fn input_id() -> iced::widget::Id {
    iced::widget::Id::new("palette")
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Palette {
    pub typed: String,
    pub at: usize,
}

#[derive(Debug, Clone)]
pub enum Msg {
    Open,
    Typed(String),
    Move(isize),
    Run,
    Pick(usize),
}

/// One thing the palette can do.
#[derive(Debug, Clone)]
pub struct Entry {
    pub group: &'static str,
    pub name: String,
    pub message: Message,
}

/// How well `name` answers `typed`: lower is better, `None` is not at all.
/// A start beats a word's start, which beats the middle, which beats the
/// letters in order.
pub fn score(name: &str, typed: &str) -> Option<usize> {
    let (name, typed) = (name.to_lowercase(), typed.trim().to_lowercase());
    if typed.is_empty() || name.starts_with(&typed) {
        return Some(0);
    }
    if name.split(|c: char| !c.is_alphanumeric()).any(|word| word.starts_with(&typed)) {
        return Some(1);
    }
    if name.contains(&typed) {
        return Some(2);
    }
    let mut letters = name.chars();
    typed.chars().filter(|c| !c.is_whitespace()).all(|c| letters.any(|l| l == c)).then_some(3)
}

/// The most entries drawn.
pub const SHOWN: usize = 14;

impl Studio {
    /// What the palette offers for what is typed, best first.
    pub fn palette_entries(&self) -> Vec<Entry> {
        let Some(palette) = &self.palette else { return Vec::new() };
        let mut all: Vec<Entry> = Vec::new();
        for tab in Tab::shown(self.flavor()) {
            all.push(Entry { group: "PAGE", name: tab.label().to_lowercase(), message: Message::SelectTab(tab) });
        }
        let mut action = |name: &str, message: Message| {
            all.push(Entry { group: "ACTION", name: name.to_string(), message });
        };
        action("new query tab", Message::Workbench(workbench::Msg::New));
        action("new table", Message::OpenModal(ModalKind::CreateTable));
        if self.flavor() == Flavor::Rasterized && self.columnar != Some(false) {
            action("new analytics table", Message::OpenModal(ModalKind::CreateAnalyticsTable));
            action("new settling table", Message::OpenModal(ModalKind::CreateSettlingTable));
        }
        action("new database", Message::OpenModal(ModalKind::CreateDatabase));
        action("open .sql file", Message::OpenSqlFile);
        action("save .sql file", Message::SaveSqlFile);
        action("reload everything", Message::RefreshAll);
        action("keyboard shortcuts", Message::OpenModal(ModalKind::Help));
        action("disconnect", Message::Disconnect);
        for table in &self.tables {
            all.push(Entry { group: "TABLE", name: table.name.clone(), message: Message::SelectTable(table.name.clone()) });
        }
        for database in self.databases.iter().filter(|d| !d.is_current) {
            all.push(Entry {
                group: "DATABASE",
                name: database.name.clone(),
                message: Message::SelectDatabase(database.name.clone()),
            });
        }
        let mut scored: Vec<(usize, usize, Entry)> = all
            .into_iter()
            .enumerate()
            .filter_map(|(place, entry)| Some((score(&entry.name, &palette.typed)?, place, entry)))
            .collect();
        scored.sort_by_key(|(score, place, _)| (*score, *place));
        scored.into_iter().map(|(_, _, entry)| entry).collect()
    }

    pub(crate) fn update_palette(&mut self, msg: Msg) -> Task<Message> {
        match msg {
            Msg::Open => {
                if self.session.is_none() || self.modal.is_some() {
                    return Task::none();
                }
                if self.palette.take().is_some() {
                    return Task::none();
                }
                self.palette = Some(Palette::default());
                iced::widget::operation::focus(input_id())
            }
            Msg::Typed(typed) => {
                self.palette = Some(Palette { typed, at: 0 });
                Task::none()
            }
            Msg::Move(by) => {
                let count = self.palette_entries().len().min(SHOWN);
                if let Some(palette) = &mut self.palette
                    && count > 0
                {
                    palette.at = (palette.at as isize + by).rem_euclid(count as isize) as usize;
                }
                Task::none()
            }
            Msg::Run => {
                let at = self.palette.as_ref().map_or(0, |p| p.at);
                self.update_palette(Msg::Pick(at))
            }
            Msg::Pick(at) => {
                let entry = self.palette_entries().into_iter().nth(at);
                self.palette = None;
                let Some(entry) = entry else { return Task::none() };
                // A table is opened to be read, unless a page about tables is
                // already on screen.
                let to_data = matches!(entry.message, Message::SelectTable(_))
                    && !matches!(self.tab, Tab::Tables | Tab::Data);
                let task = self.step(entry.message);
                if to_data { Task::batch([task, self.step(Message::SelectTab(Tab::Data))]) } else { task }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_beats_a_middle_beats_scattered_letters() {
        assert_eq!(score("orders", "ord"), Some(0));
        assert_eq!(score("new table", "tab"), Some(1));
        assert_eq!(score("orders", "der"), Some(2));
        assert_eq!(score("orders", "ods"), Some(3));
        assert_eq!(score("orders", "zz"), None);
        assert_eq!(score("orders", ""), Some(0));
    }

    #[test]
    fn the_palette_finds_and_runs() {
        let (mut studio, _) = Studio::new(None);
        studio.palette = Some(Palette { typed: "query".into(), at: 0 });
        let found = studio.palette_entries();
        assert_eq!((found[0].group, found[0].name.as_str()), ("PAGE", "query"));
        let _ = studio.update_palette(Msg::Run);
        assert_eq!(studio.tab, Tab::Query);
        assert!(studio.palette.is_none());
    }
}

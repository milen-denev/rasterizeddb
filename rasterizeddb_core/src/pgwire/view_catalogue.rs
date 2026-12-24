//! What can be written through each view, as `information_schema`,
//! `pg_relation_is_updatable` and `pg_column_is_updatable` tell it.

use super::*;
use crate::core::rql::triggers::{self, Event, Timing};
use crate::core::rql::view_targets::Target;
use crate::core::rql::views::{ViewDef, ViewKind};
use std::collections::HashMap;

/// A write as PostgreSQL counts them up: `1 << CMD_UPDATE` and so on.
pub(crate) const UPDATE: u8 = 1 << 2;
pub(crate) const INSERT: u8 = 1 << 3;
pub(crate) const DELETE: u8 = 1 << 4;
const ALL: u8 = UPDATE | INSERT | DELETE;

/// The type is erased: reading a view may read the catalogue again.
type Asked<'a> = std::pin::Pin<Box<dyn Future<Output = Result<Result<(Target, String), &'static str>, (&'static str, String)>> + Send + 'a>>;

/// One view.
#[derive(Debug, Clone, Default)]
struct Facts {
    /// The writes its `INSTEAD OF` triggers do.
    instead: u8,
    /// What it is written through to, with the column of that each of its own
    /// is; `None` for a view that is not updatable by itself.
    through: Option<(String, Vec<Option<String>>)>,
    columns: Vec<String>,
}

/// Every view of a database.
#[derive(Debug, Clone, Default)]
pub(crate) struct Writable(HashMap<String, Facts>);

impl Writable {
    pub(crate) async fn load(database: &Arc<Database>, views: &[ViewDef], tx: Option<TxId>) -> Result<Writable, String> {
        let mut out = HashMap::new();
        if views.is_empty() {
            return Ok(Writable(out));
        }
        let triggers = triggers::load(database, None, tx).await?;
        for view in views {
            // A materialized view takes nothing.
            if view.kind != ViewKind::View {
                out.insert(view.name.clone(), Facts::default());
                continue;
            }
            let instead = triggers
                .iter()
                .filter(|t| t.timing == Timing::Instead && t.table.eq_ignore_ascii_case(&view.name))
                .flat_map(|t| &t.events)
                .fold(0, |all, event| all | bit(event));
            // One whose query cannot be read any more takes no write.
            let asked: Asked<'_> = Box::pin(super::view_writes::target(database, view, Some(views), tx));
            let through = match asked.await {
                Ok(Ok((target, _))) => {
                    let columns = target.outputs.iter().map(|o| o.column().map(str::to_string));
                    Some((target.relation.clone(), columns.collect()))
                }
                _ => None,
            };
            let columns = view.columns.iter().map(|c| super::privilege_statements::stored_name(c)).collect();
            out.insert(view.name.clone(), Facts { instead, through, columns });
        }
        Ok(Writable(out))
    }

    /// The writes the triggers of `view` do.
    pub(crate) fn by_triggers(&self, view: &str) -> u8 {
        self.0.get(view).map_or(0, |f| f.instead)
    }

    /// The writes `relation` takes, a table or a view; with `triggers`, those
    /// that triggers do among them, and with `column`, of that column.
    pub(crate) fn events(&self, relation: &str, triggers: bool, column: Option<&str>) -> u8 {
        self.at(relation, triggers, column.map(|c| vec![c.to_string()]), 0)
    }

    /// [`Writable::events`] of the column at `position`, from 0.
    pub(crate) fn column_events(&self, relation: &str, triggers: bool, position: usize) -> u8 {
        let Some(facts) = self.0.get(relation) else { return ALL };
        // One it does not have is none that a write could name.
        self.events(relation, triggers, Some(facts.columns.get(position).map_or("", String::as_str)))
    }

    fn at(&self, relation: &str, triggers: bool, columns: Option<Vec<String>>, depth: usize) -> u8 {
        let Some(facts) = self.0.get(relation) else { return ALL };
        let own = if triggers { facts.instead } else { 0 };
        let Some((under, all)) = facts.through.as_ref().filter(|_| own != ALL && depth < 64) else { return own };
        let shown = facts.columns.iter().zip(all);
        let under_columns: Vec<String> = shown
            .filter(|(name, _)| columns.as_ref().is_none_or(|wanted| wanted.contains(name)))
            .filter_map(|(_, column)| column.clone())
            .collect();
        // Without a column to write only its rows can go.
        let by_itself = if under_columns.is_empty() { DELETE } else { ALL };
        own | (by_itself & self.at(under, triggers, Some(under_columns), depth + 1))
    }
}

/// Whether `events` hold both an UPDATE and a DELETE, which is what
/// PostgreSQL calls updatable.
pub(crate) fn updatable(events: u8) -> bool {
    events & (UPDATE | DELETE) == UPDATE | DELETE
}

fn bit(event: &Event) -> u8 {
    match event {
        Event::Insert => INSERT,
        Event::Update => UPDATE,
        Event::Delete => DELETE,
        Event::Truncate => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(instead: u8, through: Option<(&str, &[Option<&str>])>, columns: &[&str]) -> Facts {
        Facts {
            instead,
            through: through.map(|(under, all)| (under.to_string(), all.iter().map(|c| c.map(str::to_string)).collect())),
            columns: columns.iter().map(|c| c.to_string()).collect(),
        }
    }

    /// The answers are PostgreSQL 18's for the same views.
    #[test]
    fn events_follow_the_views_under_a_view() {
        let views = Writable(HashMap::from([
            ("av".to_string(), facts(0, Some(("t", &[Some("id"), Some("a"), None])), &["id", "x", "c"])),
            ("avc".to_string(), facts(0, Some(("av", &[Some("id")])), &["id"])),
            ("overc".to_string(), facts(0, Some(("av", &[Some("c")])), &["c"])),
            ("nov".to_string(), facts(0, Some(("t", &[None])), &["z"])),
            ("iv".to_string(), facts(INSERT, None, &["a", "n"])),
            ("oiv".to_string(), facts(0, Some(("iv", &[Some("a")])), &["a"])),
            ("uv".to_string(), facts(UPDATE | DELETE, None, &["a", "n"])),
            ("ouv".to_string(), facts(0, Some(("uv", &[Some("a")])), &["a"])),
            ("avt".to_string(), facts(ALL, Some(("t", &[Some("id"), None])), &["id", "y"])),
        ]));
        for (view, without, with) in
            [("t", 28, 28), ("av", 28, 28), ("avc", 28, 28), ("overc", 16, 16), ("nov", 16, 16), ("iv", 0, 8), ("oiv", 0, 8), ("uv", 0, 20), ("ouv", 0, 20), ("avt", 28, 28)]
        {
            assert_eq!(views.events(view, false, None), without, "{view}");
            assert_eq!(views.events(view, true, None), with, "{view} with triggers");
        }
        for (view, position, without, with) in [
            ("t", 0, true, true),
            ("av", 1, true, true),
            ("av", 2, false, false),
            ("avc", 0, true, true),
            ("avc", 1, false, false),
            ("avt", 1, false, true),
            ("iv", 0, false, false),
            ("uv", 1, false, true),
            ("ouv", 0, false, true),
        ] {
            assert_eq!(updatable(views.column_events(view, false, position)), without, "{view} {position}");
            assert_eq!(updatable(views.column_events(view, true, position)), with, "{view} {position} with triggers");
        }
    }
}

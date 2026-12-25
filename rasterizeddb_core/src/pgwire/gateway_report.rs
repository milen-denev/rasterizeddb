//! What a gateway's session holds, told to the gateway that asked for it
//! (`rasterizeddb_router::rshard`, "What a session holds").
//!
//! The gateway keeps a client's connection through a restart of the shard and
//! opens another session there for it. The settings and the `PREPARE`d
//! statements it gives that session again, as they were last told here;
//! nothing can give it a temporary table, an advisory lock or a cursor, so a
//! client that had one is told its connection ended, and not that a table it
//! made does not exist.
//!
//! Told after each answer that ended outside a transaction, and only what
//! changed: a session that sets nothing pays a look at its flags. The values
//! can be a customer's own data and are never logged.

use super::*;
use rasterizeddb_router::rshard::{REPORTED_TEXT, SESSION_PREPARED, SESSION_SET, SESSION_STATE, prepared_report};
use std::collections::BTreeMap;

/// A report's name and value.
pub(crate) type Report = (&'static str, String);

/// What the gateway was last told.
#[derive(Default)]
pub(super) struct Told {
    letters: String,
    settings: BTreeMap<String, String>,
    /// The prepared statements by name, each with its text's hash.
    prepared: HashMap<String, u64>,
    /// [`SessionState::prepared_changes`] when they were looked at.
    prepared_at: u64,
    /// A setting may have changed since.
    settings_due: bool,
    /// One of them cannot be told: the session cannot be made again.
    setting_kept_back: bool,
    prepared_kept_back: bool,
}

/// The session's own settings: each that is not what a new session of the
/// same login has, as the value of a `SET`.
fn settings_of(state: &SessionState) -> BTreeMap<String, String> {
    let (statement_timeout, lock_timeout, shape_change, memory, _, login) = state.startup_settings;
    let mut out: BTreeMap<String, String> = state.settings.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let on_off = |on: bool| if on { "on" } else { "off" }.to_string();
    let mut put = |changed: bool, name: &str, value: String| {
        if changed {
            out.insert(name.to_string(), value);
        }
    };
    put(
        state.default_isolation != IsolationLevel::default(),
        "default_transaction_isolation",
        show_parameter(state, "default_transaction_isolation").unwrap_or_default(),
    );
    put(state.default_read_only, "default_transaction_read_only", "on".to_string());
    // (0 is no limit, as none is.)
    put(state.statement_timeout_ms != statement_timeout, "statement_timeout", format!("{}ms", state.statement_timeout_ms.unwrap_or(0)));
    put(state.lock_timeout_ms != lock_timeout, "lock_timeout", format!("{}ms", state.lock_timeout_ms.unwrap_or(0)));
    if let Some(bytes) = state.statement_memory {
        put(state.statement_memory != memory, "statement_memory", format_memory_setting(bytes));
    }
    put(state.partition_trace, "partition_trace", "on".to_string());
    if let Some(on) = state.synchronous_commit {
        put(state.synchronous_commit != login.synchronous_commit, "synchronous_commit", on_off(on));
    }
    put(
        state.idle_in_transaction_timeout != login.idle_in_transaction.unwrap_or(state.limits.idle_in_transaction_session_timeout),
        "idle_in_transaction_session_timeout",
        format!("{}ms", state.idle_in_transaction_timeout.as_millis()),
    );
    put(
        state.idle_session_timeout != login.idle_session.unwrap_or(state.limits.idle_session_timeout),
        "idle_session_timeout",
        format!("{}ms", state.idle_session_timeout.as_millis()),
    );
    put(state.shape_change != shape_change.unwrap_or_default(), ShapeChangeMode::SETTING, state.shape_change.name().to_string());
    put(state.session_user.is_some(), "role", state.principal.name.clone());
    out
}

/// Whether a report can carry `text`.
fn carried(text: &str) -> bool {
    text.len() <= REPORTED_TEXT && !text.contains('\0')
}

fn text_of(name: &str, prepared: &sql_prepare::Prepared) -> String {
    let types = if prepared.types.is_empty() { String::new() } else { format!(" ({})", prepared.types.join(", ")) };
    // (A name here holds no quote: `sql_prepare` reads none in one.)
    format!("PREPARE \"{name}\"{types} AS {}", prepared.body)
}

impl Told {
    /// What of the session differs from what was told, which it now is.
    /// `state` is `None` for a native session that keeps nothing; `temporary`:
    /// it has a temporary table. In a transaction the settings and the
    /// statements wait for its end: a rollback puts settings back.
    fn changed(&mut self, state: Option<&SessionState>, temporary: bool) -> Vec<Report> {
        let mut out = Vec::new();
        if state.is_none_or(|s| s.transaction.is_none()) {
            if std::mem::take(&mut self.settings_due) {
                self.settings_changed(state.map(settings_of).unwrap_or_default(), &mut out);
            }
            let at = state.map_or(0, |s| s.prepared_changes);
            if self.prepared_at != at {
                self.prepared_at = at;
                self.prepared_changed(state, &mut out);
            }
        }
        let mut letters = String::new();
        if temporary {
            letters.push('t');
        }
        if state.is_some_and(|s| s.advisory.holds_session_lock()) {
            letters.push('l');
        }
        if state.is_some_and(|s| s.cursors.outlives_its_block()) {
            letters.push('h');
        }
        if self.setting_kept_back || self.prepared_kept_back {
            letters.push('p');
        }
        if letters != self.letters {
            out.push((SESSION_STATE, letters.clone()));
            self.letters = letters;
        }
        out
    }

    /// [`Self::changed`] of a native connection between two of its requests:
    /// its state is let go once nothing of it lasts, so nothing marks what
    /// changed, and the few settings of one that keeps some are compared.
    pub(super) fn native(&mut self, state: Option<&SessionState>, temporary: bool) -> Vec<Report> {
        self.settings_due = state.is_some() || !self.settings.is_empty();
        self.changed(state, temporary)
    }

    fn settings_changed(&mut self, now: BTreeMap<String, String>, out: &mut Vec<Report>) {
        self.setting_kept_back = false;
        for name in self.settings.keys().filter(|name| !now.contains_key(*name)) {
            out.push((SESSION_SET, name.clone()));
        }
        for (name, value) in &now {
            if !carried(value) {
                self.setting_kept_back = true;
            } else if self.settings.get(name) != Some(value) {
                out.push((SESSION_SET, format!("{name}={value}")));
            }
        }
        self.settings = now;
    }

    fn prepared_changed(&mut self, state: Option<&SessionState>, out: &mut Vec<Report>) {
        self.prepared_kept_back = false;
        let before = std::mem::take(&mut self.prepared);
        if let Some(state) = state {
            for (name, statement) in &state.sql_prepared {
                let text = text_of(name, statement);
                let hash = rasterizeddb_router::xxh64::xxh64(text.as_bytes(), 0);
                if !carried(&text) {
                    self.prepared_kept_back = true;
                } else if before.get(name) != Some(&hash) {
                    out.push((SESSION_PREPARED, prepared_report(name, &text)));
                }
                self.prepared.insert(name.clone(), hash);
            }
        }
        for name in before.keys().filter(|name| !self.prepared.contains_key(*name)) {
            out.push((SESSION_PREPARED, prepared_report(name, "")));
        }
    }
}

impl SessionState {
    /// A setting of the session's changed, or went back.
    pub(super) fn settings_to_tell(&mut self) {
        if let Some(told) = self.gateway_told.as_mut() {
            told.settings_due = true;
        }
    }

    /// Leaves what changed for the shard to send with the answer that ends
    /// now ([`crate::core::cancel::SessionCancel::take_reports`]).
    pub(super) fn tell_gateway(&mut self) {
        let Some(mut told) = self.gateway_told.take() else { return };
        // One whose table is gone (a rolled back create, a dropped one) is
        // forgotten later.
        let database = self.catalog.get(&self.database_name);
        let temporary = match &database {
            Some(database) => {
                self.temp_tables.iter().any(|t| database.has_table(&t.real))
                    || !super::temp_sequences::made(database, self.temp_session).is_empty()
            }
            None => !self.temp_tables.is_empty(),
        };
        let reports = told.changed(Some(&*self), temporary);
        self.gateway_told = Some(told);
        if !reports.is_empty()
            && let Some(session) = current_session_cancel()
        {
            session.report(reports);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(of: &[(&str, &str)]) -> BTreeMap<String, String> {
        of.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn only_what_changed_of_the_settings_is_told() {
        let mut told = Told::default();
        let mut say = |now: &[(&str, &str)]| {
            let mut out = Vec::new();
            told.settings_changed(settings(now), &mut out);
            out.into_iter().map(|(_, v)| v).collect::<Vec<_>>()
        };
        assert_eq!(say(&[("app.org", "7"), ("role", "x")]), ["app.org=7", "role=x"]);
        assert_eq!(say(&[("app.org", "7"), ("role", "x")]), Vec::<String>::new());
        assert_eq!(say(&[("app.org", "a=b"), ("role", "x")]), ["app.org=a=b"]);
        assert_eq!(say(&[]), ["app.org", "role"]);
    }

    #[test]
    fn a_value_no_report_carries_is_said_to_be_there() {
        let mut told = Told::default();
        let long = "x".repeat(REPORTED_TEXT + 1);
        let mut out = Vec::new();
        told.settings_changed(settings(&[("app.long", &long)]), &mut out);
        assert!(out.is_empty());
        assert_eq!(told.changed(None, false), [(SESSION_STATE, "p".to_string())]);
        told.settings_due = true;
        // Gone again.
        assert_eq!(told.changed(None, false), [(SESSION_SET, "app.long".to_string()), (SESSION_STATE, String::new())]);
        assert!(told.changed(None, false).is_empty());
    }

    #[test]
    fn a_temporary_table_is_told_once_and_when_it_is_gone() {
        let mut told = Told::default();
        assert!(told.changed(None, false).is_empty());
        assert_eq!(told.changed(None, true), [(SESSION_STATE, "t".to_string())]);
        assert!(told.changed(None, true).is_empty());
        assert_eq!(told.changed(None, false), [(SESSION_STATE, String::new())]);
    }

    #[test]
    fn a_prepared_statement_is_written_as_it_is_read() {
        let made = |sql: &str| match sql_prepare::parse(sql) {
            Some(Ok(sql_prepare::SqlPrepare::Prepare { name, types, body })) => (name, types, body),
            other => panic!("{other:?}"),
        };
        for sql in ["PREPARE q AS SELECT 1", "prepare \"Q x\" (int, varchar(3)) as SELECT $1, ';', $2 -- end"] {
            let (name, types, body) = made(sql);
            let text = text_of(&name, &sql_prepare::Prepared { types: types.clone(), body: body.as_str().into(), _kept: None, made: None });
            assert_eq!(made(&text), (name, types, body), "{text}");
        }
    }
}

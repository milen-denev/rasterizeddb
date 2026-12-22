//! The FUNCTIONS page: the database's own functions, procedures and
//! triggers, and a form that writes a new one in SQL, PL/pgSQL or (on
//! RasterizedDB) JavaScript.

use iced::Task;
use iced::widget::text_editor;

use crate::app::{Message, Refresh, Status, Studio};
use crate::dialect::quote_ident;
use crate::model::{Flavor, Grid};

/// The routines somebody made. RasterizedDB has no `pg_language`, so the
/// language is read from its number there.
pub fn routines_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => {
            "SELECT p.oid, p.proname, p.prokind, p.prolang AS language, p.prosrc, \
             pg_get_function_arguments(p.oid) AS arguments, pg_get_function_result(p.oid) AS result \
             FROM pg_proc p WHERE p.pronamespace = 2200 ORDER BY p.proname"
        }
        Flavor::Postgres => {
            "SELECT p.oid::text AS oid, p.proname, p.prokind::text AS prokind, l.lanname AS language, p.prosrc, \
             pg_get_function_arguments(p.oid) AS arguments, pg_get_function_result(p.oid) AS result \
             FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang \
             WHERE n.nspname = 'public' AND NOT EXISTS (SELECT 1 FROM pg_depend d \
             WHERE d.objid = p.oid AND d.deptype = 'e') ORDER BY p.proname"
        }
    }
}

/// The triggers somebody made. The table and the function are joined here:
/// one query for both servers.
pub const TRIGGERS_SQL: &str = "SELECT t.tgname, c.relname, p.proname, t.tgtype, t.tgenabled \
     FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_proc p ON p.oid = t.tgfoid \
     WHERE NOT t.tgisinternal ORDER BY c.relname, t.tgname";

pub const JS_ENABLED_KEY: &str = "js.enabled";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Language {
    #[default]
    Sql,
    PlPgSql,
    /// RasterizedDB, while `js.enabled` is on.
    JavaScript,
}

impl Language {
    pub const ALL: [Language; 3] = [Language::Sql, Language::PlPgSql, Language::JavaScript];

    pub fn label(&self) -> &'static str {
        match self {
            Language::Sql => "SQL",
            Language::PlPgSql => "PL/PGSQL",
            Language::JavaScript => "JAVASCRIPT",
        }
    }

    fn keyword(&self) -> &'static str {
        match self {
            Language::Sql => "sql",
            Language::PlPgSql => "plpgsql",
            Language::JavaScript => "javascript",
        }
    }

    /// A body to start from, which runs as it is.
    fn template(&self, trigger: bool) -> &'static str {
        match (self, trigger) {
            (Language::Sql, _) => "SELECT a + 1",
            (Language::PlPgSql, false) => "BEGIN\n  RETURN a + 1;\nEND",
            (Language::PlPgSql, true) => "BEGIN\n  RETURN NEW;\nEND",
            (Language::JavaScript, false) => {
                "// NULL arrives as null; a bigint past 2^53 as a BigInt.\nif (a === null) return null;\nreturn a + 1;"
            }
            (Language::JavaScript, true) => {
                "// Return NEW as it is to be written, or null to skip the row.\nif (TG_OP === 'DELETE') return OLD;\nreturn NEW;"
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Routine {
    pub name: String,
    pub procedure: bool,
    pub language: String,
    pub arguments: String,
    pub result: String,
    pub source: String,
}

impl Routine {
    pub fn signature(&self) -> String {
        format!("{}({})", self.name, self.arguments)
    }

    /// The arguments as `DROP` takes them: named or not, without their
    /// defaults, and without what is only returned.
    fn drop_arguments(&self) -> Vec<String> {
        crate::analytics::split_list(&self.arguments)
            .into_iter()
            .map(|a| a.split(" DEFAULT ").next().unwrap_or_default().trim().to_string())
            .filter(|a| {
                let first = a.split_whitespace().next().unwrap_or_default();
                !first.eq_ignore_ascii_case("OUT") && !first.eq_ignore_ascii_case("TABLE")
            })
            .collect()
    }

    pub fn drop_sql(&self) -> String {
        format!(
            "DROP {} {}({})",
            if self.procedure { "PROCEDURE" } else { "FUNCTION" },
            quote_ident(&self.name),
            self.drop_arguments().join(", ")
        )
    }

    /// The statement that would make it again, for the editor.
    pub fn create_sql(&self) -> String {
        format!(
            "CREATE OR REPLACE {} {}({}){} LANGUAGE {} AS {}",
            if self.procedure { "PROCEDURE" } else { "FUNCTION" },
            quote_ident(&self.name),
            self.arguments,
            if self.procedure || self.result.is_empty() { String::new() } else { format!(" RETURNS {}", self.result) },
            self.language,
            dollar_quoted(&self.source)
        )
    }
}

/// `text` between dollar quotes it does not hold itself.
fn dollar_quoted(text: &str) -> String {
    let mut tag = String::new();
    while text.contains(&format!("${tag}$")) {
        tag.push('q');
    }
    format!("${tag}$\n{}\n${tag}$;", text.trim_matches('\n'))
}

/// Whether a body is a SQL statement: a SQL function's is one from its first
/// word on, and no JavaScript begins with any of these.
fn starts_as_sql(source: &str) -> bool {
    const VERBS: [&str; 10] =
        ["SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "VALUES", "TABLE", "MERGE", "CALL", "BEGIN"];
    let lexed = crate::sqllex::lex(source);
    let first = lexed.tokens.iter().find(|t| t.token.kind != crate::sqllex::Kind::Comment);
    first.is_none_or(|t| {
        let word = lexed.text(t);
        word == "(" || VERBS.iter().any(|v| word.eq_ignore_ascii_case(v))
    })
}

pub fn parse_routines(grid: &Grid) -> Vec<Routine> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().to_string();
    (0..grid.rows.len())
        .map(|row| {
            let source = text(row, "prosrc");
            let language = text(row, "language");
            Routine {
                name: text(row, "proname"),
                procedure: text(row, "prokind").trim() == "p",
                language: match language.trim() {
                    "13000" => "plpgsql".to_string(),
                    // RasterizedDB files a JavaScript function as SQL too,
                    // so what it says decides.
                    "14" => (if starts_as_sql(&source) { "sql" } else { "javascript" }).to_string(),
                    other => other.to_string(),
                },
                arguments: text(row, "arguments"),
                result: text(row, "result"),
                source,
            }
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Trigger {
    pub name: String,
    pub table: String,
    pub function: String,
    pub when: String,
    pub enabled: bool,
}

/// `BEFORE INSERT OR UPDATE, each row` from `pg_trigger.tgtype`.
pub fn trigger_when(tgtype: u64) -> String {
    let timing = if tgtype & 64 != 0 {
        "INSTEAD OF"
    } else if tgtype & 2 != 0 {
        "BEFORE"
    } else {
        "AFTER"
    };
    let events: Vec<&str> = [(4, "INSERT"), (16, "UPDATE"), (8, "DELETE"), (32, "TRUNCATE")]
        .into_iter()
        .filter(|(bit, _)| tgtype & bit != 0)
        .map(|(_, event)| event)
        .collect();
    format!("{timing} {}, each {}", events.join(" OR "), if tgtype & 1 != 0 { "row" } else { "statement" })
}

pub fn parse_triggers(grid: &Grid) -> Vec<Trigger> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    (0..grid.rows.len())
        .map(|row| Trigger {
            name: text(row, "tgname"),
            table: text(row, "relname"),
            function: text(row, "proname"),
            when: trigger_when(grid.number(row, "tgtype").unwrap_or(0)),
            enabled: text(row, "tgenabled") != "D",
        })
        .collect()
}

pub fn drop_trigger_sql(trigger: &Trigger) -> String {
    format!("DROP TRIGGER {} ON {}", quote_ident(&trigger.name), quote_ident(&trigger.table))
}

/// The new-function form.
#[derive(Debug)]
pub struct Form {
    pub name: String,
    pub arguments: String,
    pub returns: String,
    pub language: Language,
    /// A trigger function, and the table and events its trigger is made on.
    pub trigger: bool,
    pub table: Option<String>,
    pub before: bool,
    pub events: [bool; 3],
    pub body: text_editor::Content,
}

pub const EVENTS: [&str; 3] = ["INSERT", "UPDATE", "DELETE"];

impl Default for Form {
    fn default() -> Self {
        Form {
            name: String::new(),
            arguments: "a int".to_string(),
            returns: "int".to_string(),
            language: Language::Sql,
            trigger: false,
            table: None,
            before: true,
            events: [true, true, false],
            body: text_editor::Content::with_text(Language::Sql.template(false)),
        }
    }
}

impl Form {
    /// Puts the starting body in place while nobody has changed it.
    fn restart_body(&mut self, was: (Language, bool)) {
        if self.body.text().trim() == was.0.template(was.1).trim() || self.body.text().trim().is_empty() {
            self.body = text_editor::Content::with_text(self.language.template(self.trigger));
        }
    }

    pub fn sql(&self) -> Result<String, String> {
        let name = self.name.trim();
        if name.is_empty() {
            return Err("the function needs a name".to_string());
        }
        if self.body.text().trim().is_empty() {
            return Err("the function needs a body".to_string());
        }
        if self.trigger && self.language == Language::Sql {
            return Err("a trigger function is written in PL/pgSQL or JavaScript".to_string());
        }
        if !self.trigger && self.returns.trim().is_empty() {
            return Err("say what it returns; `void` for nothing".to_string());
        }
        let (arguments, returns) =
            if self.trigger { ("", "trigger") } else { (self.arguments.trim(), self.returns.trim()) };
        let mut sql = format!(
            "CREATE OR REPLACE FUNCTION {}({arguments}) RETURNS {returns} LANGUAGE {} AS {}",
            quote_ident(name),
            self.language.keyword(),
            dollar_quoted(&self.body.text())
        );
        if self.trigger
            && let Some(table) = &self.table
        {
            let events: Vec<&str> =
                EVENTS.into_iter().zip(self.events).filter(|(_, on)| *on).map(|(event, _)| event).collect();
            if events.is_empty() {
                return Err("pick what the trigger is run by: INSERT, UPDATE or DELETE".to_string());
            }
            sql.push_str(&format!(
                "\nCREATE TRIGGER {} {} {} ON {} FOR EACH ROW EXECUTE FUNCTION {}();",
                quote_ident(&format!("{table}_{name}")),
                if self.before { "BEFORE" } else { "AFTER" },
                events.join(" OR "),
                quote_ident(table),
                quote_ident(name)
            ));
        }
        Ok(sql)
    }
}

/// Whether JavaScript functions can be made here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JavaScript {
    /// PostgreSQL, or a server from before them.
    #[default]
    Absent,
    /// The build leaves them out.
    NotBuilt,
    Off,
    On,
}

impl JavaScript {
    /// From the value `SHOW CONFIG` gives `js.enabled`.
    pub fn of(value: Option<&str>) -> Self {
        match value.map(|v| v.trim().to_ascii_lowercase()) {
            None => JavaScript::Absent,
            Some(v) if matches!(v.as_str(), "true" | "on" | "1") => JavaScript::On,
            Some(v) if matches!(v.as_str(), "false" | "off" | "0") => JavaScript::Off,
            Some(_) => JavaScript::NotBuilt,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    pub routines: Vec<Routine>,
    pub routines_error: Option<String>,
    pub triggers: Vec<Trigger>,
}

#[derive(Debug, Default)]
pub struct Page {
    pub snapshot: Option<Snapshot>,
    pub picked: Option<String>,
    /// The new-function form, while it is open.
    pub form: Option<Form>,
}

#[derive(Debug, Clone)]
pub enum Msg {
    Reload,
    Loaded(Box<Snapshot>),
    Pick(String),
    /// The picked function's statement, in an editor tab.
    Edit,
    EnableJs(bool),
    OpenForm(bool),
    Name(String),
    Arguments(String),
    Returns(String),
    Language(Language),
    Trigger(bool),
    Table(String),
    Before(bool),
    Event(usize, bool),
    Body(text_editor::Action),
    Create,
}

impl Studio {
    /// Where JavaScript functions stand, from the configuration the console
    /// has loaded.
    pub fn javascript(&self) -> JavaScript {
        JavaScript::of(
            self.config
                .iter()
                .find(|e| format!("{}.{}", e.section, e.key) == JS_ENABLED_KEY || e.key == JS_ENABLED_KEY)
                .map(|e| e.value.as_str()),
        )
    }

    pub(crate) fn load_functions(&self) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        Task::perform(
            async move {
                let mut snapshot = Snapshot::default();
                match session.query(routines_sql(session.flavor)).await {
                    Ok(grid) => snapshot.routines = parse_routines(&grid),
                    Err(e) => snapshot.routines_error = Some(e),
                }
                if let Ok(grid) = session.query(TRIGGERS_SQL).await {
                    snapshot.triggers = parse_triggers(&grid);
                }
                Box::new(snapshot)
            },
            |snapshot| Message::Functions(Msg::Loaded(snapshot)),
        )
    }

    pub(crate) fn update_functions(&mut self, msg: Msg) -> Task<Message> {
        // What only the form takes.
        if let Some(form) = &mut self.functions.form {
            let was = (form.language, form.trigger);
            match &msg {
                Msg::Name(v) => form.name = v.clone(),
                Msg::Arguments(v) => form.arguments = v.clone(),
                Msg::Returns(v) => form.returns = v.clone(),
                Msg::Language(language) => {
                    form.language = *language;
                    form.restart_body(was);
                }
                Msg::Trigger(on) => {
                    form.trigger = *on;
                    if *on && form.language == Language::Sql {
                        form.language = Language::PlPgSql;
                    }
                    form.restart_body(was);
                }
                Msg::Table(table) => form.table = Some(table.clone()),
                Msg::Before(before) => form.before = *before,
                Msg::Event(at, on) => form.events[*at] = *on,
                Msg::Body(action) => form.body.perform(action.clone()),
                _ => {}
            }
        }
        match msg {
            Msg::Reload => self.load_functions(),
            Msg::Loaded(snapshot) => {
                let page = &mut self.functions;
                if !snapshot.routines.iter().any(|r| Some(r.signature()) == page.picked) {
                    page.picked = snapshot.routines.first().map(Routine::signature);
                }
                page.snapshot = Some(*snapshot);
                Task::none()
            }
            Msg::Pick(signature) => {
                self.functions.picked = Some(signature);
                Task::none()
            }
            Msg::Edit => {
                let Some(routine) = self.functions.routine() else { return Task::none() };
                let (name, sql) = (routine.name.clone(), routine.create_sql());
                self.open_doc(Some(name), None, &sql);
                self.tab = crate::app::Tab::Query;
                Task::none()
            }
            Msg::EnableJs(on) => self.update(Message::Confirm {
                title: if on { "Turn JavaScript functions on" } else { "Turn JavaScript functions off" }.to_string(),
                body: if on {
                    "Anyone who may create a function can then write one in JavaScript, and calls run on the \
                     server under its memory and time limits. The feature is a preview."
                } else {
                    "Statements that call a JavaScript function fail until it is turned on again."
                }
                .to_string(),
                statement: format!("SET CONFIG {JS_ENABLED_KEY} = {}", if on { "on" } else { "off" }),
                refresh: Refresh::Functions,
            }),
            Msg::OpenForm(open) => {
                self.functions.form = open.then(Form::default);
                Task::none()
            }
            Msg::Create => {
                let Some(form) = &self.functions.form else { return Task::none() };
                match form.sql() {
                    Ok(sql) => self.statement(sql, Refresh::Functions),
                    Err(why) => {
                        self.status = Status::Failed(why);
                        Task::none()
                    }
                }
            }
            _ => Task::none(),
        }
    }
}

impl Page {
    pub fn routine(&self) -> Option<&Routine> {
        self.snapshot.as_ref()?.routines.iter().find(|r| Some(r.signature()) == self.picked)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trigger_s_type_is_read_out() {
        // BEFORE | ROW | INSERT | UPDATE
        assert_eq!(trigger_when(1 | 2 | 4 | 16), "BEFORE INSERT OR UPDATE, each row");
        assert_eq!(trigger_when(8), "AFTER DELETE, each statement");
    }

    #[test]
    fn a_body_that_is_no_statement_is_javascript() {
        assert!(starts_as_sql("SELECT a + 1"));
        assert!(starts_as_sql("-- adds\n  with x as (select 1) select * from x"));
        assert!(!starts_as_sql("return a + 1"));
        assert!(!starts_as_sql("if (a === null) return null;"));
        assert!(!starts_as_sql("// adds one\nreturn a + 1;"));
    }

    #[test]
    fn a_drop_names_the_arguments_without_their_defaults() {
        let routine = Routine {
            name: "f".into(),
            arguments: "a int, b numeric(10,2) DEFAULT 1, OUT c text, double precision".into(),
            ..Routine::default()
        };
        assert_eq!(routine.drop_sql(), "DROP FUNCTION \"f\"(a int, b numeric(10,2), double precision)");
    }

    #[test]
    fn a_body_with_dollars_gets_another_tag() {
        assert_eq!(dollar_quoted("return 1"), "$$\nreturn 1\n$$;");
        assert_eq!(dollar_quoted("a $$ b"), "$q$\na $$ b\n$q$;");
    }

    #[test]
    fn a_function_is_written_with_its_trigger() {
        let mut form = Form { name: "stamp".into(), trigger: true, ..Form::default() };
        assert!(form.sql().is_err(), "SQL cannot be a trigger");
        form.language = Language::JavaScript;
        form.restart_body((Language::Sql, false));
        form.table = Some("items".into());
        let sql = form.sql().unwrap();
        assert!(sql.starts_with("CREATE OR REPLACE FUNCTION \"stamp\"() RETURNS trigger LANGUAGE javascript AS $$\n"));
        assert!(sql.ends_with(
            "CREATE TRIGGER \"items_stamp\" BEFORE INSERT OR UPDATE ON \"items\" FOR EACH ROW EXECUTE FUNCTION \"stamp\"();"
        ));
        assert_eq!(crate::sqllex::statements(&sql).len(), 2);
        form.events = [false; 3];
        assert!(form.sql().is_err());
    }

    #[test]
    fn a_body_somebody_wrote_is_left_alone() {
        let mut form = Form::default();
        form.language = Language::PlPgSql;
        form.restart_body((Language::Sql, false));
        assert!(form.body.text().starts_with("BEGIN"));
        form.body = text_editor::Content::with_text("mine");
        form.language = Language::JavaScript;
        form.restart_body((Language::PlPgSql, false));
        assert_eq!(form.body.text().trim(), "mine");
    }

    #[test]
    fn the_switch_is_read_as_the_server_writes_it() {
        assert_eq!(JavaScript::of(None), JavaScript::Absent);
        assert_eq!(JavaScript::of(Some("not built")), JavaScript::NotBuilt);
        assert_eq!(JavaScript::of(Some("off")), JavaScript::Off);
        assert_eq!(JavaScript::of(Some("true")), JavaScript::On);
    }
}

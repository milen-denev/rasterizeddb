//! A prepared keyed write runs from the text the statement path made of it
//! before, with this execution's values put in.
//!
//! Every `Execute` of a prepared `UPDATE` or `DELETE` had its
//! values written into the statement's text and that text taken through the
//! whole statement path: some hundred probes and rewrites, most of them
//! asking whether it is some other kind of statement. For the writes an
//! application repeats (`UPDATE t SET n = n + $1 WHERE id = $2`) that path
//! was about two fifths of the statement's processor time, and it hands the
//! executor the same text every time but for the values.
//!
//! So that text is learned. A statement qualifies by its own text alone
//! ([`shape_allows`]: one table, plain assignments and equalities, every
//! value a parameter, nothing that calls or nests). Two executions run the
//! text path and keep what it handed the executor; when the second's is the
//! first's with only the values exchanged, the statement has a
//! [`Template`], and later executions hand the executor the template with
//! their values in ([`Template::render`]), from the top of the statement
//! path. Anything the path does to the text for the table it names (a row
//! version column, a view's expansion) is in the template; anything it does
//! by the values is not, so a statement whose handed text differs by more
//! than its values never gets one.
//!
//! Values are learned by class ([`class_of`]): a template is kept for each
//! combination of classes, and a value of no class (a `NULL`, a fraction, a
//! text with a quote in it) runs as text.
//!
//! What can change with no change of schema is asked on every execution,
//! where the run is chosen (`pgwire::execute_watched`): the role's
//! privileges, row-level security, triggers, a temporary table of the name,
//! a read-only transaction. A schema change starts the learning over.
//!
//! Off with `RDB_LEARNED_WRITES=0`.

use std::sync::atomic::AtomicU64;

/// Executions answered from a template.
pub static RUNS: AtomicU64 = AtomicU64::new(0);

/// Most class combinations a statement keeps a template for.
const TEMPLATES_MAX: usize = 8;

pub(super) fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_LEARNED_WRITES").map_or(true, |v| v != "0"))
}

/// The kind of write a template hands the executor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Update,
    Delete,
}

/// What a watched text run left at the hand-off to the executor.
#[derive(Debug)]
pub(super) enum Capture {
    /// Nothing handed over yet. The statement watched, and whether the
    /// statement path has been entered with it.
    Armed(String, bool),
    /// One write, handed over as this text.
    Took(Kind, String),
    /// Something else was handed over, more than one statement was, or
    /// another statement went down the statement path (one the engine runs
    /// for this one: a trigger's body, a catalogue's upkeep).
    Spoiled,
}

impl Capture {
    pub(super) fn watching(stmt: &str) -> Capture {
        Capture::Armed(stmt.to_string(), false)
    }

    /// Notes a statement entering the statement path.
    pub(super) fn entered(&mut self, stmt: &str) {
        match self {
            Capture::Armed(watched, entered) if !*entered && watched == stmt => *entered = true,
            _ => *self = Capture::Spoiled,
        }
    }

    /// Notes one hand-off to the executor.
    pub(super) fn hand_off(&mut self, write: Option<(Kind, &str)>) {
        *self = match (&*self, write) {
            (Capture::Armed(_, true), Some((kind, text))) => Capture::Took(kind, text.to_string()),
            _ => Capture::Spoiled,
        };
    }
}

/// How a value stands in the text handed to the executor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Form {
    /// As it stood in the statement.
    Verbatim,
    /// A quoted number with its quotes taken off.
    Unquoted,
}

/// The handed-over text of a statement, cut at its values.
#[derive(Debug)]
pub(super) struct Template {
    kind: Kind,
    /// The text between the values: one more piece than there are slots.
    parts: Vec<String>,
    /// The parameter each gap takes, and how.
    slots: Vec<(usize, Form)>,
}

impl Template {
    pub(super) fn kind(&self) -> Kind {
        self.kind
    }

    /// The text to hand the executor for these values.
    pub(super) fn render(&self, literals: &[String]) -> String {
        let room: usize = self.parts.iter().map(String::len).sum::<usize>() + literals.iter().map(String::len).sum::<usize>();
        let mut out = String::with_capacity(room);
        for (part, (param, form)) in self.parts.iter().zip(&self.slots) {
            out.push_str(part);
            out.push_str(formed(&literals[*param], *form));
        }
        out.push_str(self.parts.last().map(String::as_str).unwrap_or(""));
        out
    }
}

fn formed(literal: &str, form: Form) -> &str {
    match form {
        Form::Verbatim => literal,
        Form::Unquoted => &literal[1..literal.len() - 1],
    }
}

/// How many executions a class combination is watched for before it is
/// left to the text path (a value that never changes is never shown).
const WATCHED_MAX: u8 = 32;
/// How many first runs may be given up for a later one.
const REPLACED_MAX: u8 = 4;

/// One class combination's state.
#[derive(Debug)]
enum Slot {
    /// One execution's values and the text it handed over; which values a
    /// later execution has shown to stand where the template has them (one
    /// that came with another value there); how many executions were watched.
    Seen(Vec<String>, Kind, String, Vec<bool>, u8),
    Ready(Template),
    /// The handed-over text was not the first one's with other values.
    Refused,
}

/// A prepared statement's learned writes.
#[derive(Debug, Default)]
pub(super) struct Learned {
    /// `None` until the statement's text was judged.
    allowed: Option<bool>,
    /// The schema generation the templates were learned at.
    generation: u64,
    by_classes: Vec<(Vec<u8>, Slot)>,
    /// The values that stand for an enum's label, with its labels, as they
    /// were at a generation: one that is none is the text path's to refuse.
    labels: Option<(u64, Vec<(usize, Vec<String>)>)>,
}

/// What to do with one execution.
pub(super) enum Step<'l> {
    /// Hand the executor this.
    Run(&'l Template),
    /// Run the text and report what it handed over ([`Learned::taught`]).
    Watch,
    Text,
}

impl Learned {
    /// Whether one of `literals` is no label of the enum column it is
    /// compared with or assigned to.
    pub(super) fn breaks_a_label(
        &mut self,
        database: &crate::core::database::Database,
        sql: &str,
        generation: u64,
        literals: &[String],
    ) -> bool {
        use crate::core::rql::user_types;
        if database.types.is_empty() {
            return false;
        }
        if self.labels.as_ref().is_none_or(|(at, _)| *at != generation) {
            self.labels = Some((generation, user_types::labelled_params(database, sql)));
        }
        self.labels.as_ref().is_some_and(|(_, labels)| user_types::breaks_a_label(labels, literals))
    }

    /// The step for an execution of `sql` (its values as `$n`) with these
    /// values' literals.
    pub(super) fn step(&mut self, sql: &str, generation: u64, literals: &[String]) -> Step<'_> {
        if !*self.allowed.get_or_insert_with(|| shape_allows(sql)) {
            return Step::Text;
        }
        if self.generation != generation {
            self.generation = generation;
            self.by_classes.clear();
        }
        let Some(classes) = literals.iter().map(|l| class_of(l)).collect::<Option<Vec<u8>>>() else {
            return Step::Text;
        };
        match self.by_classes.iter().position(|(c, _)| *c == classes) {
            Some(at) => match &self.by_classes[at].1 {
                Slot::Ready(template) => Step::Run(template),
                Slot::Seen(..) => Step::Watch,
                Slot::Refused => Step::Text,
            },
            None if self.by_classes.len() < TEMPLATES_MAX => Step::Watch,
            None => Step::Text,
        }
    }

    /// A watched run's result: `capture` is what it handed the executor,
    /// `None` when it failed or handed over anything but one write.
    pub(super) fn taught(&mut self, generation: u64, literals: &[String], capture: Option<(Kind, String)>) {
        if self.generation != generation {
            return;
        }
        let Some(classes) = literals.iter().map(|l| class_of(l)).collect::<Option<Vec<u8>>>() else {
            return;
        };
        let at = self.by_classes.iter().position(|(c, _)| *c == classes);
        let Some((kind, text)) = capture else {
            // A failed statement teaches nothing and costs nothing learned.
            return;
        };
        let next = match at.map(|at| &self.by_classes[at].1) {
            Some(Slot::Seen(first, first_kind, first_text, shown, watched)) => {
                // A value's place is only shown by a run that came with
                // another value there: a run that repeats one says nothing
                // of it, and the statement stays watched until every place
                // was shown, or it was watched long enough.
                match learn(*first_kind, first, first_text, kind, literals, &text) {
                    Some(template) => {
                        let shown: Vec<bool> =
                            shown.iter().zip(first.iter().zip(literals)).map(|(s, (a, b))| *s || a != b).collect();
                        if shown.iter().all(|s| *s) {
                            Slot::Ready(template)
                        } else if *watched >= WATCHED_MAX {
                            Slot::Refused
                        } else {
                            Slot::Seen(first.clone(), *first_kind, first_text.clone(), shown, watched + 1)
                        }
                    }
                    // The first run's values could not be placed (two of
                    // them equal, say): the later run is the one kept, while
                    // nothing was shown from the first.
                    None if *watched < REPLACED_MAX && shown.iter().all(|s| !*s) => {
                        Slot::Seen(literals.to_vec(), kind, text, vec![false; literals.len()], watched + 1)
                    }
                    None => Slot::Refused,
                }
            }
            Some(Slot::Ready(_) | Slot::Refused) => return,
            None => Slot::Seen(literals.to_vec(), kind, text, vec![false; literals.len()], 0),
        };
        match at {
            Some(at) => self.by_classes[at].1 = next,
            None if self.by_classes.len() < TEMPLATES_MAX => self.by_classes.push((classes, next)),
            None => {}
        }
    }
}

/// The class of a value's literal: `0` an unsigned integer, `1` a quoted
/// text of plain characters, `2` a negative integer, `3` one in quotes. `None` for anything
/// the statement path might treat by its value.
pub(super) fn class_of(literal: &str) -> Option<u8> {
    let b = literal.as_bytes();
    let digits = |d: &[u8]| !d.is_empty() && d.len() <= 18 && d.iter().all(u8::is_ascii_digit);
    if digits(b) {
        return Some(0);
    }
    if b.first() == Some(&b'-') && digits(&b[1..]) {
        return Some(2);
    }
    if b.len() >= 2 && b.len() <= 4096 && b[0] == b'\'' && b[b.len() - 1] == b'\'' {
        // A quoted negative integer, as a text-format parameter arrives.
        if b[1] == b'-' && digits(&b[2..b.len() - 1]) {
            return Some(3);
        }
        let plain = |c: &u8| c.is_ascii_alphanumeric() || matches!(c, b' ' | b'_' | b'.' | b',' | b'@' | b'=' | b'+' | b'!' | b'#');
        return b[1..b.len() - 1].iter().all(plain).then_some(1);
    }
    None
}

/// The template of two executions' handed-over texts, when the second is
/// the first with only the values exchanged.
fn learn(kind_a: Kind, a: &[String], text_a: &str, kind_b: Kind, b: &[String], text_b: &str) -> Option<Template> {
    if kind_a != kind_b || a.len() != b.len() {
        return None;
    }
    // Where each value stands in the first text: once, as a whole token.
    let mut found: Vec<(usize, usize, usize, Form)> = Vec::with_capacity(a.len());
    for (param, literal) in a.iter().enumerate() {
        let mut forms = vec![(Form::Verbatim, literal.as_str())];
        if literal.len() > 2 && literal.starts_with('\'') && class_of(&literal[1..literal.len() - 1]).is_some_and(|c| c != 1) {
            forms.push((Form::Unquoted, &literal[1..literal.len() - 1]));
        }
        let mut places = Vec::new();
        for (form, needle) in forms {
            for (at, _) in text_a.match_indices(needle) {
                if whole_token(text_a.as_bytes(), at, needle.len()) {
                    places.push((at, needle.len(), form));
                }
            }
        }
        // A quoted literal's inner number is found inside the quoted one
        // too: the longer match at a place wins.
        places.sort();
        places.dedup_by(|later, earlier| later.0 < earlier.0 + earlier.1);
        let [(at, len, form)] = places[..] else {
            return None;
        };
        found.push((at, len, param, form));
    }
    found.sort();
    if found.windows(2).any(|w| w[1].0 < w[0].0 + w[0].1) {
        return None;
    }
    let mut parts = Vec::with_capacity(found.len() + 1);
    let mut from = 0;
    for (at, len, _, _) in &found {
        parts.push(text_a[from..*at].to_string());
        from = at + len;
    }
    parts.push(text_a[from..].to_string());
    let template = Template {
        kind: kind_a,
        parts,
        slots: found.iter().map(|(_, _, param, form)| (*param, *form)).collect(),
    };
    // A value that keeps its quotes in one run and not in the other is not
    // one form: the second run settles it.
    if template.slots.iter().any(|(param, form)| *form == Form::Unquoted && !b[*param].starts_with('\'')) {
        return None;
    }
    (template.render(b) == text_b).then_some(template)
}

/// Whether the `len` bytes at `at` are not part of a longer word, number
/// or quoted text.
fn whole_token(text: &[u8], at: usize, len: usize) -> bool {
    let joins = |c: u8| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'\'' | b'$' | b'"');
    let before = at.checked_sub(1).map(|i| text[i]);
    let after = text.get(at + len).copied();
    // A quoted literal carries its own ends; only a quote next to it (a
    // doubled quote of a longer text) joins it to something.
    if text[at] == b'\'' {
        return before != Some(b'\'') && after != Some(b'\'');
    }
    // A minus sign is the value's own only where no operand stands before it.
    !before.is_some_and(joins) && !after.is_some_and(joins)
}

/// Whether a prepared statement's text (values as `$n`) is a write this
/// module learns:
///
/// ```text
/// UPDATE t SET c = v | c = c2 + v | c = c2 - v [, ...] WHERE k = v [AND k2 = v ...]
/// DELETE FROM t WHERE k = v [AND ...]
/// ```
///
/// with `t` and the columns unquoted names, each `v` a parameter or an
/// unsigned whole number written in the statement, at least one parameter,
/// and no parameter used twice.
/// (An `INSERT` reaches the executor parsed, not as text: it is not learned
/// here.)
pub(super) fn shape_allows(sql: &str) -> bool {
    let Some(tokens) = tokens(sql) else {
        return false;
    };
    let mut p = Parser { tokens: &tokens, at: 0, params: Vec::new() };
    let ok = match p.word() {
        Some(w) if w.eq_ignore_ascii_case("UPDATE") => p.update(),
        Some(w) if w.eq_ignore_ascii_case("DELETE") => p.delete(),
        _ => false,
    };
    if !ok {
        return false;
    }
    p.eat(&Token::Punct(b';'));
    if p.at != tokens.len() || p.params.is_empty() {
        return false;
    }
    // Each of `$1..$n`, once.
    let mut seen = p.params.clone();
    seen.sort_unstable();
    seen.iter().enumerate().all(|(i, n)| *n == i + 1)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Token<'a> {
    Word(&'a str),
    Param(usize),
    /// An unsigned whole number written in the statement.
    Number,
    Punct(u8),
}

pub(super) fn tokens(sql: &str) -> Option<Vec<Token<'_>>> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c.is_ascii_alphabetic() || c == b'_' {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            out.push(Token::Word(&sql[start..i]));
        } else if c.is_ascii_digit() {
            let start = i;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            // `1e5`, `1.5`, `12abc`: not a whole number.
            if i - start > 18 || b.get(i).is_some_and(|n| n.is_ascii_alphabetic() || matches!(*n, b'_' | b'.' | b'$')) {
                return None;
            }
            out.push(Token::Number);
        } else if c == b'$' {
            let start = i + 1;
            i = start;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            // `$1abc`, `$tag$`: not a parameter.
            if i == start || i - start > 4 || b.get(i).is_some_and(|n| n.is_ascii_alphabetic() || *n == b'_' || *n == b'$') {
                return None;
            }
            out.push(Token::Param(sql[start..i].parse().ok()?));
        } else if matches!(c, b'=' | b',' | b'+' | b'-' | b'(' | b')' | b'.' | b';') {
            // `--` opens a comment.
            if c == b'-' && b.get(i + 1) == Some(&b'-') {
                return None;
            }
            out.push(Token::Punct(c));
            i += 1;
        } else {
            return None;
        }
    }
    Some(out)
}

struct Parser<'t, 'a> {
    tokens: &'t [Token<'a>],
    at: usize,
    params: Vec<usize>,
}

/// Words that are not taken for a table's or a column's name: a statement
/// that has one where a name goes is some other statement.
const NOT_NAMES: &[&str] = &[
    "ALL", "AND", "ANY", "AS", "BETWEEN", "CASE", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER",
    "DEFAULT", "DELETE", "DISTINCT", "EXISTS", "FALSE", "FROM", "IN", "INSERT", "INTO", "IS", "JOIN", "LIKE", "LIMIT",
    "NOT", "NULL", "ON", "ONLY", "OR", "ORDER", "RETURNING", "SELECT", "SET", "TABLE", "TRUE", "UPDATE", "USING",
    "VALUES", "WHERE", "WITH",
];

impl<'a> Parser<'_, 'a> {
    fn word(&mut self) -> Option<&'a str> {
        match self.tokens.get(self.at) {
            Some(Token::Word(w)) => {
                self.at += 1;
                Some(w)
            }
            _ => None,
        }
    }

    fn keyword(&mut self, keyword: &str) -> bool {
        match self.tokens.get(self.at) {
            Some(Token::Word(w)) if w.eq_ignore_ascii_case(keyword) => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }

    fn eat(&mut self, token: &Token<'_>) -> bool {
        let hit = self.tokens.get(self.at).is_some_and(|t| match (t, token) {
            (Token::Punct(a), Token::Punct(b)) => a == b,
            _ => false,
        });
        if hit {
            self.at += 1;
        }
        hit
    }

    fn punct(&mut self, c: u8) -> bool {
        self.eat(&Token::Punct(c))
    }

    fn name(&mut self) -> bool {
        match self.tokens.get(self.at) {
            Some(Token::Word(w)) if !NOT_NAMES.iter().any(|k| w.eq_ignore_ascii_case(k)) => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }

    /// `t` or `schema.t`.
    fn table(&mut self) -> bool {
        self.name() && (!self.punct(b'.') || self.name())
    }

    fn param(&mut self) -> bool {
        match self.tokens.get(self.at) {
            Some(Token::Param(n)) => {
                self.params.push(*n);
                self.at += 1;
                true
            }
            _ => false,
        }
    }

    /// A parameter, or a whole number written in the statement.
    fn value(&mut self) -> bool {
        if matches!(self.tokens.get(self.at), Some(Token::Number)) {
            self.at += 1;
            return true;
        }
        self.param()
    }

    /// `k = v [AND k2 = v ...]`, to the end.
    fn conditions(&mut self) -> bool {
        loop {
            if !(self.name() && self.punct(b'=') && self.value()) {
                return false;
            }
            if !self.keyword("AND") {
                return true;
            }
        }
    }

    fn update(&mut self) -> bool {
        if !(self.table() && self.keyword("SET")) {
            return false;
        }
        loop {
            if !(self.name() && self.punct(b'=')) {
                return false;
            }
            // `v`, or `c2 + v` / `c2 - v`.
            if !self.value() && !(self.name() && (self.punct(b'+') || self.punct(b'-')) && self.value()) {
                return false;
            }
            if !self.punct(b',') {
                break;
            }
        }
        self.keyword("WHERE") && self.conditions()
    }

    fn delete(&mut self) -> bool {
        self.keyword("FROM") && self.table() && self.keyword("WHERE") && self.conditions()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lits(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    #[test]
    fn the_shapes_learned_and_the_ones_left_to_the_text_path() {
        for sql in [
            "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2;",
            "update t set a = $1, b = b - $2 where k = $3 and k2 = $4",
            "UPDATE public.t SET f = $1 WHERE k = $2",
            "DELETE FROM t WHERE id = $1",
            "UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = $1",
            "UPDATE t SET a = $1 WHERE k = 5",
            "UPDATE t SET a = 0, b = b - 2 WHERE k = $1 AND tenant = 7",
            "DELETE FROM t WHERE id = $1 AND kind = 3",
        ] {
            assert!(shape_allows(sql), "{sql}");
        }
        for sql in [
            "UPDATE t SET a = $1 WHERE k = $2 RETURNING a",
            "UPDATE t SET a = $1",
            "UPDATE t SET a = 1 WHERE k = 5",
            "UPDATE t SET a = 1.5 WHERE k = $1",
            "UPDATE t SET a = 1e3 WHERE k = $1",
            "UPDATE t SET a = -1 WHERE k = $1",
            "UPDATE t SET a = $1 WHERE k = 12345678901234567890",
            "UPDATE t SET a = f($1) WHERE k = $2",
            "UPDATE t SET a = $1 WHERE k = $1",
            "UPDATE t SET a = $1 WHERE k = $3",
            "UPDATE t AS x SET a = $1 WHERE k = $2",
            "UPDATE \"T\" SET a = $1 WHERE k = $2",
            "UPDATE t SET a = $1 WHERE k = $2 OR k = $3",
            "UPDATE t SET a = $1 WHERE k > $2",
            "UPDATE t SET a = $1 FROM u WHERE k = $2",
            "UPDATE t SET a = (SELECT 1) WHERE k = $1",
            "UPDATE t SET a = $1 WHERE k = $2 -- note",
            "UPDATE t SET a = $1::int WHERE k = $2",
            "DELETE FROM t",
            "DELETE FROM t WHERE k IN ($1)",
            "INSERT INTO t VALUES ($1) ON CONFLICT DO NOTHING",
            "INSERT INTO t VALUES ($1), ($2)",
            "INSERT INTO t SELECT $1",
            "INSERT INTO t VALUES ($1, $2)",
            "INSERT INTO t VALUES (nextval('s'), $1)",
            "SELECT $1",
            "UPDATE t SET a = $1 WHERE k = $2; DELETE FROM t WHERE k = $3",
            "UPDATE t SET returning = $1 WHERE k = $2",
        ] {
            assert!(!shape_allows(sql), "{sql}");
        }
    }

    #[test]
    fn a_value_has_a_class_or_runs_as_text() {
        assert_eq!(class_of("5"), Some(0));
        assert_eq!(class_of("-5000"), Some(2));
        assert_eq!(class_of("'plain text 12'"), Some(1));
        assert_eq!(class_of("'5'"), Some(1));
        assert_eq!(class_of("'-5'"), Some(3));
        for other in ["NULL", "1.5", "1e5", "'it''s'", "'a\\b'", "'x--y'", "'a;b'", "", "-", "'", "1234567890123456789", "'a$1'", "'(x)'"] {
            assert_eq!(class_of(other), None, "{other}");
        }
    }

    #[test]
    fn a_template_is_the_text_with_only_the_values_exchanged() {
        let a = lits(&["-5", "17"]);
        let b = lits(&["-40", "99"]);
        let text = |v: &[String]| format!("UPDATE t SET n = n + {}, __row_version = __row_version + 1 WHERE id = {}", v[0], v[1]);
        let template = learn(Kind::Update, &a, &text(&a), Kind::Update, &b, &text(&b)).expect("a template");
        let c = lits(&["-7", "1"]);
        assert_eq!(template.render(&c), text(&c));

        // Quotes taken off by the path.
        let a = lits(&["'12'", "'abc'"]);
        let b = lits(&["'345'", "'zz z'"]);
        let text = |v: &[String]| format!("UPDATE t SET n = {} WHERE s = {}", v[0].trim_matches('\''), v[1]);
        let template = learn(Kind::Delete, &a, &text(&a), Kind::Delete, &b, &text(&b)).expect("a template");
        let c = lits(&["'7'", "'q'"]);
        assert_eq!(template.render(&c), text(&c));

        // A text that differs by more than its values: by the key (a
        // partition's name), by a value computed from them, by the clock.
        let a = lits(&["5", "17"]);
        let b = lits(&["6", "18"]);
        for (ta, tb) in [
            ("UPDATE t_p1 SET n = 5 WHERE id = 17", "UPDATE t_p2 SET n = 6 WHERE id = 18"),
            ("UPDATE t SET n = 5, h = 22 WHERE id = 17", "UPDATE t SET n = 6, h = 24 WHERE id = 18"),
            ("UPDATE t SET n = 5, at = '10:00:01' WHERE id = 17", "UPDATE t SET n = 6, at = '10:00:02' WHERE id = 18"),
        ] {
            assert!(learn(Kind::Update, &a, ta, Kind::Update, &b, tb).is_none(), "{ta}");
        }
        // A value met twice in the text, or not at all, or as part of a
        // longer token.
        assert!(learn(Kind::Update, &a, "UPDATE t SET n = 5 WHERE id = 17 AND x = 5", Kind::Update, &b, "UPDATE t SET n = 6 WHERE id = 18 AND x = 6").is_none());
        assert!(learn(Kind::Update, &a, "UPDATE t SET n = 0 WHERE id = 17", Kind::Update, &b, "UPDATE t SET n = 0 WHERE id = 18").is_none());
        assert!(learn(Kind::Update, &a, "UPDATE t5 SET n = 1 WHERE id = 17", Kind::Update, &b, "UPDATE t6 SET n = 1 WHERE id = 18").is_none());
    }

    #[test]
    fn a_statement_learns_per_class_and_starts_over_at_a_schema_change() {
        let sql = "UPDATE t SET n = n + $1 WHERE id = $2";
        let text = |v: &[String]| format!("UPDATE t SET n = n + {} WHERE id = {}", v[0], v[1]);
        let mut learned = Learned::default();
        let runs = [lits(&["5", "1"]), lits(&["6", "2"]), lits(&["7", "3"])];
        assert!(matches!(learned.step(sql, 1, &runs[0]), Step::Watch));
        learned.taught(1, &runs[0], Some((Kind::Update, text(&runs[0]))));
        assert!(matches!(learned.step(sql, 1, &runs[1]), Step::Watch));
        learned.taught(1, &runs[1], Some((Kind::Update, text(&runs[1]))));
        match learned.step(sql, 1, &runs[2]) {
            Step::Run(template) => assert_eq!(template.render(&runs[2]), text(&runs[2])),
            _ => panic!("not learned"),
        }
        // Another class is learned on its own, and a value of none runs as
        // text without disturbing what is learned.
        assert!(matches!(learned.step(sql, 1, &lits(&["-5", "1"])), Step::Watch));
        assert!(matches!(learned.step(sql, 1, &lits(&["NULL", "1"])), Step::Text));
        assert!(matches!(learned.step(sql, 1, &runs[0]), Step::Run(_)));
        // A repeated value postpones the template; a failed run teaches
        // nothing.
        let mut again = Learned::default();
        assert!(matches!(again.step(sql, 1, &runs[0]), Step::Watch));
        again.taught(1, &runs[0], Some((Kind::Update, text(&runs[0]))));
        let same_key = lits(&["9", "1"]);
        again.taught(1, &same_key, Some((Kind::Update, text(&same_key))));
        assert!(matches!(again.step(sql, 1, &runs[1]), Step::Watch));
        again.taught(1, &runs[1], None);
        assert!(matches!(again.step(sql, 1, &runs[1]), Step::Watch));
        again.taught(1, &runs[1], Some((Kind::Update, text(&runs[1]))));
        assert!(matches!(again.step(sql, 1, &runs[2]), Step::Run(_)));
        // A schema change.
        assert!(matches!(learned.step(sql, 2, &runs[0]), Step::Watch));
        // A statement of another shape is never watched.
        let mut other = Learned::default();
        assert!(matches!(other.step("UPDATE t SET n = now() WHERE id = $1", 1, &lits(&["1"])), Step::Text));
    }
}

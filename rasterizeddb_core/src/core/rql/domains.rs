//! Domains, `CREATE DOMAIN name AS base [DEFAULT …] [NOT NULL] [[CONSTRAINT
//! n] CHECK (…)]…`, kept above the engine as enum types are (`user_types`).
//!
//! A domain is a row of `__rdb_domains` (its name and its definition as
//! written after `AS`, re-read on use). A column declared with it is its
//! base type with the domain's `NOT NULL`, each `CHECK` as a constraint of
//! the column (`VALUE` read as the column) named
//! `__domain_<domain>__<column>__<check>`, and the domain's `DEFAULT` unless
//! the column has its own; a domain with no check gets a `CHECK (TRUE)`
//! marker, so every column of one is known (`DROP DOMAIN`'s dependency).
//! A cast to a domain (`x::posint`, `CAST(x AS posint)`) is a cast to its
//! base type, checked as PostgreSQL's `domain_in` checks it when the domain
//! has constraints: `__rdb_domain_value((x)::int, 'posint', FALSE,
//! 'posint_check', CASE WHEN NOT (((x)::int) > 0) THEN 0 ELSE 1 END)`,
//! which answers the value or fails. A
//! violated check reports PostgreSQL's 23514, `value for domain posint
//! violates check constraint "posint_check"`; a NULL cast to a `NOT NULL`
//! domain its 23502, `domain d does not allow null values`. A value that is
//! another each time it is read (`random()::posint`) is read once: its checks
//! are given as text ([`ONCE`]), and read over the value the call has.
//!
//! `ALTER DOMAIN` ([`DomainAlter`]) is answered by pgwire
//! (`type_statements::alter_domain`) over the domain's row and its columns'
//! constraints; a column that declared `NOT NULL` itself carries an
//! [`OWN_NOT_NULL`] marker so the domain's `DROP NOT NULL` leaves it.

use std::sync::atomic::Ordering;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::lock_set::{tokens_spanned, Tok};
use crate::core::rql::user_types::{fold, refusal, Refusal};
use crate::core::sql_scan::{is_identifier_byte, matching_close, quoted_end, skip_comment, skip_quoted};

pub const DOMAIN_TABLE: &str = "__rdb_domains";
const DOMAIN_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_domains (name TEXT PRIMARY KEY, definition TEXT NOT NULL)";

/// The prefix of a domain column's constraints.
pub const CONSTRAINT_PREFIX: &str = "__domain_";

/// The check-name part of a domain column's marker that the column declared
/// `NOT NULL` itself (`c d NOT NULL`): the domain's `DROP NOT NULL` leaves
/// such a column's alone, as PostgreSQL keeps a column's own constraint.
pub const OWN_NOT_NULL: &str = "__own_not_null";

/// The marker constraint of [`OWN_NOT_NULL`] for `column` of `domain`.
pub fn own_not_null_marker(domain: &str, column: &str) -> String {
    format!("{CONSTRAINT_PREFIX}{domain}__{column}__{OWN_NOT_NULL}")
}

/// In front of a check's name in the call that answers a cast: what follows
/// it is the check as text over `VALUE`.
pub(crate) const ONCE: &str = "__rdb_check:";

/// The name of the check that `name`, `text` of such a call is, when `value`
/// breaks it.
pub(crate) fn broken_by<'n>(name: &'n str, text: &str, value: &crate::core::rql::expr::Value) -> Result<Option<&'n str>, String> {
    use crate::core::rql::expr;
    let Some(name) = name.strip_prefix(ONCE) else { return Ok(None) };
    let literal = crate::core::rql::table_functions::literal_of(value)?;
    let check = expr::parse_cond(&value_as(text, &format!("({literal})")), &[])?;
    let holds = expr::eval_cond_3vl(&check, &crate::core::row::row::Row::default(), &[])?;
    Ok((holds == Some(false)).then_some(name))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Domain {
    pub name: String,
    pub base: String,
    pub not_null: bool,
    pub default: Option<String>,
    /// `(name, expression over VALUE)`.
    pub checks: Vec<(String, String)>,
    /// The names of those added `NOT VALID` and not validated since: a value
    /// written is held to one, the rows stored before it were not.
    pub not_valid: Vec<String>,
}

impl Domain {
    /// An enum type as [`checked`] holds a value to it: a domain over `text`
    /// whose one check, by its name an enum's, has the labels for its
    /// expression, a line each as `__rdb_types` keeps them. Read once, not
    /// put in for each label.
    pub(crate) fn of_enum(def: &crate::core::rql::user_types::EnumType) -> Domain {
        Domain {
            name: def.name.clone(),
            base: "text".to_string(),
            not_null: false,
            default: None,
            checks: vec![(crate::core::rql::user_types::CONSTRAINT_PREFIX.to_string(), def.labels.join("\n"))],
            not_valid: Vec::new(),
        }
    }

    /// What it is over, when that is a type's name alone (`mood`, or an
    /// array of it). None for a type of the engine's own, which it means
    /// whatever domain has its name ([`is_in_public`]).
    pub(crate) fn base_name(&self) -> Option<String> {
        let (name, rest) = name_at(&self.base)?;
        let written = &self.base[..self.base.len() - rest.len()];
        if !is_in_public(written) && crate::core::rql::user_types::is_engines_type(&name) {
            return None;
        }
        (rest.trim().is_empty() || rest.trim() == "[]").then_some(name)
    }

    /// Whether a check of its own reads the value beside the value itself.
    pub(crate) fn reads_again(&self) -> bool {
        self.checks.iter().any(|(name, _)| !name.starts_with(crate::core::rql::user_types::CONSTRAINT_PREFIX))
    }

    /// The definition as stored: what follows `AS`.
    pub fn definition(&self) -> String {
        let mut out = self.base.clone();
        if let Some(d) = &self.default {
            out.push_str(&format!(" DEFAULT {d}"));
        }
        if self.not_null {
            out.push_str(" NOT NULL");
        }
        for (name, expr) in &self.checks {
            out.push_str(&format!(" CONSTRAINT {} CHECK ({expr})", crate::core::rql::views::quote_ident(name)));
            if self.not_valid.contains(name) {
                out.push_str(" NOT VALID");
            }
        }
        out
    }

    /// What a column `column` of this domain is declared as, in place of the
    /// domain's name: the base type, `NOT NULL`, the checks. Its `DEFAULT`
    /// goes at the definition's end ([`rewrite_with`]), as the engine reads
    /// a `DEFAULT` to the end of a definition.
    pub fn column_declaration(&self, column: &str) -> String {
        use crate::core::rql::views::quote_ident;
        let mut out = self.base.clone();
        if self.not_null {
            out.push_str(" NOT NULL");
        }
        if self.checks.is_empty() {
            out.push_str(&format!(" CONSTRAINT {} CHECK (TRUE)", quote_ident(&format!("{CONSTRAINT_PREFIX}{}__{column}", self.name))));
        }
        for (name, expr) in &self.checks {
            let constraint = format!("{CONSTRAINT_PREFIX}{}__{column}__{name}", self.name);
            out.push_str(&format!(" CONSTRAINT {} CHECK ({})", quote_ident(&constraint), value_as(expr, &quote_ident(column))));
        }
        out
    }
}

/// `expr` with each `VALUE` (outside quotes) read as `column`.
pub(crate) fn value_as(expr: &str, column: &str) -> String {
    let bytes = expr.as_bytes();
    let mut out = String::with_capacity(expr.len() + 16);
    let mut i = 0;
    let mut copied = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.');
        if boundary
            && bytes.len() >= i + 5
            && bytes[i..i + 5].eq_ignore_ascii_case(b"VALUE")
            && bytes.get(i + 5).is_none_or(|b| !is_identifier_byte(*b))
        {
            out.push_str(&expr[copied..i]);
            out.push_str(column);
            i += 5;
            copied = i;
            continue;
        }
        i += 1;
    }
    out.push_str(&expr[copied..]);
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainStatement {
    Create(Domain),
    Drop { names: Vec<String>, if_exists: bool, cascade: bool },
    Alter { name: String, action: DomainAlter },
}

/// What an `ALTER DOMAIN` changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainAlter {
    SetDefault(String),
    DropDefault,
    SetNotNull,
    DropNotNull,
    /// `ADD [CONSTRAINT name] CHECK (expr)`; the name PostgreSQL would give
    /// when none is written is chosen against the domain's.
    AddCheck { name: Option<String>, expr: String, not_valid: bool },
    DropConstraint { name: String, if_exists: bool },
    RenameConstraint { from: String, to: String },
    /// The rows stored are read, for one added `NOT VALID`.
    ValidateConstraint(String),
    RenameTo(String),
    /// `OWNER TO`, `SET SCHEMA public`: nothing to change here.
    Nothing,
}

impl Domain {
    /// The name PostgreSQL gives an unnamed check: `<domain>_check`, then
    /// `<domain>_check1`, … — the first free one.
    pub fn next_check_name(&self) -> String {
        let taken = |n: &str| self.checks.iter().any(|(c, _)| c == n);
        let first = format!("{}_check", self.name);
        if !taken(&first) {
            return first;
        }
        (1..).map(|i| format!("{}_check{i}", self.name)).find(|n| !taken(n)).expect("unbounded")
    }
}

fn starts_word(text: &str, word: &str) -> bool {
    let t = text.trim_start();
    t.len() >= word.len()
        && t.as_bytes()[..word.len()].eq_ignore_ascii_case(word.as_bytes())
        && t.as_bytes().get(word.len()).is_none_or(|b| !is_identifier_byte(*b))
}

fn after_word<'a>(text: &'a str, word: &str) -> &'a str {
    text.trim_start()[word.len()..].trim_start()
}

/// A name at the front of `text` (`d`, `"D"`, `public.d`), folded, and the rest.
pub(crate) fn name_at(text: &str) -> Option<(String, &str)> {
    let t = text.trim_start();
    let bytes = t.as_bytes();
    let mut end = if bytes.first() == Some(&b'"') {
        quoted_end(bytes, 0, b'"')
    } else {
        bytes.iter().take_while(|b| is_identifier_byte(**b)).count()
    };
    if end == 0 {
        return None;
    }
    let mut name = fold(&t[..end]);
    if bytes.get(end) == Some(&b'.') && (name == "public" || name == "pg_catalog") {
        let rest = &t[end + 1..];
        let b = rest.as_bytes();
        let n = if b.first() == Some(&b'"') { quoted_end(b, 0, b'"') } else { b.iter().take_while(|c| is_identifier_byte(**c)).count() };
        if n == 0 {
            return None;
        }
        name = fold(&rest[..n]);
        end = end + 1 + n;
    }
    Some((name, &t[end..]))
}

/// `CREATE DOMAIN`, `DROP DOMAIN`, `ALTER DOMAIN`; `None` for any other
/// statement.
pub fn parse_domain_statement(sql: &str) -> Option<Result<DomainStatement, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let (verb, rest) = if starts_word(text, "CREATE") {
        ("CREATE", after_word(text, "CREATE"))
    } else if starts_word(text, "DROP") {
        ("DROP", after_word(text, "DROP"))
    } else if starts_word(text, "ALTER") {
        ("ALTER", after_word(text, "ALTER"))
    } else {
        return None;
    };
    if !starts_word(rest, "DOMAIN") {
        return None;
    }
    let rest = after_word(rest, "DOMAIN");
    Some(match verb {
        "CREATE" => parse_create(rest),
        "DROP" => parse_drop(rest),
        _ => match name_at(rest) {
            Some((name, rest)) => parse_alter(rest).map(|action| DomainStatement::Alter { name, action }),
            None => Err(refusal("42601", "syntax error at or near \"DOMAIN\"")),
        },
    })
}

/// The action of `ALTER DOMAIN name …`.
fn parse_alter(rest: &str) -> Result<DomainAlter, Refusal> {
    let syntax = |text: &str| refusal("42601", format!("syntax error at or near \"{}\"", text.split_whitespace().next().unwrap_or("")));
    let end = |rest: &str, action: DomainAlter| -> Result<DomainAlter, Refusal> {
        let rest = rest.trim();
        if rest.is_empty() { Ok(action) } else { Err(syntax(rest)) }
    };
    fn name_then(text: &str) -> Result<(String, &str), Refusal> {
        name_at(text).ok_or_else(|| refusal("42601", format!("syntax error at or near \"{}\"", text.split_whitespace().next().unwrap_or(""))))
    }
    if starts_word(rest, "SET") {
        let after = after_word(rest, "SET");
        if starts_word(after, "DEFAULT") {
            let expr = after_word(after, "DEFAULT").trim();
            if expr.is_empty() {
                return Err(syntax(after));
            }
            one_expression(expr)?;
            return Ok(DomainAlter::SetDefault(expr.to_string()));
        }
        if starts_word(after, "NOT") && starts_word(after_word(after, "NOT"), "NULL") {
            return end(after_word(after_word(after, "NOT"), "NULL"), DomainAlter::SetNotNull);
        }
        if starts_word(after, "SCHEMA") {
            let (schema, r) = name_then(after_word(after, "SCHEMA"))?;
            if schema != "public" {
                return Err(refusal("0A000", "ALTER DOMAIN … SET SCHEMA is not supported: every domain is in the public schema"));
            }
            return end(r, DomainAlter::Nothing);
        }
        return Err(syntax(after));
    }
    if starts_word(rest, "DROP") {
        let after = after_word(rest, "DROP");
        if starts_word(after, "DEFAULT") {
            return end(after_word(after, "DEFAULT"), DomainAlter::DropDefault);
        }
        if starts_word(after, "NOT") && starts_word(after_word(after, "NOT"), "NULL") {
            return end(after_word(after_word(after, "NOT"), "NULL"), DomainAlter::DropNotNull);
        }
        if starts_word(after, "CONSTRAINT") {
            let mut after = after_word(after, "CONSTRAINT");
            let if_exists = starts_word(after, "IF") && starts_word(after_word(after, "IF"), "EXISTS");
            if if_exists {
                after = after_word(after_word(after, "IF"), "EXISTS");
            }
            let (name, rest) = name_then(after)?;
            let rest = rest.trim();
            // RESTRICT is the default; nothing depends on a domain's check.
            if !(rest.is_empty() || starts_word(rest, "RESTRICT") || starts_word(rest, "CASCADE")) {
                return Err(syntax(rest));
            }
            return Ok(DomainAlter::DropConstraint { name, if_exists });
        }
        return Err(syntax(after));
    }
    if starts_word(rest, "ADD") {
        let mut after = after_word(rest, "ADD");
        let mut name = None;
        if starts_word(after, "CONSTRAINT") {
            let (n, r) = name_then(after_word(after, "CONSTRAINT"))?;
            name = Some(n);
            after = r.trim_start();
        }
        if starts_word(after, "NOT") && starts_word(after_word(after, "NOT"), "NULL") {
            return end(after_word(after_word(after, "NOT"), "NULL"), DomainAlter::SetNotNull);
        }
        if !starts_word(after, "CHECK") {
            return Err(syntax(after));
        }
        let after = after_word(after, "CHECK");
        if !after.starts_with('(') {
            return Err(syntax(after));
        }
        let close = matching_close(after, 0).ok_or_else(|| syntax(after))?;
        let expr = after[1..close].trim().to_string();
        let mut tail = after[close + 1..].trim();
        let not_valid = starts_word(tail, "NOT") && starts_word(after_word(tail, "NOT"), "VALID");
        if not_valid {
            tail = after_word(after_word(tail, "NOT"), "VALID");
        }
        return end(tail, DomainAlter::AddCheck { name, expr, not_valid });
    }
    if starts_word(rest, "VALIDATE") && starts_word(after_word(rest, "VALIDATE"), "CONSTRAINT") {
        let (name, r) = name_then(after_word(after_word(rest, "VALIDATE"), "CONSTRAINT"))?;
        return end(r, DomainAlter::ValidateConstraint(name));
    }
    if starts_word(rest, "RENAME") {
        let after = after_word(rest, "RENAME");
        if starts_word(after, "CONSTRAINT") {
            let (from, r) = name_then(after_word(after, "CONSTRAINT"))?;
            if !starts_word(r, "TO") {
                return Err(syntax(r));
            }
            let (to, r) = name_then(after_word(r, "TO"))?;
            return end(r, DomainAlter::RenameConstraint { from, to });
        }
        if starts_word(after, "TO") {
            let (to, r) = name_then(after_word(after, "TO"))?;
            if to.is_empty() {
                return Err(syntax(after_word(after, "TO")));
            }
            return end(r, DomainAlter::RenameTo(to));
        }
        return Err(syntax(after));
    }
    // What `pg_dump` writes after each domain: a domain has no owner here,
    // so there is nothing to change.
    if starts_word(rest, "OWNER") && starts_word(after_word(rest, "OWNER"), "TO") {
        let (_, r) = name_then(after_word(after_word(rest, "OWNER"), "TO"))?;
        return end(r, DomainAlter::Nothing);
    }
    Err(syntax(rest))
}

fn parse_drop(rest: &str) -> Result<DomainStatement, Refusal> {
    let mut rest = rest;
    let if_exists = starts_word(rest, "IF");
    if if_exists {
        rest = after_word(rest, "IF");
        if !starts_word(rest, "EXISTS") {
            return Err(refusal("42601", "syntax error at or near \"IF\""));
        }
        rest = after_word(rest, "EXISTS");
    }
    let mut names = Vec::new();
    loop {
        let Some((name, after)) = name_at(rest) else { return Err(refusal("42601", "syntax error in DROP DOMAIN")) };
        names.push(name);
        let after = after.trim_start();
        match after.strip_prefix(',') {
            Some(more) => rest = more,
            None => {
                rest = after;
                break;
            }
        }
    }
    let cascade = starts_word(rest, "CASCADE");
    if !(rest.is_empty() || cascade || starts_word(rest, "RESTRICT")) {
        return Err(refusal("42601", format!("syntax error at or near \"{}\"", rest.split_whitespace().next().unwrap_or(""))));
    }
    Ok(DomainStatement::Drop { names, if_exists, cascade })
}

fn parse_create(rest: &str) -> Result<DomainStatement, Refusal> {
    let Some((name, mut rest)) = name_at(rest) else { return Err(refusal("42601", "syntax error in CREATE DOMAIN")) };
    if name.is_empty() {
        return Err(refusal("42601", "syntax error in CREATE DOMAIN: expected a name"));
    }
    if starts_word(rest, "AS") {
        rest = after_word(rest, "AS");
    }
    let domain = parse_definition(&name, rest)?;
    // (Read here, not where a stored one is: that one keeps its meaning.)
    if domain.base.starts_with('(') || !crate::core::rql::lock_set::queries_in(&domain.base).is_empty() {
        return Err(refusal("42601", "syntax error at or near \"(\""));
    }
    if !domain.not_valid.is_empty() {
        return Err(refusal("0A000", "CHECK constraints cannot be marked NOT VALID"));
    }
    one_type(&domain.base)?;
    if let Some(default) = &domain.default {
        one_expression(default)?;
    }
    Ok(DomainStatement::Create(domain))
}

/// The words that begin a clause of a column's definition.
const COLUMN_CLAUSES: &[&str] = &["CHECK", "CONSTRAINT", "DEFAULT", "GENERATED", "PRIMARY", "REFERENCES", "UNIQUE"];

/// The words a type's name goes on with (`timestamp(3) with time zone`,
/// `int ARRAY[3]`, `interval day to second`).
const TYPE_WORDS: &[&str] = &[
    "ARRAY", "CHAR", "CHARACTER", "DAY", "HOUR", "LOCAL", "MINUTE", "MONTH", "PRECISION", "SECOND", "SIGNED", "TIME", "TO", "UNSIGNED",
    "VARYING", "WITH", "WITHOUT", "YEAR", "ZONE",
];

/// The first of [`COLUMN_CLAUSES`] that `text` holds, in brackets, in quotes
/// or as a part of a word too: `CREATE TABLE` looks for some of them so.
fn clause_in(text: &str) -> Option<&'static str> {
    let upper = text.to_ascii_uppercase();
    COLUMN_CLAUSES.iter().copied().find(|k| upper.contains(k))
}

/// The tokens of `text` outside its brackets, each with where it stands.
/// Refused is a text that does not end where it is put into a statement: with
/// a comma, a semicolon or a column's clause outside brackets, with brackets
/// that do not match, or with a comment after its last word.
fn unbracketed(text: &str) -> Result<Vec<(Tok<'_>, std::ops::Range<usize>)>, Refusal> {
    let near = |at: usize| refusal("42601", format!("syntax error at or near \"{}\"", text[at..].split_whitespace().next().unwrap_or("")));
    let (tokens, spans) = tokens_spanned(text);
    let end = spans.last().map_or(0, |s| s.end);
    if !text[end..].trim().is_empty() {
        return Err(near(end));
    }
    let mut open: Vec<char> = Vec::new();
    let mut out: Vec<(Tok<'_>, std::ops::Range<usize>)> = Vec::new();
    for (token, span) in tokens.into_iter().zip(&spans) {
        match token {
            Tok::Punct(c @ ('(' | '[')) => open.push(c),
            Tok::Punct(c @ (')' | ']')) => {
                if open.pop() != Some(if c == ')' { '(' } else { '[' }) {
                    return Err(near(span.start));
                }
            }
            _ if !open.is_empty() => {}
            Tok::Punct(',' | ';') => return Err(near(span.start)),
            Tok::Word { text: word, quoted: false }
                if COLUMN_CLAUSES.iter().any(|k| word.eq_ignore_ascii_case(k)) && !matches!(out.last(), Some((Tok::Punct('.'), _))) =>
            {
                return Err(near(span.start));
            }
            token => out.push((token, span.clone())),
        }
    }
    // (And as `ALTER TABLE` and `CREATE TABLE` split what they are given.)
    if !open.is_empty() || crate::core::rql::lexer_ct::split_definitions(text).len() > 1 {
        return Err(refusal("42601", "syntax error at end of input"));
    }
    Ok(out)
}

/// Refuses a `DEFAULT` that is more than one expression: `1, DROP COLUMN c`
/// became an action of the `ALTER TABLE` it is written into.
fn one_expression(text: &str) -> Result<(), Refusal> {
    unbracketed(text)?;
    // (And as a column's definition is taken apart where it is written into
    // one: that reads some spaces, brackets and quotes in another way.)
    const HEAD: &str = "x int DEFAULT";
    let (rest, _) = crate::core::rql::check::split_column_clauses(&format!("{HEAD} {text}"));
    let (rest, _) = crate::core::rql::generated::split_clause(&rest);
    let (rest, _) = crate::core::rql::column_default::split_clause(&rest);
    // (`DEFAULT NULL` is left where it is.)
    match clause_in(rest.strip_prefix(HEAD).unwrap_or(&rest)) {
        Some(clause) => Err(refusal("42601", format!("syntax error at or near \"{clause}\""))),
        None => Ok(()),
    }
}

/// Refuses a base type that is more than a type's name.
fn one_type(text: &str) -> Result<(), Refusal> {
    let tokens = unbracketed(text)?;
    let mut named = false;
    // Where the name ends.
    let mut name_end = 0;
    for (i, (token, at)) in tokens.iter().enumerate() {
        let before = i.checked_sub(1).map(|i| &tokens[i].0);
        let fits = match token {
            // The name, with its schema before it: with no space between
            // them, where the column's type would end for `CREATE TABLE`, nor
            // one in a word, which is none to `tokens_spanned` when it is not
            // an ASCII one.
            Tok::Word { text, quoted } if before.is_none() || before == Some(&Tok::Punct('.')) => {
                let joined = at.start == name_end || before.is_none();
                name_end = at.end;
                joined && (*quoted || !text.contains(char::is_whitespace))
            }
            Tok::Punct('.') => {
                let joined = at.start == name_end;
                name_end = at.end;
                joined && !named && matches!(before, Some(Tok::Word { .. }))
            }
            Tok::Word { text, quoted: false } => {
                named = true;
                TYPE_WORDS.iter().chain(&["COMPRESSION"]).any(|k| text.eq_ignore_ascii_case(k))
                    || matches!(before, Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case("COMPRESSION"))
            }
            _ => false,
        };
        if !fits {
            return Err(refusal("42601", format!("syntax error at or near \"{}\"", text[at.start..].split_whitespace().next().unwrap_or(""))));
        }
    }
    if tokens.is_empty() {
        return Err(refusal("42601", "syntax error in CREATE DOMAIN: no base type"));
    }
    // What follows the name is read for clauses by its words alone.
    match clause_in(&text[name_end..]) {
        Some(clause) => Err(refusal("42601", format!("syntax error at or near \"{clause}\""))),
        None => Ok(()),
    }
}

/// Refuses to write the definition of `domain` into a statement when it is
/// not what [`parse_create`] takes: releases before 1.2.10 stored any text.
fn check_stored(domain: &Domain, with_default: bool) -> Result<(), Refusal> {
    let default = domain.default.as_deref().filter(|_| with_default).unwrap_or("");
    one_type(&domain.base).and_then(|()| one_expression(default)).map_err(|(code, message)| {
        (code, format!("the definition of domain \"{}\" is not one type and one default: {message}", domain.name))
    })
}

/// The clauses that end a domain's base type or default.
const CLAUSES: &[&str] = &["COLLATE", "DEFAULT", "CONSTRAINT", "NOT", "NULL", "CHECK"];

/// Where the next clause starts in `text` at depth zero, or its end.
fn clause_end(text: &str) -> usize {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth -= 1,
            _ => {}
        }
        if depth == 0 && (i == 0 || !is_identifier_byte(bytes[i - 1])) && CLAUSES.iter().any(|k| starts_word(&text[i..], k)) {
            return i;
        }
        i += 1;
    }
    text.len()
}

/// A domain's definition after `AS` (stored, and written by `CREATE`).
pub fn parse_definition(name: &str, text: &str) -> Result<Domain, Refusal> {
    let text = text.trim();
    let base_end = clause_end(text);
    let base = text[..base_end].trim().to_string();
    if base.is_empty() {
        return Err(refusal("42601", "syntax error in CREATE DOMAIN: no base type"));
    }
    let mut domain = Domain { name: name.to_string(), base, not_null: false, default: None, checks: Vec::new(), not_valid: Vec::new() };
    let mut rest = &text[base_end..];
    let mut pending_name: Option<String> = None;
    let mut auto = 0usize;
    while !rest.trim().is_empty() {
        if starts_word(rest, "COLLATE") {
            let after = after_word(rest, "COLLATE");
            let (_, r) = name_at(after).ok_or_else(|| refusal("42601", "syntax error at or near \"COLLATE\""))?;
            rest = r;
        } else if starts_word(rest, "DEFAULT") {
            let after = after_word(rest, "DEFAULT");
            let end = clause_end(after);
            domain.default = Some(after[..end].trim().to_string());
            rest = &after[end..];
        } else if starts_word(rest, "CONSTRAINT") {
            let (n, r) = name_at(after_word(rest, "CONSTRAINT")).ok_or_else(|| refusal("42601", "syntax error at or near \"CONSTRAINT\""))?;
            pending_name = Some(n);
            rest = r;
        } else if starts_word(rest, "NOT") {
            let after = after_word(rest, "NOT");
            if !starts_word(after, "NULL") {
                return Err(refusal("42601", "syntax error at or near \"NOT\""));
            }
            domain.not_null = true;
            pending_name = None;
            rest = after_word(after, "NULL");
        } else if starts_word(rest, "NULL") {
            domain.not_null = false;
            pending_name = None;
            rest = after_word(rest, "NULL");
        } else if starts_word(rest, "CHECK") {
            let after = after_word(rest, "CHECK");
            if !after.starts_with('(') {
                return Err(refusal("42601", "syntax error at or near \"CHECK\""));
            }
            let close = matching_close(after, 0).ok_or_else(|| refusal("42601", "unterminated CHECK in CREATE DOMAIN"))?;
            let expr = after[1..close].trim().to_string();
            let check_name = pending_name.take().unwrap_or_else(|| {
                let n = if auto == 0 { format!("{name}_check") } else { format!("{name}_check{auto}") };
                auto += 1;
                n
            });
            rest = &after[close + 1..];
            if starts_word(rest, "NOT") && starts_word(after_word(rest, "NOT"), "VALID") {
                rest = after_word(after_word(rest, "NOT"), "VALID");
                domain.not_valid.push(check_name.clone());
            }
            domain.checks.push((check_name, expr));
        } else {
            return Err(refusal(
                "42601",
                format!("syntax error at or near \"{}\"", rest.split_whitespace().next().unwrap_or("")),
            ));
        }
    }
    Ok(domain)
}

// ---------------------------------------------------------------------------
// Storage

/// The registry, read once per process; a read that failed is made again.
pub async fn ensure_loaded(database: &Arc<Database>) {
    ensure_loaded_in(database, None).await
}

/// [`ensure_loaded`] for a statement of `tx`, read as that sees the catalogue:
/// a statement of its own would wait for ever for a catalogue `tx` has just
/// made. A name that is rolled back is looked up and not found.
pub(crate) async fn ensure_loaded_in(database: &Arc<Database>, tx: Option<TxId>) {
    if database.domains.loaded.load(Ordering::Acquire) {
        return;
    }
    if database.has_table(DOMAIN_TABLE) {
        let Ok(all) = load(database, None, tx).await else { return };
        for d in all {
            database.domains.note(&d.name);
        }
    }
    database.domains.loaded.store(true, Ordering::Release);
}

/// Adds the names `tx` sees, some of which another node's changes wrote
/// (`applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    // (As stored: one over another that is not noted yet is read alone.)
    for d in load_own(database, None, tx).await? {
        database.domains.note(&d.name);
    }
    Ok(())
}

/// How many domains may stand over one another.
const MOST_OVER: usize = 32;

/// The domains `tx` sees whose names are in `names`, or all of them. One over
/// another domain is what the two are together: the base type of the inner
/// one, its checks first and its `NOT NULL`.
pub async fn load(database: &Arc<Database>, names: Option<&[String]>, tx: Option<TxId>) -> Result<Vec<Domain>, String> {
    let mut found = load_own(database, names, tx).await?;
    for domain in &mut found {
        for _ in 0..MOST_OVER {
            let Some(base) = domain.base_name().filter(|base| *base != domain.name && database.domains.contains(base)) else { break };
            let Some(inner) = load_own(database, Some(&[base]), tx).await?.pop() else { break };
            *domain = over(domain, inner);
        }
    }
    Ok(found)
}

/// `domain`, whose base type is the domain `inner`, as a domain over what
/// `inner` is over.
fn over(domain: &Domain, inner: Domain) -> Domain {
    Domain {
        name: domain.name.clone(),
        base: inner.base,
        not_null: domain.not_null || inner.not_null,
        default: domain.default.clone(),
        checks: inner.checks.into_iter().chain(domain.checks.iter().cloned()).collect(),
        not_valid: inner.not_valid.into_iter().chain(domain.not_valid.iter().cloned()).collect(),
    }
}

/// Of `every`, as [`load_own`] gives them, those over one of `names`, over
/// such a one and so on, each with what it is over.
pub(crate) fn standing_over(every: &[Domain], names: &[String]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    loop {
        let known = |name: &String| names.contains(name) || out.iter().any(|(domain, _)| domain == name);
        let next: Vec<(String, String)> = every
            .iter()
            .filter(|d| !known(&d.name))
            .filter_map(|d| Some((d.name.clone(), d.base_name().filter(|base| known(base))?)))
            .collect();
        if next.is_empty() {
            return out;
        }
        out.extend(next);
    }
}

/// Whether the domain `name` of `every`, or one it is over, is `NOT NULL`,
/// `but` that one left out.
pub(crate) fn asks_not_null(every: &[Domain], name: &str, but: &str) -> bool {
    let mut at = Some(name.to_string());
    for _ in 0..MOST_OVER {
        let Some(domain) = at.and_then(|name| every.iter().find(|d| d.name == name)) else { return false };
        if domain.not_null && domain.name != but {
            return true;
        }
        at = domain.base_name();
    }
    false
}

/// Whether a domain the domain `name` of `every` is over, or one of `outer`,
/// has a check called `check`. A column's constraint is named by its domain
/// and the check, so two of one name would be one.
pub(crate) fn has_check_beside(every: &[Domain], name: &str, outer: &[(String, String)], check: &str) -> bool {
    let has = |d: &Domain| d.checks.iter().any(|(c, _)| c == check);
    if outer.iter().any(|(o, _)| every.iter().any(|d| d.name == *o && has(d))) {
        return true;
    }
    let mut at = every.iter().find(|d| d.name == name).and_then(Domain::base_name);
    for _ in 0..MOST_OVER {
        let Some(domain) = at.and_then(|name| every.iter().find(|d| d.name == name)) else { return false };
        if has(domain) {
            return true;
        }
        at = domain.base_name();
    }
    false
}

/// [`load`], each as it was declared.
pub(crate) async fn load_own(database: &Arc<Database>, names: Option<&[String]>, tx: Option<TxId>) -> Result<Vec<Domain>, String> {
    if !database.has_table(DOMAIN_TABLE) {
        return Ok(Vec::new());
    }
    let filter = match names {
        Some([]) => return Ok(Vec::new()),
        Some(names) => format!(" WHERE name IN ({})", names.iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ")),
        None => String::new(),
    };
    let response = crate::core::rql::user_types::run(database, &format!("SELECT name, definition FROM {DOMAIN_TABLE}{filter}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for row in rows {
        let text = |i: usize| -> String {
            row.columns
                .get(i)
                .filter(|c| c.column_type != crate::core::db_type::DbType::NULL)
                .map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                .unwrap_or_default()
        };
        let name = text(0);
        if let Ok(d) = parse_definition(&name, &text(1)) {
            out.push(d);
        }
    }
    Ok(out)
}

pub async fn store(database: &Arc<Database>, domain: &Domain, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(DOMAIN_TABLE) {
        crate::core::rql::user_types::there_now(database, DOMAIN_TABLE, crate::core::rql::user_types::run(database, DOMAIN_TABLE_DDL, None).await)?;
    }
    let sql = format!(
        "INSERT INTO {DOMAIN_TABLE} (name, definition) VALUES ({}, {})",
        quote(&domain.name),
        quote(&domain.definition())
    );
    crate::core::rql::user_types::run(database, &sql, tx).await?;
    database.domains.note(&domain.name);
    Ok(())
}

pub async fn remove(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    crate::core::rql::user_types::run(database, &format!("DELETE FROM {DOMAIN_TABLE} WHERE name = {}", crate::auth::quote(name)), tx)
        .await
        .map(|_| ())
}

/// The domain and the column that the check `name` over `expression` stands
/// for, in a table of `fields`. Either name may hold the `__` that stands
/// between them: the longest column that fits, and that the check reads, is
/// the one. Cut at the first `__`, the check of a column `a__b` was taken for
/// one of the column `a`, which `DROP DOMAIN … CASCADE` then dropped.
pub(crate) fn constraint_parts(
    name: &str,
    expression: &str,
    fields: &[crate::core::row::schema::SchemaField],
) -> Option<(String, String)> {
    let rest = name.strip_prefix(CONSTRAINT_PREFIX)?;
    let found = fields
        .iter()
        .filter(|f| !f.is_deleted)
        .filter_map(|f| Some((column_at(rest, expression, &f.name)?, f.name.as_str())))
        .max_by_key(|(_, column)| column.len());
    if let Some((at, column)) = found {
        return Some((rest[..at].to_string(), column.to_string()));
    }
    let (domain, rest) = rest.split_once("__")?;
    Some((domain.to_string(), rest.split("__").next().unwrap_or(rest).to_string()))
}

/// Where `__` and `column` stand in `rest`, a check's name after its prefix,
/// when the check may be that column's.
pub(crate) fn column_at(rest: &str, expression: &str, column: &str) -> Option<usize> {
    let mark = format!("__{}", column.to_ascii_lowercase());
    let rest = rest.to_ascii_lowercase();
    let own = rest.strip_suffix(OWN_NOT_NULL).and_then(|r| r.strip_suffix("__"));
    let marker = expression.trim_matches(|c: char| c == '(' || c == ')' || c.is_whitespace()).eq_ignore_ascii_case("true");
    let at = if own.is_some() || marker {
        // Nothing follows the column.
        let whole = own.unwrap_or(&rest);
        whole.len().checked_sub(mark.len()).filter(|_| whole.ends_with(&mark))?
    } else {
        let quoted = expression.contains(&crate::core::rql::views::quote_ident(column));
        let read = |word: &str| word.eq_ignore_ascii_case(column);
        if !quoted && !expression.split(|c: char| !(c.is_alphanumeric() || c == '_')).any(read) {
            return None;
        }
        rest.find(&format!("{mark}__"))?
    };
    (at > 0).then_some(at)
}

/// Every domain column: (table, column, domain), from the constraints.
pub fn domain_columns(database: &Database) -> Vec<(String, String, String)> {
    let mut out: Vec<(String, String, String)> = Vec::new();
    for table in database.table_names() {
        let Some(view) = database.schema_view(&table) else { continue };
        for check in &view.schema().checks {
            if check.is_deleted {
                continue;
            }
            let Some((domain, column)) = constraint_parts(&check.name, &check.expression, &view.schema().fields) else { continue };
            if !out.iter().any(|(t, c, d)| *t == table && *c == column && *d == domain) {
                out.push((table.clone(), column, domain));
            }
        }
    }
    out
}

/// A violated domain check as PostgreSQL reports it: 23514, naming the
/// domain and its constraint.
pub fn violation(message: &str) -> Option<String> {
    let name = crate::core::rql::user_types::broken_check(message, CONSTRAINT_PREFIX)?;
    let (domain, rest) = name.split_once("__")?;
    let (_, check) = rest.split_once("__")?;
    Some(format!(
        "value for domain {} violates check constraint \"{check}\"",
        crate::core::rql::user_types::told_name(domain)
    ))
}

/// [`violation`], where the table that `message` names says which column the
/// check is of: cut at the first `__`, the check of a column `a__b` was
/// reported as `b__pos_check`.
pub(crate) fn violation_in(database: &Database, message: &str) -> Option<String> {
    let name = crate::core::rql::user_types::broken_check(message, CONSTRAINT_PREFIX)?;
    let (_, rest) = message.split_once("relation \"")?;
    let (table, _) = rest.split_once('"')?;
    let view = database.schema_view(table)?;
    let is_named = |check: &str| check.strip_prefix(CONSTRAINT_PREFIX).is_some_and(|own| own == name);
    let check = view.schema().checks.iter().find(|c| !c.is_deleted && is_named(&c.name))?;
    let (domain, column) = constraint_parts(&check.name, &check.expression, &view.schema().fields)?;
    let own = name.get(domain.len() + 2 + column.len()..)?.strip_prefix("__")?;
    Some(format!("value for domain {} violates check constraint \"{own}\"", crate::core::rql::user_types::told_name(&domain)))
}

/// The column a not-null violation names, and its table: `null value in
/// column "a" of relation "t" violates …`, `column "a" of relation "t"
/// contains null values`.
fn null_in(message: &str) -> Option<(&str, &str)> {
    let rest = message.strip_prefix("null value in ").unwrap_or(message).strip_prefix("column \"")?;
    let (column, rest) = rest.split_once("\" of relation \"")?;
    let (table, what) = rest.rsplit_once('"')?;
    matches!(what, " violates not-null constraint" | " contains null values").then_some((column, table))
}

/// A NULL a column refused, `message`, as PostgreSQL reports it when the
/// column is of a domain that is `NOT NULL`: the value is refused as no value
/// of the domain, before the column is asked. `sql` is the statement, which
/// says the domain of a column it was adding. `None` for any other message,
/// and for a column whose own `NOT NULL` it is.
pub(crate) async fn null_violation(database: &Arc<Database>, message: &str, sql: &str, tx: Option<TxId>) -> Option<String> {
    let (column, table) = null_in(message)?;
    if !database.has_table(DOMAIN_TABLE) {
        return None;
    }
    let declared = database.schema_view(table).and_then(|view| {
        // (A domain with no check is kept by a marker that ends in the column.)
        view.schema().checks.iter().filter(|c| !c.is_deleted).find_map(|check| {
            let (domain, own) = constraint_parts(&check.name, &check.expression, &view.schema().fields)?;
            (own == column).then_some(domain)
        })
    });
    let domain = declared.or_else(|| {
        let found = crate::core::rql::user_types::column_definitions(sql)?;
        found.definitions.iter().find_map(|&(start, end)| {
            let (name, type_start) = crate::core::rql::user_types::column_name_and_type(sql, start, end)?;
            (name == column).then(|| name_at(&sql[type_start..end])).flatten().map(|(ty, _)| ty)
        })
    })?;
    let defined = load(database, Some(std::slice::from_ref(&domain)), tx).await.ok()?;
    defined
        .iter()
        .any(|d| d.name == domain && d.not_null)
        .then(|| format!("domain {} does not allow null values", crate::core::rql::user_types::told_name(&domain)))
}

// ---------------------------------------------------------------------------
// Rewriting statements

/// Whether a type's name is `written` with the schema `public`.
fn is_in_public(written: &str) -> bool {
    written.trim_start().split_once('.').is_some_and(|(schema, _)| fold(schema.trim()) == "public")
}

/// A domain's name at `sql[at..]`, with where it ends.
fn domain_at<'d>(sql: &str, at: usize, defs: &'d [Domain]) -> Option<(&'d Domain, usize)> {
    let (name, rest) = name_at(&sql[at..])?;
    let end = sql.len() - rest.len();
    if sql.as_bytes().get(end).is_some_and(|b| is_identifier_byte(*b) || *b == b'.' || *b == b'(' || *b == b'[') {
        return None;
    }
    if !is_in_public(&sql[at..end]) && crate::core::rql::user_types::is_engines_type(&name) {
        return None;
    }
    defs.iter().find(|d| d.name == name).map(|d| (d, end))
}

/// `sql` with each use of a domain it names in its stored form; `None` when
/// it names none.
pub async fn rewrite(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    ensure_loaded(database).await;
    let mentioned = database.domains.mentioned_in(sql);
    if mentioned.is_empty() {
        return Ok(None);
    }
    let defs = load(database, Some(&mentioned), tx).await.map_err(|e| refusal("XX000", e))?;
    if defs.is_empty() {
        return Ok(None);
    }
    rewrite_with(sql, &defs)
}

/// [`rewrite`] over the domains `defs`.
pub fn rewrite_with(sql: &str, defs: &[Domain]) -> Result<Option<String>, Refusal> {
    if parse_domain_statement(sql).is_some() {
        return Ok(None);
    }
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    // Column definitions.
    if let Some(found) = crate::core::rql::user_types::column_definitions(sql) {
        for at in &found.type_changes {
            if let Some((d, _)) = domain_at(sql, *at, defs) {
                return Err(refusal(
                    "0A000",
                    format!("a statement of no session cannot change a column's type to the domain {}", d.name),
                ));
            }
        }
        for (start, end) in found.definitions {
            let Some((column, type_start)) = crate::core::rql::user_types::column_name_and_type(sql, start, end) else { continue };
            let Some((d, type_end)) = domain_at(sql, type_start, defs) else { continue };
            let own_default = crate::core::rql::join::find_keyword(&sql[type_end..end], "DEFAULT", 0).is_some();
            check_stored(d, !own_default)?;
            let mut declaration = d.column_declaration(&column);
            // The column's own `NOT NULL`, kept apart from the domain's.
            if has_not_null(&sql[type_end..end]) {
                declaration.push_str(&format!(
                    " CONSTRAINT {} CHECK (TRUE)",
                    crate::core::rql::views::quote_ident(&own_not_null_marker(&d.name, &column))
                ));
            }
            edits.push((type_start, type_end, declaration));
            // The domain's default, unless the column has its own.
            if let Some(default) = &d.default
                && !own_default
            {
                let end = start + sql[start..end].trim_end().len();
                edits.push((end, end, format!(" DEFAULT {default}")));
            }
        }
    }
    // `x::d` and `CAST(x AS d)`.
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let at = if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
            Some(i + 2 + (sql[i + 2..].len() - sql[i + 2..].trim_start().len()))
        } else if (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && bytes.len() > i + 3
            && bytes[i..i + 2].eq_ignore_ascii_case(b"AS")
            && bytes[i + 2].is_ascii_whitespace()
        {
            Some(i + 2 + (sql[i + 2..].len() - sql[i + 2..].trim_start().len()))
        } else {
            None
        };
        if let Some(at) = at
            && let Some((d, end)) = domain_at(sql, at, defs)
        {
            // `AS d` only inside a CAST: followed by its closing parenthesis.
            let is_cast_as = bytes[i] != b':';
            if !is_cast_as || sql[end..].trim_start().starts_with(')') {
                check_stored(d, false)?;
                match checked_cast(sql, i, at, end, d)? {
                    Some(edit) => edits.push(edit),
                    None => edits.push((at, end, d.base.clone())),
                }
                i = end;
                continue;
            }
        }
        i += 1;
    }
    if edits.is_empty() {
        return Ok(None);
    }
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0;
    for (start, end, text) in edits {
        if start < copied {
            continue;
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// Whether a column definition's text after its type says `NOT NULL` (outside
/// quotes and parentheses: not a `CHECK (x IS NOT NULL)`).
fn has_not_null(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {}
        }
        if depth == 0
            && (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && starts_word(&text[i..], "NOT")
            && starts_word(after_word(&text[i..], "NOT"), "NULL")
        {
            return true;
        }
        i += 1;
    }
    false
}

/// A cast to a domain with constraints as the checked call that answers it:
/// the edit replacing the whole cast, operand included. `None` for a domain
/// with nothing to check (a plain cast to its base), and for an operand this
/// cannot delimit. `cast_at` is the `::` or `AS`, `type_at..type_end` the
/// domain's name.
fn checked_cast(
    sql: &str,
    cast_at: usize,
    type_at: usize,
    type_end: usize,
    d: &Domain,
) -> Result<Option<(usize, usize, String)>, Refusal> {
    if d.checks.is_empty() && !d.not_null {
        return Ok(None);
    }
    let (start, end, operand) = if sql.as_bytes()[cast_at] == b':' {
        let Some(start) = cast_operand_start(sql, cast_at) else { return Ok(None) };
        (start, type_end, sql[start..cast_at].trim())
    } else {
        // `CAST(x AS d)`: from `CAST` to its closing parenthesis.
        let Some(open) = unmatched_open_before(sql, cast_at) else { return Ok(None) };
        let head = sql[..open].trim_end();
        if !(head.len() >= 4 && head.as_bytes()[head.len() - 4..].eq_ignore_ascii_case(b"CAST")) {
            return Ok(None);
        }
        let Some(close) = sql[type_end..].find(')').map(|p| type_end + p) else { return Ok(None) };
        (head.len() - 4, close + 1, sql[open + 1..cast_at].trim())
    };
    let _ = type_at;
    // A `::` operand is a primary expression (`::` binds tightest), written
    // bare so `$1::int` still types its parameter; a CAST's may be any
    // expression, and is parenthesised.
    let value = if sql.as_bytes()[cast_at] == b':' {
        format!("({operand}::{})", d.base)
    } else {
        format!("(({operand})::{})", d.base)
    };
    let mut call = check_call(&value, d);
    // A whole select item is named for its type, as PostgreSQL names a cast
    // (`posint`), not for the call that checks it.
    if crate::core::sql_scan::whole_select_item(sql, start, end) {
        call.push_str(&format!(" AS {}", crate::core::rql::user_types::display_name(&d.name)));
    }
    Ok(Some((start, end, call)))
}

/// `value`, an expression of `d`'s base type, held to what `d` asks of it:
/// as it is when that is nothing.
pub(crate) fn checked(value: &str, d: &Domain) -> Result<String, Refusal> {
    if d.checks.is_empty() && !d.not_null {
        return Ok(value.to_string());
    }
    // Each check holds the value once for every `VALUE`, and a domain over a
    // domain what that one made of it.
    let uses = |expr: &str| expr.to_ascii_lowercase().matches("value").count();
    let copies = 1 + d.checks.iter().map(|(_, expr)| uses(expr)).sum::<usize>();
    let most = crate::core::stack_limit::most_text(d.checks.iter().map(|(_, expr)| expr.len()).sum());
    crate::core::stack_limit::fits_text(most.max(value.len().saturating_mul(2)), value.len().saturating_mul(copies))?;
    Ok(check_call(value, d))
}

/// The call that answers `value` or fails: see the module's comment.
fn check_call(value: &str, d: &Domain) -> String {
    // Put in for each check, it would be checked as one value and answer
    // another.
    let once = d.reads_again() && crate::core::rql::replicated_values::calls_volatile(value);
    let mut call = format!(
        "__rdb_domain_value({value}, {}, {}",
        crate::core::value_codec::quote_sql(&crate::core::rql::user_types::told_name(&d.name)),
        if d.not_null { "TRUE" } else { "FALSE" }
    );
    for (name, expr) in &d.checks {
        if name.starts_with(crate::core::rql::user_types::CONSTRAINT_PREFIX) {
            call.push_str(&format!(
                ", {}, {}",
                crate::core::value_codec::quote_sql(name),
                crate::core::value_codec::quote_sql(expr)
            ));
            continue;
        }
        if once {
            call.push_str(&format!(
                ", {}, {}",
                crate::core::value_codec::quote_sql(&format!("{ONCE}{name}")),
                crate::core::value_codec::quote_sql(expr)
            ));
            continue;
        }
        // As a CASE: a condition is no function argument here. A NULL check
        // passes, as a CHECK constraint's does: `NOT NULL` is NULL, the ELSE.
        call.push_str(&format!(
            ", {}, CASE WHEN NOT ({}) THEN 0 ELSE 1 END",
            crate::core::value_codec::quote_sql(name),
            value_as(expr, value)
        ));
    }
    call.push(')');
    call
}

/// Where the operand of the `::` at `at` begins: a literal, a quoted or
/// qualified name, a call or parenthesised expression, a subscript, and a
/// cast chain before it (`x::text::d`). `::` binds tighter than any
/// operator, so nothing else belongs to it.
fn cast_operand_start(sql: &str, at: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let back_ws = |mut i: usize| {
        while i > 0 && bytes[i - 1].is_ascii_whitespace() {
            i -= 1;
        }
        i
    };
    let mut i = back_ws(at);
    loop {
        if i == 0 {
            return None;
        }
        match bytes[i - 1] {
            b'\'' => {
                // Back over `'…'`, a doubled quote inside it included.
                let mut k = i - 1;
                loop {
                    let p = sql[..k].rfind('\'')?;
                    if p > 0 && bytes[p - 1] == b'\'' {
                        k = p - 1;
                        continue;
                    }
                    k = p;
                    break;
                }
                i = k;
                // `E'…'`, `B'…'`, `X'…'`.
                if i > 0 && matches!(bytes[i - 1], b'E' | b'e' | b'B' | b'b' | b'X' | b'x') && (i < 2 || !is_identifier_byte(bytes[i - 2])) {
                    i -= 1;
                }
            }
            b'"' => {
                i = sql[..i - 1].rfind('"')?;
            }
            b')' | b']' => {
                let (open_byte, close_byte) = if bytes[i - 1] == b')' { (b'(', b')') } else { (b'[', b']') };
                let mut depth = 0usize;
                let mut k = i;
                loop {
                    if k == 0 {
                        return None;
                    }
                    k -= 1;
                    if bytes[k] == close_byte {
                        depth += 1;
                    } else if bytes[k] == open_byte {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                }
                i = k;
                // A call's name, or what a subscript applies to.
                if i > 0 && (is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'"' || bytes[i - 1] == b']' || bytes[i - 1] == b')') {
                    continue;
                }
            }
            b if is_identifier_byte(b) || b == b'.' || b == b'$' => {
                while i > 0 && (is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'$')) {
                    i -= 1;
                    // `t."c"`: the quoted part of a qualified name.
                    if i > 0 && bytes[i - 1] == b'"' {
                        i = sql[..i - 1].rfind('"')?;
                    }
                }
            }
            _ => return None,
        }
        // A cast chain: `x::text::d` casts `x::text`.
        let before = back_ws(i);
        if before >= 2 && &bytes[before - 2..before] == b"::" {
            i = back_ws(before - 2);
            continue;
        }
        return Some(i);
    }
}

/// The `(` before `at` that no `)` between them closes.
fn unmatched_open_before(sql: &str, at: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut depth = 0usize;
    let mut k = at;
    while k > 0 {
        k -= 1;
        match bytes[k] {
            b')' => depth += 1,
            b'(' if depth == 0 => return Some(k),
            b'(' => depth -= 1,
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn posint() -> Domain {
        match parse_domain_statement("CREATE DOMAIN posint AS int CHECK (VALUE > 0)").unwrap().unwrap() {
            DomainStatement::Create(d) => d,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn domain_statements_parse() {
        assert_eq!(
            posint(),
            Domain { name: "posint".into(), base: "int".into(), not_null: false, default: None, checks: vec![("posint_check".into(), "VALUE > 0".into())], not_valid: vec![] }
        );
        let d = match parse_domain_statement("CREATE DOMAIN \"Code\" AS varchar(10) DEFAULT 'x' NOT NULL CONSTRAINT short CHECK (length(VALUE) < 5) CHECK (VALUE <> '')")
            .unwrap()
            .unwrap()
        {
            DomainStatement::Create(d) => d,
            other => panic!("{other:?}"),
        };
        assert_eq!(d.name, "Code");
        assert_eq!(d.base, "varchar(10)");
        assert_eq!(d.default.as_deref(), Some("'x'"));
        assert!(d.not_null);
        assert_eq!(d.checks, vec![("short".into(), "length(VALUE) < 5".into()), ("Code_check".into(), "VALUE <> ''".into())]);
        // Stored and read back the same.
        assert_eq!(parse_definition("Code", &d.definition()).unwrap(), d);
        assert_eq!(
            parse_domain_statement("DROP DOMAIN IF EXISTS a, public.b CASCADE").unwrap().unwrap(),
            DomainStatement::Drop { names: vec!["a".into(), "b".into()], if_exists: true, cascade: true }
        );
        assert!(parse_domain_statement("CREATE TABLE domain (x int)").is_none());
    }

    #[test]
    fn a_domains_base_type_is_a_type() {
        for sql in ["CREATE DOMAIN d AS (int)", "CREATE DOMAIN d AS (SELECT v FROM t)", "CREATE DOMAIN d varchar((SELECT 1))"] {
            assert_eq!(parse_domain_statement(sql).unwrap().unwrap_err().0, "42601", "{sql}");
        }
        assert!(parse_domain_statement("CREATE DOMAIN d AS numeric(10, 2)").unwrap().is_ok());
    }

    #[test]
    fn alter_domain_actions_parse() {
        let alter = |sql: &str| match parse_domain_statement(sql).unwrap() {
            Ok(DomainStatement::Alter { name, action }) => Ok((name, action)),
            Ok(other) => panic!("{other:?}"),
            Err((code, _)) => Err(code),
        };
        let d = |a: DomainAlter| Ok(("posint".to_string(), a));
        assert_eq!(alter("ALTER DOMAIN posint SET DEFAULT 1 + 1"), d(DomainAlter::SetDefault("1 + 1".into())));
        assert_eq!(alter("ALTER DOMAIN public.posint DROP DEFAULT;"), d(DomainAlter::DropDefault));
        assert_eq!(alter("ALTER DOMAIN posint SET NOT NULL"), d(DomainAlter::SetNotNull));
        assert_eq!(alter("ALTER DOMAIN posint ADD CONSTRAINT nn NOT NULL"), d(DomainAlter::SetNotNull));
        assert_eq!(alter("alter domain posint drop not null"), d(DomainAlter::DropNotNull));
        assert_eq!(
            alter("ALTER DOMAIN posint ADD CONSTRAINT \"Small\" CHECK (VALUE < (10))"),
            d(DomainAlter::AddCheck { name: Some("Small".into()), expr: "VALUE < (10)".into(), not_valid: false })
        );
        assert_eq!(
            alter("ALTER DOMAIN posint ADD CHECK (VALUE <> 3)"),
            d(DomainAlter::AddCheck { name: None, expr: "VALUE <> 3".into(), not_valid: false })
        );
        assert_eq!(
            alter("ALTER DOMAIN posint ADD CHECK (VALUE < 9) NOT VALID"),
            d(DomainAlter::AddCheck { name: None, expr: "VALUE < 9".into(), not_valid: true })
        );
        assert_eq!(
            alter("ALTER DOMAIN posint DROP CONSTRAINT IF EXISTS small CASCADE"),
            d(DomainAlter::DropConstraint { name: "small".into(), if_exists: true })
        );
        assert_eq!(
            alter("ALTER DOMAIN posint RENAME CONSTRAINT a TO b"),
            d(DomainAlter::RenameConstraint { from: "a".into(), to: "b".into() })
        );
        assert_eq!(alter("ALTER DOMAIN posint VALIDATE CONSTRAINT a"), d(DomainAlter::ValidateConstraint("a".into())));
        assert_eq!(alter("ALTER DOMAIN posint RENAME TO pint"), d(DomainAlter::RenameTo("pint".into())));
        // What pg_dump writes, and nothing to change here.
        assert_eq!(alter("ALTER DOMAIN public.posint OWNER TO postgres"), d(DomainAlter::Nothing));
        assert_eq!(alter("ALTER DOMAIN posint SET SCHEMA public"), d(DomainAlter::Nothing));
        assert_eq!(alter("ALTER DOMAIN posint SET SCHEMA other"), Err("0A000"));
        assert_eq!(alter("ALTER DOMAIN posint FROBNICATE"), Err("42601"));
        assert_eq!(alter("ALTER DOMAIN posint SET NOT NULL extra"), Err("42601"));
        // The name an unnamed check takes: the first free one.
        let mut p = posint();
        assert_eq!(p.next_check_name(), "posint_check1");
        p.checks.push(("posint_check1".into(), "TRUE".into()));
        assert_eq!(p.next_check_name(), "posint_check2");
    }

    #[test]
    fn a_domain_is_one_type_and_one_default() {
        let code = |sql: &str| parse_domain_statement(sql).unwrap().map(|_| ()).map_err(|(code, _)| code);
        // As a stored row reads, and as `CREATE DOMAIN` is written.
        for (definition, taken) in [
            ("int, DROP COLUMN secret", false),
            ("int, ALTER COLUMN secret SET DEFAULT 'evil'", false),
            ("int DEFAULT 1, DROP COLUMN secret", false),
            ("int DEFAULT 1, RENAME TO stolen", false),
            ("int DEFAULT 1) , (2", false),
            ("int DEFAULT (1", false),
            ("int DEFAULT (1]", false),
            ("int DEFAULT 1; DROP TABLE t", false),
            ("int DEFAULT 1 REFERENCES t(id)", false),
            ("int DEFAULT 1 -- the rest", false),
            ("int REFERENCES t(id)", false),
            ("int UNIQUE", false),
            ("int GENERATED ALWAYS AS (1) STORED", false),
            ("int 5", false),
            ("int foo", false),
            ("int . REFERENCES year(id)", false),
            ("int . UNIQUE", false),
            ("int . \"a UNIQUE b\"", false),
            ("int . notunique", false),
            ("numeric(5,2) . UNIQUE", false),
            ("int( REFERENCES year(id) )", false),
            ("int( UNIQUE )", false),
            ("int[ UNIQUE ]", false),
            ("int('x UNIQUE y')", false),
            ("int\u{2003}UNIQUE", false),
            ("int\u{a0}UNIQUE", false),
            ("int DEFAULT 1\u{3000}UNIQUE", false),
            ("int DEFAULT 1\u{a0}REFERENCES year(id)", false),
            ("int DEFAULT \u{3000}UNIQUE", false),
            ("int DEFAULT ARRAY[1 UNIQUE ]", false),
            ("int DEFAULT x . UNIQUE", false),
            ("int DEFAULT 7 + (GENERATED (')', ') UNIQUE '))", false),
            ("int", true),
            ("\"Check Status\"", true),
            ("public.unique_kind", true),
            ("text DEFAULT 'my UNIQUE key, it''s a CHECK'", true),
            ("text DEFAULT 'a\u{3000}UNIQUE b'", true),
            ("text DEFAULT 'generated (auto)'", true),
            ("text DEFAULT lower('REFERENCES t(id)')", true),
            ("int[] DEFAULT ARRAY[1,2]", true),
            ("int ARRAY[3]", true),
            ("numeric(10,2) DEFAULT round(1.234, 2) NOT NULL", true),
            ("numeric(5,-2)", true),
            ("public.\"Mood\"[]", true),
            ("pg_catalog.int4", true),
            ("double precision", true),
            ("character varying(5) COLLATE \"C\" DEFAULT 'a, b; (c'", true),
            ("timestamp(3) with time zone DEFAULT now() AT TIME ZONE 'UTC'", true),
            ("interval day to second", true),
            ("text COMPRESSION zstd", true),
            ("int DEFAULT NULL", true),
            ("text DEFAULT CASE WHEN true THEN 'a' ELSE 'b' END CHECK (VALUE <> 'c')", true),
        ] {
            assert_eq!(code(&format!("CREATE DOMAIN d AS {definition}")).is_ok(), taken, "{definition}");
            let stored = vec![parse_definition("d", definition).unwrap()];
            for sql in ["ALTER TABLE t ADD COLUMN x d", "CREATE TABLE t (id int, x d)"] {
                assert_eq!(rewrite_with(sql, &stored).is_ok(), taken, "{sql}: {definition}");
            }
        }
        for (default, taken) in [
            ("1, DROP COLUMN secret", false),
            ("1, RENAME TO v4gone", false),
            ("1, DROP CONSTRAINT v5_pkey", false),
            ("1, ALTER COLUMN secret SET DEFAULT 'evil', ADD COLUMN zz int", false),
            ("1,", false),
            ("1) , (2", false),
            ("1 CHECK (VALUE > 2)", false),
            ("ARRAY[1, 2]", true),
            ("coalesce(NULL, 'a, b')", true),
            ("'x' COLLATE \"C\"", true),
            ("now() - interval '1 day'", true),
            ("NULL", true),
        ] {
            let sql = format!("ALTER DOMAIN d SET DEFAULT {default}");
            assert_eq!(code(&sql), if taken { Ok(()) } else { Err("42601") }, "{sql}");
        }
        // Only what is written out is asked about.
        let stored = vec![parse_definition("d", "int DEFAULT 1, DROP COLUMN secret").unwrap()];
        assert!(rewrite_with("ALTER TABLE t ADD COLUMN x d DEFAULT 2", &stored).is_ok());
        assert!(rewrite_with("SELECT 1::d", &stored).is_ok());
        let stored = vec![parse_definition("d", "int, (SELECT 1)").unwrap()];
        assert_eq!(rewrite_with("SELECT 1::d", &stored).unwrap_err().0, "42601");
    }

    #[test]
    fn a_columns_own_not_null_is_marked_apart_from_the_domains() {
        let d = vec![posint()];
        assert_eq!(
            rewrite_with("CREATE TABLE t (id int, x posint NOT NULL, y posint CHECK (y IS NOT NULL))", &d).unwrap().as_deref(),
            Some(
                "CREATE TABLE t (id int, x int CONSTRAINT \"__domain_posint__x__posint_check\" CHECK (\"x\" > 0) \
                 CONSTRAINT \"__domain_posint__x____own_not_null\" CHECK (TRUE) NOT NULL, \
                 y int CONSTRAINT \"__domain_posint__y__posint_check\" CHECK (\"y\" > 0) CHECK (y IS NOT NULL))"
            )
        );
    }

    #[test]
    fn a_domain_column_is_its_base_type_with_its_constraints() {
        let d = vec![posint(), Domain { name: "nn".into(), base: "text".into(), not_null: true, default: Some("'?'".into()), checks: vec![], not_valid: vec![] }];
        assert_eq!(
            rewrite_with("CREATE TABLE t (id int, x posint, y nn, z nn DEFAULT 'z')", &d).unwrap().as_deref(),
            Some(
                "CREATE TABLE t (id int, x int CONSTRAINT \"__domain_posint__x__posint_check\" CHECK (\"x\" > 0), \
                 y text NOT NULL CONSTRAINT \"__domain_nn__y\" CHECK (TRUE) DEFAULT '?', \
                 z text NOT NULL CONSTRAINT \"__domain_nn__z\" CHECK (TRUE) DEFAULT 'z')"
            )
        );
        let d5 = vec![Domain { name: "five".into(), base: "int".into(), not_null: false, default: Some("5".into()), checks: vec![], not_valid: vec![] }];
        assert_eq!(
            rewrite_with("CREATE TABLE t (x five PRIMARY KEY, y int)", &d5).unwrap().as_deref(),
            Some("CREATE TABLE t (x int CONSTRAINT \"__domain_five__x\" CHECK (TRUE) PRIMARY KEY DEFAULT 5, y int)")
        );
        // A domain with a check: the cast is checked, its operand whole.
        let call = |value: String| {
            format!("__rdb_domain_value({value}, 'posint', FALSE, 'posint_check', CASE WHEN NOT ({value} > 0) THEN 0 ELSE 1 END)")
        };
        // `x::posint`: the operand bare; `CAST(x AS posint)`: parenthesised.
        let checked = |v: &str| call(format!("({v}::int)"));
        let cast = |v: &str| call(format!("(({v})::int)"));
        assert_eq!(
            rewrite_with("SELECT 5::posint, CAST('3' AS posint), x AS posint FROM t", &d).unwrap(),
            Some(format!("SELECT {} AS posint, {} AS posint, x AS posint FROM t", checked("5"), cast("'3'")))
        );
        for (operand, sql) in [
            ("t.a", "SELECT t.a::posint FROM t"),
            ("'it''s'", "SELECT 'it''s'::posint"),
            ("upper(s)::text", "SELECT upper(s)::text::posint FROM t"),
            ("(a + 1)", "SELECT (a + 1)::posint FROM t"),
            ("a[1]", "SELECT a[1]::posint FROM t"),
            ("\"A\"", "SELECT \"A\"::posint FROM t"),
        ] {
            let rewritten = rewrite_with(sql, &d).unwrap().expect(sql);
            assert!(rewritten.contains(&checked(operand)), "{sql}: {rewritten}");
        }
        // `-5::posint` is `-(5::posint)`, as PostgreSQL binds it.
        assert_eq!(rewrite_with("SELECT -5::posint", &d).unwrap(), Some(format!("SELECT -{}", checked("5"))));
        assert_eq!(rewrite_with("SELECT 5::posint + 1", &d).unwrap(), Some(format!("SELECT {} + 1", checked("5"))));
        // One that changes is read once.
        assert_eq!(
            rewrite_with("SELECT random()::posint + 1", &d).unwrap().as_deref(),
            Some("SELECT __rdb_domain_value((random()::int), 'posint', FALSE, '__rdb_check:posint_check', 'VALUE > 0') + 1")
        );
        let number = |n: i32| crate::core::rql::expr::Value::Data { bytes: n.to_le_bytes().to_vec(), db_type: crate::core::db_type::DbType::I32 };
        assert_eq!(broken_by("__rdb_check:c", "VALUE > 0 AND VALUE < 9", &number(-4)), Ok(Some("c")));
        assert_eq!(broken_by("__rdb_check:c", "VALUE > 0 AND VALUE < 9", &number(4)), Ok(None));
        assert_eq!(broken_by("__rdb_check:c", "VALUE > 0", &crate::core::rql::expr::Value::Null), Ok(None));
        assert_eq!(broken_by("c", "VALUE > 0", &number(-4)), Ok(None));
        // Nothing to check: the base type alone.
        let d5 = vec![match parse_domain_statement("CREATE DOMAIN five AS int DEFAULT 5").unwrap().unwrap() {
            DomainStatement::Create(d) => d,
            other => panic!("{other:?}"),
        }];
        assert_eq!(rewrite_with("SELECT 1::five", &d5).unwrap().as_deref(), Some("SELECT 1::int"));
        assert_eq!(rewrite_with("ALTER TABLE t ALTER COLUMN x TYPE posint", &d).unwrap_err().0, "0A000");
        assert_eq!(rewrite_with("SELECT 'posint'", &d).unwrap(), None);
    }

    #[test]
    fn a_violation_is_postgresql_s() {
        assert_eq!(
            violation("new row for relation \"t\" violates check constraint \"__domain_posint__x__posint_check\"").as_deref(),
            Some("value for domain posint violates check constraint \"posint_check\"")
        );
        assert_eq!(violation("new row for relation \"t\" violates check constraint \"c\""), None);
    }

    #[test]
    fn a_domain_named_like_an_engines_type_is_the_one_in_public() {
        let defs = [parse_definition("text", "int CHECK (VALUE > 0)").unwrap(), parse_definition("citext", "text").unwrap(), parse_definition("money", "numeric(12,2) CHECK (VALUE >= 0)").unwrap()];
        for sql in ["SELECT 'a'::text", "SELECT CAST('a' AS \"text\")", "SELECT 'a'::pg_catalog.text", "CREATE TABLE t (a text)"] {
            assert_eq!(rewrite_with(sql, &defs).unwrap(), None, "{sql}");
        }
        for sql in ["SELECT 1::public.text", "SELECT 'a'::citext", "SELECT 5::money", "CREATE TABLE t (a money)", "CREATE TABLE t (a public.text)"] {
            assert!(rewrite_with(sql, &defs).unwrap().is_some(), "{sql}");
        }
    }
}

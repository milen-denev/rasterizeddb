//! `COMMENT ON <object> … IS '…'`: stored, and read back by
//! `obj_description`, `col_description`, `shobj_description`,
//! `pg_description` and `pg_shdescription`. They were accepted and thrown
//! away ("comments are not stored"), so a migration's comment read back as
//! NULL (n8n, Doctrine's table and column comments), and a comment on an
//! index, a constraint, a function or a type was lost with no word said.
//!
//! The comments are rows of [`COMMENT_TABLE`], one per object, a NULL
//! comment deleting its row as PostgreSQL's does. A comment whose object is
//! gone is not read, and [`sweep`] deletes it before a statement can make a
//! new object of the same name.
//!
//! A relation's or a column's row holds their names (`tbl`, `col`), as it
//! always has. Any other object's `tbl` starts with [`KIND_MARK`] and its
//! kind, which no relation's name does, so an older server passes over it.
//!
//! The functions are rewritten before the statement runs, as a `CASE` over
//! the stored comments' oids (`(oid, attnum)` for a column): there are few,
//! and the evaluator that answers a call has no database to read.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;

pub const COMMENT_TABLE: &str = "__rdb_comment";

const COMMENT_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_comment (\
     id TEXT NOT NULL, \
     tbl TEXT NOT NULL, \
     col TEXT, \
     body TEXT NOT NULL)";

/// What a stored `tbl` starts with for an object that is no relation and no
/// column: `<mark><kind>[<mark><the relation or domain it is on>]`.
const KIND_MARK: char = '\u{1}';

/// The object a comment is on. Names are as the engine stores them once
/// [`resolve`]d; an index's table is empty until then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A table, view, materialized view or foreign table.
    Relation(String),
    Column { table: String, column: String },
    /// The collation of a client's own a column was given, kept as the
    /// "comment" on it (`rql::collations`): no comment, and listed as none.
    /// A server that knows no such kind passes over it.
    Collated { table: String, column: String },
    Index { table: String, name: String },
    /// What an index was declared with that it is not built from, kept in the
    /// same way (`rql::index_forms`).
    IndexForm { table: String, name: String },
    /// A constraint `NOT ENFORCED`, kept in the same way
    /// (`rql::unenforced`).
    Unenforced { table: String, name: String },
    Sequence(String),
    Constraint { table: String, name: String },
    DomainConstraint { domain: String, name: String },
    Trigger { table: String, name: String },
    Policy { table: String, name: String },
    /// A function or procedure. `args` is `None` for a name written without
    /// its argument types; resolved, they are the stored ones.
    Routine { name: String, args: Option<Vec<String>> },
    /// An enum type or a domain.
    Type(String),
    Database(String),
    Role(String),
    /// `public`: no other schema exists here.
    Schema(String),
}

/// One `COMMENT ON`, parsed: the object and the comment (`None` for `IS NULL`).
#[derive(Debug, Clone, PartialEq)]
pub struct Comment {
    pub target: Target,
    pub body: Option<String>,
}

/// A stored comment.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub target: Target,
    pub body: String,
    /// Where a column of a view is, from 1: a table's says so itself.
    pub at: Option<i64>,
}

impl Target {
    /// The `tbl` and `col` it is stored under.
    fn key(&self) -> (String, Option<String>) {
        let plain = |kind: &str, name: &str| (format!("{KIND_MARK}{kind}"), Some(name.to_string()));
        let on = |kind: &str, parent: &str, name: &str| (format!("{KIND_MARK}{kind}{KIND_MARK}{parent}"), Some(name.to_string()));
        match self {
            Target::Relation(name) => (name.clone(), None),
            Target::Column { table, column } => (table.clone(), Some(column.clone())),
            Target::Collated { table, column } => on("collation", table, column),
            Target::Index { table, name } => on("index", table, name),
            Target::IndexForm { table, name } => on("index form", table, name),
            Target::Unenforced { table, name } => on("unenforced", table, name),
            Target::Sequence(name) => plain("sequence", name),
            Target::Constraint { table, name } => on("constraint", table, name),
            Target::DomainConstraint { domain, name } => on("domain constraint", domain, name),
            Target::Trigger { table, name } => on("trigger", table, name),
            Target::Policy { table, name } => on("policy", table, name),
            // `name(args)`, what the routine's oid is made of: a comma in a
            // type (`numeric(10,2)`) stays inside its parentheses.
            Target::Routine { name, args } => plain("routine", &format!("{name}({})", args.as_deref().unwrap_or_default().join(","))),
            Target::Type(name) => plain("type", name),
            Target::Database(name) => plain("database", name),
            Target::Role(name) => plain("role", name),
            Target::Schema(name) => plain("schema", name),
        }
    }

    /// [`Target::key`] read back; `None` for a kind this server has not.
    fn from_key(tbl: String, col: Option<String>) -> Option<Target> {
        let Some(marked) = tbl.strip_prefix(KIND_MARK) else {
            return Some(match col {
                Some(column) => Target::Column { table: tbl, column },
                None => Target::Relation(tbl),
            });
        };
        let (kind, parent) = marked.split_once(KIND_MARK).unwrap_or((marked, ""));
        let (parent, name) = (parent.to_string(), col?);
        Some(match kind {
            "collation" => Target::Collated { table: parent, column: name },
            "index" => Target::Index { table: parent, name },
            "index form" => Target::IndexForm { table: parent, name },
            "unenforced" => Target::Unenforced { table: parent, name },
            "sequence" => Target::Sequence(name),
            "constraint" => Target::Constraint { table: parent, name },
            "domain constraint" => Target::DomainConstraint { domain: parent, name },
            "trigger" => Target::Trigger { table: parent, name },
            "policy" => Target::Policy { table: parent, name },
            "routine" => {
                let open = name.find('(')?;
                let args = name[open + 1..].strip_suffix(')')?;
                let args = if args.is_empty() {
                    Vec::new()
                } else {
                    crate::core::sql_scan::split_top_level(args, b',').into_iter().map(str::to_string).collect()
                };
                Target::Routine { name: name[..open].to_string(), args: Some(args) }
            }
            "type" => Target::Type(name),
            "database" => Target::Database(name),
            "role" => Target::Role(name),
            "schema" => Target::Schema(name),
            _ => return None,
        })
    }

    /// (objoid, classoid) as `pg_description` or, for a database or a role,
    /// `pg_shdescription` lists it.
    fn oids(&self) -> (i64, i64) {
        use crate::core::rql::catalog_model::{self as model, oid_of};
        match self {
            Target::Relation(name) | Target::Sequence(name) | Target::Column { table: name, .. } | Target::Collated { table: name, .. } => {
                (oid_of(name), 1259)
            }
            Target::Index { table, name } | Target::IndexForm { table, name } => (model::index_oid(table, name), 1259),
            Target::Constraint { table, name } | Target::Unenforced { table, name } => (model::constraint_oid(table, name), 2606),
            Target::DomainConstraint { domain, name } => (model::domain_constraint_oid(domain, name), 2606),
            Target::Trigger { table, name } => (model::trigger_oid(table, name), 2620),
            Target::Policy { table, name } => (model::policy_oid(table, name), 3256),
            Target::Routine { name, args } => (model::routine_oid(name, args.as_deref().unwrap_or_default()), 1255),
            Target::Type(name) => (crate::core::rql::user_types::oid_of(name), 1247),
            Target::Database(name) => (oid_of(name), 1262),
            // The first superuser is oid 10, which only the roles tell:
            // `shared_description_rows` finds a role's.
            Target::Role(name) => (oid_of(name), 1260),
            Target::Schema(_) => (model::NS_PUBLIC, 2615),
        }
    }

    /// Whether it is a comment, and not what is kept as one.
    fn is_comment(&self) -> bool {
        !matches!(self, Target::Collated { .. } | Target::IndexForm { .. } | Target::Unenforced { .. })
    }

    /// Whether the comment is on an object every database shares.
    fn shared(&self) -> bool {
        matches!(self, Target::Database(_) | Target::Role(_))
    }
}

/// `COMMENT ON` an object this engine has; `None` for any other statement,
/// including a comment on something it has not (an extension, an operator, a
/// schema other than `public`), which is still accepted and not stored.
pub fn parse(sql: &str) -> Option<Result<Comment, String>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let mut words = Words { text, at: 0 };
    if !words.keyword("COMMENT") || !words.keyword("ON") {
        return None;
    }
    let target = match object(&mut words)? {
        Ok(target) => target,
        Err(e) => return Some(Err(e)),
    };
    if !words.keyword("IS") {
        return Some(Err("syntax error: COMMENT ON … needs IS".to_string()));
    }
    let body = if words.keyword("NULL") {
        None
    } else {
        match words.string() {
            // An empty comment is none, as PostgreSQL has it.
            Some(s) if s.is_empty() => None,
            Some(s) => Some(s),
            None => return Some(Err("syntax error: COMMENT ON … IS needs a string or NULL".to_string())),
        }
    };
    if !words.rest().is_empty() {
        return Some(Err(format!("syntax error at or near \"{}\"", words.rest())));
    }
    Some(Ok(Comment { target, body }))
}

/// The object after `COMMENT ON`: its kind and name. The outer `None` is a
/// kind that is not stored.
fn object(words: &mut Words) -> Option<Result<Target, String>> {
    let nameless = || Err("syntax error: COMMENT ON names no object".to_string());
    if words.keyword("COLUMN") {
        let Some(mut parts) = words.name() else { return Some(nameless()) };
        if parts.len() < 2 {
            return Some(Err("column name must be qualified".to_string()));
        }
        let column = parts.pop().unwrap_or_default();
        return Some(Ok(Target::Column { table: parts.pop().unwrap_or_default(), column }));
    }
    let on_another = ["CONSTRAINT", "TRIGGER", "POLICY"].into_iter().find(|kind| words.keyword(kind));
    if let Some(kind) = on_another {
        let Some(name) = words.identifier() else { return Some(nameless()) };
        if !words.keyword("ON") {
            return Some(Err("syntax error: COMMENT ON … needs ON".to_string()));
        }
        let domain = kind == "CONSTRAINT" && words.keyword_before_name("DOMAIN");
        let Some(mut parts) = words.name() else { return Some(nameless()) };
        let parent = parts.pop().unwrap_or_default();
        return Some(Ok(match kind {
            _ if domain => Target::DomainConstraint { domain: parent, name },
            "CONSTRAINT" => Target::Constraint { table: parent, name },
            "TRIGGER" => Target::Trigger { table: parent, name },
            _ => Target::Policy { table: parent, name },
        }));
    }
    if words.keyword("FUNCTION") || words.keyword("PROCEDURE") || words.keyword("ROUTINE") {
        let Some(mut parts) = words.name() else { return Some(nameless()) };
        let name = parts.pop().unwrap_or_default();
        let args = match words.arguments() {
            Ok(args) => args,
            Err(e) => return Some(Err(e)),
        };
        return Some(Ok(Target::Routine { name, args }));
    }
    // The schema is the one namespace: `schema.name` is `name`.
    let kinds: [(&[&str], fn(String) -> Target); 11] = [
        (&["TABLE"], Target::Relation),
        (&["VIEW"], Target::Relation),
        (&["MATERIALIZED", "VIEW"], Target::Relation),
        (&["FOREIGN", "TABLE"], Target::Relation),
        (&["INDEX"], |name| Target::Index { table: String::new(), name }),
        (&["SEQUENCE"], Target::Sequence),
        (&["TYPE"], Target::Type),
        (&["DOMAIN"], Target::Type),
        (&["DATABASE"], Target::Database),
        (&["ROLE"], Target::Role),
        (&["SCHEMA"], Target::Schema),
    ];
    let (_, make) = kinds.into_iter().find(|(kind, _)| words.keywords(kind))?;
    let Some(mut parts) = words.name() else { return Some(nameless()) };
    let target = make(parts.pop().unwrap_or_default());
    match &target {
        Target::Schema(name) if name != "public" => None,
        _ => Some(Ok(target)),
    }
}

struct Words<'a> {
    text: &'a str,
    at: usize,
}

impl Words<'_> {
    fn skip(&mut self) {
        while self.text[self.at..].starts_with(|c: char| c.is_whitespace()) {
            self.at += self.text[self.at..].chars().next().map_or(1, char::len_utf8);
        }
    }

    fn rest(&mut self) -> &str {
        self.skip();
        &self.text[self.at..]
    }

    fn keyword(&mut self, word: &str) -> bool {
        self.skip();
        let rest = &self.text[self.at..];
        let hit = rest.get(..word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
            && !rest[word.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
        if hit {
            self.at += word.len();
        }
        hit
    }

    /// The words `all`, or none of them read.
    fn keywords(&mut self, all: &[&str]) -> bool {
        let start = self.at;
        if all.iter().all(|w| self.keyword(w)) {
            return true;
        }
        self.at = start;
        false
    }

    /// The keyword `word` with a name after it: `ON DOMAIN d` names a
    /// domain, `ON domain IS …` a table called `domain`.
    fn keyword_before_name(&mut self, word: &str) -> bool {
        let start = self.at;
        if self.keyword(word) {
            let named = self.at;
            if !self.keyword("IS") && self.identifier().is_some() {
                self.at = named;
                return true;
            }
        }
        self.at = start;
        false
    }

    /// `a`, `a.b`, `a.b.c`: its parts, `None` for no name at all.
    fn name(&mut self) -> Option<Vec<String>> {
        let mut parts = vec![self.identifier()?];
        while self.symbol('.') {
            parts.push(self.identifier()?);
        }
        Some(parts)
    }

    /// `(integer, VARIADIC names text[])` after a routine's name: each
    /// argument's type as written; `None` for no list.
    fn arguments(&mut self) -> Result<Option<Vec<String>>, String> {
        self.skip();
        if !self.text[self.at..].starts_with('(') {
            return Ok(None);
        }
        let Some(close) = crate::core::sql_scan::matching_close(self.text, self.at) else {
            return Err("syntax error at end of input: a parenthesis is left open".to_string());
        };
        let inner = self.text[self.at + 1..close].trim();
        self.at = close + 1;
        if inner.is_empty() {
            return Ok(Some(Vec::new()));
        }
        Ok(Some(crate::core::sql_scan::split_top_level(inner, b',').into_iter().map(|a| a.trim().to_string()).collect()))
    }

    fn symbol(&mut self, c: char) -> bool {
        self.skip();
        if self.text[self.at..].starts_with(c) {
            self.at += c.len_utf8();
            true
        } else {
            false
        }
    }

    /// A bare name (folded to lower case, as PostgreSQL folds it) or a
    /// double-quoted one.
    fn identifier(&mut self) -> Option<String> {
        self.skip();
        let rest = &self.text[self.at..];
        if let Some(inner) = rest.strip_prefix('"') {
            let mut name = String::new();
            let mut chars = inner.char_indices();
            while let Some((i, c)) = chars.next() {
                if c == '"' {
                    if inner[i + 1..].starts_with('"') {
                        name.push('"');
                        chars.next();
                        continue;
                    }
                    self.at += 1 + i + 1;
                    return Some(name);
                }
                name.push(c);
            }
            return None;
        }
        let end = rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$')).unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        self.at += end;
        Some(rest[..end].to_lowercase())
    }

    /// `'…'` (doubled quotes), `E'…'` with backslash escapes, or `$$…$$`.
    fn string(&mut self) -> Option<String> {
        self.skip();
        let rest = &self.text[self.at..];
        if let Some(body) = rest.strip_prefix("$$") {
            let end = body.find("$$")?;
            self.at += 2 + end + 2;
            return Some(body[..end].to_string());
        }
        let (escaped, quoted) = match rest.strip_prefix(['E', 'e']) {
            Some(q) if q.starts_with('\'') => (true, q),
            _ => (false, rest),
        };
        let inner = quoted.strip_prefix('\'')?;
        let mut out = String::new();
        let mut chars = inner.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            match c {
                '\'' if inner[i + 1..].starts_with('\'') => {
                    out.push('\'');
                    chars.next();
                }
                '\'' => {
                    self.at += (rest.len() - quoted.len()) + 1 + i + 1;
                    return Some(out);
                }
                '\\' if escaped => match chars.next().map(|(_, c)| c) {
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('r') => out.push('\r'),
                    Some(other) => out.push(other),
                    None => return None,
                },
                c => out.push(c),
            }
        }
        None
    }
}

/// A future of a known shape: what reads the comments is itself read by the
/// statements a comment's own SQL goes through.
type Boxed<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

fn run<'a>(database: &'a Arc<Database>, sql: &'a str, tx: Option<TxId>) -> Boxed<'a, Result<Vec<u8>, String>> {
    use crate::core::rights;
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    Box::pin(async move {
        let purpose = recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => rights::engine_step(rights::Step::Catalogue, executor::execute_in_txn(purpose, database.clone(), tx)).await,
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone());
                rights::engine_step(rights::Step::Catalogue, work).await
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

/// `a` and `b` are one name, a space written or stored
/// (`sql_scan::SPACE_IN_NAME`).
fn same(a: &str, b: &str) -> bool {
    use crate::core::sql_scan::shown_spaces;
    shown_spaces(a) == shown_spaces(b)
}

/// The one of `names` that `wanted` spells: as written, else in any case.
fn pick(names: &[String], wanted: &str) -> Option<String> {
    use crate::core::sql_scan::shown_spaces;
    names
        .iter()
        .find(|n| same(n, wanted))
        .or_else(|| names.iter().find(|n| shown_spaces(n).eq_ignore_ascii_case(&shown_spaces(wanted))))
        .cloned()
}

/// The code of a lookup whose catalogue could not be read.
const UNREAD: &str = "XX000";

fn unread(error: String) -> (&'static str, String) {
    (UNREAD, error)
}

/// The objects comments are looked up in, each kind read at most once.
#[derive(Default)]
struct Objects {
    gone: Option<Vec<String>>,
    /// Every table and view but those dropped, as a set and in order: a
    /// stored name is found in the set, one a client wrote may differ by case.
    relations: Option<(std::collections::HashSet<String>, Vec<String>)>,
    /// The columns of each view, once `relations` is read.
    views: std::collections::HashMap<String, Vec<String>>,
    indexes: Option<Vec<(String, String)>>,
    sequences: Option<Vec<String>>,
    /// Each routine's name and argument types.
    routines: Option<Vec<(String, Vec<String>)>>,
    triggers: Option<Vec<(String, String)>>,
    policies: Option<Vec<(String, String)>>,
    enums: Option<Vec<String>>,
    domains: Option<Vec<crate::core::rql::domains::Domain>>,
    roles: Option<Vec<String>>,
}

/// A type's name with its spelling settled: `int` and `integer` are one.
fn type_key(name: &str) -> String {
    let text = name.trim().to_ascii_lowercase();
    match crate::core::rql::catalog_model::type_oid_by_name(&text) {
        0 => text.trim_matches('"').to_string(),
        oid => oid.to_string(),
    }
}

/// Whether a routine's stored `types` are the ones `written` names. An
/// argument may be written with its mode and name (`IN x integer`), of which
/// the type is the last part that reads as one.
fn same_arguments(written: &[String], types: &[String]) -> bool {
    // (Nor are `OUT` ones part of a function's name.)
    let written: Vec<&String> = match written.len() == types.len() {
        true => written.iter().collect(),
        false => written.iter().filter(|w| !crate::core::sql_scan::starts_with_keyword(w, "OUT")).collect(),
    };
    written.len() == types.len()
        && written.iter().zip(types).all(|(w, t)| {
            let wanted = type_key(t);
            let mut rest = w.trim();
            loop {
                if type_key(rest) == wanted {
                    return true;
                }
                match rest.split_once(char::is_whitespace) {
                    Some((_, tail)) => rest = tail.trim_start(),
                    None => return false,
                }
            }
        })
}

impl Objects {
    /// The tables this transaction has dropped (`block_drops_pending`).
    fn gone(&mut self, database: &Arc<Database>, tx: Option<TxId>) -> Vec<String> {
        self.gone
            .get_or_insert_with(|| tx.map(|tx| database.block_drops_pending(database.transactions.top_level(tx))).unwrap_or_default())
            .clone()
    }

    /// The stored name of a table or view `name` spells, and its columns.
    /// The views are read from their catalogue: the names a process keeps are
    /// read late.
    async fn relation(
        &mut self,
        database: &Arc<Database>,
        name: &str,
        tx: Option<TxId>,
    ) -> Result<(String, Option<Vec<String>>), (&'static str, String)> {
        if database.views.temporary.holds(name) {
            let view = crate::core::rql::views::lookup(database, name, tx).await.map_err(unread)?;
            if let Some(view) = view {
                return Ok((view.name, Some(view.columns)));
            }
        }
        if self.relations.is_none() {
            let gone = self.gone(database, tx);
            let mut names: Vec<String> =
                database.relation_names().into_iter().filter(|t| !gone.iter().any(|g| g.eq_ignore_ascii_case(t))).collect();
            let views = Box::pin(crate::core::rql::views::load(database, None, tx)).await.map_err(unread)?;
            for view in views {
                names.push(view.name.clone());
                self.views.insert(view.name, view.columns);
            }
            self.relations = Some((names.iter().cloned().collect(), names));
        }
        let found = self
            .relations
            .as_ref()
            .and_then(|(set, names)| if set.contains(name) { Some(name.to_string()) } else { pick(names, name) });
        let Some(found) = found else {
            return Err(("42P01", format!("relation \"{}\" does not exist", crate::core::sql_scan::shown_spaces(name))));
        };
        let columns = database.schema_view(&found).map(|v| {
            v.schema()
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                .map(|f| f.name.clone())
                .collect()
        });
        let columns = columns.or_else(|| self.views.get(&found).cloned());
        Ok((found, columns))
    }

    /// `target` as the engine stores its names, or why there is no such
    /// object: PostgreSQL's code and message. [`UNREAD`] is the code when a
    /// catalogue could not be read, which says nothing of the object.
    async fn resolve(&mut self, database: &Arc<Database>, target: &Target, tx: Option<TxId>) -> Result<Target, (&'static str, String)> {
        use crate::core::rql::{catalog_model, policies, sequence_catalog, triggers, user_types};
        use crate::core::sql_scan::shown_spaces;
        let gone = self.gone(database, tx);
        let missing_relation = |name: &str| ("42P01", format!("relation \"{}\" does not exist", shown_spaces(name)));
        Ok(match target {
            Target::Relation(name) => Target::Relation(self.relation(database, name, tx).await?.0),
            Target::Column { table, column } | Target::Collated { table, column } => {
                let (table, columns) = self.relation(database, table, tx).await?;
                let column = match &columns {
                    Some(columns) => pick(columns, column).ok_or_else(|| {
                        ("42703", format!("column \"{}\" of relation \"{}\" does not exist", shown_spaces(column), shown_spaces(&table)))
                    })?,
                    None => column.clone(),
                };
                match target {
                    Target::Collated { .. } => Target::Collated { table, column },
                    _ => Target::Column { table, column },
                }
            }
            Target::Index { table, name } | Target::IndexForm { table, name } => {
                if self.indexes.is_none() {
                    // The list leaves out declared ones it could not read.
                    crate::core::rql::declared_indexes::try_load(database, tx).await.map_err(unread)?;
                    self.indexes = Some(Box::pin(catalog_model::table_index_names(database, tx)).await);
                }
                let found = self
                    .indexes
                    .iter()
                    .flatten()
                    .filter(|(t, _)| table.is_empty() || t == table)
                    .filter(|(t, _)| !gone.iter().any(|g| g.eq_ignore_ascii_case(t)));
                let found: Vec<&(String, String)> = found.collect();
                let (table, name) = found
                    .iter()
                    .find(|(_, i)| same(i, name))
                    .or_else(|| found.iter().find(|(_, i)| shown_spaces(i).eq_ignore_ascii_case(&shown_spaces(name))))
                    .map(|(t, i)| (t.clone(), i.clone()))
                    .ok_or_else(|| missing_relation(name))?;
                match target {
                    Target::IndexForm { .. } => Target::IndexForm { table, name },
                    _ => Target::Index { table, name },
                }
            }
            // (A temporary table's, which no list of relations has.)
            Target::Unenforced { table, name } if table.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) && database.has_table(table) => {
                Target::Unenforced { table: table.clone(), name: name.clone() }
            }
            Target::Unenforced { table, name } => Target::Unenforced { table: self.relation(database, table, tx).await?.0, name: name.clone() },
            Target::Sequence(name) => {
                if self.sequences.is_none() {
                    let mut names: Vec<String> = sequence_catalog::load(database, None, tx)
                        .await
                        .map_err(unread)?
                        .into_iter()
                        .map(|s| s.name)
                        .collect();
                    names.extend(
                        sequence_catalog::implicit_sequences(database)
                            .into_iter()
                            .filter(|(_, table, _)| !gone.iter().any(|g| g.eq_ignore_ascii_case(table)))
                            .map(|(sequence, _, _)| sequence),
                    );
                    self.sequences = Some(names);
                }
                Target::Sequence(self.sequences.as_deref().and_then(|s| pick(s, name)).ok_or_else(|| missing_relation(name))?)
            }
            Target::Constraint { table, name } => {
                let (table, _) = self.relation(database, table, tx).await?;
                let names: Vec<String> = catalog_model::table_parts(database, &table)
                    .map(|(_, _, constraints)| constraints.into_iter().map(|c| c.name).collect())
                    .unwrap_or_default();
                let mut names: Vec<String> = names.into_iter().filter(|n| !catalog_model::is_type_check(n)).collect();
                names.extend(all(database, tx).await.into_iter().filter_map(|stored| match stored.target {
                    Target::Unenforced { table: of, name } if of == table => Some(name),
                    _ => None,
                }));
                let name = pick(&names, name).ok_or_else(|| {
                    ("42704", format!("constraint \"{}\" for table \"{}\" does not exist", shown_spaces(name), shown_spaces(&table)))
                })?;
                Target::Constraint { table, name }
            }
            Target::DomainConstraint { domain, name } => {
                let held = self.domain(database, domain, tx).await?;
                let Some(held) = held else { return Err(("42704", format!("type \"{domain}\" does not exist"))) };
                let checks: Vec<String> = held.checks.iter().map(|(n, _)| n.clone()).collect();
                let name = pick(&checks, name)
                    .ok_or_else(|| ("42704", format!("constraint \"{name}\" for domain {} does not exist", held.name)))?;
                Target::DomainConstraint { domain: held.name, name }
            }
            Target::Trigger { table, name } => {
                let (table, _) = self.relation(database, table, tx).await?;
                if self.triggers.is_none() {
                    let all = triggers::load(database, None, tx).await.map_err(unread)?;
                    self.triggers = Some(all.into_iter().map(|t| (t.table, t.name)).collect());
                }
                let names: Vec<String> =
                    self.triggers.iter().flatten().filter(|(t, _)| t.eq_ignore_ascii_case(&table)).map(|(_, n)| n.clone()).collect();
                let name = pick(&names, name)
                    .ok_or_else(|| ("42704", format!("trigger \"{name}\" for table \"{}\" does not exist", shown_spaces(&table))))?;
                Target::Trigger { table, name }
            }
            Target::Policy { table, name } => {
                let (table, _) = self.relation(database, table, tx).await?;
                if self.policies.is_none() {
                    let all = Box::pin(policies::load(database, None, tx)).await.map_err(unread)?;
                    self.policies = Some(all.into_iter().map(|p| (p.table, p.name)).collect());
                }
                let names: Vec<String> =
                    self.policies.iter().flatten().filter(|(t, _)| t.eq_ignore_ascii_case(&table)).map(|(_, n)| n.clone()).collect();
                let name = pick(&names, name)
                    .ok_or_else(|| ("42704", format!("policy \"{name}\" for table \"{}\" does not exist", shown_spaces(&table))))?;
                Target::Policy { table, name }
            }
            Target::Routine { name, args } => {
                self.load_routines(database, tx).await?;
                let named: Vec<&Vec<String>> = self
                    .routines
                    .iter()
                    .flatten()
                    .filter(|(n, types)| n == name && args.as_ref().is_none_or(|a| same_arguments(a, types)))
                    .map(|(_, types)| types)
                    .collect();
                match named.as_slice() {
                    [types] => Target::Routine { name: name.clone(), args: Some((*types).clone()) },
                    [] => {
                        return Err(match args {
                            Some(args) => ("42883", format!("function {name}({}) does not exist", args.join(", "))),
                            None => ("42883", format!("could not find a function named \"{name}\"")),
                        });
                    }
                    _ => return Err(("42725", format!("function name \"{name}\" is not unique"))),
                }
            }
            Target::Type(name) => {
                if self.enums.is_none() {
                    let all = user_types::load(database, None, tx).await.map_err(unread)?;
                    self.enums = Some(all.into_iter().map(|e| e.name).collect());
                }
                let is_enum = self.enums.iter().flatten().any(|e| e == name);
                let is_domain = !is_enum && self.domain(database, name, tx).await?.is_some();
                if is_enum || is_domain {
                    Target::Type(name.clone())
                } else if catalog_model::type_oid_by_name(name) != 0 {
                    return Err(("0A000", format!("a comment on the built-in type {name} is not supported")));
                } else {
                    return Err(("42704", format!("type \"{name}\" does not exist")));
                }
            }
            Target::Database(name) => {
                if !database_exists(database, name) {
                    return Err(("3D000", format!("database \"{name}\" does not exist")));
                }
                Target::Database(name.clone())
            }
            Target::Role(name) => {
                if self.roles.is_none() {
                    let all = crate::auth::all_roles(database).await;
                    // No role at all is a read that failed: the role table
                    // is made with the first one in it.
                    if all.is_empty() && database.has_table(crate::auth::ROLE_TABLE) {
                        return Err(unread("the roles could not be read".to_string()));
                    }
                    self.roles = Some(all.into_iter().map(|r| r.name).collect());
                }
                if !self.roles.iter().flatten().any(|r| r == name) {
                    return Err(("42704", format!("role \"{name}\" does not exist")));
                }
                Target::Role(name.clone())
            }
            Target::Schema(name) => Target::Schema(name.clone()),
        })
    }

    async fn load_routines(&mut self, database: &Arc<Database>, tx: Option<TxId>) -> Result<(), (&'static str, String)> {
        if self.routines.is_none() {
            let all = crate::core::rql::functions::load(database, None, tx).await.map_err(unread)?;
            self.routines = Some(all.into_iter().map(|r| (r.name, r.arg_types)).collect());
        }
        Ok(())
    }

    async fn domain(
        &mut self,
        database: &Arc<Database>,
        name: &str,
        tx: Option<TxId>,
    ) -> Result<Option<crate::core::rql::domains::Domain>, (&'static str, String)> {
        if self.domains.is_none() {
            self.domains = Some(crate::core::rql::domains::load(database, None, tx).await.map_err(unread)?);
        }
        Ok(self.domains.iter().flatten().find(|d| d.name == name).cloned())
    }
}

/// Whether the server has a database `name`. Each is a directory: the
/// default one the root, every other a directory in it
/// (`database::catalog`). On a server of tenants a session knows only its
/// own (`policy_hooks`).
fn database_exists(database: &Arc<Database>, name: &str) -> bool {
    if name == database.name {
        return true;
    }
    if crate::core::policy_hooks::installed() || name.is_empty() || name.contains(['/', '\\', '\0']) || name.starts_with('.') {
        return false;
    }
    if name == crate::core::database::DEFAULT_DATABASE_NAME {
        return true;
    }
    let Some(here) = database.location.as_deref().map(std::path::Path::new) else { return false };
    [Some(here), here.parent()].into_iter().flatten().any(|root| root.join(name).join("db_data_schema.db").is_file())
}

/// Whether this session may comment on `target`: its owner or a superuser,
/// as PostgreSQL asks. A session of no one (an internal statement) may.
pub(crate) async fn refused(database: &Arc<Database>, target: &Target, tx: Option<TxId>) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    use crate::core::sql_scan::shown_spaces;
    let viewer = crate::core::cancel::reader()?;
    if viewer.superuser {
        return None;
    }
    let me = viewer.user.as_str();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    let of = |key: &str, what: String| (!privileges::owns(&rows, me, key)).then(|| ("42501", format!("must be owner of {what}")));
    match target {
        Target::Relation(t) | Target::Column { table: t, .. } | Target::Collated { table: t, .. } => of(t, format!("table {}", shown_spaces(t))),
        Target::Index { table, name } | Target::IndexForm { table, name } => of(table, format!("index {}", shown_spaces(name))),
        Target::Constraint { table, .. } | Target::Unenforced { table, .. } | Target::Trigger { table, .. } | Target::Policy { table, .. } => {
            of(table, format!("table {}", shown_spaces(table)))
        }
        // A column's own sequence is its table's owner's.
        Target::Sequence(name) => {
            let table = crate::core::rql::sequence_catalog::implicit_sequences(database)
                .into_iter()
                .find(|(s, _, _)| s == name)
                .map(|(_, table, _)| table);
            if table.is_some_and(|t| privileges::owns(&rows, me, &t)) {
                return None;
            }
            of(name, format!("sequence {name}"))
        }
        Target::Routine { name, args } => {
            // The owner of that one of the functions with the name.
            let found = match Box::pin(crate::core::rql::functions::load(database, Some(name), tx)).await {
                Ok(found) => found,
                Err(e) => return Some(privileges::unreadable("routine", &e)),
            };
            let routine = found.iter().find(|r| args.as_ref().is_none_or(|args| *args == r.arg_types));
            let key = routine.map_or_else(|| format!("@function:{name}"), crate::core::rql::routine_rights::key);
            of(&key, format!("{} {name}", routine.map_or("function", |r| r.kind.noun())))
        }
        Target::Type(name) | Target::DomainConstraint { domain: name, .. } => {
            if privileges::owns(&rows, me, &format!("@domain:{name}")) {
                return None;
            }
            of(&format!("@type:{name}"), format!("type {name}"))
        }
        Target::Schema(name) => of(privileges::SCHEMA_KEY, format!("schema {name}")),
        // A database is its first superuser's here, and a role's comment a
        // role administrator's.
        Target::Database(name) => Some(("42501", format!("must be owner of database {name}"))),
        Target::Role(_) => Some(("42501", "permission denied: only a superuser may comment on a role".to_string())),
    }
}

/// The refusal of `sql`, a `COMMENT ON` the relation `name` (as `comment` has
/// it), that calls it another kind of relation than it is.
pub(crate) async fn of_another_kind(database: &Arc<Database>, sql: &str, comment: &Comment, tx: Option<TxId>) -> Option<(&'static str, String)> {
    use crate::core::rql::{sequence_catalog, views};
    let Target::Relation(name) = &comment.target else { return None };
    let mut words = Words { text: sql.trim_start(), at: 0 };
    if !words.keywords(&["COMMENT", "ON"]) {
        return None;
    }
    let kinds: [(&[&str], &str); 4] =
        [(&["TABLE"], "table"), (&["VIEW"], "view"), (&["MATERIALIZED", "VIEW"], "materialized view"), (&["FOREIGN", "TABLE"], "foreign table")];
    let (_, said) = kinds.into_iter().find(|(kind, _)| words.keywords(kind))?;
    let is = match views::lookup(database, name, tx).await {
        Ok(Some(view)) if view.kind == views::ViewKind::View => "view",
        Ok(Some(_)) => "materialized view",
        _ if database.has_table(name) => "table",
        _ if sequence_catalog::exists(database, name, tx).await => "sequence",
        _ => return None,
    };
    (said != is).then(|| ("42809", format!("\"{}\" is not a {said}", crate::core::sql_scan::shown_spaces(name))))
}

/// Puts `comment` on the session's temporary table it names, by its real
/// name: in memory, as a temporary view's is.
pub(crate) fn of_a_temporary_table(database: &Arc<Database>, comment: &Comment, tx: Option<TxId>) -> Result<(), (&'static str, String)> {
    use crate::core::sql_scan::shown_spaces;
    let (table, column) = match &comment.target {
        Target::Relation(name) => (name, None),
        Target::Column { table, column } => (table, Some(column)),
        _ => return Ok(()),
    };
    let missing = || ("42P01", format!("relation \"{}\" does not exist", shown_spaces(table)));
    let schema = database.schema_view(table).ok_or_else(missing)?;
    let column = match column {
        None => None,
        Some(column) => {
            let fields = crate::core::rql::nullable::visible_fields(&schema.schema().fields);
            let names: Vec<String> = fields.into_iter().map(|f| f.name).collect();
            Some(pick(&names, column).ok_or_else(|| {
                ("42703", format!("column \"{}\" of relation \"{}\" does not exist", shown_spaces(column), shown_spaces(table)))
            })?)
        }
    };
    database.views.temporary.comment_table(database, table, column.as_deref(), comment.body.as_deref(), tx).map_err(|e| ("40001", e))
}

/// Stores `comment` (or deletes it, for `IS NULL`). `Err` carries a SQLSTATE
/// and a message: 42P01 for a relation that is not there, 42703 for a
/// column, 42704 for a constraint, trigger, policy, type or role, 42883 for
/// a routine, 3D000 for a database, 42501 for another role's object.
pub async fn store(database: &Arc<Database>, comment: &Comment, tx: Option<TxId>) -> Result<(), (&'static str, String)> {
    let target = Objects::default().resolve(database, &comment.target, tx).await?;
    if let Some(refusal) = refused(database, &target, tx).await {
        return Err(refusal);
    }
    let internal = |e: String| ("XX000", e);
    // A temporary view's is written nowhere.
    let of_a_view = match &target {
        Target::Relation(name) => Some((name, None)),
        Target::Column { table, column } => Some((table, Some(column.as_str()))),
        _ => None,
    };
    if let Some((name, column)) = of_a_view.filter(|(name, _)| database.views.temporary.holds(name)) {
        return database.views.temporary.comment(database, name, column, comment.body.as_deref(), tx).map_err(|e| ("40001", e));
    }
    if !database.has_table(COMMENT_TABLE) {
        if comment.body.is_none() {
            return Ok(());
        }
        crate::core::rql::user_types::there_now(database, COMMENT_TABLE, run(database, COMMENT_TABLE_DDL, None).await).map_err(internal)?;
    }
    delete_row(database, &target, tx).await.map_err(internal)?;
    if let Some(body) = &comment.body {
        insert_row(database, &target, body, tx).await.map_err(internal)?;
    }
    Ok(())
}

async fn delete_row(database: &Arc<Database>, target: &Target, tx: Option<TxId>) -> Result<(), String> {
    let (tbl, col) = target.key();
    let sql = format!("DELETE FROM {COMMENT_TABLE} WHERE id = {}", crate::auth::quote(&row_id(&tbl, col.as_deref())));
    run(database, &sql, tx).await.map(|_| ())
}

async fn insert_row(database: &Arc<Database>, target: &Target, body: &str, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    let (tbl, col) = target.key();
    let sql = format!(
        "INSERT INTO {COMMENT_TABLE} (id, tbl, col, body) VALUES ({}, {}, {}, {})",
        quote(&row_id(&tbl, col.as_deref())),
        quote(&tbl),
        col.as_deref().map_or("NULL".to_string(), quote),
        quote(body)
    );
    run(database, &sql, tx).await.map(|_| ())
}

fn row_id(tbl: &str, col: Option<&str>) -> String {
    format!("{tbl}\u{1}{}", col.unwrap_or(""))
}

/// Every stored comment, its object there or not.
async fn all(database: &Arc<Database>, tx: Option<TxId>) -> Vec<Stored> {
    try_all(database, tx).await.unwrap_or_default()
}

async fn try_all(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Stored>, String> {
    if !database.has_table(COMMENT_TABLE) {
        return Ok(Vec::new());
    }
    let response = run(database, &format!("SELECT tbl, col, body FROM {COMMENT_TABLE}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let stored = rows
        .into_iter()
        .filter_map(|row| {
            let text = |i: usize| {
                row.columns.get(i).and_then(|c| {
                    (c.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                })
            };
            Some(Stored { target: Target::from_key(text(0)?, text(1))?, body: text(2)?, at: None })
        })
        .collect();
    Ok(stored)
}

/// The columns given a collation of a client's own that `tx` sees: table,
/// column, collation.
pub(crate) fn collated(database: &Arc<Database>, tx: Option<TxId>) -> Boxed<'_, Result<Vec<(String, String, String)>, String>> {
    Box::pin(async move {
        let mut objects = Objects::default();
        let mut out = Vec::new();
        for stored in try_all(database, tx).await? {
            let Target::Collated { table, column } = &stored.target else { continue };
            if !is_gone(&stored.target, &objects.resolve(database, &stored.target, tx).await) {
                out.push((table.clone(), column.clone(), stored.body));
            }
        }
        Ok(out)
    })
}

/// Keeps `collation` as the one `column` of `table` was given, or that it has
/// none of a client's own any more.
pub(crate) fn note_collation<'a>(
    database: &'a Arc<Database>,
    table: &'a str,
    column: &'a str,
    collation: Option<&'a str>,
    tx: Option<TxId>,
) -> Boxed<'a, Result<(), String>> {
    note(database, Target::Collated { table: table.to_string(), column: column.to_string() }, collation, tx)
}

/// Keeps `body` as what `named` was declared with, in the place of what is
/// kept of it; nothing for `None`.
pub(crate) fn note<'a>(database: &'a Arc<Database>, named: Target, body: Option<&'a str>, tx: Option<TxId>) -> Boxed<'a, Result<(), String>> {
    Box::pin(async move {
        if !database.has_table(COMMENT_TABLE) {
            if body.is_none() {
                return Ok(());
            }
            crate::core::rql::user_types::there_now(database, COMMENT_TABLE, run(database, COMMENT_TABLE_DDL, None).await)?;
        }
        // (A temporary table's is no relation of this list, nor what a word
        // that begins a constraint would name.)
        let target = match Objects::default().resolve(database, &named, tx).await {
            Ok(target) => target,
            Err((UNREAD, e)) => return Err(e),
            Err(_) => return Ok(()),
        };
        delete_row(database, &target, tx).await?;
        match body {
            Some(body) => insert_row(database, &target, body, tx).await,
            None => Ok(()),
        }
    })
}

/// What is kept of the indexes and constraints there are that is no comment
/// ([`Target::IndexForm`], [`Target::Unenforced`]).
pub(crate) fn forms(database: &Arc<Database>, tx: Option<TxId>) -> Boxed<'_, Result<Vec<Stored>, String>> {
    Box::pin(async move {
        let mut objects = Objects::default();
        let mut out = Vec::new();
        for stored in try_all(database, tx).await? {
            if matches!(stored.target, Target::IndexForm { .. } | Target::Unenforced { .. })
                && !is_gone(&stored.target, &objects.resolve(database, &stored.target, tx).await)
            {
                out.push(stored);
            }
        }
        Ok(out)
    })
}

/// Deletes what is kept of the constraints of `table`, a temporary one that
/// is gone.
pub(crate) fn forget_unenforced<'a>(database: &'a Arc<Database>, table: &'a str) -> Boxed<'a, Result<(), String>> {
    Box::pin(async move {
        for stored in try_all(database, None).await? {
            if matches!(&stored.target, Target::Unenforced { table: of, .. } if of == table) {
                delete_row(database, &stored.target, None).await?;
            }
        }
        Ok(())
    })
}

/// The columns kept as given the collation `from` have it as `to`.
pub(crate) fn rename_collation<'a>(database: &'a Arc<Database>, from: &'a str, to: &'a str, tx: Option<TxId>) -> Boxed<'a, Result<(), String>> {
    Box::pin(async move {
        for stored in try_all(database, tx).await? {
            if matches!(stored.target, Target::Collated { .. }) && stored.body == from {
                delete_row(database, &stored.target, tx).await?;
                insert_row(database, &stored.target, to, tx).await?;
            }
        }
        Ok(())
    })
}

/// The comments `tx` sees, of objects that still exist.
pub fn load(database: &Arc<Database>, tx: Option<TxId>) -> Boxed<'_, Vec<Stored>> {
    Box::pin(async move {
        let mut objects = Objects::default();
        let mut out = Vec::new();
        for mut stored in all(database, tx).await {
            if !stored.target.is_comment() {
                continue;
            }
            // Its own name still, not another's that differs by case.
            if objects.resolve(database, &stored.target, tx).await.is_ok_and(|found| found == stored.target) {
                if let Target::Column { table, column } = &stored.target {
                    stored.at = objects.views.get(table).and_then(|c| c.iter().position(|c| c == column)).map(|at| at as i64 + 1);
                }
                out.push(stored);
            }
        }
        // Those on the session's temporary views.
        let own = crate::core::rql::own_temporaries::all().filter(|_| database.views.temporary.any());
        for (_, real) in own.iter().flat_map(|own| own.iter()) {
            for (column, body) in database.views.temporary.comments(database, real, tx) {
                let target = match column {
                    Some(column) => Target::Column { table: real.clone(), column },
                    None => Target::Relation(real.clone()),
                };
                out.push(Stored { target, body, at: None });
            }
        }
        out
    })
}

/// Deletes the comments whose object is gone, before `sql`, a `CREATE` or an
/// `ALTER`, can make a new object of that name: an index dropped and made
/// again would otherwise have the old one's comment, where PostgreSQL's drop
/// takes the comment with it. In the statement's own transaction, so a
/// `ROLLBACK` brings both back. Costs any other statement its first word.
pub(crate) async fn sweep(database: &Arc<Database>, sql: &str, tx: Option<TxId>) {
    let head = sql.trim_start();
    if !matches!(head.as_bytes().first(), Some(b'c' | b'C' | b'a' | b'A')) {
        return;
    }
    if !["CREATE", "ALTER"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(head, w)) || !database.has_table(COMMENT_TABLE) {
        return;
    }
    // An object another block has dropped may still come back, and outside a
    // transaction (a Describe is, whatever its session has open) every
    // block is another.
    if database.other_block_ddl_open(tx.map(|tx| database.transactions.top_level(tx))) {
        return;
    }
    delete_gone(database, sql, tx).await;
}

/// Whether `sql` may make an object `target` would then be on: it writes
/// the object's name or that of what the object is on. A sequence may take
/// its name from a table's (`t_id_seq`).
fn may_make(sql: &str, target: &Target) -> bool {
    let sql = sql.to_lowercase();
    let has = |name: &str| {
        name.contains('"') || sql.contains(&crate::core::sql_scan::shown_spaces(name).to_lowercase()) || sql.contains(&name.to_lowercase())
    };
    match target {
        Target::Relation(name) | Target::Type(name) | Target::Database(name) | Target::Role(name) | Target::Schema(name) => has(name),
        Target::Routine { name, .. } => has(name),
        Target::Index { table, name } | Target::IndexForm { table, name } => has(table) || has(name),
        Target::Column { table: on, .. }
        | Target::Collated { table: on, .. }
        | Target::Unenforced { table: on, .. }
        | Target::Constraint { table: on, .. }
        | Target::Trigger { table: on, .. }
        | Target::Policy { table: on, .. }
        | Target::DomainConstraint { domain: on, .. } => has(on),
        Target::Sequence(name) => has(name) || name.match_indices('_').any(|(at, _)| at > 0 && has(&name[..at])),
    }
}

/// Whether a lookup of `stored`'s object says it is gone. A catalogue that
/// could not be read says nothing: a comment is not deleted for that.
fn is_gone(stored: &Target, found: &Result<Target, (&'static str, String)>) -> bool {
    match found {
        Ok(found) => found != stored,
        Err((code, _)) => *code != UNREAD,
    }
}

fn delete_gone<'a>(database: &'a Arc<Database>, sql: &'a str, tx: Option<TxId>) -> Boxed<'a, ()> {
    Box::pin(async move {
        // This runs before the statement's own checks. A follower of a Raft
        // group refuses the statement, and a write made here alone would
        // part it from its leader.
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::raft_apply::statement_barrier(sql).await.is_err() {
            return;
        }
        let mut objects = Objects::default();
        for stored in all(database, tx).await {
            if !may_make(sql, &stored.target) || !is_gone(&stored.target, &objects.resolve(database, &stored.target, tx).await) {
                continue;
            }
            if let Err(e) = delete_row(database, &stored.target, tx).await {
                log::debug!("a comment of an object that is gone was not deleted: {e}");
            }
        }
    })
}

/// `target` once the relation `from` is called `to`; `None` when it is on
/// something else.
fn moved(target: &Target, from: &str, to: &str) -> Option<Target> {
    let mut target = target.clone();
    let name = match &mut target {
        Target::Relation(name) | Target::Column { table: name, .. } | Target::Collated { table: name, .. } => name,
        Target::Index { table, .. }
        | Target::IndexForm { table, .. }
        | Target::Unenforced { table, .. }
        | Target::Constraint { table, .. }
        | Target::Trigger { table, .. }
        | Target::Policy { table, .. } => table,
        _ => return None,
    };
    if name.as_str() != from {
        return None;
    }
    *name = to.to_string();
    Some(target)
}

/// The comments on the relation `from`, and on what is on it, once it is
/// called `to`: a renamed table keeps them, as in PostgreSQL.
pub(crate) fn rename<'a>(database: &'a Arc<Database>, from: &'a str, to: &'a str, tx: Option<TxId>) -> Boxed<'a, Result<(), String>> {
    let to = to.to_string();
    let from = from.to_string();
    Box::pin(async move {
        for stored in all(database, tx).await {
            if matches!(stored.target, Target::Unenforced { .. })
                && let Some(body) = crate::core::rql::unenforced::with_parent(&stored.body, &from, &to)
            {
                delete_row(database, &stored.target, tx).await?;
                insert_row(database, &stored.target, &body, tx).await?;
            }
        }
        follow(database, tx, move |target| moved(target, &from, &to)).await
    })
}

/// The comments on the index or constraint `from`, once it is called `to`: a
/// key's index and the constraint are one name.
pub(crate) fn rename_index<'a>(
    database: &'a Arc<Database>,
    table: &str,
    from: &str,
    to: &str,
    tx: Option<TxId>,
) -> Boxed<'a, Result<(), String>> {
    let (table, from, to) = (table.to_string(), from.to_string(), to.to_string());
    follow(database, tx, move |target| {
        let mut target = target.clone();
        match &mut target {
            Target::Index { name, .. } | Target::IndexForm { name, .. } if name.eq_ignore_ascii_case(&from) => *name = to.clone(),
            // (A name of another table's constraint may be the same.)
            Target::Constraint { table: t, name } if t.eq_ignore_ascii_case(&table) && name.eq_ignore_ascii_case(&from) => *name = to.clone(),
            _ => return None,
        }
        Some(target)
    })
}

/// The comments on the constraint `from` of `table`, once it is called `to`.
pub(crate) fn rename_constraint<'a>(
    database: &'a Arc<Database>,
    table: &str,
    from: &str,
    to: &str,
    tx: Option<TxId>,
) -> Boxed<'a, Result<(), String>> {
    let (table, from, to) = (table.to_string(), from.to_string(), to.to_string());
    follow(database, tx, move |target| {
        let mut target = target.clone();
        match &mut target {
            Target::Index { table: t, name }
            | Target::IndexForm { table: t, name }
            | Target::Constraint { table: t, name }
            | Target::Unenforced { table: t, name }
                if t.eq_ignore_ascii_case(&table) && name.eq_ignore_ascii_case(&from) =>
            {
                *name = to.clone();
            }
            _ => return None,
        }
        Some(target)
    })
}

/// The comment on column `from` of `table`, once that is called `to`.
pub(crate) fn rename_column<'a>(
    database: &'a Arc<Database>,
    table: &str,
    from: &str,
    to: &str,
    tx: Option<TxId>,
) -> Boxed<'a, Result<(), String>> {
    if table.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) {
        let done = database.views.temporary.rename_commented(database, table, from, to, tx);
        let texts = in_texts(database, table.to_string(), from.to_string(), to.to_string(), tx);
        return Box::pin(async move { done.and(texts.await) });
    }
    let (table, from, to) = (table.to_string(), from.to_string(), to.to_string());
    let texts = in_texts(database, table.clone(), from.clone(), to.clone(), tx);
    let names = follow(database, tx, move |target| match target {
        Target::Column { table: t, column } if t.eq_ignore_ascii_case(&table) && column.eq_ignore_ascii_case(&from) => {
            Some(Target::Column { table: t.clone(), column: to.clone() })
        }
        Target::Collated { table: t, column } if t.eq_ignore_ascii_case(&table) && column.eq_ignore_ascii_case(&from) => {
            Some(Target::Collated { table: t.clone(), column: to.clone() })
        }
        _ => None,
    });
    Box::pin(async move {
        names.await?;
        texts.await
    })
}

/// Column `from` of `table` as `to` in what is kept of its indexes and
/// constraints.
fn in_texts(database: &Arc<Database>, table: String, from: String, to: String, tx: Option<TxId>) -> Boxed<'_, Result<(), String>> {
    Box::pin(async move {
        for stored in all(database, tx).await {
            let (Target::IndexForm { table: of, .. } | Target::Unenforced { table: of, .. }) = &stored.target else { continue };
            if !of.eq_ignore_ascii_case(&table) {
                continue;
            }
            // (What a foreign key refers to is another table's.)
            let own = stored.body.find(" REFERENCES ").filter(|_| stored.body.starts_with("FOREIGN KEY ")).unwrap_or(stored.body.len());
            let (own, others) = stored.body.split_at(own);
            if let Some(body) = crate::core::rql::declared_indexes::with_column(own, &from, &to).map(|own| format!("{own}{others}")) {
                delete_row(database, &stored.target, tx).await?;
                insert_row(database, &stored.target, &body, tx).await?;
            }
        }
        Ok(())
    })
}

/// Stores each comment `renamed` gives a new target under that one.
fn follow<'a>(
    database: &'a Arc<Database>,
    tx: Option<TxId>,
    renamed: impl Fn(&Target) -> Option<Target> + Send + 'a,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(async move {
        for stored in all(database, tx).await {
            if let Some(target) = renamed(&stored.target) {
                delete_row(database, &stored.target, tx).await?;
                // One an earlier object of that name left behind.
                delete_row(database, &target, tx).await?;
                insert_row(database, &target, &stored.body, tx).await?;
            }
        }
        Ok(())
    })
}

/// A column's `attnum`, as `pg_attribute` numbers it.
fn attnum(database: &Arc<Database>, table: &str, column: &str) -> Option<i64> {
    if database.views.temporary.holds(table) && !database.has_table(table) {
        return database.views.temporary.column_at(table, column);
    }
    let view = database.schema_view(table)?;
    let mut fields: Vec<_> = view
        .schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| (f.write_order, f.name.clone()))
        .collect();
    fields.sort_by_key(|f| f.0);
    fields.iter().position(|(_, n)| n == column).map(|i| i as i64 + 1)
}

/// `pg_description`'s rows: (objoid, classoid, objsubid, description).
/// `public` has PostgreSQL's own comment until it is given another.
pub fn description_rows(database: &Arc<Database>, comments: &[Stored]) -> Vec<(i64, i64, i32, String)> {
    let mut out: Vec<(i64, i64, i32, String)> = comments
        .iter()
        .filter(|c| !c.target.shared())
        .filter_map(|c| {
            let sub = match &c.target {
                Target::Column { table, column } => c.at.or_else(|| attnum(database, table, column))? as i32,
                _ => 0,
            };
            let (oid, class) = c.target.oids();
            Some((oid, class, sub, c.body.clone()))
        })
        .collect();
    let public = crate::core::rql::catalog_model::NS_PUBLIC;
    if !out.iter().any(|r| (r.0, r.1) == (public, 2615)) {
        out.push((public, 2615, 0, "standard public schema".to_string()));
    }
    out
}

/// `pg_shdescription`'s rows: (objoid, classoid, description), of the
/// databases and roles commented on in this database. PostgreSQL keeps one
/// list for the whole server; here each database has its own roles
/// (`database::catalog`), and so its own list.
pub(crate) fn shared_description_rows(comments: &[Stored], roles: &[(i64, String)]) -> Vec<(i64, i64, String)> {
    comments
        .iter()
        .filter(|c| c.target.shared())
        .map(|c| {
            let (oid, class) = c.target.oids();
            let oid = match &c.target {
                Target::Role(name) => roles.iter().find(|(_, n)| n == name).map_or(oid, |(o, _)| *o),
                _ => oid,
            };
            (oid, class, c.body.clone())
        })
        .collect()
}

/// [`rewrite_calls`] of the comments `tx` sees; `None` for a statement that
/// calls none of them, which one search of the text decides.
pub(crate) async fn rewrite(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"_description") {
        return None;
    }
    rewrite_from_stored(database, sql, tx).await
}

/// Boxed: every statement's future holds [`rewrite`]'s, and the roles are
/// read by a statement of their own.
fn rewrite_from_stored<'a>(database: &'a Arc<Database>, sql: &'a str, tx: Option<TxId>) -> Boxed<'a, Option<String>> {
    Box::pin(async move {
        let comments = load(database, tx).await;
        let shared = if comments.iter().any(|c| c.target.shared()) {
            let roles = crate::core::rql::catalog_model::role_oids(database).await;
            shared_description_rows(&comments, &roles)
        } else {
            Vec::new()
        };
        rewrite_over(sql, &description_rows(database, &comments), &shared)
    })
}

/// `sql` with each `obj_description(…)`, `col_description(…)` and
/// `shobj_description(…)` call read from `comments`; `None` when it calls
/// none. A call that is a whole select item keeps the function's name as its
/// label, as PostgreSQL names it.
pub fn rewrite_calls(sql: &str, database: &Arc<Database>, comments: &[Stored]) -> Option<String> {
    rewrite_over(sql, &description_rows(database, comments), &shared_description_rows(comments, &[]))
}

/// [`rewrite_calls`] over the rows of `pg_description` and
/// `pg_shdescription`.
fn rewrite_over(sql: &str, rows: &[(i64, i64, i32, String)], shared: &[(i64, i64, String)]) -> Option<String> {
    use crate::core::sql_scan::{is_identifier_byte, matching_close, skip_comment, skip_quoted, whole_select_item};
    // The first name is the end of the last: longest first.
    const NAMES: [&str; 3] = ["shobj_description", "obj_description", "col_description"];
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"_description") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 64);
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let word = (i == 0 || !is_identifier_byte(bytes[i - 1]))
            .then(|| NAMES.into_iter().find(|n| crate::core::sql_scan::starts_with_keyword(tail(sql, i), n)))
            .flatten();
        let Some(name) = word else {
            i += 1;
            continue;
        };
        // A column of that name, or a user's schema: no call of these.
        let qualified = bytes[..i].last() == Some(&b'.');
        let start = if qualified { i.checked_sub("pg_catalog.".len()).filter(|s| tail(sql, *s).to_ascii_lowercase().starts_with("pg_catalog.")) } else { Some(i) };
        let after = i + name.len();
        let open = after + (sql[after..].len() - sql[after..].trim_start().len());
        let (Some(start), Some(&b'(')) = (start, bytes.get(open)) else {
            i = after;
            continue;
        };
        let close = matching_close(sql, open)?;
        let args = crate::core::rql::join::split_top_level_commas(&sql[open + 1..close]);
        let object = args.first().map(|a| a.trim().to_string()).filter(|a| !a.is_empty())?;
        let second = args.get(1).map(|a| a.trim().to_string());
        let arms: Vec<String> = match (name, &second) {
            ("col_description", None) | ("shobj_description", None) => return None,
            ("col_description", Some(sub)) => rows
                .iter()
                .filter(|r| r.1 == 1259 && r.2 != 0)
                .map(|r| format!("WHEN ({object}) = {} AND ({sub}) = {} THEN {}", r.0, r.2, crate::auth::quote(&r.3)))
                .collect(),
            (name, catalog) => {
                let held: Vec<(i64, i64, &String)> = if name == "shobj_description" {
                    shared.iter().map(|r| (r.0, r.1, &r.2)).collect()
                } else {
                    rows.iter().filter(|r| r.2 == 0).map(|r| (r.0, r.1, &r.3)).collect()
                };
                held.into_iter()
                    .filter_map(|r| {
                        let arm = format!("WHEN ({object}) = {}", r.0);
                        let text = crate::auth::quote(r.2);
                        let class = class_name(r.1);
                        Some(match catalog {
                            None => format!("{arm} THEN {text}"),
                            // `'pg_class'`: only that catalogue's objects.
                            Some(c) if c.starts_with('\'') => {
                                let written = c.trim_end_matches("::name").trim_matches('\'');
                                let written = written.strip_prefix("pg_catalog.").unwrap_or(written);
                                if !written.eq_ignore_ascii_case(class) {
                                    return None;
                                }
                                format!("{arm} THEN {text}")
                            }
                            Some(c) => format!("{arm} AND ({c}) = '{class}' THEN {text}"),
                        })
                    })
                    .collect()
            }
        };
        out.push_str(&sql[copied..start]);
        if arms.is_empty() {
            out.push_str("CAST(NULL AS text)");
        } else {
            out.push_str(&format!("(CASE {} ELSE CAST(NULL AS text) END)", arms.join(" ")));
        }
        if whole_select_item(sql, start, close + 1) {
            out.push_str(&format!(" AS {name}"));
        }
        copied = close + 1;
        i = close + 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// The text from byte `at`, empty when that is inside a character.
fn tail(sql: &str, at: usize) -> &str {
    sql.get(at..).unwrap_or("")
}

/// The catalogue whose oid is `class`, as the functions are given it.
fn class_name(class: i64) -> &'static str {
    match class {
        1259 => "pg_class",
        2606 => "pg_constraint",
        2620 => "pg_trigger",
        3256 => "pg_policy",
        1255 => "pg_proc",
        1247 => "pg_type",
        2615 => "pg_namespace",
        1262 => "pg_database",
        _ => "pg_authid",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comment_statements_are_read() {
        let c = |sql: &str| parse(sql).unwrap().unwrap();
        let on = |target: Target, body: Option<&str>| Comment { target, body: body.map(str::to_string) };
        assert_eq!(c("COMMENT ON TABLE public.\"Users\" IS 'the users'"), on(Target::Relation("Users".into()), Some("the users")));
        assert_eq!(
            c("comment on column Users.Name is 'it''s'"),
            on(Target::Column { table: "users".into(), column: "name".into() }, Some("it's"))
        );
        assert_eq!(c("COMMENT ON COLUMN public.t.c IS NULL;"), on(Target::Column { table: "t".into(), column: "c".into() }, None));
        assert_eq!(c("COMMENT ON VIEW v IS E'a\\nb'"), on(Target::Relation("v".into()), Some("a\nb")));
        // An empty comment is none.
        assert_eq!(c("COMMENT ON TABLE t IS ''"), on(Target::Relation("t".into()), None));
        assert!(parse("SELECT 1").is_none());
        assert!(parse("COMMENT ON TABLE t IS 'x' extra").unwrap().is_err());
    }

    /// Every kind of object is read: one left to `None` here is accepted
    /// and lost, as all but tables and columns were.
    #[test]
    fn every_kind_of_object_is_read_and_stored_under_a_key_of_its_own() {
        let cases = [
            ("INDEX public.i", Target::Index { table: String::new(), name: "i".into() }),
            ("SEQUENCE s", Target::Sequence("s".into())),
            ("CONSTRAINT c ON public.t", Target::Constraint { table: "t".into(), name: "c".into() }),
            ("CONSTRAINT c ON DOMAIN d", Target::DomainConstraint { domain: "d".into(), name: "c".into() }),
            ("CONSTRAINT c ON domain", Target::Constraint { table: "domain".into(), name: "c".into() }),
            ("TRIGGER g ON t", Target::Trigger { table: "t".into(), name: "g".into() }),
            ("POLICY p ON t", Target::Policy { table: "t".into(), name: "p".into() }),
            (
                "FUNCTION public.f(integer, numeric(10,2))",
                Target::Routine { name: "f".into(), args: Some(vec!["integer".into(), "numeric(10,2)".into()]) },
            ),
            ("PROCEDURE f()", Target::Routine { name: "f".into(), args: Some(vec![]) }),
            ("TYPE mood", Target::Type("mood".into())),
            ("DOMAIN email", Target::Type("email".into())),
            ("DATABASE d", Target::Database("d".into())),
            ("ROLE r", Target::Role("r".into())),
            ("SCHEMA public", Target::Schema("public".into())),
        ];
        for (text, target) in cases {
            let read = parse(&format!("COMMENT ON {text} IS 'x'")).unwrap_or_else(|| panic!("{text}")).unwrap();
            assert_eq!(read.target, target, "{text}");
            let (tbl, col) = target.key();
            assert!(tbl.starts_with(KIND_MARK), "{text}: an older server would take the row for a table's");
            assert_eq!(Target::from_key(tbl, col), Some(target), "{text}");
        }
        // Without its arguments a routine is found by its name alone.
        assert_eq!(parse("COMMENT ON FUNCTION f IS 'x'").unwrap().unwrap().target, Target::Routine { name: "f".into(), args: None });
        // What the engine has not is still accepted, and not stored.
        assert!(parse("COMMENT ON EXTENSION plpgsql IS 'x'").is_none());
        assert!(parse("COMMENT ON SCHEMA app IS 'x'").is_none());
        // A row written before kinds were kept.
        assert_eq!(Target::from_key("t".into(), None), Some(Target::Relation("t".into())));
        assert_eq!(Target::from_key("t".into(), Some("c".into())), Some(Target::Column { table: "t".into(), column: "c".into() }));
    }

    /// Catches a failed read of a catalogue taken for a dropped object,
    /// which deleted the comment for good.
    #[test]
    fn a_catalogue_that_could_not_be_read_deletes_no_comment() {
        let t = Target::Relation("t".into());
        assert!(!is_gone(&t, &Err(unread("i/o error".into()))));
        assert!(!is_gone(&t, &Ok(t.clone())));
        assert!(is_gone(&t, &Err(("42P01", "relation \"t\" does not exist".into()))));
        assert!(is_gone(&t, &Ok(Target::Relation("T".into()))));
    }

    /// Catches a statement that names nothing of an object's looking it up,
    /// and an implicit sequence left with the last one's comment.
    #[test]
    fn a_statement_can_make_only_what_it_names() {
        let seq = Target::Sequence("my_t_id_seq".into());
        assert!(may_make("CREATE TABLE My_T (id serial)", &seq));
        assert!(!may_make("CREATE TABLE other (id serial)", &seq));
        let on = Target::Constraint { table: "Mixed_0x20_Case".into(), name: "c".into() };
        assert!(may_make("ALTER TABLE \"Mixed Case\" ADD CHECK (a > 0)", &on));
        assert!(!may_make("CREATE INDEX c ON other (a)", &on));
    }

    /// Catches a renamed table's comments left under its old name.
    #[test]
    fn a_renamed_relations_comments_follow_it() {
        let column = |table: &str| Target::Column { table: table.into(), column: "c".into() };
        assert_eq!(moved(&column("a"), "a", "b"), Some(column("b")));
        assert_eq!(moved(&column("x"), "a", "b"), None);
        assert_eq!(moved(&Target::Type("a".into()), "a", "b"), None);
    }

    #[test]
    fn arguments_match_by_type_however_they_are_spelled() {
        let v = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        assert!(same_arguments(&v(&["int", "IN x character varying"]), &v(&["integer", "varchar"])));
        assert!(!same_arguments(&v(&["int"]), &v(&["bigint"])));
        assert!(!same_arguments(&v(&["int"]), &v(&["int", "int"])));
    }

    /// The calls become the comments of the catalogue they name, and a call
    /// that is an item keeps its label. The label was `case`, so a client
    /// reading the column by its name failed.
    #[test]
    fn calls_read_their_catalogues_comments_and_keep_their_label() {
        let rows = [(7, 1259, 0, "a table".to_string()), (7, 1259, 2, "a column".to_string()), (9, 1255, 0, "it's".to_string())];
        let shared = [(3, 1262, "a database".to_string())];
        let r = |sql: &str| rewrite_over(sql, &rows, &shared);
        assert_eq!(
            r("SELECT pg_catalog.obj_description(7, 'pg_class')").as_deref(),
            Some("SELECT (CASE WHEN (7) = 7 THEN 'a table' ELSE CAST(NULL AS text) END) AS obj_description")
        );
        assert_eq!(
            r("SELECT obj_description(p.oid, 'pg_proc') AS d FROM pg_proc p").as_deref(),
            Some("SELECT (CASE WHEN (p.oid) = 9 THEN 'it''s' ELSE CAST(NULL AS text) END) AS d FROM pg_proc p")
        );
        assert_eq!(
            r("SELECT col_description(7, 2)").as_deref(),
            Some("SELECT (CASE WHEN (7) = 7 AND (2) = 2 THEN 'a column' ELSE CAST(NULL AS text) END) AS col_description")
        );
        assert_eq!(
            r("SELECT 1 WHERE shobj_description(d.oid, 'pg_database') IS NULL").as_deref(),
            Some("SELECT 1 WHERE (CASE WHEN (d.oid) = 3 THEN 'a database' ELSE CAST(NULL AS text) END) IS NULL")
        );
        assert_eq!(r("SELECT obj_description(1, 'pg_type') x").as_deref(), Some("SELECT CAST(NULL AS text) x"));
        // The relation `pg_description`, a literal and another's function.
        assert_eq!(r("SELECT * FROM pg_description WHERE description = 'obj_description(1)'"), None);
        assert_eq!(r("SELECT app.obj_description(1)"), None);
    }
}

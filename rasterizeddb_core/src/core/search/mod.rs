//! `search_text`: a text column the engine searches as a search box does.
//!
//! ```sql
//! CREATE TABLE products (
//!   id    bigint PRIMARY KEY,
//!   title search_text,
//!   body  search_text('english', semantic)
//! );
//! SELECT id, search_score(), search_highlight(body) FROM products
//! WHERE search(title, body, 'dark knigth') ORDER BY search_score() DESC LIMIT 20;
//! ```
//!
//! The column is `text`. What makes it searchable is kept beside it, hidden,
//! as a collation's key is (`rql::collation`), and named so that the schema
//! alone says what the column is:
//!
//! - `__st_<column>` (`__sts_<column>` for the `simple` configuration): a
//!   stored generated `bytea`, the text's lexemes with their counts and
//!   first positions ([`doc`]), which a row is matched and scored from
//!   without reading its text again;
//! - `__sv_<column>` (`__svi_<column>` when it is embedded by the statement
//!   that writes it): a `vector`, the text's meaning (`core::semantic`), for
//!   a column declared `semantic`;
//! - the index `rdb_search_<table>_<column>`, a GIN over the column's
//!   lexemes that also keeps the words it has seen ([`lexicon`]): what a
//!   typed word is corrected and completed against;
//! - the index `rdb_searchv_<table>_<column>`, an HNSW graph over the
//!   vectors.
//!
//! `search(...)`, `search_score()`, `search_highlight(...)` and
//! `search_snippet(...)` are rewritten ([`sql`]) into the functions [`eval`]
//! answers per row; the GIN and the graph propose the rows
//! (`index::gin::leaf`).
//!
//! The Cargo feature `search` turns the syntax on; without it the modules
//! are compiled and nothing reaches them.

pub mod doc;
pub mod eval;
pub mod lexicon;
pub mod query;
pub mod ranks;
pub mod sql;

/// The lexemes companion's prefix: the `english` configuration's, the
/// `simple` one's.
pub const TERMS_PREFIX: &str = "__st_";
pub const TERMS_SIMPLE_PREFIX: &str = "__sts_";
/// The vector companion's prefix: embedded after the statement, by it.
pub const VECTOR_PREFIX: &str = "__sv_";
pub const VECTOR_NOW_PREFIX: &str = "__svi_";
/// What the lexeme index and the vector index of a column are named with.
pub const INDEX_PREFIX: &str = "rdb_search_";
pub const VECTOR_INDEX_PREFIX: &str = "rdb_searchv_";

pub const TERMS_FUNCTION: &str = "__rdb_search_terms";
pub const TERMS_SIMPLE_FUNCTION: &str = "__rdb_search_terms_simple";
pub const VECTOR_FUNCTION: &str = "__rdb_search_vector";
pub const VECTOR_LATER_FUNCTION: &str = "__rdb_search_vector_later";
/// What the embedding task assigns a vector companion with.
pub const STORE_FUNCTION: &str = "__rdb_search_store";
pub const MATCH_FUNCTION: &str = "__rdb_search_match";
pub const SCORE_FUNCTION: &str = "__rdb_search_score";
pub const HIGHLIGHT_FUNCTION: &str = "__rdb_search_highlight";
pub const SNIPPET_FUNCTION: &str = "__rdb_search_snippet";

/// The type words `sql::rewrite` leaves in a column definition, each read
/// as `text` (`lexer_alter`'s type names): configuration `e`/`s`, then
/// nothing, `b` (embedded after the statement) or `i` (by it).
pub const TYPE_WORDS: [&str; 6] =
    ["rdb_search_e", "rdb_search_eb", "rdb_search_ei", "rdb_search_s", "rdb_search_sb", "rdb_search_si"];

/// What a search is refused with over rows that come without a search
/// column's companions: a statement never names one itself. Worded for
/// `pgwire::sqlstate_for`, which reads row-level security as 0A000.
pub const UNREADABLE: &str = "search() cannot read a search_text column through this query: under row-level security, or over a \
     WITH query, a view or a derived table that joins, groups, combines or renames, its rows come without the column's search data. \
     Put the search inside that query, or search the table itself";

/// Whether the `search` feature is compiled in.
pub const fn enabled() -> bool {
    cfg!(feature = "search")
}

/// When a semantic column's text is embedded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Embed {
    /// By a task, after the statement.
    Later,
    /// By the statement that writes it.
    Now,
}

/// A column's declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decl {
    pub column: String,
    pub simple: bool,
    pub semantic: Option<Embed>,
}

impl Decl {
    /// Its type word ([`TYPE_WORDS`]).
    pub fn type_word(&self) -> &'static str {
        match (self.simple, self.semantic) {
            (false, None) => "rdb_search_e",
            (false, Some(Embed::Later)) => "rdb_search_eb",
            (false, Some(Embed::Now)) => "rdb_search_ei",
            (true, None) => "rdb_search_s",
            (true, Some(Embed::Later)) => "rdb_search_sb",
            (true, Some(Embed::Now)) => "rdb_search_si",
        }
    }

    pub fn of_type_word(column: &str, word: &str) -> Option<Decl> {
        let rest = word.to_ascii_lowercase();
        let rest = rest.strip_prefix("rdb_search_")?;
        let mut chars = rest.chars();
        let simple = match chars.next()? {
            'e' => false,
            's' => true,
            _ => return None,
        };
        let semantic = match chars.next() {
            None => None,
            Some('b') => Some(Embed::Later),
            Some('i') => Some(Embed::Now),
            Some(_) => return None,
        };
        if chars.next().is_some() {
            return None;
        }
        Some(Decl { column: column.to_string(), simple, semantic })
    }

    /// As it is declared: `search_text('english', semantic)`.
    pub fn display(&self) -> String {
        let configuration = doc::configuration(self.simple);
        match self.semantic {
            None if !self.simple => "search_text".to_string(),
            None => format!("search_text('{configuration}')"),
            Some(Embed::Later) => format!("search_text('{configuration}', semantic)"),
            Some(Embed::Now) => format!("search_text('{configuration}', semantic, embed => 'immediate')"),
        }
    }

    pub fn terms_column(&self) -> String {
        terms_name(&self.column, self.simple)
    }

    pub fn vector_column(&self) -> Option<String> {
        self.semantic.map(|embed| vector_name(&self.column, embed))
    }
}

/// What a hidden column of this module holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Terms { simple: bool },
    Vector(Embed),
}

pub fn terms_name(column: &str, simple: bool) -> String {
    format!("{}{column}", if simple { TERMS_SIMPLE_PREFIX } else { TERMS_PREFIX })
}

pub fn vector_name(column: &str, embed: Embed) -> String {
    format!("{}{column}", if embed == Embed::Now { VECTOR_NOW_PREFIX } else { VECTOR_PREFIX })
}

fn strip<'a>(name: &'a str, prefix: &str) -> Option<&'a str> {
    (name.len() > prefix.len() && name.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes()))
        .then(|| &name[prefix.len()..])
}

/// The column `name` is a companion of, and what it holds.
pub fn companion_of(name: &str) -> Option<(&str, Kind)> {
    if let Some(base) = strip(name, TERMS_SIMPLE_PREFIX) {
        return Some((base, Kind::Terms { simple: true }));
    }
    if let Some(base) = strip(name, TERMS_PREFIX) {
        return Some((base, Kind::Terms { simple: false }));
    }
    if let Some(base) = strip(name, VECTOR_NOW_PREFIX) {
        return Some((base, Kind::Vector(Embed::Now)));
    }
    strip(name, VECTOR_PREFIX).map(|base| (base, Kind::Vector(Embed::Later)))
}

/// Whether `name` is a companion of this module's: hidden as a collation's
/// key is (`nullable::is_hidden`).
pub fn is_companion(name: &str) -> bool {
    companion_of(name).is_some()
}

/// The generation expression of the companion of `column` holding `kind`.
pub fn companion_expression(column: &str, kind: Kind) -> String {
    let function = match kind {
        Kind::Terms { simple: false } => TERMS_FUNCTION,
        Kind::Terms { simple: true } => TERMS_SIMPLE_FUNCTION,
        Kind::Vector(Embed::Now) => VECTOR_FUNCTION,
        Kind::Vector(Embed::Later) => VECTOR_LATER_FUNCTION,
    };
    format!("{function}({})", crate::core::rql::collation::ident(column))
}

/// Whether the column `name`, generated as `expression`, is a companion
/// this module made.
pub fn is_own_companion(name: &str, expression: &str) -> bool {
    companion_of(name).is_some_and(|(base, kind)| companion_expression(base, kind).eq_ignore_ascii_case(expression.trim()))
}

pub fn index_name(table: &str, column: &str) -> String {
    format!("{INDEX_PREFIX}{table}_{column}")
}

pub fn vector_index_name(table: &str, column: &str) -> String {
    format!("{VECTOR_INDEX_PREFIX}{table}_{column}")
}

/// Whether an index of this name is a semantic column's vector index.
pub fn is_vector_index(name: &str) -> bool {
    name.len() > VECTOR_INDEX_PREFIX.len() && name.as_bytes()[..VECTOR_INDEX_PREFIX.len()].eq_ignore_ascii_case(VECTOR_INDEX_PREFIX.as_bytes())
}

/// Whether an index of this name keeps a lexicon.
pub fn is_search_index(name: &str) -> bool {
    name.len() > INDEX_PREFIX.len() && name.as_bytes()[..INDEX_PREFIX.len()].eq_ignore_ascii_case(INDEX_PREFIX.as_bytes())
}

/// The `search_text` columns of a table, read from its fields and its
/// generated columns: a text column with a lexemes companion of its own
/// expression.
pub fn declared(
    fields: &[crate::core::row::schema::SchemaField],
    generated: &[crate::core::rql::generated::GeneratedColumn],
) -> Vec<Decl> {
    let mut out: Vec<Decl> = Vec::new();
    let own = |name: &str| generated.iter().any(|g| !g.is_deleted && g.column.eq_ignore_ascii_case(name) && is_own_companion(&g.column, &g.expression));
    for field in fields.iter().filter(|f| !f.is_deleted) {
        let Some((base, Kind::Terms { simple })) = companion_of(&field.name) else { continue };
        if !own(&field.name) {
            continue;
        }
        let Some(column) = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(base)) else { continue };
        let semantic = [Embed::Later, Embed::Now].into_iter().find(|embed| {
            let name = vector_name(&column.name, *embed);
            fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&name)) && own(&name)
        });
        out.push(Decl { column: column.name.clone(), simple, semantic });
    }
    out
}

/// [`declared`], of one column.
pub fn declaration(
    column: &str,
    fields: &[crate::core::row::schema::SchemaField],
    generated: &[crate::core::rql::generated::GeneratedColumn],
) -> Option<Decl> {
    declared(fields, generated).into_iter().find(|d| d.column.eq_ignore_ascii_case(column))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn companions_name_their_column_and_kind() {
        assert_eq!(companion_of("__st_title"), Some(("title", Kind::Terms { simple: false })));
        assert_eq!(companion_of("__sts_title"), Some(("title", Kind::Terms { simple: true })));
        assert_eq!(companion_of("__sv_body"), Some(("body", Kind::Vector(Embed::Later))));
        assert_eq!(companion_of("__svi_body"), Some(("body", Kind::Vector(Embed::Now))));
        // A column whose own name begins with `s_` under the english prefix.
        assert_eq!(companion_of("__st_s_x"), Some(("s_x", Kind::Terms { simple: false })));
        assert_eq!(companion_of("__st_"), None);
        assert_eq!(companion_of("title"), None);
        assert!(is_own_companion("__st_title", "__rdb_search_terms(title)"));
        assert!(is_own_companion("__sv_Body", "__rdb_search_vector_later(\"Body\")"));
        assert!(!is_own_companion("__st_title", "__rdb_search_terms(other)"));
    }

    #[test]
    fn type_words_round_trip() {
        for word in TYPE_WORDS {
            let decl = Decl::of_type_word("c", word).expect(word);
            assert_eq!(decl.type_word(), word);
        }
        assert_eq!(Decl::of_type_word("c", "rdb_search_x"), None);
        assert_eq!(Decl::of_type_word("c", "text"), None);
    }
}

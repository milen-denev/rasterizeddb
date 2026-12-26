//! What the names in the arguments of a call mean where the call is written.
//!
//! A function's body is put into the statement that calls it
//! (`rql::functions`), its arguments in the place of its parameters. There a
//! name in an argument may be read as the body's: `k` given as `secret` was
//! the column `secret` of the table the body reads. Where the body reads with
//! rights the caller has not (a `SECURITY DEFINER` function's), a word that
//! it could answer for is looked up in the queries around the call
//! ([`Scope`]), and is written with the name of the relation it is of; one
//! that is of none is refused. A relation of the body that goes by a name so
//! written is given another ([`relabelled`]). All other arguments are put in
//! as they are given.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::catalog_views;
use super::functions::Refusal;
use super::lock_set::{
    alias_at, begins_clause, column_key, cte_at, cte_items, declared_queries, is_any, is_declaration, name_at, opens_a_query, tokens_spanned,
    CteItem, Tok,
};
use super::views::quote_ident;

/// The names of a relation's columns, lowercased and in order, and whether it
/// may have others.
#[derive(Clone, Default)]
struct Outputs {
    /// "" for a column whose name is not known.
    names: Vec<String>,
    /// What those may be called.
    maybe: Vec<String>,
    more: bool,
}

impl Outputs {
    fn unknown() -> Outputs {
        Outputs { more: true, ..Outputs::default() }
    }

    fn of(names: Vec<String>) -> Outputs {
        Outputs { names, ..Outputs::default() }
    }

    /// One more column, called `name`.
    fn sure(&mut self, name: Option<String>) {
        self.more |= name.is_none();
        self.names.push(name.unwrap_or_default());
    }

    /// One more column, which may be called one of `names`.
    fn unsure(&mut self, names: impl IntoIterator<Item = String>) {
        self.names.push(String::new());
        self.maybe.extend(names);
    }

    /// The first columns called as an alias lists them: no longer by the
    /// names they had. (Past a `*` a column is further on than it is written,
    /// so one kept here is kept.)
    fn listed(&mut self, list: Vec<String>) {
        if list.is_empty() {
            return;
        }
        let given = list.len().min(self.names.len());
        self.names.splice(..given, list);
        if !self.names.iter().any(String::is_empty) {
            self.maybe.clear();
        }
    }

    fn has(&self, word: &str) -> bool {
        self.names.iter().any(|c| c == word)
    }

    fn may_have(&self, word: &str) -> bool {
        self.maybe.iter().any(|c| c == word)
    }

    fn len(&self) -> usize {
        self.names.len() + self.maybe.len()
    }
}

/// How many names of columns the relations of one text may have together. A
/// `WITH` item of a thousand columns read a thousand times has as many, in a
/// text of a few kilobytes.
const MOST_NAMES: usize = 1_000_000;

/// A relation of a query: an item of its `FROM` list, or what it writes.
struct Item {
    /// The name its columns go by; "" for none.
    label: String,
    outputs: Outputs,
    /// Not even the query it is made by tells all of its columns.
    opaque: bool,
    /// The tokens it is written with, without its alias.
    span: Range<usize>,
    alias: Option<usize>,
    /// The function it is a call of.
    function: Option<String>,
    /// The tokens that may name its columns.
    visible: Range<usize>,
    /// It may read the items before it: `LATERAL`, or a function.
    lateral: bool,
}

/// A text's tokens, each with the parenthesis or bracket that closes it.
struct Text<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
    /// Of an opening one, where it closes.
    close: Vec<usize>,
    /// The one each token is in, plus one; 0 for none.
    within: Vec<usize>,
    ctes: Vec<CteItem>,
    /// The names of columns read of its relations so far ([`MOST_NAMES`]).
    named: AtomicUsize,
}

/// A text with the relations of each of its queries.
pub(crate) struct Scope<'a> {
    text: Text<'a>,
    items: Vec<Item>,
    /// Tokens that name a relation, an alias or a list of columns: no value.
    names: Vec<bool>,
    /// The items that have a column of a name, and those that may, in order.
    has: HashMap<String, (Vec<usize>, Vec<usize>)>,
}

/// How a word is read.
enum Read {
    /// A column of this item; `false` when the item only may have it.
    Of(usize, bool),
    /// More than one relation has it.
    Several,
    /// None is known to have it, and more than one may.
    Unknown,
    None,
}

/// What the text is that [`Scope::bind`] puts beside another.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Put {
    /// The arguments of a call, into the function's body.
    Arguments,
    /// What an argument brings in by name, into it as well: put in as it is
    /// kept, and not as it is written there.
    Brought,
    /// A function's body, into the statement that calls it.
    Body,
}

/// The arguments of a call as the body takes them.
#[derive(Default)]
pub(crate) struct Bound {
    pub args: Vec<String>,
    /// The caller's relations they read, by the names those go by.
    pub taken: Vec<Taken>,
    /// They read a relation of the `FROM` list the call is an item of.
    pub lateral: bool,
}

/// A name the arguments of a call read one of the caller's relations by.
#[derive(Clone)]
pub(crate) struct Taken {
    pub label: String,
    /// The body may have a column of that name.
    pub column: bool,
}

/// Set-returning functions of one column, which goes by the item's alias.
const ONE_COLUMN: &[&str] = &[
    "generate_series", "unnest", "regexp_split_to_table", "string_to_table", "generate_subscripts", "json_object_keys",
    "jsonb_object_keys", "regexp_matches", "jsonb_path_query",
];

/// Those whose columns' names are known.
const NAMED_COLUMNS: &[&str] = &[
    "json_array_elements", "jsonb_array_elements", "json_array_elements_text", "jsonb_array_elements_text", "json_each",
    "jsonb_each", "json_each_text", "jsonb_each_text",
];

/// Columns of every table that its declaration does not name.
const SYSTEM: &[&str] = &["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid", "oid"];

/// PostgreSQL's reserved words: no column's name, but one all the same to the
/// readers of a body, where a value is due (`f(order)`).
const RESERVED: &[&str] = &[
    "ALL", "ANALYSE", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "AUTHORIZATION", "BETWEEN", "BINARY",
    "BOTH", "CASE", "CAST", "CHECK", "COLLATE", "COLLATION", "COLUMN", "CONCURRENTLY", "CONSTRAINT", "CREATE", "CROSS",
    "DEFERRABLE", "DESC", "DISTINCT", "DO", "ELSE", "END", "EXCEPT", "FETCH", "FOR", "FOREIGN", "FREEZE", "FROM", "FULL",
    "GRANT", "GROUP", "HAVING", "ILIKE", "IN", "INITIALLY", "INNER", "INTERSECT", "INTO", "IS", "ISNULL", "JOIN",
    "LATERAL", "LEADING", "LEFT", "LIKE", "LIMIT", "NATURAL", "NOT", "NOTNULL", "OFFSET", "ON", "ONLY", "OR", "ORDER",
    "OUTER", "OVERLAPS", "PLACING", "PRIMARY", "REFERENCES", "RETURNING", "RIGHT", "SELECT", "SIMILAR", "SOME",
    "SYMMETRIC", "TABLE", "TABLESAMPLE", "THEN", "TO", "TRAILING", "UNION", "UNIQUE", "USING", "VARIADIC", "VERBOSE",
    "WHEN", "WHERE", "WINDOW", "WITH",
];

/// Those that begin a value, or a query.
const PREFIX: &[&str] = &[
    "ALL", "ANY", "ARRAY", "ASYMMETRIC", "BOTH", "CASE", "CAST", "DISTINCT", "LATERAL", "LEADING", "NOT", "ONLY", "SELECT", "SOME",
    "SYMMETRIC", "TABLE", "TRAILING", "VARIADIC", "WHERE", "WITH",
];

/// Reserved words that are values themselves.
const VALUES: &[&str] = &[
    "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "SESSION_USER", "SYSTEM_USER", "USER",
];

/// The words a value is due after.
const BEFORE_A_VALUE: &[&str] = &[
    "ALL", "AND", "ASYMMETRIC", "BETWEEN", "BOTH", "BY", "CASE", "DISTINCT", "ELSE", "ESCAPE", "FOR", "FROM", "HAVING", "ILIKE",
    "IN", "LEADING", "LIKE", "LIMIT", "NOT", "OFFSET", "ON", "OR", "OVERLAPS", "PLACING", "SELECT", "SYMMETRIC", "THEN",
    "TO", "TRAILING", "VARIADIC", "WHEN", "WHERE", "ZONE",
];

/// Operators spelled as a word that is no reserved one.
const INFIX: &[&str] = &["DIV", "MOD", "XOR", "REGEXP", "RLIKE"];

const UNITS: &[&str] = &["YEAR", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND"];

impl<'a> Text<'a> {
    fn new(sql: &'a str) -> Text<'a> {
        let (toks, spans) = tokens_spanned(sql);
        let mut close = vec![toks.len(); toks.len()];
        let mut within = vec![0; toks.len()];
        let mut open: Vec<usize> = Vec::new();
        for (i, t) in toks.iter().enumerate() {
            if matches!(t, Tok::Punct(')' | ']'))
                && let Some(at) = open.pop()
            {
                close[at] = i;
            }
            within[i] = open.last().map_or(0, |at| at + 1);
            if matches!(t, Tok::Punct('(' | '[')) {
                open.push(i);
            }
        }
        let ctes = cte_items(&toks);
        Text { sql, toks, spans, close, within, ctes, named: AtomicUsize::new(0) }
    }

    /// Counts `n` more names of columns, before they are kept: whether there
    /// may be as many.
    fn may_name(&self, n: usize) -> bool {
        self.named.fetch_add(n, Ordering::Relaxed).saturating_add(n) <= MOST_NAMES
    }

    /// Whether it was too much to read ([`Text::may_name`]).
    fn is_overfull(&self) -> bool {
        self.named.load(Ordering::Relaxed) > MOST_NAMES
    }

    /// Where the query of a `WITH` item opens, and the list of its columns.
    fn opens_item(&self, item: &CteItem) -> (Option<usize>, Option<usize>) {
        let mut at = item.name_at + 1;
        let mut list = None;
        if self.punct(at, '(') {
            list = Some(at);
            at = self.past(at);
        }
        while self.any(at, &["AS", "NOT", "MATERIALIZED"]) {
            at += 1;
        }
        (self.punct(at, '(').then_some(at), list)
    }

    /// Whether a name with a dot begins at `i` (and not `SELECT .5`).
    fn dotted(&self, i: usize) -> bool {
        self.punct(i + 1, '.') && matches!(self.toks.get(i + 2), Some(Tok::Word { .. }))
    }

    /// Whether the word at `i`, in the text or the parentheses that begin at
    /// `lo`, may begin a write: only the text itself, in parentheses or a
    /// COPY's too, and a `WITH` item are one. Anywhere else it is a name
    /// (`trim(BOTH delete.x FROM a)`).
    fn may_write(&self, i: usize, lo: usize) -> bool {
        if self.dotted(i) || self.punct(i + 1, '(') {
            return false;
        }
        lo == 0
            || (lo == 1 && self.close[0] + 1 == self.toks.len())
            || (lo == 2 && self.any(0, &["COPY"]))
            || (self.before(lo, 2, &["AS", "MATERIALIZED"]) && self.ctes.iter().any(|item| self.opens_item(item).0 == Some(lo - 1)))
    }

    fn punct(&self, i: usize, c: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(c))
    }

    fn any(&self, i: usize, words: &[&str]) -> bool {
        is_any(&self.toks, i, words)
    }

    /// [`Text::any`] of the token `back` before `i`.
    fn before(&self, i: usize, back: usize, words: &[&str]) -> bool {
        i.checked_sub(back).is_some_and(|at| self.any(at, words))
    }

    fn after_dot(&self, i: usize) -> bool {
        i > 0 && self.punct(i - 1, '.')
    }

    /// Whether a string stands at `i`.
    fn string(&self, i: usize) -> bool {
        self.toks.get(i) == Some(&Tok::Other)
            && self.spans.get(i).is_some_and(|s| !self.sql[s.clone()].starts_with(|c: char| c.is_ascii_digit() || c == '$') || self.sql[s.clone()].starts_with("$$"))
    }

    /// The word at `i`, lowercased.
    fn word(&self, i: usize) -> Option<String> {
        match self.toks.get(i)? {
            Tok::Word { text, quoted } => Some(column_key(text, *quoted).to_lowercase()),
            _ => None,
        }
    }

    /// Past what is opened at `i`, or past the token itself.
    fn past(&self, i: usize) -> usize {
        match self.toks.get(i) {
            Some(Tok::Punct('(' | '[')) => self.close[i].saturating_add(1).min(self.toks.len()).max(i + 1),
            _ => i + 1,
        }
    }

    /// The names in the list of columns that opens at `open`, without their
    /// types.
    fn listed(&self, open: usize) -> Vec<String> {
        let end = self.close[open].min(self.toks.len());
        let mut out = Vec::new();
        let mut at = open + 1;
        while at < end {
            out.extend(self.word(at));
            while at < end && !self.punct(at, ',') {
                at = self.past(at);
            }
            at += 1;
        }
        out
    }

    /// Where the parenthesis or bracket that closes at `end` opens.
    fn opener(&self, end: usize) -> Option<usize> {
        // (`within` of a closing one is that of what it closes.)
        self.within.get(end)?;
        let from = self.within[end];
        (from..end).rev().find(|&i| self.close[i] == end)
    }

    /// Whether the `FROM` at `i` is one of `IS [NOT] DISTINCT FROM`, or a label.
    fn no_list(&self, i: usize) -> bool {
        self.after_dot(i) || self.before(i, 1, &["AS"]) || (self.before(i, 1, &["DISTINCT"]) && self.before(i, 2, &["IS", "NOT"]))
    }

    /// The names a query written from `from` to `to` gives its columns;
    /// `star` are those of the `*` at a token, or of the relation that goes by
    /// a label before it.
    fn outputs(&self, mut from: usize, mut to: usize, star: &dyn Fn(usize, Option<&str>) -> Outputs) -> Outputs {
        // `((SELECT …))`.
        while self.punct(from, '(') && self.close[from] < to {
            to = self.close[from];
            from += 1;
        }
        let mut at = from;
        // What a write gives is what it returns.
        let mut writes = false;
        while at < to && !(self.any(at, &["RETURNING"]) || (!writes && self.any(at, &["SELECT", "VALUES"]))) {
            writes |= self.any(at, &["INSERT", "UPDATE", "DELETE", "MERGE"]);
            at = self.past(at);
        }
        if at >= to {
            return Outputs::unknown();
        }
        if self.any(at, &["VALUES"]) {
            let end = self.past(at + 1);
            let mut n = 1;
            let mut i = at + 2;
            while i + 1 < end {
                n += usize::from(self.punct(i, ','));
                i = self.past(i);
            }
            return Outputs::of((1..=n).map(|n| format!("column{n}")).collect());
        }
        let mut out = Outputs::default();
        let mut start = at + 1;
        let mut i = start;
        loop {
            let ends = i >= to
                || (self.any(i, &["FROM"]) && self.opens_list(i, from))
                || (self.any(i, &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH", "FOR"])
                    && begins_clause(&self.toks, i));
            if ends || self.punct(i, ',') {
                self.output(start, i.min(to), &mut out, star);
                start = i + 1;
            }
            if ends {
                return out;
            }
            i = self.past(i);
        }
    }

    /// Adds the column the select-list item from `from` to `to` makes, by its
    /// name where that is certain.
    fn output(&self, mut from: usize, to: usize, out: &mut Outputs, star: &dyn Fn(usize, Option<&str>) -> Outputs) {
        if self.any(from, &["DISTINCT", "ALL"]) {
            from += 1;
            if self.any(from, &["ON"]) && self.punct(from + 1, '(') {
                from = self.past(from + 1);
            }
        }
        if to <= from {
            return;
        }
        let last = to - 1;
        if self.punct(last, '*') {
            // `*`, `t.*`; of anything else (`(f(1)).*`) nothing is known.
            let label = if last > from + 1 && self.punct(last - 1, '.') { self.word(last - 2) } else { None };
            let all = match last == from || label.is_some() {
                true => star(last, label.as_deref()),
                false => Outputs::unknown(),
            };
            out.names.extend(all.names);
            out.maybe.extend(all.maybe);
            out.more |= all.more;
            return;
        }
        if last > from && self.any(last - 1, &["AS"]) {
            return out.sure(self.word(last));
        }
        // The column or the function it begins with, and where that ends.
        let mut end = from;
        if self.word(from).is_some() {
            end += 1;
            while self.punct(end, '.') && self.word(end + 1).is_some() {
                end += 2;
            }
        }
        let cast = self.any(from, &["CAST"]);
        let head = if end > from && !cast { self.word(end - 1) } else { None };
        let written = end;
        if end > from && self.punct(end, '(') {
            end = self.past(end);
        }
        if head.is_some() {
            // `t.a`, `f(a)`, and a cast of one to a type of one word, which
            // goes by the same name.
            let to_type = self.punct(end, ':') && self.punct(end + 1, ':') && self.word(end + 2).is_some();
            if end == to || (to_type && end + 3 == to) {
                return out.sure(head);
            }
        }
        // A label without `AS`, unless the word may be of the item itself: a
        // type's, an operator's.
        let label = if last > from { self.word(last) } else { None };
        if label.is_some() && !self.any(last, RESERVED) {
            let certain = match &self.toks[last - 1] {
                Tok::Punct(')') => !self.opener(last - 1).is_some_and(|at| self.before(at, 1, &["OPERATOR"])),
                Tok::Punct(c) => *c == ']',
                Tok::Other => !self.any(last, UNITS),
                Tok::Word { .. } => written == last && !self.any(last - 1, RESERVED),
            };
            if certain {
                return out.sure(label);
            }
        }
        let closes = self.punct(last, ')');
        let of_call = if closes { self.opener(last).filter(|&at| at > from).and_then(|at| self.word(at - 1)) } else { None };
        // (`CAST(a AS text)`, `(a)`.)
        out.more |= closes && head.is_none() && (cast || of_call.is_none());
        out.unsure([label, head, of_call].into_iter().flatten());
    }

    /// Whether a value is due at `i`, the first token of its text being
    /// `first`.
    fn value_due(&self, i: usize, first: usize) -> bool {
        i == first
            || match &self.toks[i - 1] {
                // `OPERATOR(=) a`, `DISTINCT ON (b) a`.
                Tok::Punct(')') => self
                    .opener(i - 1)
                    .is_some_and(|at| self.before(at, 1, &["OPERATOR"]) || (self.before(at, 1, &["ON"]) && self.before(at, 2, &["DISTINCT"]))),
                Tok::Punct(']' | '.') => false,
                Tok::Punct(_) => true,
                Tok::Word { .. } => (self.any(i - 1, BEFORE_A_VALUE) && !self.after_dot(i - 1)) || self.infix(i - 1, first),
                Tok::Other => false,
            }
    }

    /// Whether the word at `i` is an operator: it stands after a value.
    fn infix(&self, i: usize, first: usize) -> bool {
        self.any(i, INFIX)
            && i > first
            && match &self.toks[i - 1] {
                Tok::Punct(c) => matches!(c, ')' | ']'),
                Tok::Word { .. } => !self.any(i - 1, BEFORE_A_VALUE) || self.after_dot(i - 1),
                Tok::Other => true,
            }
    }

    /// Whether the `FROM` at `i`, in what begins at `first`, opens a relation
    /// list. Before a parenthesis, where a value is due, it is the name of a
    /// function (`'a' || from(b)`): any word may be one here.
    fn opens_list(&self, i: usize, first: usize) -> bool {
        if self.no_list(i) || !self.punct(i + 1, '(') {
            return !self.no_list(i);
        }
        // The `*` of a select list, and not a product.
        let star = i > first + 1
            && self.punct(i - 1, '*')
            && (matches!(self.toks[i - 2], Tok::Punct(',' | '.'))
                || self.any(i - 2, &["SELECT", "DISTINCT", "ALL", "RETURNING"])
                || self.before(i, 3, &["TOP"])
                || self.opener(i - 2).is_some_and(|at| self.before(at, 1, &["ON"])));
        star || !(self.value_due(i, first) || self.before(i, 1, &["RETURNING"]))
    }

    /// Whether the word at `i` comes right after the item of a relation list
    /// that ends at `end`, or after the alias of a join in parentheses.
    fn follows_item(&self, i: usize, end: Option<usize>) -> bool {
        end.is_some_and(|end| i == end || (end > 0 && self.punct(end - 1, ')') && alias_at(&self.toks, end).is_some_and(|at| at + 1 == i)))
    }

    /// Whether the `JOIN` at `i` brings the next relation of the list whose
    /// last item ends at `end`, and is not a function's name (`ON join(a)`).
    fn joins(&self, i: usize, first: usize, end: Option<usize>) -> bool {
        self.follows_item(i, end) || !self.value_due(i, first)
    }

    /// Whether the `UPDATE` at `i`, in what ends at `hi`, writes the relation
    /// after it, and is not a function's name (`update(a)`).
    fn updates(&self, i: usize, hi: usize) -> bool {
        let named = matches!(self.toks.get(i + 1), Some(Tok::Word { .. })) && !(self.any(i + 1, &["ONLY"]) && self.punct(i + 2, '('));
        named && (i + 2..hi).any(|at| self.within[at] == self.within[i] && self.any(at, &["SET"]))
    }
}

struct Reader<'t, 'a> {
    text: &'t Text<'a>,
    /// The columns of the table or view of a name.
    columns: &'t dyn Fn(&str) -> Option<Vec<String>>,
    items: Vec<Item>,
    names: Vec<bool>,
}

impl Reader<'_, '_> {
    fn mark(&mut self, range: Range<usize>) {
        let end = range.end.min(self.names.len());
        self.names[range.start.min(end)..end].fill(true);
    }

    /// What a `*` at the token `at`, of a query already read, stands for.
    /// Said to be short where it is of several relations: a join may make
    /// one column of two.
    fn star(&self, at: usize, label: Option<&str>) -> Outputs {
        let of: Vec<&Item> = self
            .items
            .iter()
            .filter(|item| item.visible.contains(&at) && label.is_none_or(|label| item.label.eq_ignore_ascii_case(label)))
            .collect();
        if !self.text.may_name(of.iter().map(|item| item.outputs.len()).sum()) {
            return Outputs::unknown();
        }
        let mut out = Outputs { more: of.len() != 1, ..Outputs::default() };
        for item in of {
            out.names.extend(item.outputs.names.iter().cloned());
            out.maybe.extend(item.outputs.maybe.iter().cloned());
            out.more |= item.outputs.more || item.opaque;
        }
        out
    }

    /// Reads the queries written from `lo` to `hi`, the text or what a
    /// parenthesis holds.
    fn query(&mut self, lo: usize, hi: usize) {
        crate::core::stack_limit::must();
        let text = self.text;
        // The items of the branch being read, and those of all of them.
        let (mut own, mut all): (Vec<usize>, Vec<usize>) = (Vec::new(), Vec::new());
        let mut branch = lo;
        let (mut begun, mut list, mut writes) = (false, false, false);
        let mut target: Option<usize> = None;
        // Where the last item read ends.
        let mut end: Option<usize> = None;
        let mut i = lo;
        while i < hi {
            match &text.toks[i] {
                Tok::Punct('(') => {
                    self.query(i + 1, text.close[i].min(hi));
                    i = text.past(i);
                    continue;
                }
                Tok::Punct(',') if list => {
                    i = self.item(i + 1, hi, &mut own);
                    end = Some(i);
                    continue;
                }
                Tok::Word { quoted: false, .. } if !text.after_dot(i) => {
                    if text.any(i, &["UNION", "INTERSECT", "EXCEPT"]) && begins_clause(&text.toks, i) {
                        for &n in &own {
                            self.items[n].visible = branch..i;
                        }
                        all.append(&mut own);
                        (branch, begun, list) = (i, false, false);
                    } else if text.any(i, &["SELECT"]) && !text.dotted(i) {
                        // (What its `WITH` holds does not read its items.)
                        if !text.before(i, 1, &["AS"]) {
                            branch = i;
                        }
                        (begun, list) = (true, false);
                    } else if text.any(i, &["DELETE", "MERGE"]) && !begun && text.may_write(i, lo) {
                        (branch, begun, writes) = (i, true, true);
                    } else if text.any(i, &["TABLE"]) && !begun && (i == lo || text.before(i, 1, &["UNION", "INTERSECT", "EXCEPT", "ALL"])) {
                        if let Some((_, start, next, _)) = name_at(&text.toks, i + 1) {
                            self.mark(start..next);
                        }
                    } else if text.any(i, &["UPDATE"])
                        && !begun
                        && !text.before(i, 1, &["FOR", "KEY", "DO", "ON", "OF"])
                        && text.may_write(i, lo)
                        && text.updates(i, hi)
                    {
                        (branch, begun) = (i, true);
                        i = self.item(i + 1, hi, &mut own);
                        continue;
                    } else if text.any(i, &["INTO"])
                        && text.before(i, 1, &["INSERT", "MERGE"])
                        && text.may_write(i - 1, lo)
                        && matches!(text.toks.get(i + 1), Some(Tok::Word { .. }))
                    {
                        begun = true;
                        let inserts = text.before(i, 1, &["INSERT"]);
                        if inserts {
                            let mut into = Vec::new();
                            i = self.target(i + 1, hi, &mut into);
                            target = into.first().copied();
                            // Its columns, not a query in parentheses.
                            if text.punct(i, '(') && !opens_a_query(text.toks.get(i + 1)) && !text.punct(i + 1, '(') {
                                self.mark(i..text.past(i));
                                i = text.past(i);
                            }
                        } else {
                            i = self.item(i + 1, hi, &mut own);
                            end = Some(i);
                        }
                        continue;
                    } else if text.any(i, &["FROM"]) && begun && text.opens_list(i, lo) {
                        list = true;
                        i = self.item(i + 1, hi, &mut own);
                        end = Some(i);
                        continue;
                    } else if text.any(i, &["USING"]) {
                        // (Neither is the call of a function of that name.)
                        let follows = text.follows_item(i, end);
                        if writes && begun && (follows || !text.punct(i + 1, '(') || opens_a_query(text.toks.get(i + 2))) {
                            (list, writes) = (true, false);
                            i = self.item(i + 1, hi, &mut own);
                            end = Some(i);
                            continue;
                        }
                        if list && follows && text.punct(i + 1, '(') {
                            // A join's columns.
                            self.mark(i + 1..text.past(i + 1));
                            i = text.past(i + 1);
                            continue;
                        }
                    } else if text.any(i, &["JOIN"]) && list && text.joins(i, lo, end) {
                        i = self.item(i + 1, hi, &mut own);
                        end = Some(i);
                        continue;
                    } else if text.any(
                        i,
                        &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "WINDOW", "FETCH", "FOR", "RETURNING", "SET"],
                    ) && begins_clause(&text.toks, i)
                    {
                        list = false;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        for &n in &own {
            self.items[n].visible = branch..hi;
        }
        // What an INSERT writes is read by its last clauses alone, and those
        // do not read what its query does.
        if let Some(target) = target {
            let first = self.items[target].span.end;
            let mut at = first;
            while at < hi && !text.any(at, &["CONFLICT", "RETURNING"]) {
                at = text.past(at);
            }
            let at = at.min(hi);
            for &n in all.iter().chain(&own) {
                let end = self.items[n].visible.end.min(at);
                self.items[n].visible.end = end.max(self.items[n].visible.start);
            }
            self.items[target].visible = at..hi;
            let it = &self.items[target];
            let excluded = Item {
                label: "excluded".to_string(),
                outputs: Outputs::default(),
                opaque: false,
                span: it.span.clone(),
                alias: None,
                function: None,
                visible: at..hi,
                lateral: false,
            };
            self.items.push(excluded);
        }
    }

    /// Reads the item of a relation list at `i`, into `own`, and answers
    /// where it ends, past its alias.
    fn item(&mut self, mut i: usize, hi: usize, own: &mut Vec<usize>) -> usize {
        crate::core::stack_limit::must();
        let text = self.text;
        let mut lateral = false;
        while text.any(i, &["ONLY", "LATERAL"]) && matches!(text.toks.get(i + 1), Some(Tok::Word { .. } | Tok::Punct('('))) {
            lateral |= text.any(i, &["LATERAL"]);
            i += 1;
        }
        if i >= hi {
            return hi;
        }
        if text.punct(i, '(') {
            let close = text.close[i].min(hi);
            let mut inner = i + 1;
            while text.punct(inner, '(') {
                inner += 1;
            }
            let alias = alias_at(&text.toks, close + 1).filter(|&at| at < hi);
            if opens_a_query(text.toks.get(inner)) && (inner == i + 1 || alias.is_some()) {
                self.query(i + 1, close);
                let outputs = text.outputs(i + 1, close, &|at, label| self.star(at, label));
                let n = self.items.len();
                let past = self.add(String::new(), outputs, false, i..close + 1, alias, None, hi, own);
                self.items[n].lateral = lateral;
                return past;
            }
            // A join in parentheses: its items are this list's.
            let mut at = self.item(i + 1, close, own);
            let mut end = Some(at);
            while at < close {
                if text.punct(at, ',') || (text.any(at, &["JOIN"]) && text.joins(at, i + 1, end)) {
                    at = self.item(at + 1, close, own).max(at + 1);
                    end = Some(at);
                } else if text.any(at, &["USING"]) && text.punct(at + 1, '(') && text.follows_item(at, end) {
                    self.mark(at + 1..text.past(at + 1));
                    at = text.past(at + 1);
                } else {
                    if text.punct(at, '(') {
                        self.query(at + 1, text.close[at].min(close));
                    }
                    at = text.past(at);
                }
            }
            return close + 1;
        }
        let Some((name, start, next, _)) = name_at(&text.toks, i).filter(|(_, _, next, _)| *next <= hi) else {
            // Written as no name is: what it is cannot be told.
            return self.add(String::new(), Outputs::unknown(), true, i..i + 1, None, None, hi, own);
        };
        self.mark(start..next);
        let name_lower = name.to_lowercase();
        if text.punct(next, '(') {
            let close = text.close[next].min(hi);
            self.query(next + 1, close);
            let mut after = close + 1;
            if text.any(after, &["WITH"]) && text.any(after + 1, &["ORDINALITY"]) {
                self.mark(after..after + 2);
                after += 2;
            }
            let alias = alias_at(&text.toks, after).filter(|&at| at < hi);
            let known = ONE_COLUMN.contains(&name_lower.as_str()) || NAMED_COLUMNS.contains(&name_lower.as_str());
            // The name it goes by has no mark of whose function it is.
            let label = super::functions::unmarked(&name_lower).0.to_string();
            // The one column goes by the item's name.
            let called = alias.and_then(|at| text.word(at)).unwrap_or_else(|| label.clone());
            let mut outputs = match name_lower.as_str() {
                f if ONE_COLUMN.contains(&f) => Outputs::of(vec![called]),
                "json_each" | "jsonb_each" | "json_each_text" | "jsonb_each_text" => Outputs::of(vec!["key".to_string(), "value".to_string()]),
                f if NAMED_COLUMNS.contains(&f) => Outputs::of(vec!["value".to_string()]),
                _ => Outputs { maybe: vec![called], ..Outputs::unknown() },
            };
            if after > close + 1 {
                outputs.names.push("ordinality".to_string());
            }
            return self.add(label, outputs, !known, start..after, alias, Some(name_lower), hi, own);
        }
        let alias = alias_at(&text.toks, next).filter(|&at| at < hi);
        let (outputs, opaque) = self.relation(&name, start, next);
        self.add(name, outputs, opaque, start..next, alias, None, hi, own)
    }

    /// Reads the table an `INSERT` writes, at `i`, as [`Reader::item`] does:
    /// a parenthesis after it or its alias holds its columns or a query.
    fn target(&mut self, i: usize, hi: usize, own: &mut Vec<usize>) -> usize {
        let text = self.text;
        let Some((name, start, next, _)) = name_at(&text.toks, i).filter(|(_, _, next, _)| *next <= hi) else { return i };
        self.mark(start..next);
        let alias = alias_at(&text.toks, next).filter(|&at| at < hi);
        let (outputs, opaque) = self.relation(&name, start, next);
        let mut label = name;
        if let Some(at) = alias {
            self.mark(at..at + 1);
            label = text.word(at).unwrap_or(label);
        }
        own.push(self.items.len());
        self.items.push(Item { label, outputs, opaque, span: start..next, alias, function: None, visible: 0..0, lateral: false });
        alias.map_or(next, |at| at + 1)
    }

    /// The columns of the relation named `name` by the tokens from `start` to
    /// `next`, and whether it may have others that nothing tells of.
    fn relation(&self, name: &str, start: usize, next: usize) -> (Outputs, bool) {
        let text = self.text;
        // (Such a text is refused: `Scope::bind`.)
        if text.is_overfull() {
            return (Outputs::unknown(), true);
        }
        let (outputs, opaque) = self.columns_of(name, start, next);
        match text.may_name(outputs.len()) {
            true => (outputs, opaque),
            false => (Outputs::unknown(), true),
        }
    }

    /// [`Reader::relation`], however many they are.
    fn columns_of(&self, name: &str, start: usize, next: usize) -> (Outputs, bool) {
        let text = self.text;
        let cte = (next == start + 1)
            .then(|| match &text.toks[start] {
                Tok::Word { text: word, quoted } => cte_at(&text.ctes, &column_key(word, *quoted), start),
                _ => None,
            })
            .flatten();
        // (Whatever view a role has made by its name.)
        let written = || text.spans.get(start).zip(text.spans.get(next.saturating_sub(1))).and_then(|(from, to)| text.sql.get(from.start..to.end));
        match cte {
            Some(n) => (self.of_item(&text.ctes[n]), false),
            None if written().is_some_and(catalog_views::is_the_catalogues) => match catalog_views::columns_of(&name.to_ascii_lowercase()) {
                Some(columns) => (Outputs::of(columns.iter().map(|(name, _)| name.to_lowercase()).collect()), false),
                None => (Outputs::unknown(), true),
            },
            None => match (self.columns)(name) {
                Some(names) => (Outputs::of(names.iter().map(|n| n.to_lowercase()).collect()), false),
                None => (Outputs::unknown(), true),
            },
        }
    }

    /// The columns of a `WITH` item.
    fn of_item(&self, item: &CteItem) -> Outputs {
        let text = self.text;
        let (opens, list) = text.opens_item(item);
        let mut outputs = match opens {
            Some(at) => text.outputs(at + 1, text.close[at], &|at, label| self.star(at, label)),
            None => Outputs::unknown(),
        };
        outputs.listed(list.map(|at| text.listed(at)).unwrap_or_default());
        outputs
    }

    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        label: String,
        mut outputs: Outputs,
        opaque: bool,
        span: Range<usize>,
        alias: Option<usize>,
        function: Option<String>,
        hi: usize,
        own: &mut Vec<usize>,
    ) -> usize {
        let text = self.text;
        let mut label = label;
        let mut past = span.end;
        if let Some(at) = alias {
            label = match &text.toks[at] {
                Tok::Word { text, quoted } => column_key(text, *quoted),
                _ => label,
            };
            past = at + 1;
            if text.punct(past, '(') {
                // Its columns' names, and their types.
                let end = text.past(past);
                outputs.listed(text.listed(past));
                if function.is_some() {
                    // (`opaque` stays: a function may have more than it lists.)
                    outputs.more = false;
                }
                past = end;
            }
            self.mark(at..past);
        }
        let span = span.start..span.end.min(text.toks.len());
        own.push(self.items.len());
        let lateral = function.is_some();
        self.items.push(Item { label, outputs, opaque, span, alias, function, visible: 0..0, lateral });
        past.min(hi).max(1)
    }
}

impl<'a> Scope<'a> {
    /// `sql` read so, `columns` being those of the table or view of a name,
    /// where they are known.
    pub(crate) fn read(sql: &'a str, columns: &dyn Fn(&str) -> Option<Vec<String>>) -> Scope<'a> {
        let text = Text::new(sql);
        let mut reader = Reader { text: &text, columns, items: Vec::new(), names: vec![false; text.toks.len()] };
        reader.query(0, text.toks.len());
        let (items, mut names) = (reader.items, reader.names);
        for item in &text.ctes {
            names[item.name_at] = true;
            if text.punct(item.name_at + 1, '(') {
                let end = text.past(item.name_at + 1).min(names.len());
                names[item.name_at + 1..end].fill(true);
            }
        }
        let mut has: HashMap<String, (Vec<usize>, Vec<usize>)> = HashMap::new();
        for (n, item) in items.iter().enumerate() {
            for (names, may) in [(&item.outputs.names, false), (&item.outputs.maybe, true)] {
                for name in names.iter().filter(|name| !name.is_empty()) {
                    let (surely, maybe) = has.entry(name.clone()).or_default();
                    let of = if may { maybe } else { surely };
                    if of.last() != Some(&n) {
                        of.push(n);
                    }
                }
            }
        }
        Scope { text, items, names, has }
    }

    /// Whether any query of it reads a relation.
    pub(crate) fn reads(&self) -> bool {
        !self.items.is_empty()
    }

    /// The items whose columns can be named at the token `i`, those of the
    /// innermost query first, by query.
    fn around(&self, i: usize) -> Vec<Vec<usize>> {
        // The item `i` is written in reads only those before it, and none
        // of its list when it is a query without `LATERAL`.
        let inside: Vec<&Item> = self.items.iter().filter(|item| item.span.contains(&i)).collect();
        let mut seen: Vec<usize> = (0..self.items.len())
            .filter(|&n| {
                let item = &self.items[n];
                item.visible.contains(&i)
                    && !inside
                        .iter()
                        .any(|around| around.visible == item.visible && (!around.lateral || item.span.start >= around.span.start))
            })
            .collect();
        seen.sort_by_key(|&n| std::cmp::Reverse(self.items[n].visible.start));
        let mut out: Vec<Vec<usize>> = Vec::new();
        for n in seen {
            match out.last_mut().filter(|group| self.items[group[0]].visible == self.items[n].visible) {
                Some(group) => group.push(n),
                None => out.push(vec![n]),
            }
        }
        out
    }

    /// The relation the column `word` is of where it is written.
    fn column(&self, word: &str, i: usize) -> Read {
        let (surely, maybe) = self.has.get(word).map_or((&[][..], &[][..]), |(surely, maybe)| (surely.as_slice(), maybe.as_slice()));
        for group in self.around(i) {
            let has: Vec<usize> = group.iter().copied().filter(|n| surely.binary_search(n).is_ok()).collect();
            match has.as_slice() {
                [n] => return Read::Of(*n, true),
                [] => {}
                has => return self.joined_by(word, has).map_or(Read::Several, |n| Read::Of(n, true)),
            }
            if SYSTEM.contains(&word)
                && let [n] = group.as_slice()
            {
                return Read::Of(*n, false);
            }
            let named: Vec<usize> = group.iter().copied().filter(|n| maybe.binary_search(n).is_ok()).collect();
            let may = match named.is_empty() {
                true => group.iter().copied().filter(|&n| self.items[n].outputs.more).collect(),
                false => named,
            };
            match may.as_slice() {
                [n] => return Read::Of(*n, false),
                [] => {}
                _ => return Read::Unknown,
            }
        }
        Read::None
    }

    /// Whether a relation that can be named at the token `i` is known to have
    /// the column `word`.
    fn surely_has(&self, word: &str, i: usize) -> bool {
        self.has.get(word).is_some_and(|(surely, _)| self.around(i).iter().flatten().any(|n| surely.binary_search(n).is_ok()))
    }

    /// Of the items `has`, in the order they are written, the one whose
    /// column `word` is the one column a join by it (`USING (word)`, `NATURAL
    /// JOIN`) makes of theirs. `None` when they are not so joined, or in full,
    /// where it is no one's.
    fn joined_by(&self, word: &str, has: &[usize]) -> Option<usize> {
        let t = &self.text;
        let mut of = *has.first()?;
        for &n in &has[1..] {
            let item = &self.items[n];
            let mut at = item.alias.map_or(item.span.end, |at| at + 1);
            if item.alias.is_some() && t.punct(at, '(') {
                at = t.past(at);
            }
            let using = t.any(at, &["USING"]) && t.punct(at + 1, '(') && t.listed(at + 1).iter().any(|c| c == word);
            // `NATURAL [LEFT [OUTER]] JOIN`.
            let start = item.span.start;
            let natural = t.before(start, 1, &["JOIN"])
                && (2..=4).find(|&back| !t.before(start, back, &["INNER", "LEFT", "RIGHT", "FULL", "OUTER"])).is_some_and(|back| t.before(start, back, &["NATURAL"]));
            if !using && !natural {
                return None;
            }
            let side = |word: &str| t.before(start, 2, &[word]) || (t.before(start, 2, &["OUTER"]) && t.before(start, 3, &[word]));
            if side("FULL") {
                return None;
            }
            if side("RIGHT") {
                of = n;
            }
        }
        Some(of)
    }

    /// The relation that goes by `label` where that is written.
    fn labelled(&self, label: &str, i: usize) -> Option<usize> {
        self.around(i).into_iter().flatten().find(|&n| self.items[n].label.eq_ignore_ascii_case(label))
    }

    /// Whether something in it would answer for the column `word`.
    fn answers(&self, word: &str) -> bool {
        self.knows(word) || self.items.iter().any(|item| item.opaque)
    }

    /// Whether it is known to have a column or a relation called `word`.
    fn knows(&self, word: &str) -> bool {
        SYSTEM.contains(&word)
            || self.has.contains_key(word)
            || self.items.iter().any(|item| item.label.eq_ignore_ascii_case(word))
    }

    /// Whether a relation in it goes by `label`, or is named so.
    fn goes_by(&self, label: &str) -> bool {
        self.items.iter().any(|item| item.label.eq_ignore_ascii_case(label))
            || (0..self.names.len()).any(|i| self.names[i] && self.text.word(i).is_some_and(|w| w.eq_ignore_ascii_case(label)))
    }

    /// Whether the word at `i` is of the `FOR [NO KEY] UPDATE` or `FOR [KEY]
    /// SHARE` of a query, and not the length in `substring(a FROM 1 FOR key)`.
    fn locks(&self, i: usize, first: usize) -> bool {
        let t = &self.text;
        let mut at = i;
        while at > first && !t.any(at, &["FOR"]) && t.any(at, &["NO", "KEY", "UPDATE", "SHARE"]) {
            at -= 1;
        }
        let within = t.within[i];
        at < i && t.any(at, &["FOR"]) && begins_clause(&t.toks, at) && (within..at).any(|s| t.within[s] == within && t.any(s, &["SELECT"]))
    }

    /// Whether the name at `i`, in an argument that begins at `first`, is the
    /// type after `::` or in a CAST, a label or a collation.
    fn names_a_type(&self, i: usize, first: usize) -> bool {
        let t = &self.text;
        i > first && (t.before(i, 1, &["AS", "COLLATE"]) || (i > first + 1 && t.punct(i - 1, ':') && t.punct(i - 2, ':')))
    }

    /// Whether the word at `i`, in an argument that begins at `first`, is one
    /// of the language there, or names no value: told by what is beside it.
    fn no_column(&self, i: usize, first: usize) -> bool {
        let t = &self.text;
        let due = self.text.value_due(i, first);
        if self.names_a_type(i, first) {
            return true;
        }
        let Tok::Word { quoted: false, .. } = &t.toks[i] else { return false };
        // `date '2024-01-01'`, `double precision '1'`.
        if t.string(i + 1) {
            return true;
        }
        if t.any(i, &["TRUE", "FALSE", "NULL", "DEFAULT"]) {
            return true;
        }
        // `make_interval(days => 5)`: a parameter, by its name.
        if matches!(t.toks.get(i.wrapping_sub(1)), Some(Tok::Punct('(' | ',')))
            && t.punct(i + 1, '=')
            && t.punct(i + 2, '>')
            && t.spans[i + 1].end == t.spans[i + 2].start
            && t.before(t.within[i], 2, &["MAKE_INTERVAL"])
        {
            return true;
        }
        // `LIMIT ALL`.
        if t.any(i, &["ALL"]) && i > first && t.any(i - 1, &["LIMIT"]) {
            return true;
        }
        let ends = i + 1 >= t.toks.len() || matches!(t.toks[i + 1], Tok::Punct(',' | ')' | ']' | '|' | '=' | '<' | '>' | '/' | '%' | ':'));
        if t.any(i, RESERVED) {
            if !due {
                return true;
            }
            // `NOT LIKE`, `IS NOT DISTINCT FROM`, `OVER (ORDER BY …)`.
            let after_not = t.before(i, 1, &["NOT"]) && t.any(i, &["LIKE", "ILIKE", "BETWEEN", "SIMILAR", "IN", "DISTINCT"]);
            let clause = (t.any(i, &["ORDER", "GROUP"]) && t.any(i + 1, &["BY"]))
                || (t.any(i, &["FROM"]) && t.before(i, 1, &["DISTINCT"]))
                || (t.any(i, &["WHEN"]) && i > first && t.any(i - 1, &["CASE"]) && !t.any(i + 1, &["WHEN"]));
            return clause || (!ends && (after_not || t.any(i, PREFIX)));
        }
        let next = |words: &[&str]| t.any(i + 1, words);
        let prev = |words: &[&str]| i > first && t.any(i - 1, words);
        // (Where a value is due such a word is one of the language only when
        // what is after it makes it so: `double precision` is a column and
        // its label, too.)
        let framed = i > first && t.any(i - 1, &["ROWS", "RANGE", "GROUPS", "BETWEEN", "AND", "EXCLUDE"]);
        self.locks(i, first)
            || (t.any(i, &["DOUBLE"]) && next(&["PRECISION"]) && t.string(i + 2))
            || (t.any(i, &["PRECISION"]) && prev(&["DOUBLE"]))
            || (t.any(i, &["CHARACTER", "CHAR", "BIT"]) && next(&["VARYING"]) && (t.string(i + 2) || t.punct(i + 2, '(')))
            || (t.any(i, &["VARYING"]) && prev(&["CHARACTER", "CHAR", "BIT"]))
            || (t.any(i, &["TIMESTAMP", "TIME"]) && next(&["WITH", "WITHOUT"]) && t.any(i + 2, &["TIME"]))
            || (t.any(i, &["WITHOUT"]) && next(&["TIME"]))
            || (t.any(i, &["AT"]) && !due && next(&["TIME", "LOCAL"]))
            || (t.any(i, &["TIME"]) && prev(&["AT", "WITH", "WITHOUT"]) && next(&["ZONE"]))
            || (t.any(i, &["ZONE"]) && prev(&["TIME"]))
            || (t.any(i, &["LOCAL"]) && prev(&["AT"]))
            || (t.any(i, UNITS) && ((i > first && t.string(i - 1)) || (prev(&["TO"]) && i > first + 1 && t.any(i - 2, UNITS))))
            || (next(&["FROM"]) && i > first + 1 && t.punct(i - 1, '(') && t.any(i - 2, &["EXTRACT"]))
            || (t.any(i, &["ESCAPE", "DIV", "MOD", "XOR", "REGEXP", "RLIKE", "UESCAPE"]) && !due)
            || (t.any(i, &["NULLS"]) && !due && next(&["FIRST", "LAST"]))
            || (t.any(i, &["FIRST", "LAST"]) && prev(&["NULLS"]))
            || (t.any(i, &["FIRST", "NEXT"]) && prev(&["FETCH"]))
            || (t.any(i, &["ROW", "ROWS"]) && !due && self.clause_of(i).is_some_and(|at| at > first && t.any(at, &["OFFSET", "FETCH"])))
            || (t.any(i, &["TIES"]) && prev(&["WITH", "EXCLUDE"]))
            || (t.any(i, &["PARTITION"]) && next(&["BY"]) && (!due || (i > first && t.punct(i - 1, '('))))
            || (t.any(i, &["BY"]) && prev(&["PARTITION", "ORDER", "GROUP"]))
            || (t.any(i, &["ROWS", "RANGE", "GROUPS"]) && !due && (next(&["BETWEEN", "UNBOUNDED", "CURRENT"]) || t.toks.get(i + 1) == Some(&Tok::Other)))
            || (t.any(i, &["UNBOUNDED"]) && framed && next(&["PRECEDING", "FOLLOWING"]))
            || (t.any(i, &["PRECEDING", "FOLLOWING"]) && !due)
            || (t.any(i, &["CURRENT"]) && framed && next(&["ROW"]))
            || (t.any(i, &["ROW"]) && prev(&["CURRENT"]))
            || (t.any(i, &["EXCLUDE"]) && !due && next(&["NO", "CURRENT", "GROUP", "TIES"]))
            || (t.any(i, &["NO"]) && prev(&["EXCLUDE"]))
            || (t.any(i, &["OTHERS"]) && prev(&["NO"]))
            || (t.any(i, &["WITHIN"]) && next(&["GROUP"]))
            || (t.any(i, &["RECURSIVE", "ORDINALITY"]) && prev(&["WITH"]))
            || (t.any(i, &["UNKNOWN", "JSON", "DOCUMENT", "NORMALIZED"]) && (prev(&["IS"]) || (prev(&["NOT"]) && i > first + 1 && t.any(i - 2, &["IS"]))))
            || (t.any(i, &["VALUE", "SCALAR", "OBJECT"]) && prev(&["JSON"]))
            // `JSON_VALUE(a, '$.b' RETURNING int NULL ON EMPTY)`.
            || (t.within[i] > first + 1
                && t.word(t.within[i] - 2).is_some_and(|called| called.starts_with("json_"))
                && (prev(&["RETURNING"])
                    || (t.any(i, &["EMPTY", "ERROR"]) && prev(&["ON"]))
                    || (t.any(i, &["ERROR"]) && !due && next(&["ON"]) && !prev(&["DEFAULT"]))))
            // `FOR UPDATE OF m`, `OVER w`, `WINDOW w AS (…)`: a name.
            || (prev(&["OF"]) && i > first + 1 && self.locks(i - 2, first))
            || (prev(&["OVER"]) && i > first + 1 && t.punct(i - 2, ')'))
            || (prev(&["WINDOW"]) && next(&["AS"]))
            || (t.any(i, &["SKIP", "NOWAIT"]) && !due)
            || (t.any(i, &["LOCKED"]) && prev(&["SKIP"]))
    }

    /// The word that begins the clause the token `i` stands in, of the query
    /// it is written in.
    fn clause_of(&self, i: usize) -> Option<usize> {
        let t = &self.text;
        let within = t.within[i];
        (within..i).rev().find(|&at| {
            t.within[at] == within
                && !t.after_dot(at)
                && t.any(
                    at,
                    &[
                        "SELECT", "RETURNING", "FROM", "ON", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "WINDOW", "FETCH",
                        "VALUES", "SET",
                    ],
                )
                && !(t.any(at, &["FROM", "ON"]) && t.before(at, 1, &["DISTINCT"]))
        })
    }

    /// Whether the word at `i` ends an item of a select list.
    fn ends_select_item(&self, i: usize) -> bool {
        let t = &self.text;
        (i + 1 >= t.toks.len() || matches!(t.toks[i + 1], Tok::Punct(',' | ')')) || t.any(i + 1, &["FROM", "UNION", "INTERSECT", "EXCEPT"]))
            && self.clause_of(i).is_some_and(|at| t.any(at, &["SELECT", "RETURNING"]))
    }

    /// Whether the word at `i` is a label of the query it is written in, one
    /// among the arguments that begin at `first`: where it is given
    /// (`SELECT a b`), or where the rows are put in order by it. `column`
    /// when a relation there has a column of that name.
    fn is_label(&self, i: usize, first: usize, column: bool) -> bool {
        let t = &self.text;
        let within = t.within[i];
        let selects = |at: usize| t.within[at] == within && t.any(at, &["SELECT"]);
        if within <= first || !(within..i).any(selects) {
            return false;
        }
        if !self.text.value_due(i, first) {
            return self.ends_select_item(i);
        }
        // `ORDER BY a`, `GROUP BY b, a`: the whole of an item.
        let ends = i + 1 >= t.toks.len()
            || matches!(t.toks[i + 1], Tok::Punct(',' | ')'))
            || t.any(i + 1, &["ASC", "DESC", "NULLS", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT"]);
        if !ends || !(t.before(i, 1, &["BY"]) || t.punct(i - 1, ',')) {
            return false;
        }
        let (Some(word), Some(clause)) = (t.word(i), self.clause_of(i)) else { return false };
        let orders = t.any(clause, &["ORDER"]);
        // (A group is of the column, where there is one.)
        if !orders && (column || !t.any(clause, &["GROUP"])) {
            return false;
        }
        let united = |at: usize| t.within[at] == within && t.any(at, &["UNION", "INTERSECT", "EXCEPT"]) && begins_clause(&t.toks, at);
        if orders && column && (within..i).any(united) {
            return true;
        }
        (within..i).any(|at| {
            t.within[at] == within
                && t.word(at).is_some_and(|w| w == word)
                && (t.before(at, 1, &["AS"]) || (self.ends_select_item(at) && (!self.text.value_due(at, first) || self.whole_item(at))))
        })
    }

    /// Whether the word at `i`, which ends an item of a select list, is a
    /// column that is the whole of it.
    fn whole_item(&self, mut i: usize) -> bool {
        let t = &self.text;
        while i >= 2 && t.after_dot(i) && matches!(t.toks[i - 2], Tok::Word { .. }) {
            i -= 2;
        }
        i > 0 && (t.punct(i - 1, ',') || t.any(i - 1, &["SELECT", "DISTINCT", "ALL"]))
    }

    /// The arguments of the call of `function` written at the bytes `call`
    /// of this text, `args` with where each begins, for `body` to take: each
    /// column that `body` could answer for written with the name of the
    /// relation it is of. `None` when `body` could answer for none.
    /// As [`Put::Brought`] they are put in as they are kept, and not as written
    /// here: a column that a relation only may have, which would be the body's
    /// where it has not, is refused. As [`Put::Body`] the text is the body of
    /// `function` and `body` the statement around it: a column that is one of
    /// the text's own stays as it is, and one that is none of them is refused
    /// where the statement could answer for it.
    pub(crate) fn bind(
        &self,
        function: &str,
        call: &Range<usize>,
        args: &[(usize, &str)],
        body: &Scope<'_>,
        put: Put,
    ) -> Result<Option<Bound>, Refusal> {
        let t = &self.text;
        if t.is_overfull() || body.text.is_overfull() {
            return Err((
                "54000",
                format!("function {function}: the relations of the statement have more than {MOST_NAMES} columns together, each counted where it is read"),
            ));
        }
        let mut taken: Vec<String> = Vec::new();
        let mut bound = Bound::default();
        let mut needed = false;
        let list = self
            .items
            .iter()
            .find(|item| t.spans.get(item.span.start).is_some_and(|s| s.start == call.start))
            .map(|item| item.visible.clone());
        let mut take = |n: usize| {
            let item = &self.items[n];
            bound.lateral |= list.as_ref() == Some(&item.visible);
            if !taken.contains(&item.label) {
                taken.push(item.label.clone());
            }
        };
        let unclear = |word: &str| -> Result<Option<Bound>, Refusal> {
            if put == Put::Body {
                return Err((
                    "0A000",
                    format!(
                        "function {function}: it cannot be told whose \"{word}\" is in its body, and the statement that calls it may \
                         have one; name the relation of the column there (t.col)"
                    ),
                ));
            }
            Err((
                "0A000",
                format!(
                    "function {function}: it cannot be told whose \"{word}\" an argument names, and the function's body reads \
                     relations of its own; compute the argument in a subquery, or name the relation of its columns (t.col)"
                ),
            ))
        };
        for &(from, arg) in args {
            let first = t.spans.partition_point(|s| s.start < from);
            let end = t.spans.partition_point(|s| s.start < from + arg.len());
            let mut out = String::with_capacity(arg.len() + 16);
            let mut copied = from;
            let mut i = first;
            while i < end {
                let Tok::Word { quoted, .. } = &t.toks[i] else {
                    i += 1;
                    continue;
                };
                if self.names[i] || t.after_dot(i) && i > first {
                    // (A relation called as an item of the body's own WITH
                    // would be that item there. One that a body reads is
                    // told from the statement's by `with_items_renamed`.)
                    if self.names[i]
                        && put != Put::Body
                        && let Some(word) = t.word(i)
                        && body.text.ctes.iter().any(|item| item.name.eq_ignore_ascii_case(&word))
                    {
                        return unclear(&word);
                    }
                    i += 1;
                    continue;
                }
                // `label.column`, `public.label.column`, `label.*`, or the
                // name of a function.
                let mut last = i;
                while t.punct(last + 1, '.') && matches!(t.toks.get(last + 2), Some(Tok::Word { .. })) {
                    last += 2;
                }
                let star = t.punct(last + 1, '.');
                let past = last + 1;
                let written = std::mem::replace(&mut i, past);
                if t.punct(past, '(') {
                    // (A word of the language, or a call's name.)
                    continue;
                }
                if past > written + 1 || star {
                    let of = if star { last } else { last - 2 };
                    let label = t.word(of).unwrap_or_default();
                    match self.labelled(&label, written) {
                        Some(n) => {
                            needed |= body.goes_by(&label);
                            take(n);
                        }
                        None if t.before(written, 2, &["OPERATOR"]) => {}
                        // `RETURNING old.a`.
                        None if t.any(of, &["OLD", "NEW"]) && !body.goes_by(&label) => {}
                        // (Of any other name too: one that is taken off later
                        // would leave the column alone, and the body's.)
                        None if body.goes_by(&label)
                            || (!star
                                && !self.names_a_type(written, first)
                                && !t.string(last + 1)
                                && t.word(last).is_some_and(|word| body.answers(&word))) =>
                        {
                            return Err(("42P01", format!("missing FROM-clause entry for table \"{label}\"")));
                        }
                        None => {}
                    }
                    continue;
                }
                let word = t.word(written).unwrap_or_default();
                if !body.answers(&word) || self.no_column(written, first) {
                    continue;
                }
                // The body's own, wherever in it: never the statement's.
                if put == Put::Body && self.surely_has(&word, written) {
                    continue;
                }
                // The session's own, unless the body would read a column.
                let session = !*quoted && t.any(written, VALUES);
                if session && !body.knows(&word) {
                    continue;
                }
                let read = if session { Read::None } else { self.column(&word, written) };
                // A guess, of a word that no value is due at or that is one of
                // the language: `SELECT * FROM`, `RETURNING jsonb`.
                if !*quoted
                    && !matches!(read, Read::Of(_, true) | Read::Several)
                    && !body.knows(&word)
                    && (t.any(written, RESERVED) || !t.value_due(written, first))
                {
                    continue;
                }
                if !session && self.is_label(written, first, matches!(read, Read::Of(_, true))) {
                    continue;
                }
                match read {
                    Read::Of(_, false) if put == Put::Brought => {
                        return Err((
                            "0A000",
                            format!(
                                "function {function}: it cannot be told whose \"{word}\" is in a function or a view that an argument \
                                 reads, and the function's body reads relations of its own; name the relation of the column there (t.col)"
                            ),
                        ));
                    }
                    // (Written so, a name read wrongly here is an error where
                    // it is run, and never a column of the body.)
                    Read::Of(n, _) if !self.items[n].label.is_empty() => {
                        needed = true;
                        take(n);
                        let at = t.spans[written].start;
                        out.push_str(&t.sql[copied..at]);
                        out.push_str(&quote_ident(&self.items[n].label));
                        out.push('.');
                        copied = at;
                    }
                    Read::Of(..) | Read::Several | Read::Unknown => return unclear(&word),
                    // The column a CHECK or an index is of: it is there, and
                    // no query around the call names its table.
                    Read::None if put != Put::Body && self.around(written).is_empty() && is_declaration(t.sql) && !declared_queries(t.sql).1 => {
                        return Err((
                            "0A000",
                            format!(
                                "function {function} reads a table with its owner's rights: a call of it with a column is not \
                                 supported in a constraint or an index; use a trigger, or a foreign key"
                            ),
                        ));
                    }
                    Read::None => return Err(("42703", format!("column \"{word}\" does not exist"))),
                }
            }
            out.push_str(&t.sql[copied..from + arg.len()]);
            bound.args.push(out);
        }
        if !needed {
            return Ok(None);
        }
        bound.taken = taken.into_iter().map(|label| Taken { column: body.has_column(&label), label }).collect();
        Ok(Some(bound))
    }

    /// Whether a relation in it may have a column called `name`.
    fn has_column(&self, name: &str) -> bool {
        self.items.iter().any(|item| {
            item.opaque
                || (item.function.is_none()
                    && item.outputs.names.iter().chain(&item.outputs.maybe).any(|c| c.eq_ignore_ascii_case(name)))
        })
    }
}

/// `body` with another name for each of its relations that goes by one of
/// `taken`: what the arguments put into it mean by that name is the caller's.
/// `args` are those, and `parameters` the words they are put in for. No one
/// can tell the names it gives: a function that an argument calls is put into
/// the body later, and would read its relation by one.
pub(crate) fn relabelled(body: &str, taken: &[Taken], args: &[String], parameters: &[String]) -> String {
    if taken.is_empty() {
        return body.to_string();
    }
    let scope = Scope::read(body, &|_| None);
    let t = &scope.text;
    let mut edits: HashMap<(usize, usize), String> = HashMap::new();
    for Taken { label, column } in taken {
        if !scope.items.iter().any(|item| item.label.eq_ignore_ascii_case(label)) {
            continue;
        }
        // (A plain word: the reader of outer names looks for one.)
        let name = loop {
            let name = format!("__b{:016x}", std::collections::hash_map::RandomState::new().build_hasher().finish());
            if !body.contains(&name) && !args.iter().any(|a| a.contains(&name)) {
                break name;
            }
        };
        for item in scope.items.iter().filter(|item| item.label.eq_ignore_ascii_case(label)) {
            let one = item.function.as_deref().is_some_and(|f| ONE_COLUMN.contains(&f));
            let listed = item.alias.is_some_and(|at| t.punct(at + 1, '('));
            // Its one column went by the same name.
            let columns = if one && !listed { format!("({})", quote_ident(&item.label)) } else { String::new() };
            match item.alias {
                Some(at) => edits.insert((t.spans[at].start, t.spans[at].end), format!("{name}{columns}")),
                None => {
                    let end = t.spans[item.span.end - 1].end;
                    edits.insert((end, end), format!(" AS {name}{columns}"))
                }
            };
        }
        for i in 0..t.toks.len() {
            if scope.names[i] || !t.word(i).is_some_and(|w| w.eq_ignore_ascii_case(label)) {
                continue;
            }
            let (from, to) = (t.spans[i].start, t.spans[i].end);
            if t.after_dot(i) {
                // `public.t.a`.
                if t.punct(i + 1, '.') && i >= 2 && t.any(i - 2, &["PUBLIC"]) && !t.after_dot(i - 2) {
                    edits.insert((t.spans[i - 2].start, to), name.clone());
                }
            } else if t.punct(i + 1, '.') {
                if !t.punct(i + 3, '(') {
                    edits.insert((from, to), name.clone());
                }
            } else if t.before(i, 1, &["OF"]) {
                edits.insert((from, to), name.clone());
            } else if !column
                && !t.punct(i + 1, '(')
                && !t.before(i, 1, &["AS"])
                && !(i > 0 && t.punct(i - 1, ':'))
                && !parameters.iter().any(|p| p.eq_ignore_ascii_case(label))
                && !scope.items.iter().any(|item| item.function.is_some() && item.label.eq_ignore_ascii_case(label))
                && scope.text.value_due(i, 0)
            {
                // The whole row.
                edits.insert((from, to), name.clone());
            }
        }
    }
    let mut edits: Vec<((usize, usize), String)> = edits.into_iter().collect();
    edits.sort_by_key(|(span, _)| std::cmp::Reverse(*span));
    let mut out = body.to_string();
    for ((from, to), with) in edits {
        out.replace_range(from..to, &with);
    }
    out
}

/// The names of the relations `text` reads that a view may have: of no other
/// is one written `pg_tables`, the catalogue's (`views::expand`).
pub(crate) fn views_of(text: &str) -> HashSet<String> {
    let read = super::lock_set::relation_references(text).into_iter();
    read.filter(|r| !catalog_views::is_the_catalogues(&text[r.span.clone()])).map(|r| r.name).collect()
}

/// The names of the relations `text` reads and those they go by in it,
/// lowercased: what an item of a `WITH` around it may be read in the place of.
pub(crate) fn relation_names(text: &str) -> HashSet<String> {
    let read = super::lock_set::relation_references(text).into_iter().map(|r| r.name.to_lowercase());
    let labels = Scope::read(text, &|_| None).items.into_iter().map(|item| item.label.to_lowercase());
    read.chain(labels).filter(|name| !name.is_empty()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known(name: &str) -> Option<Vec<String>> {
        let columns = |names: &[&str]| Some(names.iter().map(|n| n.to_string()).collect());
        match name {
            "sal" => columns(&["id", "name", "secret", "order", "user"]),
            "mine" => columns(&["id", "v"]),
            "other" => columns(&["id", "w"]),
            "seen" => columns(&["id", "shown"]),
            "cfg" => columns(&["key", "value", "n"]),
            "words" => columns(&["id", "name", "key", "share", "update", "no", "double", "nulls", "current", "unbounded"]),
            _ => None,
        }
    }

    /// A word of the language is a column's name too, where a value is due.
    #[test]
    fn a_column_called_as_a_word_of_the_language_is_a_column() {
        let body = "SELECT name FROM words WHERE id = NULL";
        for arg in [
            "substring('abc' FROM 1 FOR key)",
            "substring('abc' FROM 1 FOR share)",
            "substring('abc' FROM 1 FOR update)",
            "substring('abc' FROM 1 FOR no)",
            "(SELECT substring(v FROM 1 FOR key) FROM mine)",
            "(SELECT double precision)",
            "(SELECT nulls first)",
            "(SELECT current row)",
            "(SELECT unbounded preceding)",
            "(SELECT v DIV key FROM mine)",
            "(SELECT 1 OPERATOR(+) key)",
            "(SELECT DISTINCT ON (v) key FROM mine)",
        ] {
            let got = bound(&format!("SELECT f({arg})"), body);
            assert_eq!(got.err().map(|e| e.0), Some("42703"), "{arg}");
        }
    }

    /// The arguments of `f(…)` in `sql`, whose body is `body`.
    fn bound(sql: &str, body: &str) -> Result<Bound, Refusal> {
        let start = sql.find("f(").unwrap();
        let end = crate::core::sql_scan::matching_close(sql, start + 1).unwrap();
        let args: Vec<(usize, &str)> = crate::core::sql_scan::split_top_level(&sql[start + 2..end], b',')
            .into_iter()
            .map(|a| (a.as_ptr() as usize - sql.as_ptr() as usize, a))
            .collect();
        let bound = Scope::read(sql, &known).bind("f", &(start..end + 1), &args, &Scope::read(body, &known), Put::Arguments)?;
        // One that need not be bound is put in as it is given.
        Ok(bound.unwrap_or_else(|| Bound { args: args.iter().map(|(_, a)| a.to_string()).collect(), ..Bound::default() }))
    }

    const BODY: &str = "SELECT name FROM sal WHERE id = NULL";

    /// One that may have a column of any name.
    const UNTOLD: &str = "SELECT 1 FROM untold";

    #[test]
    fn an_argument_never_names_a_column_of_the_body() {
        for (sql, code) in [
            ("SELECT f(secret)", "42703"),
            ("SELECT f(\"secret\")", "42703"),
            ("SELECT f(Secret || 'a')", "42703"),
            ("SELECT f(sal.secret)", "42P01"),
            ("SELECT f(public.sal.secret)", "42P01"),
            ("SELECT f(sal.*)", "42P01"),
            ("SELECT f(sal)", "42703"),
            ("SELECT f(ctid)", "42703"),
            ("SELECT f(order)", "42703"),
            ("SELECT f(user)", "42703"),
            ("SELECT f(CASE WHEN order LIKE 'a%' THEN 1 END)", "42703"),
            ("SELECT f(CASE WHEN secret LIKE 's1%' THEN id END)", "42703"),
            ("SELECT f(NULL::text IS NULL AND secret = 'a')", "42703"),
            ("SELECT f(secret) FROM mine", "42703"),
            ("SELECT f(max(secret)) FROM mine", "42703"),
            ("SELECT f((SELECT secret))", "42703"),
            ("SELECT f((SELECT x FROM (SELECT secret AS x) q))", "42703"),
            ("SELECT f((SELECT v FROM mine WHERE secret = 'a'))", "42703"),
            ("SELECT f((SELECT v FROM mine ORDER BY secret LIMIT 1))", "42703"),
            ("SELECT f((SELECT sal.secret FROM mine))", "42P01"),
            ("CREATE TABLE t (id INT, CHECK (f(id) = 'a'))", "0A000"),
            ("ALTER TABLE mine ADD CONSTRAINT c CHECK (f(id) = 'a')", "0A000"),
            ("CREATE INDEX i ON mine (f(id))", "0A000"),
            ("CREATE TABLE t AS SELECT f(secret)", "42703"),
            ("SELECT * FROM f(id)", "42703"),
            ("SELECT * FROM f(id), mine", "42703"),
            ("INSERT INTO mine VALUES (1, f(secret))", "42703"),
            ("INSERT INTO mine AS m (SELECT 1, f(secret))", "42703"),
            ("SELECT f(id) FROM mine JOIN other ON true", "0A000"),
            ("SELECT f(id) FROM seen, mine JOIN other USING (id)", "0A000"),
            ("SELECT f(id) FROM mine JOIN other ON true JOIN seen USING (id)", "0A000"),
            ("SELECT f(id) FROM mine FULL JOIN other USING (id)", "0A000"),
            // An item whose columns go by other names than they had, and what
            // is no name of one.
            ("SELECT f((SELECT max(secret) FROM (SELECT 1 AS secret, 2) sal(a, b)))", "42703"),
            ("SELECT f((SELECT max(secret) FROM mine, (VALUES (1)) q(a)))", "42703"),
            ("SELECT f((SELECT max(secret) FROM (SELECT id FROM mine) q(a)))", "42703"),
            ("WITH q(a) AS (SELECT 1 AS secret) SELECT f((SELECT max(secret) FROM q))", "42703"),
            ("SELECT f((SELECT max(secret) FROM other secret(a)))", "42703"),
            // The items beside a query without LATERAL, and those of the
            // query a WITH stands before.
            ("SELECT f((SELECT x FROM (SELECT 1 AS secret) a, (SELECT secret AS x) b))", "42703"),
            ("SELECT f((SELECT max(b.x) FROM (SELECT 1 AS secret) a JOIN (SELECT secret AS x FROM mine) b ON true))", "42703"),
            ("SELECT f((SELECT x FROM (SELECT 1 AS secret) sal, (SELECT sal.secret AS x) b))", "42P01"),
            ("SELECT f((WITH c AS (SELECT secret AS x) SELECT max(c.x) FROM (SELECT 1 AS secret) a, c))", "42703"),
            // A label only where one is given, or is the whole of what the
            // rows are put in order by.
            ("SELECT f((SELECT max(v) FROM mine WHERE 'a' OPERATOR(pg_catalog.=) secret))", "42703"),
            ("SELECT f((SELECT max(v) FROM mine HAVING 'a' OPERATOR(=) secret))", "42703"),
            ("SELECT f((SELECT v AS secret FROM mine ORDER BY CASE WHEN secret = 'a' THEN 1 END))", "42703"),
        ] {
            assert_eq!(bound(sql, BODY).err().map(|e| e.0), Some(code), "{sql}");
        }
    }

    /// A word that begins a write begins one only where one can stand, and a
    /// name before a dot is that of a relation.
    #[test]
    fn a_name_is_no_statement_and_a_qualifier_is_a_relations() {
        for (arg, code) in [
            ("trim(BOTH delete.x FROM secret)", "42703"),
            ("trim(BOTH merge.x FROM secret)", "42703"),
            ("trim(delete.x FROM secret)", "42703"),
            ("(SELECT trim(BOTH delete.x FROM secret) FROM (SELECT 1 AS x) delete)", "42703"),
            ("\"pg_catalog\".secret", "42P01"),
            ("pg_catalog.secret", "42P01"),
            ("nowhere.secret", "42P01"),
            ("(SELECT max(\"pg_catalog\".secret) FROM mine)", "42P01"),
        ] {
            assert_eq!(bound(&format!("SELECT f({arg})"), BODY).err().map(|e| e.0), Some(code), "{arg}");
        }
        // A type, a collation and what a write returns are no relation's.
        for sql in [
            "SELECT f('a'::public.word)",
            "SELECT f(CAST('a' AS public.word))",
            "SELECT f('a' COLLATE pg_catalog.\"default\")",
            "UPDATE mine SET v = 'a' RETURNING f(old.v)",
            "SELECT f((SELECT .5 FROM mine))",
        ] {
            assert!(bound(sql, UNTOLD).is_ok(), "{sql}");
        }
        // A write in a WITH item, in parentheses, and one that is copied.
        for sql in [
            "WITH w AS (DELETE FROM mine WHERE f(id) = 'a' RETURNING id) SELECT id FROM w",
            "WITH w AS MATERIALIZED (DELETE FROM mine WHERE f(id) = 'a' RETURNING id) SELECT id FROM w",
            "WITH w AS (UPDATE mine SET v = f(id) RETURNING id) SELECT id FROM w",
            "(DELETE FROM mine WHERE f(id) = 'a')",
            "COPY (DELETE FROM mine RETURNING f(id)) TO STDOUT",
        ] {
            written(sql, BODY, "\"mine\".id", &["mine"]);
        }
    }

    /// A word of the language beside a relation whose columns are not known.
    #[test]
    fn a_word_of_the_language_is_no_column_that_may_be() {
        for arg in [
            "(SELECT CASE WHEN q.v = 'a' THEN 1 ELSE 2 END FROM (SELECT * FROM a) q)",
            "(SELECT max(o.v) FROM (SELECT * FROM a) q, (SELECT * FROM b) o)",
            "(SELECT trim(both from q.v) FROM (SELECT * FROM a) q)",
            "(SELECT max(q.v) FROM (SELECT * FROM a) q WHERE q.v IS NFC NORMALIZED)",
            "(SELECT json_value(q.v, '$.a' RETURNING int) FROM (SELECT * FROM a) q)",
        ] {
            let got = bound(&format!("SELECT f({arg})"), UNTOLD).unwrap_or_else(|e| panic!("{arg}: {e:?}"));
            assert_eq!(got.args, [arg]);
        }
        assert_eq!(bound("SELECT f((SELECT nowhere))", UNTOLD).err().map(|e| e.0), Some("42703"));
        assert_eq!(bound("SELECT f(order)", BODY).err().map(|e| e.0), Some("42703"));
    }

    /// A short text may name very many columns; one of more than are read is
    /// refused, whichever side it is on.
    #[test]
    fn a_text_of_too_many_columns_is_refused() {
        let columns: Vec<String> = (0..2000).map(|n| format!("c{n}")).collect();
        let items: Vec<String> = (0..501).map(|n| format!("w t{n}")).collect();
        let query = |n: usize| format!("WITH w({}) AS (SELECT 1) SELECT count(*) FROM {}", columns.join(", "), items[..n].join(", "));
        assert_eq!(bound(&format!("SELECT f(({}))", query(501)), BODY).err().map(|e| e.0), Some("54000"));
        assert_eq!(bound("SELECT f(1)", &query(501)).err().map(|e| e.0), Some("54000"));
        assert!(bound(&format!("SELECT f(({}))", query(20)), BODY).is_ok());
    }

    #[test]
    fn a_text_reads_by_the_names_it_gives_too() {
        let mut names: Vec<String> = relation_names("SELECT s.id FROM Sal s JOIN other ON true WHERE EXISTS (SELECT 1 FROM mine AS \"M\")").into_iter().collect();
        names.sort();
        assert_eq!(names, ["m", "mine", "other", "s", "sal"]);
    }

    fn written(sql: &str, body: &str, arg: &str, taken: &[&str]) {
        let got = bound(sql, body).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(got.args, [arg], "{sql}");
        assert_eq!(got.taken.iter().map(|t| t.label.as_str()).collect::<Vec<_>>(), taken, "{sql}");
        assert_eq!(got.lateral, !taken.is_empty() && sql.contains("mine, f("), "{sql}");
    }

    #[test]
    fn an_argument_is_written_with_the_relation_it_is_of() {
        for (sql, arg, taken) in [
            ("SELECT f(id) FROM mine", "\"mine\".id", &["mine"][..]),
            ("SELECT f(\"id\") FROM mine m", "\"m\".\"id\"", &["m"]),
            ("SELECT f(id) FROM sal", "\"sal\".id", &["sal"]),
            ("SELECT f(id) FROM mine JOIN other USING (id)", "\"mine\".id", &["mine"]),
            ("SELECT f(id) FROM mine m LEFT JOIN other o USING (id)", "\"m\".id", &["m"]),
            ("SELECT f(id) FROM mine NATURAL LEFT JOIN other", "\"mine\".id", &["mine"]),
            ("SELECT f(id) FROM mine RIGHT JOIN other USING (id)", "\"other\".id", &["other"]),
            ("SELECT f((SELECT max(id) FROM mine JOIN other USING (id)))", "(SELECT max(\"mine\".id) FROM mine JOIN other USING (id))", &["mine"]),
            ("SELECT f((SELECT max(id) FROM mine m WHERE m.id = o.id)) FROM other o", "(SELECT max(\"m\".id) FROM mine m WHERE m.id = o.id)", &["m", "o"]),
            ("SELECT f((SELECT id AS x FROM mine ORDER BY x LIMIT 1))", "(SELECT \"mine\".id AS x FROM mine ORDER BY x LIMIT 1)", &["mine"]),
            ("SELECT f((SELECT max(sal.id) FROM mine sal))", "(SELECT max(sal.id) FROM mine sal)", &["sal"]),
            ("SELECT f((SELECT max(v) FROM mine))", "(SELECT max(v) FROM mine)", &[]),
            ("SELECT f((SELECT max(v) FROM mine FULL JOIN mine m USING (v)))", "(SELECT max(v) FROM mine FULL JOIN mine m USING (v))", &[]),
            // By a label, and not by the column of that name.
            ("SELECT f((SELECT max(v) AS id FROM mine ORDER BY id))", "(SELECT max(v) AS id FROM mine ORDER BY id)", &[]),
            ("SELECT f((SELECT v id FROM mine ORDER BY id DESC))", "(SELECT v id FROM mine ORDER BY id DESC)", &[]),
            (
                "SELECT f((SELECT id FROM mine UNION SELECT id FROM other ORDER BY id))",
                "(SELECT \"mine\".id FROM mine UNION SELECT \"other\".id FROM other ORDER BY id)",
                &["mine", "other"],
            ),
            (
                "SELECT f((SELECT v FROM mine GROUP BY v, id ORDER BY id + 1))",
                "(SELECT v FROM mine GROUP BY v, \"mine\".id ORDER BY \"mine\".id + 1)",
                &["mine"],
            ),
            ("UPDATE mine SET v = f(id)", "\"mine\".id", &["mine"]),
            ("DELETE FROM mine WHERE f(id) = 'a'", "\"mine\".id", &["mine"]),
            ("INSERT INTO mine SELECT 1, f(id) FROM other RETURNING id", "\"other\".id", &["other"]),
            ("INSERT INTO mine VALUES (1) RETURNING f(id)", "\"mine\".id", &["mine"]),
            ("SELECT * FROM mine, f(id)", "\"mine\".id", &["mine"]),
            (
                "SELECT f((SELECT x FROM mine m, LATERAL (SELECT id AS x) b))",
                "(SELECT x FROM mine m, LATERAL (SELECT \"m\".id AS x) b)",
                &["m"],
            ),
            ("WITH c AS (SELECT 1) SELECT f(id) FROM mine, c", "\"mine\".id", &["mine"]),
        ] {
            written(sql, BODY, arg, taken);
        }
        for (sql, arg, taken) in [
            ("SELECT f(v || w) FROM mine JOIN other USING (id)", "\"mine\".v || \"other\".w", &["mine", "other"][..]),
            ("SELECT f(a) FROM (SELECT id AS a FROM mine) q, (SELECT 1 AS b) r", "\"q\".a", &["q"]),
            ("WITH q AS (SELECT id AS a FROM mine) SELECT f(a) FROM q", "\"q\".a", &["q"]),
            ("SELECT f(shown) FROM seen", "\"seen\".shown", &["seen"]),
            ("SELECT f(g) FROM generate_series(1, 2) g", "\"g\".g", &["g"]),
            ("SELECT f(key) FROM cfg c, generate_series(1, 2) g", "\"c\".key", &["c"]),
            ("SELECT f(value) FROM cfg c JOIN generate_series(1, 2) g ON true", "\"c\".value", &["c"]),
            ("SELECT f(value) FROM cfg c, unnest(ARRAY[1]) u", "\"c\".value", &["c"]),
            ("SELECT f(value) FROM cfg c, unknown_one(1) u", "\"c\".value", &["c"]),
            ("SELECT f(key) FROM cfg c, jsonb_array_elements('[1]') e", "\"c\".key", &["c"]),
            ("SELECT f(value) FROM jsonb_each('{}') e(k)", "\"e\".value", &["e"]),
            ("SELECT f(ordinality) FROM generate_series(1, 2) WITH ORDINALITY g", "\"g\".ordinality", &["g"]),
            ("SELECT (SELECT f(v) FROM generate_series(1, 2) g) FROM mine", "\"mine\".v", &["mine"]),
        ] {
            written(sql, UNTOLD, arg, taken);
        }
        // What the body could not answer for is put in as it is given.
        for sql in [
            "SELECT f(v || w) FROM mine JOIN other USING (id)",
            "SELECT f(m.id) FROM mine m, other",
            "SELECT f(value) FROM cfg, jsonb_each('{}') e",
            "SELECT * FROM mine, f(v)",
            "SELECT f(nowhere)",
            "CREATE INDEX i ON mine (f(v))",
            "INSERT INTO mine VALUES (1) ON CONFLICT (id) DO UPDATE SET v = f(excluded.id)",
        ] {
            let start = sql.find("f(").unwrap() + 2;
            let end = crate::core::sql_scan::matching_close(sql, start - 1).unwrap();
            written(sql, BODY, &sql[start..end], &[]);
        }
    }

    #[test]
    fn an_item_has_the_columns_its_query_and_its_alias_name() {
        let cases: &[(&str, &[&str], &[&str], bool)] = &[
            ("(SELECT 1 AS secret) q(a)", &["a"], &[], false),
            ("(SELECT 1 AS secret, 2 AS b) q(a)", &["a", "b"], &[], false),
            ("(SELECT *, id AS b FROM mine) q(a)", &["a", "v", "b"], &[], false),
            ("(SELECT m.* FROM mine m, other) q", &["id", "v"], &[], false),
            ("(SELECT * FROM mine, other) q", &["id", "v", "id", "w"], &[], true),
            ("(SELECT * FROM (SELECT * FROM mine) r) q", &["id", "v"], &[], false),
            ("(SELECT * FROM untold) q", &[], &[], true),
            ("mine q(a)", &["a", "v"], &[], false),
            ("(VALUES (1, 2)) q(a)", &["a", "column2"], &[], false),
            ("(SELECT DISTINCT ON (v) id, m.v, id x, max(id), id::text FROM mine m) q", &["id", "v", "x", "max", "id"], &[], false),
            ("(SELECT 'a'::secret) q", &[""], &["secret"], false),
            ("(SELECT id::double secret) q", &[""], &["secret", "id"], false),
            ("(SELECT 1 OPERATOR(+) secret) q", &[""], &["secret"], false),
            ("(SELECT 1 + max(id) FROM mine) q", &[""], &["max"], false),
            ("(SELECT (id) FROM mine) q", &[""], &[], true),
        ];
        for (item, names, maybe, more) in cases {
            let sql = format!("SELECT 1 FROM {item}");
            let scope = Scope::read(&sql, &known);
            let got = &scope.items.iter().find(|i| i.label == "q").unwrap().outputs;
            assert_eq!(got.names, *names, "{item}");
            assert_eq!(got.maybe, *maybe, "{item}");
            assert_eq!(got.more, *more, "{item}");
        }
    }

    #[test]
    fn the_words_of_the_language_are_no_columns() {
        for arg in [
            "1",
            "'secret'",
            "NULL",
            "CURRENT_DATE",
            "$1",
            "now() AT TIME ZONE 'UTC'",
            "'a'::timestamp with time zone",
            "CAST('1' AS double precision)",
            "DATE '2024-01-01' + INTERVAL '1' DAY",
            "timestamp with time zone '2024-01-01'",
            "extract(year FROM now())",
            "double precision '1' + character varying '2'",
            "(SELECT v FROM mine FOR NO KEY UPDATE SKIP LOCKED)",
            "(SELECT v FROM mine FOR KEY SHARE)",
            "(SELECT v FROM mine FOR UPDATE NOWAIT)",
            "(SELECT sum(1) OVER (ORDER BY v ROWS UNBOUNDED PRECEDING EXCLUDE CURRENT ROW) FROM mine)",
            "substring('abc' FROM 1 FOR 2)",
            "trim(BOTH ' ' FROM 'a')",
            "1 IS NOT DISTINCT FROM 2",
            "'a' NOT LIKE 'b' ESCAPE 'c'",
            "CASE WHEN true THEN 1 ELSE NULL END",
            "ARRAY[1, 2]",
            "NOT -1 > 0",
            "(SELECT count(*) FILTER (WHERE v > 'a') FROM mine)",
            "(SELECT rank() OVER (PARTITION BY v ORDER BY v DESC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM mine LIMIT 1)",
            "(SELECT v label FROM mine FETCH FIRST 1 ROW ONLY)",
            "(SELECT v FROM mine ORDER BY v OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY)",
            "(SELECT v FROM mine OFFSET 1 ROWS)",
            "(SELECT max(v) FROM mine LIMIT ALL)",
            "JSON_VALUE('{}', '$.a' RETURNING int NULL ON EMPTY ERROR ON ERROR)",
        ] {
            let got = bound(&format!("SELECT f({arg})"), UNTOLD).unwrap_or_else(|e| panic!("{arg}: {e:?}"));
            assert_eq!(got.args[0].replace("\"mine\".", ""), arg);
        }
        assert_eq!(bound("SELECT f(nowhere)", UNTOLD).err().map(|e| e.0), Some("42703"));
    }

    /// Whose a column is may be told by a `*`; where it is not, the remedy is
    /// said and not that there is none.
    #[test]
    fn a_column_of_a_star_is_told_or_the_call_is_refused() {
        let joined = "SELECT f((SELECT v FROM (SELECT * FROM mine) x JOIN (SELECT * FROM other) y ON y.id = x.id))";
        written(joined, UNTOLD, "(SELECT \"x\".v FROM (SELECT * FROM mine) x JOIN (SELECT * FROM other) y ON y.id = x.id)", &["x", "y"]);
        let unknown = "SELECT f((SELECT v FROM (SELECT * FROM a) x JOIN (SELECT * FROM b) y ON y.id = x.id))";
        assert_eq!(bound(unknown, UNTOLD).err().map(|e| e.0), Some("0A000"));
        // A relation called as an item of the body's own WITH.
        let own = "WITH mine AS (SELECT secret AS v FROM sal) SELECT max(v) FROM mine";
        assert_eq!(bound("SELECT f((SELECT max(v) FROM mine))", own).err().map(|e| e.0), Some("0A000"));
    }

    /// `body` with `__b1` for the one name that [`relabelled`] gave in it.
    fn told(body: String) -> String {
        match body.find("__b") {
            Some(at) => {
                let name = body[at..at + 19].to_string();
                assert!(name[3..].bytes().all(|b| b.is_ascii_hexdigit()), "{body}");
                body.replace(&name, "__b1")
            }
            None => body,
        }
    }

    /// The name given cannot be told from another call's.
    #[test]
    fn a_name_given_to_a_relation_of_the_body_is_another_each_time() {
        let once = || relabelled("SELECT name FROM sal", &[Taken { label: "sal".to_string(), column: false }], &[], &[]);
        let (one, other) = (once(), once());
        assert_ne!(one, other);
        assert_eq!(told(one), told(other));
    }

    /// Any word may be a function's name: what one is given is looked up as
    /// any argument is, and is no list of columns and no relation.
    #[test]
    fn the_arguments_of_a_function_called_as_a_word_of_a_query_are_looked_up() {
        for sql in [
            "SELECT f(using(secret))",
            "SELECT f(update(secret))",
            "SELECT f(upper(using(secret)))",
            "SELECT f(using(secret)) FROM mine",
            "SELECT f((SELECT max(using(secret)) FROM mine))",
            "SELECT f((SELECT max(v) FROM mine WHERE using(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM mine WHERE join(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM mine WHERE update(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM mine WHERE from(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM mine GROUP BY v HAVING from(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM mine JOIN other ON join(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM mine JOIN other ON using(secret) = 'a'))",
            "SELECT f((SELECT max(v) FROM (mine JOIN other ON true AND join(secret) = 'a')))",
            "SELECT f((SELECT max(v) FROM (mine JOIN other ON true AND using(secret) = 'a')))",
            "SELECT f(('a', 'b') IN (SELECT from('a'), secret))",
            "SELECT f(('a', 'b') IN (SELECT 2 * from('a'), secret))",
            "SELECT f(delete('a') || using(secret))",
            "SELECT f(delete('a') || from(secret))",
        ] {
            assert_eq!(bound(sql, BODY).err().map(|e| e.0), Some("42703"), "{sql}");
        }
        // Those of a query are read as before.
        for (arg, want) in [
            ("(SELECT max(v) FROM (mine JOIN other USING (id)))", "(SELECT max(v) FROM (mine JOIN other USING (id)))"),
            ("(SELECT max(v) FROM mine CROSS JOIN (other JOIN seen USING (id)))", "(SELECT max(v) FROM mine CROSS JOIN (other JOIN seen USING (id)))"),
            ("(SELECT max(v) FROM mine JOIN (other JOIN seen USING (id)) o USING (id))", "(SELECT max(v) FROM mine JOIN (other JOIN seen USING (id)) o USING (id))"),
        ] {
            assert_eq!(bound(&format!("SELECT f({arg})"), BODY).unwrap().args, [want]);
        }
        written("SELECT f((SELECT max(id) FROM (SELECT * FROM (mine)) q))", BODY, "(SELECT max(\"q\".id) FROM (SELECT * FROM (mine)) q)", &["q"]);
        written("WITH o AS (SELECT 1) UPDATE mine SET v = f(id)", BODY, "\"mine\".id", &["mine"]);
        written("UPDATE ONLY mine m SET v = f(id)", BODY, "\"m\".id", &["m"]);
        written("DELETE FROM mine USING other WHERE f(v || w) = 'a'", UNTOLD, "\"mine\".v || \"other\".w", &["mine", "other"]);
        written(
            "MERGE INTO mine m USING (SELECT id AS n FROM other) o ON m.id = o.n WHEN MATCHED THEN UPDATE SET v = f(n)",
            UNTOLD,
            "\"o\".n",
            &["o"],
        );
    }

    /// `make_interval(days => 5)` names a parameter by the word, whatever the
    /// body has of that name.
    #[test]
    fn a_parameter_named_in_a_call_is_no_column() {
        for (body, arg, want) in [
            (UNTOLD, "make_interval(days => 5)", "make_interval(days => 5)"),
            (UNTOLD, "make_interval(hours => 1, mins => 2)", "make_interval(hours => 1, mins => 2)"),
            ("SELECT name FROM sal", "make_interval(name => id)", "make_interval(name => \"mine\".id)"),
        ] {
            let got = bound(&format!("SELECT f({arg}) FROM mine"), body).unwrap_or_else(|e| panic!("{arg}: {e:?}"));
            assert_eq!(got.args, [want]);
        }
        for arg in ["make_interval(days => secret)", "make_interval(secret = > 1)", "upper(secret => 'a')", "make_interval(secret >= 1)", "(secret => 'a')"] {
            assert_eq!(bound(&format!("SELECT f({arg})"), BODY).err().map(|e| e.0), Some("42703"), "{arg}");
        }
    }

    /// What an argument brings in by name is not written anew: a column that
    /// is not surely of a relation there may be the body's.
    #[test]
    fn a_column_brought_in_is_surely_of_a_relation_there() {
        let brought = |query: &str| {
            let text = format!("({query})");
            let body = Scope::read(BODY, &known);
            let got = Scope::read(&text, &known).bind("f", &(0..0), &[(0, text.as_str())], &body, Put::Brought);
            got.map(|_| ()).map_err(|e| e.0)
        };
        for query in [
            "SELECT max(secret) FROM (SELECT (id) FROM mine) q",
            "SELECT max(secret) FROM mine, h()",
            "SELECT max(v || secret) FROM mine, h()",
            "SELECT max(secret) FROM mine CROSS JOIN (SELECT (w) FROM other) q",
            "SELECT upper(secret) FROM (SELECT (id) FROM mine) q LIMIT 1",
        ] {
            assert_eq!(brought(query), Err("0A000"), "{query}");
        }
        assert_eq!(brought("SELECT using(secret)"), Err("42703"));
        for query in ["SELECT max(id) FROM mine", "SELECT max(v) FROM mine, h()", "SELECT max(q.id) FROM (SELECT (id) FROM mine) q", "SELECT max(id) FROM (SELECT * FROM mine) q"] {
            assert_eq!(brought(query), Ok(()), "{query}");
        }
    }

    /// A body put beside the relations of a statement names none of their
    /// columns.
    #[test]
    fn a_body_reads_its_own_relations_alone() {
        let put = |body: &str, around: &str| {
            let text = format!("({body})");
            let around = Scope::read(around, &known);
            let got = Scope::read(&text, &known).bind("f", &(0..0), &[(0, text.as_str())], &around, Put::Body);
            got.map(|bound| bound.map_or_else(|| text.clone(), |bound| bound.args.concat())).map_err(|e| e.0)
        };
        for around in ["SELECT f() FROM sal", "DELETE FROM sal RETURNING f()", "UPDATE sal SET name = f()", "SELECT 1 FROM mine, (SELECT f() FROM sal) q"] {
            for body in ["SELECT secret", "SELECT \"secret\"", "SELECT upper(secret)", "SELECT (SELECT secret FROM mine)", "SELECT sal", "SELECT id FROM mine ORDER BY secret"] {
                assert_eq!(put(body, around), Err("42703"), "{body}: {around}");
            }
            assert_eq!(put("SELECT sal.secret", around), Err("42P01"), "{around}");
            assert_eq!(put("SELECT secret FROM (SELECT (id) FROM mine) q, h()", around), Err("0A000"), "{around}");
            for body in [
                "SELECT secret FROM sal WHERE id = $1",
                "SELECT name FROM (SELECT name FROM words) q ORDER BY name",
                "SELECT (SELECT secret FROM mine WHERE v = name) FROM sal",
                "SELECT id FROM mine JOIN other USING (id)",
                "SELECT v AS secret FROM mine ORDER BY secret",
                "SELECT upper($1), 'secret', now()",
            ] {
                assert_eq!(put(body, around), Ok(format!("({body})")), "{body}: {around}");
            }
            // One that a relation of its own may have is said to be of it.
            assert_eq!(put("SELECT secret FROM h()", around).as_deref(), Ok("(SELECT \"h\".secret FROM h())"), "{around}");
        }
        assert_eq!(put("SELECT secret", "SELECT f() FROM mine").as_deref(), Ok("(SELECT secret)"));
    }

    #[test]
    fn a_body_gives_up_a_name_the_caller_reads_by() {
        let taken = |label: &str| [Taken { label: label.to_string(), column: false }];
        for (body, label, want) in [
            ("SELECT name FROM sal WHERE id = k", "sal", "SELECT name FROM sal AS __b1 WHERE id = k"),
            ("SELECT s.name FROM sal s WHERE s.id = k", "s", "SELECT __b1.name FROM sal __b1 WHERE __b1.id = k"),
            ("SELECT public.sal.name FROM public.sal", "sal", "SELECT __b1.name FROM public.sal AS __b1"),
            ("SELECT row_to_json(sal) FROM sal", "sal", "SELECT row_to_json(sal) FROM sal AS __b1"),
            ("SELECT sal FROM sal", "sal", "SELECT __b1 FROM sal AS __b1"),
            ("SELECT g FROM generate_series(1, 2) g", "g", "SELECT g FROM generate_series(1, 2) __b1(\"g\")"),
            ("SELECT q.a FROM (SELECT 1 AS a) q", "q", "SELECT __b1.a FROM (SELECT 1 AS a) __b1"),
            ("SELECT name FROM sal WHERE id = k", "mine", "SELECT name FROM sal WHERE id = k"),
        ] {
            let got = told(relabelled(body, &taken(label), &[], &["k".to_string()]));
            let want = want.replace("row_to_json(sal)", "row_to_json(__b1)");
            assert_eq!(got, want, "{body}");
        }
    }
}

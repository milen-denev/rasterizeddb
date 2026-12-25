//! A multi-row `INSERT … VALUES (…), (…)` split by the shard each row goes
//! to (sharding-plan.md B1a): every row routed as the one-row INSERT it
//! would be, the rows of each shard sent to it as one INSERT, all inside one
//! two-phase transaction.
//!
//! Only the text is split: the statement up to `VALUES`, each top-level
//! parenthesised row, and what follows the last row (`ON CONFLICT`,
//! `RETURNING`) are kept as written, so every part is the client's own SQL
//! with fewer rows.

/// An INSERT's text cut around its rows.
#[derive(Debug, PartialEq, Eq)]
pub struct Rows<'a> {
    /// Up to and including `VALUES` and the whitespace after it.
    pub head: &'a str,
    /// Each row, parentheses included.
    pub rows: Vec<&'a str>,
    /// After the last row: empty, or ` ON CONFLICT …`, ` RETURNING …`.
    pub tail: &'a str,
}

impl Rows<'_> {
    /// The INSERT of `rows` (indexes into `self.rows`).
    pub fn statement(&self, rows: &[usize]) -> String {
        let mut s = String::with_capacity(self.head.len() + self.tail.len() + rows.len() * 16);
        s.push_str(self.head);
        for (n, &i) in rows.iter().enumerate() {
            if n > 0 {
                s.push_str(", ");
            }
            s.push_str(self.rows[i]);
        }
        s.push_str(self.tail);
        s
    }
}

pub(crate) fn ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// Where the quoted string, identifier or dollar quote starting at `i` ends
/// (the index after it), and whether it is closed: one that is not runs to the
/// end. `None` when none starts there.
///
/// This and [`comment`] end each where the shards do (`rasterizeddb_core`'s
/// `sql_scan`): what is text to one and a string to the other is run in another
/// way than it was judged.
fn quoted(b: &[u8], i: usize) -> Option<(usize, bool)> {
    match b[i] {
        b'\'' => {
            // E'…' takes backslash escapes.
            let escapes = escapes_at(b, i);
            let mut j = i + 1;
            while j < b.len() {
                match b[j] {
                    b'\\' if escapes => j += 2,
                    b'\'' if b.get(j + 1) == Some(&b'\'') => j += 2,
                    b'\'' => return Some((j + 1, true)),
                    _ => j += 1,
                }
            }
            Some((b.len(), false))
        }
        b'"' => {
            let mut j = i + 1;
            while j < b.len() {
                if b[j] == b'"' {
                    if b.get(j + 1) == Some(&b'"') {
                        j += 2;
                        continue;
                    }
                    return Some((j + 1, true));
                }
                j += 1;
            }
            Some((b.len(), false))
        }
        b'$' if i == 0 || !ident(b[i - 1]) => {
            // $tag$ … $tag$; `$1` is a parameter, not a quote.
            let body = i + tag_len(b, i)?;
            let tag = &b[i..body];
            let end = b[body..].windows(tag.len()).position(|w| w == tag).map(|p| body + p + tag.len());
            Some((end.unwrap_or(b.len()), end.is_some()))
        }
        _ => None,
    }
}

/// Whether the `'` at `i` opens an `E'…'`.
fn escapes_at(b: &[u8], i: usize) -> bool {
    i > 0 && matches!(b[i - 1], b'e' | b'E') && (i < 2 || !(ident(b[i - 2]) || b[i - 2] == b'$'))
}

/// The length of the tag of the dollar quote the `$` at `i` opens.
fn tag_len(b: &[u8], i: usize) -> Option<usize> {
    if b.get(i + 1).is_some_and(u8::is_ascii_digit) {
        return None;
    }
    let mut j = i + 1;
    while j < b.len() && ident(b[j]) {
        j += 1;
    }
    (b.get(j) == Some(&b'$')).then_some(j + 1 - i)
}

/// Where the comment starting at `i` ends, a `--` one before its line end
/// (`\n` or `\r`), and whether it is closed.
fn comment(b: &[u8], i: usize) -> Option<(usize, bool)> {
    match (b[i], b.get(i + 1)) {
        (b'-', Some(b'-')) => Some((b[i..].iter().position(|c| matches!(c, b'\n' | b'\r')).map_or(b.len(), |p| i + p), true)),
        (b'/', Some(b'*')) => {
            let (mut depth, mut j) = (1, i + 2);
            while j < b.len() && depth > 0 {
                if b[j] == b'/' && b.get(j + 1) == Some(&b'*') {
                    depth += 1;
                    j += 2;
                } else if b[j] == b'*' && b.get(j + 1) == Some(&b'/') {
                    depth -= 1;
                    j += 2;
                } else {
                    j += 1;
                }
            }
            Some((j, depth == 0))
        }
        _ => None,
    }
}

/// The end of the quoted run or comment that starts at `i`.
pub(crate) fn skip(b: &[u8], i: usize) -> Option<usize> {
    quoted(b, i).or_else(|| comment(b, i)).map(|(end, _)| end)
}

/// Past the white space and the comments at `i`.
pub(crate) fn gap(b: &[u8], mut i: usize) -> usize {
    while i < b.len() {
        if b[i].is_ascii_whitespace() {
            i += 1;
        } else if let Some((end, _)) = comment(b, i) {
            i = end;
        } else {
            break;
        }
    }
    i
}

/// Where the statement that `from` is in ends: at its `;`, or with the text.
/// `None` when another statement follows, or a quote or comment is left open.
fn statement_end(b: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    let mut end = None;
    while i < b.len() {
        if let Some((to, closed)) = comment(b, i).or_else(|| quoted(b, i)) {
            if !closed || (end.is_some() && comment(b, i).is_none()) {
                return None;
            }
            i = to.max(i + 1);
            continue;
        }
        if b[i] == b';' {
            end.get_or_insert(i);
        } else if end.is_some() && !b[i].is_ascii_whitespace() {
            return None;
        }
        i += 1;
    }
    Some(end.unwrap_or(b.len()))
}

/// `text` from its first word on: past white space, comments and empty
/// statements.
pub fn past(text: &str) -> &str {
    let mut t = text.trim_start();
    loop {
        let rest = t.strip_prefix(';').unwrap_or(t);
        let next = rest[gap(rest.as_bytes(), 0)..].trim_start();
        if next.len() == t.len() {
            return t;
        }
        t = next;
    }
}

/// The one statement `text` is, for a reader of its words: without the `;`
/// behind it, and with one blank for each comment and white space between its
/// words. `None` for several statements, and for one that leaves a quote or a
/// comment open, which its shard refuses.
pub fn one(text: &str) -> Option<std::borrow::Cow<'_, str>> {
    let text = past(text);
    let text = &text[..statement_end(text.as_bytes(), 0)?];
    let b = text.as_bytes();
    let mut out: Option<String> = None;
    let (mut i, mut copied) = (0usize, 0usize);
    while i < b.len() {
        let to = gap(b, i);
        if to == i {
            let end = quoted(b, i).map_or(i + 1, |(end, _)| end);
            // A quoted name is a word of its own, with a blank or without.
            if b[i] == b'"' {
                for at in [i, end] {
                    if at > 0 && b.get(at).is_some_and(|c| *c == b'"' || ident(*c)) && (b[at - 1] == b'"' || ident(b[at - 1])) {
                        let o = out.get_or_insert_with(|| String::with_capacity(text.len()));
                        o.push_str(&text[copied..at]);
                        o.push(' ');
                        copied = at;
                    }
                }
            }
            i = end;
            continue;
        }
        let between = &b[i..to];
        if between != b" " {
            let o = out.get_or_insert_with(|| String::with_capacity(text.len()));
            o.push_str(&text[copied..i]);
            // Two strings with a line end between them are one string.
            let joins = i > 0 && b[i - 1] == b'\'' && between.iter().any(|c| matches!(c, b'\n' | b'\r')) && !between.windows(2).any(|w| w == b"/*");
            o.push(if joins { '\n' } else { ' ' });
            copied = to;
        }
        i = to;
    }
    Some(match out {
        None => text.trim_end().into(),
        Some(mut o) => {
            o.push_str(&text[copied..]);
            o.truncate(o.trim_end().len());
            o.into()
        }
    })
}

/// The words of `text` outside its quotes and comments, and where each is, one
/// at a time: a statement can be very long.
pub fn words(text: &str) -> impl Iterator<Item = (usize, &str)> {
    let b = text.as_bytes();
    let mut i = 0usize;
    std::iter::from_fn(move || {
        while i < b.len() {
            if let Some(end) = skip(b, i) {
                i = end.max(i + 1);
            } else if ident(b[i]) {
                let from = i;
                while i < b.len() && ident(b[i]) {
                    i += 1;
                }
                return Some((from, &text[from..i]));
            } else {
                i += 1;
            }
        }
        None
    })
}

/// The words of `text` outside its comments, those in its quotes among them: a
/// body, or a statement given to a function, is a string.
pub fn words_in_quotes_too(text: &str) -> impl Iterator<Item = &str> {
    let b = text.as_bytes();
    // `quoted_to`: where the quote that `i` is in ends. A comment is one
    // outside of quotes alone.
    let (mut i, mut quoted_to) = (0usize, 0usize);
    std::iter::from_fn(move || {
        while i < b.len() {
            if i >= quoted_to {
                if let Some((end, _)) = comment(b, i) {
                    i = end;
                    continue;
                }
                if let Some((end, _)) = quoted(b, i) {
                    quoted_to = end;
                    i += 1;
                    continue;
                }
            }
            if ident(b[i]) {
                let from = i;
                while i < b.len() && ident(b[i]) {
                    i += 1;
                }
                return Some(&text[from..i]);
            }
            i += 1;
        }
        None
    })
}

/// The statements of `text`, each without its `;`.
pub fn statements(text: &str) -> impl Iterator<Item = &str> {
    let mut rest = Some(text);
    std::iter::from_fn(move || {
        let text = rest?;
        let end = find(text, b';');
        rest = end.map(|at| &text[at + 1..]);
        Some(&text[..end.unwrap_or(text.len())])
    })
}

/// Where the first `byte` outside the quotes and comments of `text` is.
pub fn find(text: &str, byte: u8) -> Option<usize> {
    let b = text.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        match skip(b, i) {
            Some(end) => i = end.max(i + 1),
            None if b[i] == byte => return Some(i),
            None => i += 1,
        }
    }
    None
}

/// Whether `sql` has a backslash that `standard_conforming_strings = off`
/// reads as an escape and a shard does not: one in a string without an `E`,
/// the strings in a dollar-quoted body too. The shards ask the same
/// (`sql_scan::backslash_in_plain_string`).
pub fn backslash_in_plain_string(sql: &str) -> bool {
    if !sql.contains('\\') {
        return false;
    }
    // Text still to be read, and how many bodies it is inside of.
    let mut left = vec![(sql.as_bytes(), 0usize)];
    while let Some((b, depth)) = left.pop() {
        let mut i = 0usize;
        while i < b.len() {
            if let Some((end, _)) = comment(b, i) {
                i = end;
                continue;
            }
            let Some((end, closed)) = quoted(b, i) else {
                i += 1;
                continue;
            };
            if b[i..end].contains(&b'\\') {
                match b[i] {
                    b'\'' if !escapes_at(b, i) => return true,
                    b'$' if depth == 8 => return true,
                    b'$' => {
                        let tag = tag_len(b, i).unwrap_or(1);
                        left.push((&b[i + tag..if closed { end - tag } else { end }], depth + 1));
                    }
                    _ => {}
                }
            }
            i = end;
        }
    }
    false
}

/// `value` as a string constant that is read the same whatever
/// `standard_conforming_strings` is.
pub fn literal(value: &str) -> String {
    let quoted = value.replace('\'', "''");
    if quoted.contains('\\') { format!("E'{}'", quoted.replace('\\', "\\\\")) } else { format!("'{quoted}'") }
}

/// The rows of `INSERT … VALUES (…), …`, or `None` for anything else (one
/// row, `DEFAULT VALUES`, `INSERT … SELECT`, a `WITH` in front, text this
/// does not follow, a second statement behind it).
pub fn split(sql: &str) -> Option<Rows<'_>> {
    let t = sql.trim_end();
    let t = t.strip_suffix(';').unwrap_or(t);
    let b = t.as_bytes();
    let start = t.len() - past(t).len();
    if !t[start..].get(..6)?.eq_ignore_ascii_case("insert") {
        return None;
    }
    // VALUES at depth 0.
    let (mut i, mut depth) = (start, 0i32);
    let values_end = loop {
        if i >= b.len() {
            return None;
        }
        if let Some(end) = skip(b, i) {
            i = end;
            continue;
        }
        match b[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            c if depth == 0 && c.is_ascii_alphabetic() && (i == 0 || !ident(b[i - 1])) => {
                let w = i;
                while i < b.len() && ident(b[i]) {
                    i += 1;
                }
                let word = &t[w..i];
                if word.eq_ignore_ascii_case("select") || word.eq_ignore_ascii_case("default") {
                    return None;
                }
                if word.eq_ignore_ascii_case("values") {
                    break i;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    };
    let mut i = gap(b, values_end);
    let head = &t[..i];
    let mut rows = Vec::new();
    loop {
        if b.get(i) != Some(&b'(') {
            return None;
        }
        let row_start = i;
        let mut depth = 0i32;
        loop {
            if i >= b.len() {
                return None;
            }
            if let Some(end) = skip(b, i) {
                i = end;
                continue;
            }
            match b[i] {
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        i += 1;
                        break;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        rows.push(&t[row_start..i]);
        let j = gap(b, i);
        if b.get(j) == Some(&b',') {
            i = gap(b, j + 1);
            continue;
        }
        break;
    }
    // What follows goes with the rows of every shard.
    statement_end(b, i)?;
    (rows.len() > 1).then_some(Rows { head, rows, tail: &t[i..] })
}

/// `sql` with its parameters (`$n` outside quotes and comments) numbered
/// `$1, $2, …` in order of first use, and the original number of each new
/// one: `orig[k]` is what `$k+1` was. `None` for a parameter number past
/// 65535 or text that is not whole.
pub fn renumber(sql: &str) -> Option<(String, Vec<usize>)> {
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut orig: Vec<usize> = Vec::new();
    let (mut i, mut copied) = (0usize, 0usize);
    while i < b.len() {
        if let Some(end) = skip(b, i) {
            i = end.max(i + 1);
            continue;
        }
        if b[i] == b'$' && (i == 0 || !ident(b[i - 1])) && b.get(i + 1).is_some_and(u8::is_ascii_digit) {
            let mut j = i + 1;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            let n: usize = sql[i + 1..j].parse().ok().filter(|&n| (1..=65535).contains(&n))?;
            let k = match orig.iter().position(|&o| o == n) {
                Some(k) => k,
                None => {
                    orig.push(n);
                    orig.len() - 1
                }
            };
            out.push_str(&sql[copied..i]);
            out.push('$');
            out.push_str(&(k + 1).to_string());
            copied = j;
            i = j;
            continue;
        }
        i += 1;
    }
    out.push_str(&sql[copied..]);
    Some((out, orig))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameters_are_renumbered_in_order_of_use() {
        let (t, o) = renumber("INSERT INTO t VALUES ($4, $5, '$1', $6) ON CONFLICT (a) DO UPDATE SET b = $4 -- $9").unwrap();
        assert_eq!(t, "INSERT INTO t VALUES ($1, $2, '$1', $3) ON CONFLICT (a) DO UPDATE SET b = $1 -- $9");
        assert_eq!(o, vec![4, 5, 6]);
        let (t, o) = renumber("SELECT $$ $2 $$, a$1, $10").unwrap();
        assert_eq!(t, "SELECT $$ $2 $$, a$1, $1");
        assert_eq!(o, vec![10]);
    }

    #[test]
    fn rows_are_cut_at_top_level_only() {
        let r = split("INSERT INTO t (a, b) VALUES (1, 'x,)'), (2, f(3, 4)) RETURNING a;").unwrap();
        assert_eq!(r.head, "INSERT INTO t (a, b) VALUES ");
        assert_eq!(r.rows, vec!["(1, 'x,)')", "(2, f(3, 4))"]);
        assert_eq!(r.tail, " RETURNING a");
        assert_eq!(r.statement(&[1]), "INSERT INTO t (a, b) VALUES (2, f(3, 4)) RETURNING a");
        assert_eq!(r.statement(&[0, 1]), "INSERT INTO t (a, b) VALUES (1, 'x,)'), (2, f(3, 4)) RETURNING a");
    }

    #[test]
    fn quotes_comments_and_dollar_quotes_hide_parentheses() {
        let r = split("insert into t values (E'a\\')', \"q)\"), ($$)$$, /* ) */ 2), ($x$ ( $x$, $1) ON CONFLICT (a) DO NOTHING").unwrap();
        assert_eq!(r.rows, vec!["(E'a\\')', \"q)\")", "($$)$$, /* ) */ 2)", "($x$ ( $x$, $1)"]);
        assert_eq!(r.tail, " ON CONFLICT (a) DO NOTHING");
        let r = split("INSERT INTO t VALUES ('it''s', 1),(2,3)").unwrap();
        assert_eq!(r.rows, vec!["('it''s', 1)", "(2,3)"]);
    }

    #[test]
    fn comments_between_rows_belong_to_none() {
        let r = split("/* rows */ INSERT INTO t VALUES -- (0)\r(1), /* ), ( */ (2) -- two\r, (3) /* a /* b */ c */ ON CONFLICT DO NOTHING; -- end").unwrap();
        assert_eq!(r.rows, vec!["(1)", "(2)", "(3)"]);
        assert_eq!(r.statement(&[1]), "/* rows */ INSERT INTO t VALUES -- (0)\r(2) /* a /* b */ c */ ON CONFLICT DO NOTHING; -- end");
        // A line ends at a carriage return, also in a row.
        assert_eq!(split("INSERT INTO t VALUES (1 -- ), (9)\r), (2)").unwrap().rows, vec!["(1 -- ), (9)\r)", "(2)"]);
        for sql in ["INSERT INTO t VALUES (1), (2) /* open", "INSERT INTO t VALUES (1), (2); DELETE FROM t", "INSERT INTO t VALUES (1), (2) RETURNING 'a"] {
            assert_eq!(split(sql), None, "{sql}");
        }
        assert_eq!(renumber("SELECT $3 -- $4\r, $5 /* /* */ $6 */").unwrap(), ("SELECT $1 -- $4\r, $2 /* /* */ $6 */".to_string(), vec![3, 5]));
    }

    #[test]
    fn one_statement_is_read_without_its_comments() {
        for (sql, is) in [
            ("COMMIT", Some("COMMIT")),
            (" ; /* a */ COMMIT/* b */ ; ; -- c", Some("COMMIT")),
            ("-- a\rCOMMIT", Some("COMMIT")),
            ("-- a COMMIT", Some("")),
            ("/* /* */ COMMIT */ ROLLBACK", Some("ROLLBACK")),
            ("DROP/* c */ROLE\n\t r", Some("DROP ROLE r")),
            ("SET a = 'x;  --y' ;", Some("SET a = 'x;  --y'")),
            ("SET a = E'\\';  ' -- y\r", Some("SET a = E'\\';  '")),
            ("SELECT \"a  ;b\",  $q$ ;  $q$", Some("SELECT \"a  ;b\", $q$ ;  $q$")),
            ("SELECT 'a' -- c\n 'b'", Some("SELECT 'a'\n'b'")),
            ("SELECT 'é'  , é ", Some("SELECT 'é' , é")),
            ("SET LOCAL\"a.b\"TO 1", Some("SET LOCAL \"a.b\" TO 1")),
            ("SELECT U&'\\' ; ", Some("SELECT U&'\\'")),
            ("BEGIN; COMMIT", None),
            ("BEGIN; 'x'", None),
            ("BEGIN -- a\r; COMMIT", None),
            ("COMMIT /* open", None),
            ("COMMIT /* /* */", None),
            ("SET a = 'open", None),
            ("SET a = \"open", None),
            ("SET a = $x$ open $$", None),
        ] {
            assert_eq!(one(sql).as_deref(), is, "{sql:?}");
        }
        let read = |sql: &'static str| words(sql).map(|(_, w)| w).collect::<Vec<_>>();
        assert_eq!(read("a 'b' \"c\" /* d */ -- e\rf $$g$$ $x$h$x$ i"), ["a", "f", "i"]);
        assert_eq!(find("\"a(\" /* ( */ (", b'('), Some(13));
        let read = |sql: &'static str| words_in_quotes_too(sql).collect::<Vec<_>>();
        assert_eq!(read("a 'b -- c' /* 'd */ \"e\" -- f\r$x$ g /* h $x$ 'open i"), ["a", "b", "c", "e", "x", "g", "h", "x", "open", "i"]);
        let read = |sql: &'static str| statements(sql).collect::<Vec<_>>();
        assert_eq!(read("a ';' -- ;\r;$$ ; $$ /* ; */; "), ["a ';' -- ;\r", "$$ ; $$ /* ; */", " "]);
    }

    #[test]
    fn a_backslash_that_would_be_an_escape_is_found() {
        let found = backslash_in_plain_string;
        for sql in ["DELETE FROM t WHERE s = 'a\\' OR true; --'", "SELECT 'a', 'b\\n'", "DO $$ BEGIN PERFORM 'a\\'; END $$", "SELECT $a$ $b$ '\\' $b$ $a$", "SELECT 1 -- c\r, '\\'"] {
            assert!(found(sql), "{sql}");
        }
        assert_eq!((literal("it's"), literal("a\\'")), ("'it''s'".to_string(), "E'a\\\\'''".to_string()));
        for sql in ["SELECT 'a'", "SELECT E'a\\n', e'\\''", "SELECT 1 -- 'a\\'\n", "SELECT 1 /* 'a\\' */", "DO $$ BEGIN PERFORM E'a\\n'; END $$", "SELECT \"a\\b\""] {
            assert!(!found(sql), "{sql}");
        }
    }

    #[test]
    fn other_inserts_are_not_split() {
        assert_eq!(split("INSERT INTO t VALUES (1)"), None);
        assert_eq!(split("INSERT INTO t DEFAULT VALUES"), None);
        assert_eq!(split("INSERT INTO t SELECT * FROM (VALUES (1), (2)) v"), None);
        assert_eq!(split("WITH x AS (SELECT 1) INSERT INTO t VALUES (1), (2)"), None);
        assert_eq!(split("UPDATE t SET a = 1"), None);
        assert_eq!(split("INSERT INTO t VALUES (1), (2"), None);
    }
}

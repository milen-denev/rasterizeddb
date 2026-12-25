//! Which database a statement is about. A session here belongs to one
//! database, where MySQL's may name any (`other.t`). A statement that names
//! another one is run in that database by the session (`Session::statement`);
//! one that names two at once, or one that does not exist, is refused. It was
//! run on the current database's table of the same name, whatever the
//! qualifier said: `DROP TABLE other.t` dropped this database's `t`.

use super::lex::{Tok, Token, matching_paren};
use super::translate::MyError;

/// MySQL's own databases: views this front end makes for the current
/// database, never one of the catalogue's.
pub(crate) fn is_system(name: &str) -> bool {
    ["information_schema", "mysql", "performance_schema", "sys"].iter().any(|s| name.eq_ignore_ascii_case(s))
}

fn upper(tokens: &[Token], i: usize) -> String {
    tokens.get(i).and_then(|t| t.upper()).unwrap_or_default()
}

/// A relation a statement names: its database, when it is written, and its
/// own name.
#[derive(Debug, PartialEq)]
struct Named {
    database: Option<String>,
    name: String,
}

/// What a parenthesis depth of the statement is in.
#[derive(Clone, Copy, Default)]
struct Level {
    /// A SELECT, DELETE or SHOW was read here: a `FROM` starts relations
    /// (`EXTRACT(YEAR FROM t.d)` and `TRIM(x FROM t.c)` do not).
    query: bool,
    /// In a list of relations: a comma starts the next one.
    list: bool,
}

/// Words between the one that starts a relation and the relation.
const BEFORE_NAME: &[&str] = &["IF", "NOT", "EXISTS", "ONLY", "LATERAL", "LOW_PRIORITY", "QUICK", "IGNORE", "DELAYED", "HIGH_PRIORITY"];

/// Words that end a list of relations.
const ENDS_LIST: &[&str] = &["WHERE", "SET", "GROUP", "ORDER", "HAVING", "LIMIT", "VALUES", "VALUE", "SELECT", "WINDOW", "FOR", "LOCK", "UNION", "EXCEPT", "INTERSECT"];

/// The relations of a statement, where a relation's name stands: never a
/// column's qualifier, so a table and a database of one name are told apart.
fn relations(tokens: &[Token]) -> Vec<Named> {
    let head = upper(tokens, 0);
    let second = upper(tokens, 1);
    let mut out: Vec<Named> = Vec::new();
    // The name at `i` (past `BEFORE_NAME`), and the index after it.
    let name_at = |mut i: usize| -> Option<(Named, usize)> {
        while matches!(&tokens.get(i)?.tok, Tok::Word(w) if BEFORE_NAME.iter().any(|b| w.eq_ignore_ascii_case(b))) {
            i += 1;
        }
        let first = tokens.get(i)?.ident()?.to_string();
        if tokens.get(i + 1).is_some_and(|t| t.is_op(".")) {
            // `db.t`, or `t.*` as a DELETE's target.
            return Some(match tokens.get(i + 2) {
                Some(t) if t.ident().is_some() => {
                    (Named { database: Some(first), name: t.ident().unwrap_or_default().to_string() }, i + 3)
                }
                _ => (Named { database: None, name: first }, i + 3),
            });
        }
        // `f(…)`: a function's rows, not a table, unless a column list
        // follows a write's or a definition's target.
        Some((Named { database: None, name: first }, i + 1))
    };
    // A routine's or an event's statement is about the name alone: its body
    // is run later, a statement at a time.
    if matches!(head.as_str(), "CREATE" | "DROP" | "ALTER") {
        // The first kind of object named: a table called `event` is a table.
        let object = (1..tokens.len().min(12)).find(|&k| {
            matches!(
                upper(tokens, k).as_str(),
                "TABLE" | "VIEW" | "INDEX" | "USER" | "DATABASE" | "SCHEMA" | "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT"
            )
        });
        if let Some(k) = object
            && matches!(upper(tokens, k).as_str(), "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT")
        {
            out.extend(name_at(k + 1).map(|(n, _)| n));
            return out;
        }
    }
    if head == "CALL" {
        out.extend(name_at(1).map(|(n, _)| n));
        return out;
    }
    let index_ddl = matches!(head.as_str(), "CREATE" | "DROP") && (1..4).any(|k| upper(tokens, k) == "INDEX");
    let create_table = head == "CREATE" && (second == "TABLE" || second == "TEMPORARY");
    let mut selected = false;
    let mut levels = vec![Level::default()];
    // Whether a relation's name stands next.
    let mut expects = matches!(head.as_str(), "TRUNCATE" | "UPDATE" | "INSERT" | "REPLACE" | "DELETE" | "DESCRIBE" | "DESC" | "EXPLAIN");
    let mut i = usize::from(expects);
    if expects {
        levels[0] = Level { query: head == "DELETE", list: matches!(head.as_str(), "UPDATE" | "DELETE") };
        // `TRUNCATE TABLE t`, `INSERT … INTO t`, `DELETE … FROM t`,
        // `EXPLAIN SELECT …`: the keyword after it starts the relation.
        while BEFORE_NAME.contains(&upper(tokens, i).as_str()) {
            i += 1;
        }
        if matches!(upper(tokens, i).as_str(), "TABLE" | "INTO" | "FROM" | "SELECT" | "WITH" | "FORMAT" | "ANALYZE" | "EXTENDED" | "PARTITIONS" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE") {
            expects = false;
        }
    }
    let explained = matches!(head.as_str(), "DESCRIBE" | "DESC" | "EXPLAIN");
    let deletes = explained || head == "DELETE";
    while i < tokens.len() {
        let t = &tokens[i];
        if t.is_op("(") {
            let relation = expects;
            levels.push(Level { query: false, list: relation });
            expects = relation;
            i += 1;
            continue;
        }
        if t.is_op(")") {
            if levels.len() > 1 {
                levels.pop();
            }
            expects = false;
            i += 1;
            continue;
        }
        let depth = levels.len();
        let level = levels.last_mut().expect("never empty");
        if t.is_op(",") {
            expects = level.list;
            i += 1;
            continue;
        }
        let word = t.upper().unwrap_or_default();
        if expects && !matches!(word.as_str(), "SELECT" | "WITH" | "FROM") {
            expects = false;
            if let Some((named, after)) = name_at(i) {
                let function = named.database.is_none()
                    && level.query
                    && tokens.get(after).is_some_and(|p| p.is_op("("));
                if !function {
                    out.push(named);
                }
                i = after;
                continue;
            }
            i += 1;
            continue;
        }
        match word.as_str() {
            "SELECT" | "DELETE" | "SHOW" => {
                level.query = true;
                level.list = false;
                selected |= word == "SELECT";
                // An explained `DELETE t FROM …` starts as the statement does.
                expects = word == "DELETE" && explained && upper(tokens, i + 1) != "FROM";
            }
            "FROM" if level.query => {
                // `DELETE a FROM db.t a`: what stands before is a name of the
                // list, often an alias, not a relation of its own.
                if depth == 1 && deletes && !selected {
                    out.retain(|n| n.database.is_some());
                }
                level.list = true;
                expects = true;
            }
            "JOIN" | "STRAIGHT_JOIN" if level.query || level.list => {
                level.list = true;
                expects = true;
            }
            // `DELETE FROM t USING other.t`; a join's `USING (…)` is columns.
            "USING" if head == "DELETE" && !tokens.get(i + 1).is_some_and(|p| p.is_op("(")) => {
                if depth == 1 {
                    out.retain(|n| n.database.is_some());
                }
                expects = true;
            }
            "INTO" if !tokens.get(i + 1).is_some_and(|n| n.is_word("OUTFILE") || n.is_word("DUMPFILE") || n.is_word("TABLE")) => {
                expects = tokens.get(i + 1).is_some_and(|n| n.ident().is_some());
            }
            // Behind a WITH; not a query's `FOR UPDATE`.
            "UPDATE" if explained && !selected && out.is_empty()
                || head == "WITH" && depth == 1 && upper(tokens, i - 1) != "FOR" =>
            {
                level.list = true;
                expects = true;
            }
            "INSERT" | "REPLACE" if explained && !selected && out.is_empty() && upper(tokens, i + 1) != "INTO" => expects = true,
            // Not a column of that name, which stands in parentheses or
            // after a SELECT.
            "TABLE" | "TABLES" | "VIEW" if depth == 1 && !selected => {
                level.list = !create_table;
                expects = true;
            }
            "REFERENCES" => expects = true,
            "TO" if head == "RENAME" => expects = true,
            "RENAME" if head == "ALTER" => {
                let mut at = i + 1;
                if matches!(upper(tokens, at).as_str(), "TO" | "AS") {
                    at += 1;
                }
                if !matches!(upper(tokens, at).as_str(), "COLUMN" | "INDEX" | "KEY") {
                    i = at;
                    expects = true;
                    continue;
                }
            }
            "ON" if index_ddl => expects = true,
            // `CREATE TABLE a LIKE b`, `CREATE TABLE a (LIKE b)`.
            "LIKE" if create_table && !selected && depth <= 2 && out.len() == 1 && (depth == 1 || tokens[i - 1].is_op("(")) => {
                expects = true;
            }
            w if ENDS_LIST.contains(&w) => level.list = false,
            _ => {}
        }
        // An ALTER's comma starts its next change, not a relation.
        if head == "ALTER" && word == "TABLE" {
            levels[0].list = false;
        }
        i += 1;
    }
    out
}

/// The names a `WITH` defines, which are no tables.
fn defined(tokens: &[Token]) -> Vec<String> {
    let mut out = Vec::new();
    // Where each `)` was opened: looked for from the `)` back, a long text
    // of them was read once for each.
    let mut opened = std::collections::HashMap::new();
    let mut open = Vec::new();
    for (k, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            open.push(k);
        } else if t.is_op(")") && let Some(o) = open.pop() {
            opened.insert(k, o);
        }
    }
    for k in 0..tokens.len() {
        let named = tokens[k].is_word("AS") && tokens.get(k + 1).is_some_and(|p| p.is_op("(")) && k > 0;
        if !named {
            continue;
        }
        // `x AS (`, `x (a, b) AS (`.
        let mut at = k - 1;
        if tokens[at].is_op(")") {
            let Some(&open) = opened.get(&at) else { continue };
            if open == 0 {
                continue;
            }
            at = open - 1;
        }
        out.extend(tokens[at].ident().map(str::to_lowercase));
    }
    out
}

/// Columns of `information_schema` (and `mysql.db`) that hold a database's
/// name.
const DATABASE_COLUMNS: &[&str] = &[
    "table_schema", "schema_name", "constraint_schema", "routine_schema", "trigger_schema", "event_schema", "event_object_schema", "index_schema",
];

/// The databases an `information_schema` read is filtered by: the strings a
/// [`DATABASE_COLUMNS`] column is compared with (`= 'a'`, `IN ('a', 'b')`,
/// `LIKE 'a'`).
fn filtered_by(tokens: &[Token]) -> Vec<String> {
    let text = |t: Option<&Token>| match t.map(|t| &t.tok) {
        Some(Tok::Str(s)) => Some(String::from_utf8_lossy(s).into_owned()),
        _ => None,
    };
    let mut out = Vec::new();
    for k in 0..tokens.len() {
        if !tokens[k].ident().is_some_and(|w| DATABASE_COLUMNS.iter().any(|c| w.eq_ignore_ascii_case(c))) {
            continue;
        }
        let mut at = k + 1;
        if tokens.get(at).is_some_and(|t| t.is_word("COLLATE")) {
            at += 2;
        }
        if tokens.get(at).is_some_and(|t| t.is_op("=")) {
            at += 1;
            if tokens.get(at).is_some_and(|t| t.is_word("BINARY")) {
                at += 1;
            }
            out.extend(text(tokens.get(at)));
        } else if tokens.get(at).is_some_and(|t| t.is_word("LIKE")) {
            out.extend(text(tokens.get(at + 1)).map(|p| p.replace("\\_", "_").replace("\\%", "%")));
        } else if tokens.get(at).is_some_and(|t| t.is_word("IN")) && tokens.get(at + 1).is_some_and(|p| p.is_op("(")) {
            let end = matching_paren(tokens, at + 1).unwrap_or(tokens.len());
            out.extend((at + 2..end).filter_map(|j| text(tokens.get(j))));
        }
        // `'a' = table_schema`, a qualifier before the column stepped over.
        let start = if k >= 2 && tokens[k - 1].is_op(".") { k - 2 } else { k };
        if start >= 2 && tokens[start - 1].is_op("=") {
            out.extend(text(tokens.get(start - 2)));
        }
    }
    out
}

/// Whether an `information_schema` read is filtered by a `?`, whose value
/// says which database it is about: such a statement is translated again at
/// each execute.
pub(crate) fn filtered_by_parameter(tokens: &[Token]) -> bool {
    if !tokens.iter().any(|t| t.ident().is_some_and(|w| w.eq_ignore_ascii_case("information_schema"))) {
        return false;
    }
    (0..tokens.len()).any(|k| {
        tokens[k].ident().is_some_and(|w| DATABASE_COLUMNS.iter().any(|c| w.eq_ignore_ascii_case(c)))
            && tokens[k + 1..].iter().take(4).any(|t| matches!(t.tok, Tok::Param(_)))
    })
}

/// The `FROM db` of a SHOW: `SHOW TABLES FROM db`, `SHOW COLUMNS FROM t FROM
/// db` (which outranks `db.t`), and the relation it names.
fn shown(tokens: &[Token]) -> (Option<String>, Option<Named>) {
    let mut i = 1;
    while matches!(upper(tokens, i).as_str(), "FULL" | "EXTENDED" | "GLOBAL" | "SESSION" | "LOCAL") {
        i += 1;
    }
    let from = |i: usize| matches!(upper(tokens, i).as_str(), "FROM" | "IN");
    let relation_at = |i: usize| -> Option<(Named, usize)> {
        let first = tokens.get(i)?.ident()?.to_string();
        if tokens.get(i + 1).is_some_and(|t| t.is_op(".")) {
            let name = tokens.get(i + 2)?.ident()?.to_string();
            return Some((Named { database: Some(first), name }, i + 3));
        }
        Some((Named { database: None, name: first }, i + 1))
    };
    match upper(tokens, i).as_str() {
        "TABLES" | "TRIGGERS" | "EVENTS" if from(i + 1) => (tokens.get(i + 2).and_then(|t| t.ident()).map(str::to_string), None),
        "TABLE" | "OPEN" if from(i + 2) => (tokens.get(i + 3).and_then(|t| t.ident()).map(str::to_string), None),
        "COLUMNS" | "FIELDS" | "INDEX" | "INDEXES" | "KEYS" if from(i + 1) => match relation_at(i + 2) {
            Some((named, after)) if from(after) => (tokens.get(after + 1).and_then(|t| t.ident()).map(str::to_string), Some(named)),
            Some((named, _)) => (None, Some(named)),
            None => (None, None),
        },
        "CREATE" if !matches!(upper(tokens, i + 1).as_str(), "DATABASE" | "SCHEMA" | "USER") => (None, relation_at(i + 2).map(|(n, _)| n)),
        _ => (None, None),
    }
}

/// The databases of the functions a statement calls by a qualified name
/// (`other.f(1)`). A routine's body is not looked into.
fn functions<'a>(tokens: &'a [Token]) -> impl Iterator<Item = &'a str> + 'a {
    let routine = matches!(upper(tokens, 0).as_str(), "CREATE" | "DROP" | "ALTER")
        && (1..tokens.len().min(12)).any(|k| matches!(upper(tokens, k).as_str(), "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT"));
    let end = if routine { 0 } else { tokens.len().saturating_sub(3) };
    (0..end).filter_map(move |k| {
        let call = tokens[k + 1].is_op(".") && tokens[k + 3].is_op("(") && tokens[k + 2].ident().is_some();
        let bare = k == 0 || !tokens[k - 1].is_op(".");
        tokens[k].ident().filter(|_| call && bare)
    })
}

/// Refuses what a statement does with a name in one of MySQL's own
/// databases (`system`): nothing is written there (1044), and only the views
/// this front end has are read (1146, 1109). The name alone would reach the
/// session's own table: `DROP TABLE mysql.orders` dropped `orders`.
fn system_refusal(head: &str, first: bool, system: &str, name: &str) -> Option<MyError> {
    let written = match head {
        "DROP" | "ALTER" | "TRUNCATE" | "RENAME" => true,
        "CREATE" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "LOAD" => first,
        _ => false,
    };
    if written {
        return Some(MyError::new(1044, "42000", format!("Access denied to database '{system}': it holds this server's views only")));
    }
    if head == "CALL" {
        return Some(MyError::new(1305, "42000", format!("PROCEDURE {system}.{name} does not exist")));
    }
    // Their answers are rows about each table, a missing one among them.
    if name.is_empty() || matches!(head, "ANALYZE" | "CHECK" | "CHECKSUM" | "OPTIMIZE" | "REPAIR") || super::conn::system_views::known(system, name) {
        return None;
    }
    Some(if system.eq_ignore_ascii_case("information_schema") {
        MyError::new(1109, "42S02", format!("Unknown table '{}' in information_schema", name.to_uppercase()))
    } else {
        MyError::new(1146, "42S02", format!("Table '{system}.{name}' doesn't exist"))
    })
}

/// The catalogue's name of a database, as written or in lower case: MySQL's
/// names do not fold here, but a lower-cased one is what `USE` opens.
fn existing(name: &str, exists: &dyn Fn(&str) -> bool) -> Option<String> {
    if exists(name) {
        return Some(name.to_string());
    }
    Some(name.to_lowercase()).filter(|lower| exists(lower))
}

pub(crate) fn unknown(database: &str) -> MyError {
    MyError::new(1049, "42000", format!("Unknown database '{database}'"))
}

/// The database a statement of a session in `current` is about, when that is
/// another one: `Ok(None)` for the session's own. `exists` answers for the
/// databases of the server.
pub(crate) fn home(tokens: &[Token], current: &str, exists: &dyn Fn(&str) -> bool) -> Result<Option<String>, MyError> {
    let head = upper(tokens, 0);
    // Nothing is qualified in most statements: one look at the tokens.
    if head != "SHOW" && !tokens.iter().any(|t| t.is_op(".")) {
        return Ok(None);
    }
    let system = tokens.iter().any(|t| t.ident().is_some_and(is_system));
    if matches!(head.as_str(), "GRANT" | "REVOKE" | "SET" | "USE" | "KILL" | "PREPARE" | "FLUSH" | "COMMIT" | "BEGIN" | "START") && !(head == "SET" && tokens.iter().any(|t| t.is_word("FROM"))) {
        return Ok(None);
    }
    let mut named: Vec<Named> = Vec::new();
    if head == "SHOW" {
        let (database, relation) = shown(tokens);
        match database {
            Some(d) => named.push(Named { database: Some(d), name: relation.map(|r| r.name).unwrap_or_default() }),
            None => named.extend(relation),
        }
    } else {
        named = relations(tokens);
    }
    let ctes = if tokens.iter().any(|t| t.is_word("WITH")) { defined(tokens) } else { Vec::new() };
    let mut other: Option<String> = None;
    let mut own = false;
    for (k, n) in named.iter().enumerate() {
        match &n.database {
            Some(d) if d.eq_ignore_ascii_case(current) => own = true,
            Some(d) if is_system(d) => {
                if let Some(e) = system_refusal(&head, k == 0, d, &n.name) {
                    return Err(e);
                }
            }
            Some(d) => join(&mut other, existing(d, exists).ok_or_else(|| unknown(d))?)?,
            None if n.name.eq_ignore_ascii_case("dual") || ctes.contains(&n.name.to_lowercase()) => {}
            None => own = true,
        }
    }
    // `other.f(1)` runs that database's function; a qualifier that is no
    // database is left to the engine.
    for d in functions(tokens).filter(|d| !is_system(d) && !d.eq_ignore_ascii_case(current)) {
        if let Some(database) = existing(d, exists) {
            join(&mut other, database)?;
        }
    }
    if let Some(other) = other {
        if own {
            return Err(two_databases(current, &other));
        }
        return Ok(Some(other));
    }
    if own || !system {
        return Ok(None);
    }
    let filters = filtered_by(tokens);
    if filters.iter().any(|f| f.eq_ignore_ascii_case(current)) {
        return Ok(None);
    }
    Ok(filters.into_iter().find(|f| exists(f)))
}

/// Adds a database to the one a statement is about.
fn join(other: &mut Option<String>, database: String) -> Result<(), MyError> {
    match other {
        Some(o) if *o != database => Err(two_databases(o, &database)),
        _ => {
            *other = Some(database);
            Ok(())
        }
    }
}

fn two_databases(a: &str, b: &str) -> MyError {
    MyError::unsupported(format!("a statement over tables of two databases (`{a}` and `{b}`)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(sql: &str) -> Result<Option<String>, u16> {
        let tokens = super::super::lex::lex(sql.as_bytes(), Default::default()).unwrap();
        home(&tokens, "tri_a", &|d| ["tri_a", "tri_b", "tri_c", "t"].contains(&d)).map_err(|e| e.code)
    }

    /// Every kind of statement with `other.t` is about the other database.
    /// Mutations: a keyword left out of `relations`, which sends the
    /// statement to the current database's table.
    #[test]
    fn a_qualified_name_says_the_database() {
        let b = Ok(Some("tri_b".to_string()));
        for sql in [
            "SELECT v FROM tri_b.t",
            "SELECT * FROM `tri_b`.`t` x, tri_b.u WHERE x.id = u.id",
            "SELECT x.v FROM tri_b.t x JOIN tri_b.u y ON x.id = y.id",
            "SELECT x.v FROM tri_b.t x LEFT JOIN tri_b.u y USING (id)",
            "SELECT (SELECT max(id) FROM tri_b.t) AS m",
            "SELECT * FROM (SELECT id FROM tri_b.t) d",
            "SELECT * FROM (tri_b.t a JOIN tri_b.u b ON a.id = b.id)",
            "SELECT id FROM tri_b.t UNION SELECT id FROM tri_b.u",
            "WITH w AS (SELECT id FROM tri_b.t) SELECT * FROM w",
            "WITH w AS (SELECT 1 AS id) UPDATE tri_b.t SET v = 'x' WHERE id IN (SELECT id FROM w)",
            "WITH w AS (SELECT 1 AS id) DELETE FROM tri_b.t WHERE id IN (SELECT id FROM w)",
            "INSERT INTO tri_b.t VALUES (2,'x')",
            "INSERT IGNORE tri_b.t (id, v) VALUES (2,'x')",
            "INSERT INTO tri_b.t (id) SELECT id FROM tri_b.u",
            "REPLACE INTO tri_b.t VALUES (2,'x')",
            "UPDATE tri_b.t SET v = 'x' WHERE id = 1",
            "UPDATE tri_b.t a, tri_b.u b SET a.v = b.v",
            "DELETE FROM tri_b.t WHERE id = 1",
            "DELETE FROM tri_b.t",
            "DELETE tri_b.t FROM tri_b.t JOIN tri_b.u ON t.id = u.id",
            "DELETE a FROM tri_b.t a JOIN tri_b.u b ON a.id = b.id",
            "DELETE a, b FROM tri_b.t a JOIN tri_b.u b USING (id)",
            "DELETE FROM a USING tri_b.t a JOIN tri_b.u b ON a.id = b.id",
            "SELECT tri_b.f(1)",
            "SELECT x.id, tri_b.f(x.id) FROM tri_b.t x",
            "ALTER TABLE tri_b.t ADD COLUMN z INT",
            "ALTER TABLE tri_b.t RENAME TO tri_b.t2",
            "TRUNCATE TABLE tri_b.t",
            "TRUNCATE tri_b.t",
            "DROP TABLE tri_b.t",
            "DROP TABLE tri_b.event",
            "CREATE TABLE tri_b.log (tables INT, view VARCHAR(5))",
            "DROP TABLE IF EXISTS tri_b.t, tri_b.u",
            "DROP VIEW IF EXISTS tri_b.v",
            "CREATE TABLE tri_b.n (id INT)",
            "CREATE TABLE IF NOT EXISTS tri_b.n (id INT, FOREIGN KEY (id) REFERENCES tri_b.t (id))",
            "CREATE VIEW tri_b.v AS SELECT id FROM tri_b.t",
            "CREATE INDEX i ON tri_b.t (v)",
            "DROP INDEX i ON tri_b.t",
            "RENAME TABLE tri_b.t TO tri_b.t3",
            "CREATE PROCEDURE tri_b.p() SELECT 1 FROM x",
            "DROP PROCEDURE IF EXISTS tri_b.p",
            "CALL tri_b.p(1)",
            "LOAD DATA LOCAL INFILE 'f' INTO TABLE tri_b.t",
            "LOCK TABLES tri_b.t WRITE",
            "CHECK TABLE tri_b.t",
            "DESCRIBE tri_b.t",
            "EXPLAIN SELECT * FROM tri_b.t",
            "EXPLAIN UPDATE tri_b.t SET v = 1",
            "SHOW FULL COLUMNS FROM `tri_b`.`t`",
            "SHOW COLUMNS FROM t FROM tri_b",
            "SHOW INDEX FROM t IN tri_b",
            "SHOW CREATE TABLE tri_b.t",
            "SHOW FULL TABLES FROM tri_b",
            "SHOW TABLE STATUS FROM tri_b LIKE 't'",
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'tri_b'",
            "SELECT 1 FROM information_schema.tables t WHERE t.TABLE_SCHEMA IN ('nope', 'tri_b')",
            "SELECT 1 FROM information_schema.tables WHERE 'tri_b' = table_schema",
        ] {
            assert_eq!(at(sql), b, "{sql}");
        }
    }

    /// The session's own database, a column's qualifier, a system view.
    /// Mutation: reading a column's `t.v` as a database named `t`.
    #[test]
    fn the_sessions_own_database_is_no_other() {
        for sql in [
            "SELECT t.id FROM t",
            "SELECT t.id FROM t WHERE t.id = 1 ORDER BY t.id, t.v",
            "SELECT EXTRACT(YEAR FROM t.d) FROM t",
            "SELECT tri_a.t.id FROM tri_a.t",
            "SELECT * FROM a JOIN b ON a.x = b.x",
            "INSERT INTO x SELECT t.id, t.v FROM t",
            "UPDATE t SET t.v = 1, t.w = t.v",
            "INSERT INTO t (id) VALUES (1) ON DUPLICATE KEY UPDATE v = t.v",
            "SELECT 1.5",
            "DROP TABLE event",
            "CREATE TABLE tri_a.event (tables INT, d INT, KEY (d))",
            "SHOW TABLES",
            "SHOW COLUMNS FROM t",
            "SELECT * FROM information_schema.tables WHERE table_schema = 'tri_a'",
            "SELECT * FROM information_schema.tables WHERE table_schema = DATABASE()",
            "SELECT schema_name FROM information_schema.schemata",
        ] {
            assert_eq!(at(sql), Ok(None), "{sql}");
        }
    }

    /// Unknown databases are 1049, two at once are refused. Mutation: an
    /// unknown qualifier left to the current database.
    #[test]
    fn unknown_and_mixed_databases_are_refused() {
        for sql in ["SELECT * FROM nodb.t", "DROP TABLE nodb.t", "SHOW TABLES FROM nodb", "INSERT INTO nodb.t VALUES (1)"] {
            assert_eq!(at(sql), Err(1049), "{sql}");
        }
        for sql in [
            "SELECT * FROM tri_b.t JOIN u ON t.id = u.id",
            "INSERT INTO tri_b.t SELECT * FROM t",
            "INSERT INTO t SELECT * FROM tri_b.t",
            "RENAME TABLE t TO tri_b.t",
            "SELECT * FROM tri_b.t, tri_c.t",
            "ALTER TABLE t RENAME tri_b.t",
            "CREATE TABLE x LIKE tri_b.t",
            "SELECT tri_b.f(id) FROM u",
            "DELETE a FROM t a JOIN tri_b.u b ON a.id = b.id",
            "DELETE FROM t WHERE id IN (SELECT id FROM tri_b.u)",
        ] {
            assert_eq!(at(sql), Err(1235), "{sql}");
        }
    }

    /// A name in one of MySQL's own databases is never the session's table
    /// of that name. Mutation: the qualifier skipped, which made `DROP TABLE
    /// mysql.t` drop `t`.
    #[test]
    fn mysqls_own_databases_are_not_the_sessions() {
        for sql in [
            "DROP TABLE mysql.t",
            "DROP TABLE t, sys.u",
            "TRUNCATE sys.t",
            "DELETE FROM performance_schema.t",
            "INSERT INTO mysql.user VALUES (1)",
            "UPDATE mysql.user SET plugin = ''",
            "CREATE TABLE information_schema.t (id INT)",
            "ALTER TABLE mysql.t ADD COLUMN x INT",
            "RENAME TABLE t TO mysql.t",
        ] {
            assert_eq!(at(sql), Err(1044), "{sql}");
        }
        for sql in [
            "SELECT * FROM performance_schema.t",
            "SELECT * FROM t JOIN mysql.func USING (id)",
            "SHOW COLUMNS FROM mysql.t",
            "SHOW COLUMNS FROM t FROM sys",
            "INSERT INTO t SELECT * FROM sys.t",
        ] {
            assert_eq!(at(sql), Err(1146), "{sql}");
        }
        assert_eq!(at("SELECT * FROM information_schema.t"), Err(1109));
        assert_eq!(at("CALL sys.p()"), Err(1305));
        for sql in [
            "SELECT User FROM mysql.user",
            "CREATE TABLE x AS SELECT * FROM information_schema.TABLES",
            "SHOW TABLES FROM mysql",
            "SHOW COLUMNS FROM information_schema.columns",
        ] {
            assert_eq!(at(sql), Ok(None), "{sql}");
        }
    }

    #[test]
    fn a_schema_bound_later_is_seen() {
        let lex = |sql: &str| super::super::lex::lex(sql.as_bytes(), Default::default()).unwrap();
        assert!(filtered_by_parameter(&lex("SELECT 1 FROM information_schema.tables WHERE table_schema = ?")));
        assert!(!filtered_by_parameter(&lex("SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE()")));
        assert!(!filtered_by_parameter(&lex("SELECT 1 FROM t WHERE table_schema = ?")));
    }
}

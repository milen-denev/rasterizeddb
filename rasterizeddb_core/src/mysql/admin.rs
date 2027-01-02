//! Statements about the session rather than the data: `SET`, `SHOW`, `USE`,
//! `KILL`, transaction control, and the system variables connectors read
//! when they connect.

use std::collections::BTreeMap;

use super::lex::{Tok, Token, split_commas};
use super::translate::{MyError, Value, find_top};

/// What a session statement asks for.
#[derive(Debug)]
pub(crate) enum Action {
    /// Run through the translator and the engine.
    Data,
    /// Answer OK and do nothing.
    Ok,
    Use(String),
    Begin {
        read_only: Option<bool>,
        isolation: Option<String>,
    },
    Commit {
        chain: bool,
    },
    Rollback {
        chain: bool,
    },
    /// SAVEPOINT / RELEASE / ROLLBACK TO: sent as written.
    Savepoint(String),
    Set(Vec<Assignment>),
    /// `SET TRANSACTION …`: the next transaction (`session` false) or every
    /// later one.
    SetTransaction {
        session: bool,
        isolation: Option<String>,
        read_only: Option<bool>,
    },
    Show(Show),
    Kill {
        id: u32,
        query_only: bool,
    },
    /// `ALTER DATABASE [db] [DEFAULT] CHARACTER SET x COLLATE y`: checked,
    /// and nothing to change (a column's collation is its own here).
    AlterDatabase {
        name: Option<String>,
        charsets: Vec<String>,
    },
    Error(MyError),
}

#[derive(Debug)]
pub(crate) enum Target {
    System(String),
    User(String),
    Names(String),
}

#[derive(Debug)]
pub(crate) struct Assignment {
    pub(crate) target: Target,
    pub(crate) value: Vec<Token>,
}

#[derive(Debug)]
pub(crate) enum Show {
    Databases,
    Tables {
        full: bool,
        database: Option<String>,
    },
    Columns {
        full: bool,
        table: String,
    },
    Index {
        table: String,
    },
    /// A table's, or a view's by either name.
    CreateTable {
        table: String,
        view: bool,
    },
    CreateDatabase {
        name: String,
    },
    Variables,
    Status,
    Warnings,
    CountWarnings,
    Engines,
    Charset,
    Collation,
    Processlist,
    Grants {
        /// `None` for the session's own.
        user: Option<String>,
    },
    /// CHECK / ANALYZE / OPTIMIZE / REPAIR TABLE.
    Maintain {
        op: &'static str,
        tables: Vec<String>,
    },
    TableStatus,
    /// A listing MySQL has and this server has nothing for.
    Empty(Vec<&'static str>),
}

/// A SHOW's LIKE pattern or WHERE condition.
#[derive(Debug, Default)]
pub(crate) struct Filter {
    pub(crate) like: Option<String>,
    pub(crate) condition: Option<Vec<Token>>,
    /// The database a SHOW names (`SHOW COLUMNS FROM t FROM db`), when it
    /// names one.
    pub(crate) database: Option<String>,
}

fn word(tokens: &[Token], i: usize) -> String {
    tokens.get(i).and_then(|t| t.upper()).unwrap_or_default()
}

fn ident(tokens: &[Token], i: usize) -> Option<String> {
    tokens.get(i).and_then(|t| t.ident()).map(|s| s.to_string())
}

/// `db.t` or `t`, from `i`: the table and the index after it.
fn table_at(tokens: &[Token], i: usize) -> Option<(String, usize)> {
    let first = ident(tokens, i)?;
    if tokens.get(i + 1).is_some_and(|t| t.is_op(".")) {
        let table = ident(tokens, i + 2)?;
        return Some((qualified(&first, table), i + 3));
    }
    // `SHOW COLUMNS FROM t FROM db`.
    if matches!(word(tokens, i + 1).as_str(), "FROM" | "IN")
        && let Some(database) = ident(tokens, i + 2)
    {
        return Some((qualified(&database, first), i + 3));
    }
    Some((first, i + 1))
}

/// A table of one of MySQL's own databases keeps its qualifier; another
/// database's runs there (`databases::home`).
fn qualified(database: &str, table: String) -> String {
    if super::databases::is_system(database) { format!("{database}.{table}") } else { table }
}

/// The tables of `ANALYZE TABLE a, db.b …`, from `i`.
fn tables_from(tokens: &[Token], mut i: usize) -> Vec<String> {
    let mut out = Vec::new();
    while let Some((table, next)) = table_at(tokens, i) {
        out.push(table);
        if !tokens.get(next).is_some_and(|t| t.is_op(",")) {
            break;
        }
        i = next + 1;
    }
    out
}

fn classify_alter_database(tokens: &[Token]) -> Action {
    const OPTIONS: &[&str] = &["DEFAULT", "CHARACTER", "CHARSET", "COLLATE", "ENCRYPTION", "READ"];
    let mut i = 2;
    let name = match tokens.get(i) {
        Some(t) if t.ident().is_some() && !OPTIONS.iter().any(|w| t.is_word(w)) => {
            i += 1;
            ident(tokens, 2)
        }
        _ => None,
    };
    let mut charsets = Vec::new();
    let mut any = false;
    while i < tokens.len() {
        if word(tokens, i) == "DEFAULT" {
            i += 1;
        }
        let option = word(tokens, i);
        i += match option.as_str() {
            "CHARACTER" if word(tokens, i + 1) == "SET" => 2,
            "CHARSET" | "COLLATE" | "ENCRYPTION" => 1,
            _ => return Action::Error(MyError::unsupported("ALTER DATABASE other than CHARACTER SET, COLLATE and ENCRYPTION")),
        };
        if tokens.get(i).is_some_and(|t| t.is_op("=")) {
            i += 1;
        }
        let Some(value) = tokens.get(i).map(set_word).filter(|v| !v.is_empty()) else {
            return Action::Error(MyError::syntax("ALTER DATABASE needs a value for its option"));
        };
        match option.as_str() {
            "ENCRYPTION" if value != "n" => return Action::Error(MyError::unsupported("ENCRYPTION of one database")),
            "ENCRYPTION" => {}
            // A collation's name starts with its character set.
            "COLLATE" => charsets.push(value.split('_').next().unwrap_or("").to_string()),
            _ => charsets.push(value),
        }
        any = true;
        i += 1;
    }
    if !any {
        return Action::Error(MyError::syntax("ALTER DATABASE needs an option"));
    }
    Action::AlterDatabase { name, charsets }
}

fn filter_from(tokens: &[Token], from: usize) -> Filter {
    let mut filter = Filter::default();
    if let Some(at) = find_top(tokens, from, &["LIKE"]) {
        if let Some(Tok::Str(s)) = tokens.get(at + 1).map(|t| &t.tok) {
            filter.like = Some(String::from_utf8_lossy(s).into_owned());
        }
    } else if let Some(at) = find_top(tokens, from, &["WHERE"]) {
        filter.condition = Some(tokens[at + 1..].to_vec());
    }
    filter
}

/// `FROM db` / `IN db` at `i`.
fn database_at(tokens: &[Token], i: usize) -> Option<String> {
    matches!(word(tokens, i).as_str(), "FROM" | "IN").then(|| ident(tokens, i + 1)).flatten()
}

fn isolation_of(tokens: &[Token], from: usize) -> Option<String> {
    let at = (from..tokens.len()).find(|&i| word(tokens, i) == "ISOLATION")?;
    let a = word(tokens, at + 2);
    let b = word(tokens, at + 3);
    Some(
        match (a.as_str(), b.as_str()) {
            ("READ", "UNCOMMITTED") => "READ UNCOMMITTED",
            ("READ", "COMMITTED") => "READ COMMITTED",
            ("REPEATABLE", "READ") => "REPEATABLE READ",
            ("SERIALIZABLE", _) => "SERIALIZABLE",
            _ => return None,
        }
        .to_string(),
    )
}

fn read_only_of(tokens: &[Token], from: usize) -> Option<bool> {
    (from..tokens.len()).find_map(|i| {
        if word(tokens, i) == "READ" {
            match word(tokens, i + 1).as_str() {
                "ONLY" => Some(true),
                "WRITE" => Some(false),
                _ => None,
            }
        } else {
            None
        }
    })
}

/// What a statement is, if it is about the session; `Action::Data` if it is
/// for the translator.
pub(crate) fn classify(tokens: &[Token]) -> (Action, Filter) {
    let head = word(tokens, 0);
    let none = Filter::default();
    match head.as_str() {
        "USE" => match ident(tokens, 1) {
            Some(db) => (Action::Use(db), none),
            None => (
                Action::Error(MyError::syntax("USE needs a database name")),
                none,
            ),
        },
        "BEGIN" if tokens.len() == 1 || word(tokens, 1) == "WORK" => (
            Action::Begin {
                read_only: None,
                isolation: None,
            },
            none,
        ),
        "START" if word(tokens, 1) == "TRANSACTION" => (
            Action::Begin {
                read_only: read_only_of(tokens, 2),
                isolation: None,
            },
            none,
        ),
        "COMMIT" => (
            Action::Commit {
                chain: tokens
                    .iter()
                    .enumerate()
                    .any(|(i, t)| t.is_word("CHAIN") && !word(tokens, i - 1).eq("NO")),
            },
            none,
        ),
        "ROLLBACK" if !tokens.iter().any(|t| t.is_word("TO")) => (
            Action::Rollback {
                chain: tokens
                    .iter()
                    .enumerate()
                    .any(|(i, t)| t.is_word("CHAIN") && !word(tokens, i - 1).eq("NO")),
            },
            none,
        ),
        "ROLLBACK" | "SAVEPOINT" | "RELEASE" => {
            // ROLLBACK [WORK] TO [SAVEPOINT] x, SAVEPOINT x, RELEASE SAVEPOINT x
            let name = tokens
                .last()
                .and_then(|t| t.ident())
                .unwrap_or("")
                .to_lowercase();
            let sql = match head.as_str() {
                "ROLLBACK" => format!(
                    "ROLLBACK TO SAVEPOINT {}",
                    super::translate::ident_sql(&name)
                ),
                "SAVEPOINT" => format!("SAVEPOINT {}", super::translate::ident_sql(&name)),
                _ => format!("RELEASE SAVEPOINT {}", super::translate::ident_sql(&name)),
            };
            (Action::Savepoint(sql), none)
        }
        "SET" => (classify_set(tokens), none),
        "SHOW" => classify_show(tokens),
        "DESCRIBE" | "DESC" | "EXPLAIN"
            if tokens.len() >= 2
                && !matches!(
                    word(tokens, 1).as_str(),
                    "SELECT"
                        | "INSERT"
                        | "UPDATE"
                        | "DELETE"
                        | "REPLACE"
                        | "WITH"
                        | "FORMAT"
                        | "EXTENDED"
                        | "ANALYZE"
                        | "PARTITIONS"
                ) =>
        {
            match table_at(tokens, 1) {
                Some((table, _)) => (Action::Show(Show::Columns { full: false, table }), none),
                None => (Action::Data, none),
            }
        }
        "KILL" => {
            let mut i = 1;
            let mut query_only = false;
            if word(tokens, 1) == "QUERY" {
                query_only = true;
                i = 2;
            } else if word(tokens, 1) == "CONNECTION" {
                i = 2;
            }
            match tokens.get(i).map(|t| &t.tok) {
                Some(Tok::Num(n)) => match n.parse() {
                    Ok(id) => (Action::Kill { id, query_only }, none),
                    Err(_) => (
                        Action::Error(MyError::new(
                            1094,
                            "HY000",
                            format!("Unknown thread id: {n}"),
                        )),
                        none,
                    ),
                },
                _ => (
                    Action::Error(MyError::syntax("KILL needs a connection id")),
                    none,
                ),
            }
        }
        "ANALYZE" | "OPTIMIZE" | "CHECK" | "REPAIR" => {
            let at = 1 + usize::from(matches!(word(tokens, 1).as_str(), "LOCAL" | "NO_WRITE_TO_BINLOG"));
            let tables = if word(tokens, at) == "TABLE" { tables_from(tokens, at + 1) } else { Vec::new() };
            if tables.is_empty() {
                return (Action::Error(MyError::syntax(format!("{head} needs TABLE and a table's name"))), none);
            }
            let op = match head.as_str() {
                "ANALYZE" => "analyze",
                "OPTIMIZE" => "optimize",
                "CHECK" => "check",
                _ => "repair",
            };
            (Action::Show(Show::Maintain { op, tables }), none)
        }
        "ALTER" if matches!(word(tokens, 1).as_str(), "DATABASE" | "SCHEMA") => (classify_alter_database(tokens), none),
        // Accepted and ignored: table locks (sessions isolate through
        // transactions here), caches and the binary log.
        "LOCK" | "UNLOCK" | "FLUSH" | "PURGE" | "RESET" => (Action::Ok, none),
        "DO" => (Action::Ok, none),
        "GRANT" | "REVOKE" => (
            Action::Error(MyError::unsupported(
                "GRANT and REVOKE in MySQL's form (use CREATE ROLE / ALTER ROLE)",
            )),
            none,
        ),
        // CALL and LOAD DATA are run by the session (conn.rs) before this;
        // here they are only classified for a prepared statement.
        "CALL" => (Action::Ok, none),
        "PREPARE" | "EXECUTE" | "DEALLOCATE" | "HANDLER" | "LOAD" | "XA" => {
            (Action::Error(MyError::unsupported(head)), none)
        }
        _ => (Action::Data, none),
    }
}

fn classify_set(tokens: &[Token]) -> Action {
    let w1 = word(tokens, 1);
    // SET [SESSION|GLOBAL] TRANSACTION …
    let (scope_session, at) = match w1.as_str() {
        "SESSION" | "LOCAL" => (true, 2),
        "GLOBAL" | "PERSIST" => (true, 2),
        _ => (false, 1),
    };
    if word(tokens, at) == "TRANSACTION" {
        return Action::SetTransaction {
            session: scope_session,
            isolation: isolation_of(tokens, at),
            read_only: read_only_of(tokens, at),
        };
    }
    if w1 == "PASSWORD" {
        return Action::Error(MyError::unsupported(
            "SET PASSWORD (use ALTER ROLE … PASSWORD)",
        ));
    }
    let mut assignments = Vec::new();
    for part in split_commas(&tokens[1..]) {
        let mut p = 0usize;
        let mut scope_seen = false;
        while matches!(
            word(&part, p).as_str(),
            "SESSION" | "LOCAL" | "GLOBAL" | "PERSIST" | "PERSIST_ONLY"
        ) {
            p += 1;
            scope_seen = true;
        }
        let _ = scope_seen;
        let first = match part.get(p) {
            Some(t) => t,
            None => return Action::Error(MyError::syntax("SET needs an assignment")),
        };
        // NAMES / CHARACTER SET / CHARSET
        if first.is_word("NAMES") {
            let cs = part.get(p + 1).map(set_word).unwrap_or_default();
            assignments.push(Assignment {
                target: Target::Names(cs),
                value: Vec::new(),
            });
            continue;
        }
        if first.is_word("CHARSET") || (first.is_word("CHARACTER") && word(&part, p + 1) == "SET") {
            let at = if first.is_word("CHARSET") {
                p + 1
            } else {
                p + 2
            };
            let cs = part.get(at).map(set_word).unwrap_or_default();
            assignments.push(Assignment {
                target: Target::Names(cs),
                value: Vec::new(),
            });
            continue;
        }
        let (target, eq) = match &first.tok {
            Tok::UserVar(name) => (Target::User(name.clone()), p + 1),
            Tok::SysVar(name) => (Target::System(name.clone()), p + 1),
            Tok::Word(name) | Tok::Quoted(name) => {
                // `session.x` / `@@session.x` spelled with a dot.
                if part.get(p + 1).is_some_and(|t| t.is_op(".")) {
                    match ident(&part, p + 2) {
                        Some(n) => (Target::System(n.to_lowercase()), p + 3),
                        None => {
                            return Action::Error(MyError::syntax("a variable name was expected"));
                        }
                    }
                } else {
                    (Target::System(name.to_lowercase()), p + 1)
                }
            }
            _ => return Action::Error(MyError::syntax("a variable name was expected")),
        };
        if !part.get(eq).is_some_and(|t| t.is_op("=") || t.is_op(":=")) {
            return Action::Error(MyError::syntax("SET needs '='"));
        }
        assignments.push(Assignment {
            target,
            value: part[eq + 1..].to_vec(),
        });
    }
    Action::Set(assignments)
}

fn set_word(t: &Token) -> String {
    match &t.tok {
        Tok::Word(w) | Tok::Quoted(w) => w.to_lowercase(),
        Tok::Str(s) => String::from_utf8_lossy(s).to_lowercase(),
        _ => String::new(),
    }
}

fn classify_show(tokens: &[Token]) -> (Action, Filter) {
    let mut i = 1usize;
    let mut full = false;
    // SHOW [FULL|EXTENDED] …, SHOW [GLOBAL|SESSION] VARIABLES
    loop {
        match word(tokens, i).as_str() {
            "FULL" => {
                full = true;
                i += 1;
            }
            "EXTENDED" | "GLOBAL" | "SESSION" | "LOCAL" => i += 1,
            _ => break,
        }
    }
    let what = word(tokens, i);
    let mut filter = filter_from(tokens, i);
    let show = match what.as_str() {
        "DATABASES" | "SCHEMAS" => Show::Databases,
        "TABLES" => {
            let database = if matches!(word(tokens, i + 1).as_str(), "FROM" | "IN") {
                ident(tokens, i + 2)
            } else {
                None
            };
            Show::Tables { full, database }
        }
        "COLUMNS" | "FIELDS" => {
            if !matches!(word(tokens, i + 1).as_str(), "FROM" | "IN") {
                return (
                    Action::Error(MyError::syntax("SHOW COLUMNS needs FROM table")),
                    filter,
                );
            }
            match table_at(tokens, i + 2) {
                Some((table, after)) => {
                    filter.database = database_at(tokens, i + 3).or_else(|| database_at(tokens, after));
                    Show::Columns { full, table }
                }
                None => {
                    return (
                        Action::Error(MyError::syntax("SHOW COLUMNS needs a table")),
                        filter,
                    );
                }
            }
        }
        "INDEX" | "INDEXES" | "KEYS" => match table_at(tokens, i + 2) {
            Some((table, after)) => {
                filter.database = database_at(tokens, i + 3).or_else(|| database_at(tokens, after));
                Show::Index { table }
            }
            None => {
                return (
                    Action::Error(MyError::syntax("SHOW INDEX needs a table")),
                    filter,
                );
            }
        },
        "CREATE" => match word(tokens, i + 1).as_str() {
            kind @ ("TABLE" | "VIEW") => match table_at(tokens, i + 2) {
                Some((table, _)) => Show::CreateTable { table, view: kind == "VIEW" },
                None => {
                    return (
                        Action::Error(MyError::syntax("SHOW CREATE TABLE needs a table")),
                        filter,
                    );
                }
            },
            "DATABASE" | "SCHEMA" => {
                let mut at = i + 2;
                if word(tokens, at) == "IF" {
                    at += 3;
                }
                match ident(tokens, at) {
                    Some(name) => Show::CreateDatabase { name },
                    None => {
                        return (
                            Action::Error(MyError::syntax("SHOW CREATE DATABASE needs a name")),
                            filter,
                        );
                    }
                }
            }
            other => {
                return (
                    Action::Error(MyError::unsupported(format!("SHOW CREATE {other}"))),
                    filter,
                );
            }
        },
        "VARIABLES" => Show::Variables,
        "STATUS" => Show::Status,
        "WARNINGS" | "ERRORS" => Show::Warnings,
        "COUNT" => Show::CountWarnings,
        "ENGINES" | "STORAGE" => Show::Engines,
        "CHARACTER" | "CHARSET" => Show::Charset,
        "COLLATION" => Show::Collation,
        "PROCESSLIST" => Show::Processlist,
        "GRANTS" => {
            let user = match (word(tokens, i + 1).as_str(), tokens.get(i + 2).map(|t| &t.tok)) {
                ("FOR", Some(Tok::Word(w))) if w.eq_ignore_ascii_case("CURRENT_USER") => None,
                ("FOR", Some(Tok::Word(w) | Tok::Quoted(w))) => Some(w.clone()),
                ("FOR", Some(Tok::Str(s))) => Some(String::from_utf8_lossy(s).into_owned()),
                ("FOR", _) => return (Action::Error(MyError::syntax("SHOW GRANTS FOR names an account")), filter),
                _ => None,
            };
            return (Action::Show(Show::Grants { user }), Filter::default());
        }
        "TABLE" if word(tokens, i + 1) == "STATUS" => {
            filter.database = database_at(tokens, i + 2);
            Show::TableStatus
        }
        "TRIGGERS" => Show::Empty(vec![
            "Trigger",
            "Event",
            "Table",
            "Statement",
            "Timing",
            "Created",
            "sql_mode",
            "Definer",
            "character_set_client",
            "collation_connection",
            "Database Collation",
        ]),
        "EVENTS" => Show::Empty(vec![
            "Db",
            "Name",
            "Definer",
            "Time zone",
            "Type",
            "Execute at",
            "Interval value",
            "Interval field",
            "Starts",
            "Ends",
            "Status",
            "Originator",
            "character_set_client",
            "collation_connection",
            "Database Collation",
        ]),
        "PLUGINS" => Show::Empty(vec!["Name", "Status", "Type", "Library", "License"]),
        "PROCEDURE" | "FUNCTION" => {
            Show::Empty(vec!["Db", "Name", "Type", "Definer", "Modified", "Created"])
        }
        "MASTER" | "BINARY" | "REPLICA" | "SLAVE" | "BINLOG" | "OPEN" | "PRIVILEGES"
        | "PROFILES" => Show::Empty(vec!["Value"]),
        other => {
            return (
                Action::Error(MyError::unsupported(format!("SHOW {other}"))),
                filter,
            );
        }
    };
    (Action::Show(show), filter)
}

/// MySQL's LIKE, case-insensitively (SHOW patterns are).
pub(crate) fn like_matches(pattern: &str, text: &str) -> bool {
    fn go(p: &[char], t: &[char]) -> bool {
        match p.first() {
            None => t.is_empty(),
            Some('%') => (0..=t.len()).any(|k| go(&p[1..], &t[k..])),
            Some('_') => !t.is_empty() && go(&p[1..], &t[1..]),
            Some('\\') if p.len() > 1 => t.first() == Some(&p[1]) && go(&p[2..], &t[1..]),
            Some(c) => t.first().is_some_and(|x| x.eq_ignore_ascii_case(c)) && go(&p[1..], &t[1..]),
        }
    }
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    go(&p, &t)
}

/// The variables a session starts with.
pub(crate) fn initial_variables(tls: bool, port: u16, max_connections: usize) -> BTreeMap<String, Value> {
    let s = |v: &str| Value::Str(v.to_string());
    let i = Value::Int;
    let mut m = BTreeMap::new();
    for (k, v) in [
        ("auto_increment_increment", i(1)),
        ("auto_increment_offset", i(1)),
        ("autocommit", i(1)),
        ("binlog_format", s("ROW")),
        ("character_set_client", s("utf8mb4")),
        ("character_set_connection", s("utf8mb4")),
        ("character_set_database", s("utf8mb4")),
        ("character_set_filesystem", s("binary")),
        ("character_set_results", s("utf8mb4")),
        ("character_set_server", s("utf8mb4")),
        ("character_set_system", s("utf8mb3")),
        ("collation_connection", s("utf8mb4_bin")),
        ("collation_database", s("utf8mb4_bin")),
        ("collation_server", s("utf8mb4_bin")),
        ("cte_max_recursion_depth", i(1000)),
        // What this server has not is off or empty, never an unknown
        // variable (1193) a tool stops at.
        ("basedir", s("")),
        ("datadir", s("")),
        ("default_authentication_plugin", s("caching_sha2_password")),
        ("disabled_storage_engines", s("")),
        ("event_scheduler", s("OFF")),
        ("general_log", i(0)),
        ("have_profiling", s("NO")),
        ("innodb_version", s(super::SERVER_VERSION)),
        ("log_bin_trust_function_creators", i(0)),
        ("max_connections", i(max_connections as i64)),
        ("max_user_connections", i(0)),
        ("partial_revokes", i(0)),
        ("profiling", i(0)),
        ("secure_file_priv", Value::Null),
        ("slow_query_log", i(0)),
        ("default_storage_engine", s("InnoDB")),
        ("default_week_format", i(0)),
        ("div_precision_increment", i(4)),
        ("explicit_defaults_for_timestamp", i(1)),
        ("foreign_key_checks", i(1)),
        ("group_concat_max_len", i(1024)),
        ("have_ssl", s(if tls { "YES" } else { "DISABLED" })),
        ("have_openssl", s(if tls { "YES" } else { "DISABLED" })),
        ("have_query_cache", s("NO")),
        ("init_connect", s("")),
        ("innodb_lock_wait_timeout", i(50)),
        ("interactive_timeout", i(28800)),
        ("license", s("GPL")),
        ("local_infile", i(1)),
        ("lock_wait_timeout", i(31536000)),
        ("log_bin", i(0)),
        ("lower_case_table_names", i(1)),
        (
            "max_allowed_packet",
            i(super::packet::MAX_ALLOWED_PACKET as i64),
        ),
        ("max_execution_time", i(0)),
        ("net_buffer_length", i(16384)),
        ("net_read_timeout", i(30)),
        ("net_write_timeout", i(60)),
        ("performance_schema", i(0)),
        ("port", i(port as i64)),
        ("protocol_version", i(10)),
        ("query_cache_size", i(0)),
        ("query_cache_type", s("OFF")),
        ("read_only", i(0)),
        ("require_secure_transport", i(0)),
        ("server_id", i(1)),
        ("session_track_schema", i(0)),
        ("session_track_state_change", i(0)),
        ("session_track_system_variables", s("")),
        ("session_track_transaction_info", s("OFF")),
        ("sql_auto_is_null", i(0)),
        (
            "sql_mode",
            s(
                "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION",
            ),
        ),
        ("sql_notes", i(1)),
        ("sql_quote_show_create", i(1)),
        ("sql_safe_updates", i(0)),
        (
            "sql_select_limit",
            Value::Str("18446744073709551615".into()),
        ),
        ("sql_warnings", i(0)),
        ("storage_engine", s("InnoDB")),
        ("super_read_only", i(0)),
        ("system_time_zone", s("UTC")),
        ("time_zone", s("SYSTEM")),
        ("transaction_isolation", s("READ-COMMITTED")),
        ("transaction_read_only", i(0)),
        ("tx_isolation", s("READ-COMMITTED")),
        ("tx_read_only", i(0)),
        ("unique_checks", i(1)),
        ("version", s(super::SERVER_VERSION)),
        ("version_comment", s("RasterizedDB (MySQL protocol)")),
        ("version_compile_machine", s(std::env::consts::ARCH)),
        ("version_compile_os", s(std::env::consts::OS)),
        ("wait_timeout", i(28800)),
    ] {
        m.insert(k.to_string(), v);
    }
    m
}

/// A value assigned to a boolean variable (`ON`, `1`, `'true'`) as 1 or 0.
pub(crate) fn as_switch(value: &Value) -> Option<i64> {
    match value {
        Value::Int(n) => Some((*n != 0) as i64),
        Value::Str(s) => match s.to_ascii_uppercase().as_str() {
            "ON" | "TRUE" | "1" | "YES" => Some(1),
            "OFF" | "FALSE" | "0" | "NO" => Some(0),
            _ => None,
        },
        Value::Null | Value::Num(_) => None,
    }
}

/// The isolation level a variable names (`READ-COMMITTED`), in the engine's
/// words.
pub(crate) fn isolation_words(value: &str) -> Option<&'static str> {
    Some(
        match value.to_ascii_uppercase().replace(['-', '_'], " ").as_str() {
            "READ UNCOMMITTED" => "READ UNCOMMITTED",
            "READ COMMITTED" => "READ COMMITTED",
            "REPEATABLE READ" => "REPEATABLE READ",
            "SERIALIZABLE" => "SERIALIZABLE",
            _ => return None,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::lex::{Mode, lex};

    fn classify_sql(sql: &str) -> Action {
        classify(&lex(sql.as_bytes(), Mode::default()).unwrap()).0
    }

    #[test]
    fn session_statements() {
        assert!(matches!(classify_sql("USE app"), Action::Use(db) if db == "app"));
        assert!(matches!(
            classify_sql("START TRANSACTION READ ONLY"),
            Action::Begin {
                read_only: Some(true),
                ..
            }
        ));
        assert!(matches!(
            classify_sql("COMMIT"),
            Action::Commit { chain: false }
        ));
        assert!(
            matches!(classify_sql("ROLLBACK TO SAVEPOINT a"), Action::Savepoint(s) if s == "ROLLBACK TO SAVEPOINT a")
        );
        assert!(
            matches!(classify_sql("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci"), Action::Set(a) if matches!(&a[0].target, Target::Names(n) if n == "utf8mb4"))
        );
        assert!(matches!(classify_sql("SET autocommit=0, @x = 1"), Action::Set(a) if a.len() == 2));
        assert!(matches!(
            classify_sql("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            Action::SetTransaction {
                session: true,
                isolation: Some(_),
                ..
            }
        ));
        assert!(matches!(
            classify_sql("SHOW FULL TABLES FROM app LIKE 'a%'"),
            Action::Show(Show::Tables {
                full: true,
                database: Some(_)
            })
        ));
        assert!(matches!(
            classify_sql("DESCRIBE t"),
            Action::Show(Show::Columns { .. })
        ));
        assert!(matches!(
            classify_sql("KILL QUERY 12"),
            Action::Kill {
                id: 12,
                query_only: true
            }
        ));
        assert!(matches!(classify_sql("SELECT 1"), Action::Data));
    }

    /// PostgreSQL's SET CONSTRAINTS is a syntax error, as in MySQL.
    #[test]
    fn set_constraints_is_refused() {
        for sql in ["SET CONSTRAINTS ALL DEFERRED", "SET CONSTRAINTS u IMMEDIATE"] {
            assert!(matches!(classify_sql(sql), Action::Error(e) if e.code == 1064), "{sql}");
        }
    }

    /// Mutations: ANALYZE answered OK without its rows, the second table of
    /// the list lost, `SHOW GRANTS FOR` answered with one's own.
    #[test]
    fn maintenance_grants_and_database_options() {
        assert!(matches!(classify_sql("ANALYZE LOCAL TABLE a, shop.b"), Action::Show(Show::Maintain { op: "analyze", tables }) if tables == ["a", "b"]));
        assert!(matches!(classify_sql("SHOW GRANTS FOR 'u'@'%'"), Action::Show(Show::Grants { user: Some(u) }) if u == "u"));
        assert!(matches!(classify_sql("SHOW GRANTS FOR CURRENT_USER()"), Action::Show(Show::Grants { user: None })));
        assert!(matches!(classify_sql("SHOW COLUMNS FROM TABLES FROM information_schema"), Action::Show(Show::Columns { table, .. }) if table == "information_schema.TABLES"));
        assert!(matches!(
            classify_sql("ALTER DATABASE shop DEFAULT COLLATE utf8mb4_bin"),
            Action::AlterDatabase { name: Some(n), charsets } if n == "shop" && charsets == ["utf8mb4"]
        ));
        assert!(matches!(classify_sql("ALTER DATABASE CHARACTER SET = latin1"), Action::AlterDatabase { name: None, charsets } if charsets == ["latin1"]));
        assert!(matches!(classify_sql("ALTER DATABASE shop READ ONLY = 1"), Action::Error(_)));
    }

    #[test]
    fn a_show_keeps_the_database_it_names() {
        let named = |sql: &str| classify(&lex(sql.as_bytes(), Mode::default()).unwrap()).1.database;
        assert_eq!(named("SHOW TABLE STATUS FROM `other` LIKE 'a%'").as_deref(), Some("other"));
        assert_eq!(named("SHOW FULL COLUMNS FROM t FROM other").as_deref(), Some("other"));
        assert_eq!(named("SHOW INDEX FROM t IN other").as_deref(), Some("other"));
        assert_eq!(named("SHOW COLUMNS FROM t"), None);
        assert_eq!(named("SHOW TABLE STATUS WHERE Name = 'x'"), None);
    }

    #[test]
    fn like_patterns() {
        assert!(like_matches("char%", "character_set_client"));
        assert!(like_matches("t_1", "TA1"));
        assert!(!like_matches("a%", "ba"));
    }
}

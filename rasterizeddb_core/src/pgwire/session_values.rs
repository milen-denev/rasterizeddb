//! What a statement reads of its session, as the literals they are for it:
//! `current_user`, `session_user`, `current_role`, `current_catalog`,
//! `current_database()`, `current_schemas(…)`, `pg_backend_pid()`,
//! `pg_is_in_recovery()`, `inet_client_addr()`, `inet_client_port()` and
//! `current_setting(…)`.
//!
//! Each was "column \"current_user\" does not exist" or "function … is not
//! supported yet": the row evaluator has no session to read. An ORM and a
//! pool ask for them as they connect (`SELECT current_database()`,
//! `current_setting('server_version_num')`), so they are read here, where the
//! session is, and put in the text before anything else reads it.
//!
//! A bare `user` is left alone: PostgreSQL reserves it, but a table here may
//! have a column created under that name, and reading the session's user in
//! place of that column would be a silent wrong answer.
//!
//! A value standing alone as a select item keeps PostgreSQL's column name
//! (`AS "current_user"`), which a client reading the row by name asks for.

use crate::core::rql::join::find_keyword;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, matching_close, skip_comment, skip_quoted};

/// The session a statement runs in.
pub(crate) struct Session<'a> {
    /// `current_user`: the role in effect, the one `SET ROLE` named.
    pub user: &'a str,
    /// `session_user`: the role the session logged in as.
    pub session_user: &'a str,
    /// Whether `user` is a superuser, who holds every privilege.
    pub superuser: bool,
    /// The ACL, for `has_…_privilege` and `pg_has_role`; `None` leaves
    /// them as written (the caller loads it only for a statement naming
    /// one, [`names_privilege_function`]).
    pub acl: Option<&'a [crate::core::rql::privileges::AclRow]>,
    /// Every role, and whether it is a superuser: read only where one is
    /// named that the ACL does not tell of ([`asks_of_a_named_role`]).
    pub roles: Option<&'a std::collections::HashMap<String, bool>>,
    /// What there is by a relation's name.
    pub relation: &'a dyn Fn(&str) -> Named,
    pub database: &'a str,
    pub backend_pid: i32,
    /// `txid_current()`: the session's transaction, or (outside one) the id
    /// the next transaction takes.
    pub xact: u64,
    /// A run-time parameter's value as `SHOW` reports it (`key` lowercase),
    /// `None` for one this server does not have.
    pub setting: &'a dyn Fn(&str) -> Option<String>,
    /// The session's cursors, asked for only by a statement on `pg_cursors`.
    pub cursors: &'a dyn Fn() -> Vec<super::cursors::Listed>,
    /// Its prepared statements, by one on `pg_prepared_statements`.
    pub prepared: &'a dyn Fn() -> Vec<super::sql_prepare::Listed>,
    /// The database's prepared transactions, for a statement on
    /// `pg_prepared_xacts`: transaction, global id, when, and by which role.
    pub prepared_xacts: &'a [(u64, String, Option<std::time::SystemTime>, Option<String>)],
    /// Whether the session's running statement is rewritten: only then may it
    /// be let read what its role may ([`slot_calls`]).
    #[cfg_attr(not(feature = "logical_replication"), allow(dead_code))]
    pub runs: bool,
}

/// What a privilege function is answered from.
#[derive(Clone, Default)]
pub(crate) struct Rights {
    pub acl: std::sync::Arc<Vec<crate::core::rql::privileges::AclRow>>,
    /// [`Session::roles`].
    pub roles: Option<std::sync::Arc<std::collections::HashMap<String, bool>>>,
}

/// What a relation's name stands for, to a privilege function.
pub(crate) enum Named {
    Missing,
    /// A table, with its columns.
    Table(Vec<String>),
    /// A view or a sequence.
    Other,
}

impl Session<'_> {
    /// Whether `user` may see what the sessions of a role do, as PostgreSQL
    /// asks: of its own, and of those whose rights it has.
    fn sees(&self) -> impl Fn(&str) -> bool + use<> {
        let mine = (!self.superuser).then(|| match self.acl {
            Some(acl) => crate::core::rql::privileges::roles_of(acl, self.user),
            None => vec![self.user.to_string()],
        });
        move |of| mine.as_ref().is_none_or(|mine| mine.iter().any(|r| r == of || r == "pg_read_all_stats" || r == "pg_monitor"))
    }
}

/// Whether `sql` may name a relation of the sessions, where whose rights the
/// role has decides what is shown ([`Session::sees`]).
pub(crate) fn names_sessions(sql: &str) -> bool {
    ["pg_stat_activity", "pg_stat_gssapi", "sessions"].iter().any(|name| contains_ignore_ascii_case(sql, name.as_bytes()))
}

impl Session<'_> {
    /// Whether it sees the sessions and locks of every database: a superuser
    /// no tenancy policy holds to its own. (In its own it sees every role's.)
    fn sees_every_database(&self) -> bool {
        crate::core::policy_hooks::sees_every_database(&crate::core::policy_hooks::SessionContext {
            role: self.user,
            database: self.database,
            protocol: "pgwire",
            superuser: self.superuser,
        })
    }
}

/// Whether `sql` names a session value that [`rewrite`] would put in it, or
/// asks `current_setting` for a parameter: what the native protocol hands to
/// a pgwire session rather than run without one (`NativeSession::
/// needs_session_path`).
pub(crate) fn names_any(sql: &str) -> bool {
    let nothing = |_: &str| None;
    let no_cursors = || Vec::new();
    let session = Session {
        user: "",
        session_user: "",
        superuser: false,
        acl: None,
        roles: None,
        relation: &|_| Named::Other,
        database: "",
        backend_pid: 0,
        xact: 0,
        setting: &nothing,
        cursors: &no_cursors,
        prepared: &|| Vec::new(),
        prepared_xacts: &[],
        runs: false,
    };
    names_privilege_function(sql) || !matches!(rewrite(sql, &session), Ok(None))
}

/// `sql` with stand-ins of the right types for the session's values: to
/// describe a view's query, which names them (`current_user`) and is put in
/// where no session is at hand. `None` when it names none.
pub(crate) fn stand_ins(sql: &str) -> Option<String> {
    with_stand_ins(|session| rewrite(sql, session).ok().flatten())
}

/// `sql` with the relations that read the session written out as they are
/// before it runs (`FROM version()`): what is checked of a text that has not
/// come so far. `None` when it names none.
pub(crate) fn relations_written_out(sql: &str) -> Option<String> {
    with_stand_ins(|session| from_session_relations(sql, session))
}

fn with_stand_ins(read: impl FnOnce(&Session) -> Option<String>) -> Option<String> {
    let empty = |_: &str| Some(String::new());
    let no_cursors = || Vec::new();
    let session = Session {
        user: "",
        session_user: "",
        superuser: true,
        acl: Some(&[]),
        roles: None,
        relation: &|_| Named::Other,
        database: "",
        backend_pid: 0,
        xact: 0,
        setting: &empty,
        cursors: &no_cursors,
        prepared: &|| Vec::new(),
        prepared_xacts: &[],
        runs: false,
    };
    read(&session)
}

/// The functions that read privileges, which [`rewrite`] answers when the
/// session's ACL is given.
const PRIVILEGE_FUNCTIONS: &[&str] = &[
    "has_table_privilege",
    "has_sequence_privilege",
    "has_function_privilege",
    "has_column_privilege",
    "has_database_privilege",
    "has_schema_privilege",
    "has_any_column_privilege",
    "pg_has_role",
];

/// Whether `sql` may call one of [`PRIVILEGE_FUNCTIONS`]: the caller loads
/// the ACL only then.
pub(crate) fn names_privilege_function(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, b"broker_read")
        || (contains_ignore_ascii_case(sql, b"_privilege") || contains_ignore_ascii_case(sql, b"pg_has_role"))
        && PRIVILEGE_FUNCTIONS.iter().any(|f| contains_ignore_ascii_case(sql, f.as_bytes()))
}

/// The calls of [`PRIVILEGE_FUNCTIONS`] in `sql`: each function, lowercased,
/// and its arguments.
fn privilege_calls(sql: &str) -> Vec<(String, Vec<&str>)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = sql[start..i].to_ascii_lowercase();
        if !PRIVILEGE_FUNCTIONS.contains(&word.as_str()) {
            continue;
        }
        let open = sql.len() - sql[i..].trim_start().len();
        if let Some(close) = (bytes.get(open) == Some(&b'(')).then(|| matching_close(sql, open)).flatten() {
            let args = crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',').into_iter().map(str::trim).collect();
            out.push((word, args));
        }
    }
    out
}

/// How many arguments `function` takes without the optional role before them.
fn arguments_without_role(function: &str) -> usize {
    if function == "has_column_privilege" { 3 } else { 2 }
}

/// Whether a privilege function of `sql` names a role in a constant, about
/// which `acl` may not say whether it is there or a superuser: every role is
/// read only then.
pub(crate) fn asks_of_a_named_role(sql: &str, acl: &[crate::core::rql::privileges::AclRow]) -> bool {
    let constant = |argument: &str| argument.starts_with('\'');
    privilege_calls(sql).iter().any(|(function, args)| {
        let with_role = args.len() == arguments_without_role(function) + 1;
        // The role a membership is asked of only has to be there.
        let of = args.get(usize::from(with_role)).filter(|_| function == "pg_has_role").and_then(|of| constant_text(of));
        with_role && constant(args[0])
            || of.is_some_and(|of| {
                !acl.iter().any(|r| r.grantee == of && of != "public" || r.relation.strip_prefix("@role:").is_some_and(|role| role == of))
            })
    })
}

/// The privileges `function` knows, as PostgreSQL has them.
fn known_privileges(function: &str) -> &'static [&'static str] {
    use crate::core::rql::privileges as p;
    match function {
        "has_table_privilege" => p::TABLE_PRIVILEGES,
        "has_sequence_privilege" => p::SEQUENCE_PRIVILEGES,
        "has_column_privilege" | "has_any_column_privilege" => &["SELECT", "INSERT", "UPDATE", "REFERENCES"],
        "has_database_privilege" => &["CREATE", "TEMPORARY", "TEMP", "CONNECT"],
        "has_schema_privilege" => p::SCHEMA_PRIVILEGES,
        "has_function_privilege" => p::ROUTINE_PRIVILEGES,
        _ => &["USAGE", "MEMBER", "SET"],
    }
}

/// The word of the list `privileges` that `function` does not know.
fn unknown_privilege<'p>(function: &str, privileges: &'p str) -> Option<&'p str> {
    privileges.split(',').map(str::trim).find(|word| {
        let word = word.to_ascii_uppercase();
        let base = word.strip_suffix(" WITH GRANT OPTION").or_else(|| {
            let of_a_role = function == "pg_has_role";
            word.strip_suffix(" WITH ADMIN OPTION").filter(|_| of_a_role)
        });
        !known_privileges(function).contains(&base.unwrap_or(&word))
    })
}

/// What fails with `message` where it is asked: beside a `CASE` that does not
/// come to it, PostgreSQL's function is not called either.
fn refused(code: &str, message: String) -> Option<String> {
    Some(format!("__rdb_refused('{code}', {})", literal(&message)))
}

/// What is wrong with the names a privilege function is given in constants,
/// in the order PostgreSQL looks at them; `None` for one that has none wrong.
fn misnamed(function: &str, args: &str, session: &Session) -> Option<String> {
    let parts: Vec<&str> = crate::core::sql_scan::split_top_level(args, b',').into_iter().map(str::trim).collect();
    let base = arguments_without_role(function);
    let with_role = parts.len() == base + 1;
    if !with_role && parts.len() != base {
        return None;
    }
    let of_a_role = function == "pg_has_role";
    let rest = &parts[usize::from(with_role)..];
    let missing = |argument: &str, or_public: bool| {
        let name = constant_text(argument)?;
        let there = or_public && name == "public"
            || PREDEFINED_ROLES.contains(&name.as_str())
            || session.roles.is_none_or(|roles| roles.contains_key(&name));
        (!there).then_some(name)
    };
    let role = parts.first().filter(|_| with_role).and_then(|role| missing(role, !of_a_role));
    if let Some(name) = role.or_else(|| rest.first().filter(|_| of_a_role).and_then(|of| missing(of, false))) {
        return refused("42704", format!("role \"{name}\" does not exist"));
    }
    if matches!(function, "has_table_privilege" | "has_column_privilege" | "has_any_column_privilege")
        && let Some(written) = constant_text(rest[0])
        && !is_system_relation(&written, session)
    {
        let name = crate::core::rql::sequence::sequence_name_of(&written);
        // (A table of that name is in `public`.)
        let of_the_schema = written.trim().to_ascii_lowercase().starts_with("information_schema.");
        let named = if of_the_schema { Named::Missing } else { (session.relation)(&name) };
        match named {
            Named::Missing => return refused("42P01", format!("relation \"{written}\" does not exist")),
            Named::Table(columns) if base == 3 => {
                if let Some(column) = constant_text(rest[1]).filter(|c| !columns.contains(c) && !SYSTEM_COLUMNS.contains(&c.as_str())) {
                    return refused("42703", format!("column \"{column}\" of relation \"{name}\" does not exist"));
                }
            }
            _ => {}
        }
    }
    let privileges = constant_text(rest[rest.len() - 1])?;
    unknown_privilege(function, &privileges).map(|word| format!("unrecognized privilege type: \"{word}\"")).and_then(|m| refused("22023", m))
}

/// The roles PostgreSQL has from the start. None is kept here, and a tool that
/// asks whether it is a member of one is told that it is not.
const PREDEFINED_ROLES: [&str; 16] = [
    "pg_checkpoint",
    "pg_create_subscription",
    "pg_database_owner",
    "pg_execute_server_program",
    "pg_maintain",
    "pg_monitor",
    "pg_read_all_data",
    "pg_read_all_settings",
    "pg_read_all_stats",
    "pg_read_server_files",
    "pg_signal_autovacuum_worker",
    "pg_signal_backend",
    "pg_stat_scan_tables",
    "pg_use_reserved_connections",
    "pg_write_all_data",
    "pg_write_server_files",
];

const SYSTEM_COLUMNS: [&str; 6] = ["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"];

/// Whether `written` names a relation of the catalogue, which every role may
/// read, and no more than read.
fn is_system_relation(written: &str, session: &Session) -> bool {
    use crate::core::rql::catalog_views::is_catalog_view;
    let lower = written.trim().to_ascii_lowercase();
    if lower.starts_with("information_schema.") {
        return is_catalog_view(&lower);
    }
    let name = lower.strip_prefix("pg_catalog.").unwrap_or(&lower);
    // (A name no catalogue here has is a relation that is not there.)
    name.starts_with("pg_")
        && (is_catalog_view(name) || UNREAD_BY_ALL.contains(&name))
        && !session.acl.is_some_and(|acl| crate::core::rql::privileges::owner_of(acl, name).is_some())
}

/// The relations of the catalogue only a superuser reads.
const UNREAD_BY_ALL: [&str; 5] = ["pg_authid", "pg_shadow", "pg_statistic", "pg_subscription", "pg_user_mapping"];

/// The text of a quoted constant, under a cast or not.
fn constant_text(argument: &str) -> Option<String> {
    let a = argument.split("::").next().unwrap_or(argument).trim();
    a.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')).map(|x| x.replace("''", "'"))
}

/// A name argument: a quoted constant (under a cast or not), or one of the
/// session's own names (`current_user`, `session_user`, `current_database()`).
/// `None` for anything else, such as an oid column of a catalogue query.
fn name_argument(argument: &str, session: &Session) -> Option<String> {
    let a = uncast(argument);
    match a.to_ascii_lowercase().as_str() {
        "current_user" | "current_role" | "user" => return Some(session.user.to_string()),
        "session_user" => return Some(session.session_user.to_string()),
        "current_catalog" => return Some(session.database.to_string()),
        call if call.strip_prefix("current_database").is_some_and(|r| r.trim_start().strip_prefix('(').is_some_and(|r| r.trim() == ")")) => {
            return Some(session.database.to_string());
        }
        _ => {}
    }
    // One constant, not `'a' || 'b'`.
    if !a.starts_with('\'') || crate::core::sql_scan::string_literal_end(a.as_bytes(), 0, false) != a.len() {
        return None;
    }
    a.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')).map(|x| x.replace("''", "'"))
}

/// `argument` without the parentheses and the casts around it: a function's
/// body has its arguments as `CAST(('t') AS text)`.
fn uncast(argument: &str) -> &str {
    use crate::core::rql::column_default::peel_enclosing_parens;
    let mut a = peel_enclosing_parens(argument);
    loop {
        // (Types alone follow a cast of the whole: not `'a'::text || b`.)
        let of_type = |b: u8| is_identifier_byte(b) || b.is_ascii_whitespace() || b".:\"(),[]".contains(&b);
        let cast = a.split_once("::").filter(|(_, ty)| ty.bytes().all(of_type)).map(|(x, _)| x);
        let inner = text_cast(a).or(cast).map_or(a, peel_enclosing_parens);
        if inner.len() == a.len() {
            return a;
        }
        a = inner;
    }
}

/// What is cast in `CAST(x AS text)`, `None` for any other expression.
fn text_cast(a: &str) -> Option<&str> {
    if !crate::core::sql_scan::starts_with_keyword(a, "CAST") {
        return None;
    }
    let open = a.len() - a["CAST".len()..].trim_start().len();
    if !a[open..].starts_with('(') || matching_close(a, open)? + 1 != a.len() {
        return None;
    }
    let inner = &a[open + 1..a.len() - 1];
    let at = find_keyword(inner, "AS", 0)?;
    is_text_type(&inner[at + "AS".len()..]).then(|| inner[..at].trim())
}

fn is_text_type(ty: &str) -> bool {
    ["text", "varchar", "character varying", "name"].iter().any(|t| ty.trim().eq_ignore_ascii_case(t))
}

/// Whether an expression gives a relation's name and not its oid: one cast to
/// text, one put together (`schemaname || '.' || tablename`), or a column
/// called so (`relname`, `tablename`).
fn gives_a_name(expression: &str) -> bool {
    let e = crate::core::rql::column_default::peel_enclosing_parens(expression);
    let last = e.rsplit('.').next().unwrap_or(e).trim_matches('"');
    text_cast(e).is_some()
        || e.rsplit_once("::").is_some_and(|(_, ty)| is_text_type(ty))
        || crate::core::sql_scan::split_top_level(e, b'|').len() > 1
        || (last.bytes().all(is_identifier_byte) && last.to_ascii_lowercase().ends_with("name"))
}

/// `SELECT WITH GRANT OPTION` as the privilege, and whether the option to
/// grant it is asked for.
fn grant_option_of(privilege: &str) -> (&str, bool) {
    match privilege.strip_suffix(" WITH GRANT OPTION") {
        Some(base) => (base.trim(), true),
        None => (privilege, false),
    }
}

/// What the rights on the function `written` are asked for by, or on the
/// procedure where that is what has rows under the name.
fn routine_key(acl: &[crate::core::rql::privileges::AclRow], written: &str) -> String {
    use crate::core::rql::routine_rights::{kept_under, key_of};
    let [function, procedure] = ["function", "procedure"].map(|noun| key_of(noun, written));
    let has_rows = |key: &str| {
        let under = kept_under(acl, key);
        acl.iter().any(|r| r.relation == *under)
    };
    if !has_rows(&function) && has_rows(&procedure) { procedure } else { function }
}

/// `public."my f"(int)` with the name as the catalogue keeps it, the types as
/// they are written.
fn routine_as_stored(written: &str) -> String {
    let mut quoted = false;
    let open = written.bytes().position(|b| {
        quoted ^= b == b'"';
        b == b'(' && !quoted
    });
    let (name, types) = written.split_at(open.unwrap_or(written.len()));
    let name = crate::core::rql::sequence::sequence_name_of(name.trim());
    format!("{}{types}", crate::core::rql::views::quote_ident(&name))
}

/// A privilege function's answer: `TRUE` or `FALSE` when its object is
/// named, a test of the expression against the objects the role holds the
/// privilege on when it is an oid (`has_table_privilege(current_user, c.oid,
/// 'SELECT')` over `pg_class`), or `None` (left as written) for a form this
/// does not read.
fn privilege_answer(function: &str, args: &str, session: &Session) -> Option<String> {
    session.acl?;
    misnamed(function, args, session).or_else(|| answer_of(function, args, session))
}

/// [`privilege_answer`] of names there is something by.
fn answer_of(function: &str, args: &str, session: &Session) -> Option<String> {
    use crate::core::rql::privileges as p;
    let acl = session.acl?;
    if function == "pg_has_role"
        && let Some(answer) = has_role_over_column(args, session, acl)
    {
        return Some(answer);
    }
    let raw: Vec<&str> = crate::core::sql_scan::split_top_level(args, b',').into_iter().map(str::trim).collect();
    // An optional role first: two arguments (three for a column) without.
    let base = arguments_without_role(function);
    let (role, rest) = match raw.len() {
        n if n == base => (session.user.to_string(), &raw[..]),
        n if n == base + 1 => match name_argument(raw[0], session) {
            Some(role) => (role, &raw[1..]),
            None => return privilege_over_role_column(function, raw[0], &raw[1..], session, acl),
        },
        _ => return None,
    };
    let wanted: Vec<String> = name_argument(rest[rest.len() - 1], session)?
        .split(',')
        .map(|w| w.trim().to_ascii_uppercase())
        .filter(|w| !w.is_empty())
        .collect();
    if wanted.is_empty() {
        return None;
    }
    let superuser =
        session.superuser && role == session.user || session.roles.is_some_and(|roles| roles.get(&role) == Some(&true));
    // The column, which may have a grant of its own.
    let column = if base == 3 { name_argument(rest[1], session) } else { None };
    let holds = |object: &str, privilege: &str| -> bool {
        let (privilege, with_grant) = grant_option_of(privilege);
        if superuser {
            return true;
        }
        match function {
            "has_table_privilege" | "has_sequence_privilege" | "has_column_privilege" => {
                if with_grant {
                    p::may_grant(acl, &role, object, privilege)
                        || column.as_ref().is_some_and(|c| p::may_grant_column(acl, &role, object, privilege, |name| name == c))
                } else {
                    p::allows(acl, &role, object, privilege)
                        || column.as_ref().is_some_and(|c| p::granted_columns(acl, &role, object, privilege).contains(c))
                }
            }
            "has_any_column_privilege" if with_grant => {
                p::may_grant(acl, &role, object, privilege) || p::may_grant_column(acl, &role, object, privilege, |_| true)
            }
            "has_any_column_privilege" => {
                p::allows(acl, &role, object, privilege) || !p::granted_columns(acl, &role, object, privilege).is_empty()
            }
            "has_function_privilege" if with_grant => p::may_grant(acl, &role, &routine_key(acl, object), privilege),
            "has_function_privilege" => privilege == "EXECUTE" && p::may_execute(acl, &role, &routine_key(acl, object)),
            // The database a session is in, by its ACL: CONNECT and
            // TEMPORARY are PUBLIC's until revoked, CREATE a grantee's.
            "has_database_privilege" if with_grant => {
                let privilege = if privilege == "TEMP" { "TEMPORARY" } else { privilege };
                object == session.database && p::may_grant(acl, &role, p::DATABASE_KEY, privilege)
            }
            "has_database_privilege" => object == session.database && p::may_use_database(acl, &role, privilege),
            // Schemas are one namespace: every role may name its objects,
            // and may create one unless CREATE was revoked from PUBLIC.
            "has_schema_privilege" if with_grant => p::may_grant(acl, &role, p::SCHEMA_KEY, privilege),
            "has_schema_privilege" => match privilege {
                "USAGE" => true,
                "CREATE" => p::may_create(acl, &role),
                _ => false,
            },
            // Either option asks who may make others members of it.
            "pg_has_role" if with_grant || privilege.ends_with(" WITH ADMIN OPTION") => p::has_admin_option(acl, &role, object),
            "pg_has_role" => p::has_role(acl, &role, privilege).iter().any(|r| r == object),
            _ => false,
        }
    };
    let answer = |yes: bool| Some(if yes { "TRUE" } else { "FALSE" }.to_string());
    if let Some(named) = name_argument(rest[0], session) {
        if matches!(function, "has_table_privilege" | "has_column_privilege" | "has_any_column_privilege")
            && is_system_relation(&named, session)
        {
            let name = crate::core::rql::sequence::sequence_name_of(&named);
            return answer(superuser || wanted.iter().any(|w| w == "SELECT") && !UNREAD_BY_ALL.contains(&name.as_str()));
        }
        // (A function is named with its types, which tell it from others.)
        let object = match function {
            "has_function_privilege" => routine_as_stored(&named),
            _ => crate::core::rql::sequence::sequence_name_of(named.split('(').next().unwrap_or(&named).trim()),
        };
        let yes = wanted.iter().any(|w| holds(&object, w));
        // Which column is not known here (its number, an expression), and
        // some have grants of their own.
        if !yes && base == 3 && column.is_none() && wanted.iter().any(|w| !p::granted_columns(acl, &role, &object, grant_option_of(w).0).is_empty()) {
            return None;
        }
        // Another role may be a superuser, which its memberships do not say.
        if !yes && function == "pg_has_role" && role != session.user && session.roles.is_none() {
            return Some(is_superuser(&role));
        }
        return answer(yes);
    }
    // The object is an expression: an oid of a catalogue row.
    let expression = rest[0];
    if expression.is_empty() || base == 3 {
        return None;
    }
    match function {
        // The one namespace, and the database the session is in.
        "has_schema_privilege" => answer(wanted.iter().any(|w| holds("public", w))),
        "has_database_privilege" => answer(wanted.iter().any(|w| holds(session.database, w))),
        "has_table_privilege" | "has_sequence_privilege" | "has_any_column_privilege" => {
            if superuser {
                return answer(true);
            }
            // Every owned relation the role holds one of the privileges on,
            // by its name or by the oid the catalogue gives that.
            let held = acl
                .iter()
                .filter(|r| r.privilege == "OWNER" && !r.relation.starts_with('@'))
                .filter(|r| wanted.iter().any(|w| holds(&r.relation, w)));
            if gives_a_name(expression) {
                let mut names: Vec<String> =
                    held.flat_map(|r| [literal(&r.relation), literal(&format!("public.{}", r.relation))]).collect();
                names.sort();
                names.dedup();
                return match names.is_empty() {
                    true => answer(false),
                    false => Some(format!("(({expression}) IN ({}))", names.join(", "))),
                };
            }
            let mut oids: Vec<i64> = held.map(|r| crate::core::rql::catalog_model::oid_of(&r.relation)).collect();
            oids.sort_unstable();
            oids.dedup();
            if oids.is_empty() {
                return answer(false);
            }
            let list: Vec<String> = oids.iter().map(i64::to_string).collect();
            Some(format!("(({expression}) IN ({}))", list.join(", ")))
        }
        _ => None,
    }
}

/// A privilege function whose role is an expression (a column:
/// `has_table_privilege(r.rolname, c.oid, 'SELECT')`): the answer for each
/// role the ACL names, and for any other role the answer of a role that
/// holds nothing of its own, put together as one expression over the role.
/// `None` when an answer for one role is not a plain one.
fn privilege_over_role_column(
    function: &str,
    role_expr: &str,
    rest: &[&str],
    session: &Session,
    acl: &[crate::core::rql::privileges::AclRow],
) -> Option<String> {
    if role_expr.is_empty() {
        return None;
    }
    let mut roles: Vec<String> = acl
        .iter()
        .flat_map(|r| [r.grantee.clone(), r.grantor.clone()])
        .filter(|r| !r.is_empty() && r != "public" && !r.starts_with('@'))
        .collect();
    if session.superuser {
        roles.push(session.user.to_string());
    }
    roles.sort();
    roles.dedup();
    let args_for = |role: &str| -> String {
        let mut a = vec![literal(role)];
        a.extend(rest.iter().map(|x| x.to_string()));
        a.join(", ")
    };
    // A name no role has: what PUBLIC alone gives.
    let other = answer_of(function, &args_for("\u{1}rdb no role"), session)?;
    // `(role = 'r' AND answer) OR …`, an answer of TRUE or FALSE folded
    // away, so the whole stays a condition the WHERE reader takes.
    let arm = |test: String, answer: &str| -> Option<String> {
        match answer {
            "TRUE" => Some(test),
            "FALSE" => None,
            other => Some(format!("({test} AND {other})")),
        }
    };
    let mut differing: Vec<String> = Vec::new();
    // A superuser holds every privilege.
    let mut arms: Vec<String> = vec![format!("({role_expr}) IN (SELECT rolname FROM pg_catalog.pg_roles WHERE rolsuper)")];
    for role in &roles {
        let answer = answer_of(function, &args_for(role), session)?;
        if answer != other {
            differing.push(literal(role));
            arms.extend(arm(format!("({role_expr}) = {}", literal(role)), &answer));
        }
    }
    let rest_test = if differing.is_empty() {
        format!("({role_expr}) IS NOT NULL")
    } else {
        format!("({role_expr}) NOT IN ({})", differing.join(", "))
    };
    arms.extend(arm(rest_test, &other));
    Some(format!("({})", arms.join(" OR ")))
}

/// A test of whether the role named `role` is a superuser.
fn is_superuser(role: &str) -> String {
    format!("({} IN (SELECT rolname FROM pg_catalog.pg_roles WHERE rolsuper))", literal(role))
}

/// `pg_has_role([role,] role, 'privilege')` with a role that is an
/// expression, a name or an oid of a catalogue row (Debezium's `SELECT …
/// FROM pg_roles WHERE pg_has_role('u', oid, 'member')`): a test of its text
/// against the names and the oids of the roles that answer true. `None` when
/// both are named, or the form is another.
fn has_role_over_column(args: &str, session: &Session, acl: &[crate::core::rql::privileges::AclRow]) -> Option<String> {
    use crate::core::rql::privileges as p;
    let parts: Vec<&str> = crate::core::sql_scan::split_top_level(args, b',').into_iter().map(str::trim).collect();
    let own = literal(session.user);
    let (role, object, privilege) = match parts.as_slice() {
        [object, privilege] => (own.as_str(), *object, *privilege),
        [role, object, privilege] => (*role, *object, *privilege),
        _ => return None,
    };
    if role.is_empty() || object.is_empty() {
        return None;
    }
    let privilege = name_argument(privilege, session)?.trim().to_ascii_uppercase();
    if !matches!(privilege.as_str(), "MEMBER" | "SET" | "USAGE") {
        return None;
    }
    // The roles `role` reaches, itself among them.
    let reached = |role: &str| -> Vec<String> {
        let mut r = p::has_role(acl, role, &privilege);
        r.retain(|r| r != "public");
        r
    };
    // Whether the expression `e` is a role for which `test` holds, by name
    // or by oid. A column says by its name which it is (`oid`, `roleid`,
    // `rolname`, `usename`); of anything else, digits alone are an oid.
    let one_of = |e: &str, test: &str| {
        let e = e.trim();
        let last = e.rsplit('.').next().unwrap_or(e).trim_matches('"').to_ascii_lowercase();
        let column = last.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        let by_name = format!("CAST(({e}) AS text) IN (SELECT rolname FROM pg_catalog.pg_roles WHERE {test})");
        let by_oid = format!("CAST(({e}) AS text) IN (SELECT CAST(oid AS text) FROM pg_catalog.pg_roles WHERE {test})");
        if column && last.ends_with("name") {
            format!("({by_name})")
        } else if column && (last.ends_with("oid") || last.ends_with("id")) {
            format!("({by_oid})")
        } else {
            format!("({by_name} AND CAST(({e}) AS text) !~ '^[0-9]+$' OR {by_oid})")
        }
    };
    let named = |roles: &[String]| format!("rolname IN ({})", roles.iter().map(|r| literal(r)).collect::<Vec<_>>().join(", "));
    // Every role a membership names: any other reaches itself alone.
    let known = || {
        let mut roles: Vec<String> = acl
            .iter()
            .flat_map(|r| [r.grantee.clone(), r.grantor.clone()])
            .filter(|r| !r.is_empty() && r != "public" && !r.starts_with('@'))
            .collect();
        roles.sort();
        roles.dedup();
        roles
    };
    match (name_argument(role, session), name_argument(object, session)) {
        (Some(_), Some(_)) => None,
        (Some(role), None) => {
            if session.superuser && role == session.user {
                return Some("TRUE".to_string());
            }
            let holds = one_of(object, &named(&reached(&role)));
            Some(if role == session.user { holds } else { format!("({holds} OR {})", is_superuser(&role)) })
        }
        // A superuser is a member of every role.
        (None, Some(object)) => {
            let mut reaching: Vec<String> = known().into_iter().filter(|r| reached(r).contains(&object)).collect();
            reaching.push(object);
            Some(one_of(role, &format!("(rolsuper OR {})", named(&reaching))))
        }
        (None, None) => {
            let pair = format!("CAST(({role}) AS text) || '/' || CAST(({object}) AS text)");
            let mut arms = vec![
                one_of(role, "rolsuper"),
                format!("CAST(({role}) AS text) = CAST(({object}) AS text)"),
                format!("{pair} IN (SELECT rolname || '/' || CAST(oid AS text) FROM pg_catalog.pg_roles)"),
                format!("{pair} IN (SELECT CAST(oid AS text) || '/' || rolname FROM pg_catalog.pg_roles)"),
            ];
            for r in known() {
                let to = reached(&r);
                if to.len() > 1 {
                    arms.push(format!("({} AND {})", one_of(role, &named(&[r])), one_of(object, &named(&to))));
                }
            }
            Some(format!("({})", arms.join(" OR ")))
        }
    }
}

/// The values a statement's `DEFAULT`s may ask of its session, kept where the
/// statement runs: a row is made up far from the session.
pub(crate) struct Kept {
    user: String,
    session_user: String,
    superuser: bool,
    database: String,
    backend_pid: i32,
    settings: std::collections::HashMap<String, String>,
}

tokio::task_local! {
    static KEPT: std::sync::Arc<Kept>;
}

/// What `stmt` may ask by a `DEFAULT`, where a table of this process has such
/// a one, or `stmt` may give one to the rows a table has.
pub(super) fn kept_for(state: &super::SessionState, stmt: &str) -> Option<std::sync::Arc<Kept>> {
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    let head = after_leading_comments(stmt).trim_start();
    let declares = || ["ALTER", "CREATE"].iter().any(|verb| starts_with_keyword(head, verb));
    if starts_with_keyword(head, "SELECT") || !(crate::core::rql::table_defaults::may_ask_the_session() || declares()) {
        return None;
    }
    let mut settings = state.settings.clone();
    for name in SETTINGS {
        if !settings.contains_key(*name)
            && let Some(value) = super::show_parameter(state, name)
        {
            settings.insert(name.to_string(), value);
        }
    }
    Some(std::sync::Arc::new(Kept {
        user: state.principal.name.clone(),
        session_user: state.session_user.as_ref().map_or(&state.principal.name, |s| &s.name).clone(),
        superuser: state.principal.may_administer(),
        database: state.database_name.to_string(),
        backend_pid: state.backend_pid,
        settings,
    }))
}

/// Runs `f` with `kept` in reach of [`put_in`].
pub(super) async fn keeping<F: std::future::Future>(kept: Option<std::sync::Arc<Kept>>, f: F) -> F::Output {
    match kept {
        Some(kept) => KEPT.scope(kept, f).await,
        None => f.await,
    }
}

/// `sql` with the running statement's session values in it, `xact` its
/// transaction; `None` outside a statement of a session.
pub(crate) fn put_in(sql: &str, xact: u64) -> Option<Result<String, (&'static str, String)>> {
    let kept = KEPT.try_with(|kept| kept.clone()).ok()?;
    let setting = |key: &str| kept.settings.get(key).cloned().or_else(|| super::known_settings::value(key).map(str::to_string));
    let no_cursors = || Vec::new();
    let session = Session {
        user: &kept.user,
        session_user: &kept.session_user,
        superuser: kept.superuser,
        acl: None,
        roles: None,
        relation: &|_| Named::Other,
        database: &kept.database,
        backend_pid: kept.backend_pid,
        xact,
        setting: &setting,
        cursors: &no_cursors,
        prepared: &|| Vec::new(),
        prepared_xacts: &[],
        runs: false,
    };
    Some(rewrite(sql, &session).map(|text| text.unwrap_or_else(|| sql.to_string())))
}

/// `sql` with each session value replaced; `None` when it names none, an
/// error for `current_setting` of a parameter that does not exist.
pub(crate) fn rewrite(sql: &str, session: &Session) -> Result<Option<String>, (&'static str, String)> {
    // Every statement comes through here, and almost none names a session
    // value. The two passes below each scan the text once per word they look
    // for (a dozen and more case-folding scans, ~1% of a native point
    // SELECT); one pass for every word first answers the common case.
    if !SESSION_WORDS.is_match(sql) && !asks_for_user(sql) {
        return Ok(None);
    }
    // `SHOW SESSIONS`: every connection, as `rdb_sessions` lists it.
    let shown;
    let sql = if is_show_sessions(sql) {
        shown = "SELECT * FROM rdb_sessions ORDER BY pid".to_string();
        shown.as_str()
    } else {
        sql
    };
    broker_reads(sql, session)?;
    slot_calls(sql, session)?;
    match from_session_relations(sql, session) {
        Some(relations) => Ok(Some(rewrite_values(&relations, session)?.unwrap_or(relations))),
        None => rewrite_values(sql, session),
    }
}

/// Checks each `broker_read('orders', …)` and `broker_read_binary(…)` of
/// `sql`: once the session's role may read the topic, the running statement
/// may (`table_functions::let_read_topic`). Here because the executor knows
/// no role, so a call that did not come through a session (an SQL routine's
/// body) reads nothing its caller's statement could not.
fn broker_reads(sql: &str, session: &Session) -> Result<(), (&'static str, String)> {
    if !contains_ignore_ascii_case(sql, b"broker_read") {
        return Ok(());
    }
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        let binary = word.eq_ignore_ascii_case("broker_read_binary");
        if !binary && !word.eq_ignore_ascii_case("broker_read") {
            continue;
        }
        let open = i + (sql[i..].len() - sql[i..].trim_start().len());
        // A column or a table of that name.
        if bytes.get(open) != Some(&b'(') {
            continue;
        }
        if defines_an_object(sql) {
            return Err(("0A000", format!("{word} is not supported in a stored definition: it reads as the role that runs the statement")));
        }
        let Some(close) = matching_close(sql, open) else { continue };
        let args: Vec<String> =
            crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',').into_iter().map(|a| a.trim().to_string()).collect();
        #[cfg(feature = "broker")]
        {
            use crate::core::rql::privileges as p;
            let read = crate::core::broker::sql::ReadArgs::parse(&args, binary).map_err(|e| ("22023", e))?;
            let allowed = session.superuser
                || session.acl.is_some_and(|acl| p::allows(acl, session.user, &p::topic_key(&read.topic), "CONSUME"));
            if !allowed {
                return Err(("42501", format!("permission denied for topic {}", read.topic)));
            }
            crate::core::rql::table_functions::let_read_topic(read.topic);
            i = open + 1;
        }
        #[cfg(not(feature = "broker"))]
        {
            let _ = (args, session);
            return Err(("0A000", format!("{word}: this build has no message broker")));
        }
    }
    Ok(())
}

/// Checks each call of a replication slot's functions in `sql`. The two that
/// read a slot are let read once the session's role may
/// (`slot_changes::let_statement_read`), for the reason [`broker_reads`]
/// gives; the two that make and drop one are commands of their own
/// (`logical_replication::is_command`), and in any other statement what is
/// written around them would not be done.
fn slot_calls(sql: &str, session: &Session) -> Result<(), (&'static str, String)> {
    if !contains_ignore_ascii_case(sql, b"_slot") {
        return Ok(());
    }
    let first = crate::core::sql_scan::after_leading_comments(sql);
    // They name a function and call none.
    if ["GRANT", "REVOKE", "COMMENT"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(first, w)) {
        return Ok(());
    }
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        let is = |names: [&str; 2]| names.iter().any(|n| word.eq_ignore_ascii_case(n));
        let reads = is(["pg_logical_slot_get_changes", "pg_logical_slot_peek_changes"]);
        if !reads && !is(["pg_create_logical_replication_slot", "pg_drop_replication_slot"]) {
            continue;
        }
        // A column or a table of that name.
        if !sql[i..].trim_start().starts_with('(') {
            continue;
        }
        let word = word.to_ascii_lowercase();
        if !cfg!(feature = "logical_replication") {
            return Err(("0A000", format!("{word}: this build has no logical replication")));
        }
        if !session.superuser {
            return Err(("42501", "permission denied: replication slots are used by a superuser".to_string()));
        }
        if !reads {
            return Err((
                "0A000",
                format!("{word} is called alone, with constants, in a simple query: SELECT {word}(…)"),
            ));
        }
        if defines_an_object(sql) {
            return Err(("0A000", format!("{word} is not supported in a stored definition: it reads as the role that runs the statement")));
        }
        #[cfg(feature = "logical_replication")]
        if session.runs {
            crate::core::rql::slot_changes::let_statement_read();
        }
    }
    Ok(())
}

/// Whether `sql` stores the query it holds, rather than runs it: any
/// `CREATE` but a `CREATE … TABLE … AS`, and `ALTER`.
fn defines_an_object(sql: &str) -> bool {
    let mut words = sql.split_whitespace().map(str::to_ascii_uppercase);
    match words.next().as_deref() {
        Some("ALTER") => true,
        Some("CREATE") => words
            .find(|w| !matches!(w.as_str(), "TEMP" | "TEMPORARY" | "UNLOGGED" | "ANALYTICS" | "GLOBAL" | "LOCAL"))
            .is_none_or(|w| w != "TABLE"),
        _ => false,
    }
}

/// Whether `sql` is a `SELECT` with no `FROM` naming `user`: there the bare
/// word can only be the session's user, as PostgreSQL reads it everywhere
/// (management tools ask `SELECT user`). Beside a `FROM` it stays a column's
/// name, which this server lets a table use unquoted.
fn asks_for_user(sql: &str) -> bool {
    let head = sql.trim_start();
    head.len() > 6
        && head.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT")
        && !contains_ignore_ascii_case(head, b"from")
        && contains_ignore_ascii_case(head, b"user")
}

/// Every word [`from_session_relations`] or [`rewrite_values`] looks for, or
/// a part of it: when none is in a statement, neither changes it. Keep in
/// step with the words those two test.
static SESSION_WORDS: std::sync::LazyLock<aho_corasick::AhoCorasick> = std::sync::LazyLock::new(|| {
    aho_corasick::AhoCorasick::builder()
        .ascii_case_insensitive(true)
        .build([
            // from_session_relations: pg_settings, pg_get_keywords, SCALAR_RELATIONS
            // (the current_* ones are covered by `current_`).
            "pg_settings",
            "pg_show_all_settings",
            "pg_get_keywords",
            "pg_stat_",
            "pg_locks",
            "pg_cursors",
            "pg_prepared_statements",
            "pg_prepared_xacts",
            "pg_control_system",
            "rdb_sessions",
            "sessions",
            "current_",
            "session_user",
            "version",
            "now",
            "pg_backend_pid",
            // rewrite_values
            "pg_blocking_pids",
            "pg_safe_snapshot_blocking_pids",
            "inet_client_",
            "pg_is_in_recovery",
            "_wal_",
            "txid_current",
            "pg_current_xact_id",
            "_privilege",
            "pg_has_role",
            // broker_reads
            "broker_read",
            // slot_calls
            "pg_logical_slot_",
            "pg_create_logical_replication_slot",
            "pg_drop_replication_slot",
        ])
        .expect("fixed patterns build")
});

/// What [`rewrite_values`] looks for before it reads a statement.
const VALUE_WORDS: &[&str] = &[
    "current_", "session_user", "pg_backend_pid", "pg_is_in_recovery", "_privilege", "pg_has_role", "_wal_", "txid_current",
    "inet_client_", "pg_blocking_pids", "pg_safe_snapshot_blocking_pids",
];

/// The run-time parameters `pg_settings` lists: the ones `SHOW` answers.
pub(super) const SETTINGS: &[&str] = &[
    "application_name", "authentication_timeout", "block_size", "bytea_output", "client_encoding", "data_checksums", "datestyle",
    "extra_float_digits",
    "default_transaction_isolation", "max_function_args", "max_index_keys", "segment_size", "wal_block_size",
    "default_transaction_read_only", "idle_in_transaction_session_timeout", "idle_session_timeout",
    "integer_datetimes", "intervalstyle", "is_superuser", "lc_collate", "lc_ctype", "lock_timeout", "log_timezone",
    "max_connections", "max_identifier_length", "search_path", "server_encoding", "server_version",
    "server_version_num", "session_authorization", "standard_conforming_strings", "statement_timeout",
    "synchronous_commit", "timezone", "transaction_isolation", "transaction_read_only", "wal_writer_delay",
    "wal_level", "archive_mode", "archive_command", "archive_timeout", "cluster_name", "default_tablespace",
    "synchronous_standby_names", "temp_tablespaces", "max_wal_senders", "max_replication_slots", "wal_keep_size",
    "checkpoint_timeout", "autovacuum", "shared_buffers", "listen_addresses", "port", "data_directory",
];

/// The names `pg_settings` and `SHOW ALL` list: those above, and those this
/// server keeps as PostgreSQL starts with them, each spelled and sorted as
/// there.
pub(super) fn listed_settings() -> Vec<&'static str> {
    let kept = super::known_settings::names();
    let mut all: Vec<&str> = kept.clone();
    all.extend(SETTINGS.iter().filter(|name| !kept.iter().any(|k| k.eq_ignore_ascii_case(name))));
    all.sort_unstable_by_key(|name| name.to_ascii_lowercase());
    all
}

/// Functions that answer one value, which PostgreSQL also takes as a
/// one-row relation named after the function (`SELECT * FROM
/// current_schema()`, TypeORM's first statement).
const SCALAR_RELATIONS: &[&str] = &[
    "current_schema", "current_database", "current_user", "session_user", "current_catalog", "version", "now",
    "pg_backend_pid", "current_setting", "txid_current", "txid_current_if_assigned", "pg_current_xact_id",
    "pg_current_xact_id_if_assigned", "pg_is_in_recovery", "inet_client_addr", "inet_client_port",
];

/// Those SQL writes without parentheses, there too.
const SCALAR_NAMES: &[&str] = &["current_schema", "current_user", "current_role", "session_user", "current_catalog"];

/// The relation named at `at`: where its name ends, and the name. A
/// `pg_catalog` schema in front is left out, and either word may be quoted
/// (`"pg_catalog"."pg_settings"`, as DbGate and pgAdmin write every name): a
/// quoted word is taken as written, a bare one lowercased. `None` for a
/// text that names nothing there.
fn relation_name(sql: &str, at: usize) -> Option<(usize, String)> {
    let bytes = sql.as_bytes();
    let word = |from: usize| -> Option<(usize, String)> {
        if bytes.get(from) == Some(&b'"') {
            let end = from + 1 + sql[from + 1..].find('"')?;
            // A doubled quote is part of a name no relation here has.
            return (bytes.get(end + 1) != Some(&b'"')).then(|| (end + 1, sql[from + 1..end].to_string()));
        }
        let end = from + bytes[from..].iter().take_while(|b| is_identifier_byte(**b)).count();
        (end > from).then(|| (end, sql[from..end].to_ascii_lowercase()))
    };
    let (end, name) = word(at)?;
    if name == "pg_catalog" && bytes.get(end) == Some(&b'.') {
        return word(end + 1);
    }
    Some((end, name))
}

/// Whether an unquoted call of `name` may be one [`from_session_relations`]
/// answers, which it does straight after a FROM or JOIN.
pub(crate) fn answers_call(name: &str) -> bool {
    SCALAR_RELATIONS.contains(&name) || ["pg_get_keywords", "pg_control_system"].contains(&name)
}

/// Relations that read the session, in a FROM or JOIN: `pg_settings`
/// (Hibernate and Liquibase read it, and a failing read aborted Keycloak's
/// validation transaction) and the function under it,
/// `pg_show_all_settings()` (pgAdmin's first statement), `pg_get_keywords()` (pgjdbc's getSQLKeywords)
/// and a scalar function used as a relation. Each is made a derived table
/// with PostgreSQL's columns; `None` when the statement names none.
fn from_session_relations(sql: &str, session: &Session) -> Option<String> {
    if !(contains_ignore_ascii_case(sql, b"pg_settings")
        || contains_ignore_ascii_case(sql, b"pg_show_all_settings")
        || contains_ignore_ascii_case(sql, b"pg_get_keywords")
        || contains_ignore_ascii_case(sql, b"pg_stat_")
        || contains_ignore_ascii_case(sql, b"pg_locks")
        || contains_ignore_ascii_case(sql, b"pg_cursors")
        || contains_ignore_ascii_case(sql, b"pg_prepared_statements")
        || contains_ignore_ascii_case(sql, b"pg_prepared_xacts")
        || contains_ignore_ascii_case(sql, b"pg_control_system")
        || contains_ignore_ascii_case(sql, b"rdb_sessions")
        || SCALAR_RELATIONS.iter().any(|f| contains_ignore_ascii_case(sql, f.as_bytes())))
    {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0usize;
    let mut previous: Option<String> = None;
    let mut i = 0usize;
    let mut changed = false;
    let mut opens: Vec<String> = Vec::new();
    while i < bytes.len() {
        // A quoted name where a relation is named is read as one, below.
        let names_a_relation = previous.as_deref().is_some_and(|p| p == "from" || p == "join");
        let quoted = bytes[i] == b'"' && names_a_relation;
        if !quoted && let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            // A comment between `FROM` and the name says nothing.
            if bytes[i] == b'\'' || bytes[i] == b'"' || bytes[i] == b'$' {
                previous = Some(String::new());
            }
            i = end.max(i + 1);
            continue;
        }
        if !quoted && (!is_identifier_byte(bytes[i]) || bytes[i].is_ascii_digit()) {
            // The call each open parenthesis belongs to: a FROM inside
            // `extract(epoch FROM now() - ts)` is the function's own word.
            if bytes[i] == b'(' {
                opens.push(previous.clone().unwrap_or_default());
            } else if bytes[i] == b')' {
                opens.pop();
            }
            if !bytes[i].is_ascii_whitespace() {
                previous = Some(String::new());
            }
            i += 1;
            continue;
        }
        let mut j = i;
        while j < bytes.len() && is_identifier_byte(bytes[j]) {
            j += 1;
        }
        // Where the scan goes on when this names none of the relations, and
        // the word it leaves behind it.
        let (j, word) = match quoted {
            true => (skip_quoted(bytes, i).unwrap_or(i + 1).max(i + 1), String::new()),
            // (`x IS DISTINCT FROM current_user` names no relation.)
            false if sql[i..j].eq_ignore_ascii_case("from") && previous.as_deref() == Some("distinct") => (j, String::new()),
            false => (j, sql[i..j].to_ascii_lowercase()),
        };
        let in_call = opens
            .last()
            .is_some_and(|f| matches!(f.as_str(), "extract" | "substring" | "trim" | "overlay" | "position" | "date_part"));
        let named = if names_a_relation && !in_call { relation_name(sql, i) } else { None };
        let Some((mut name_end, name)) = named else {
            previous = Some(word);
            i = j;
            continue;
        };
        let name_start = i;
        let rest = &sql[name_end..];
        let call = rest.trim_start().starts_with('(');
        let bare = !call && !quoted && SCALAR_NAMES.contains(&name.as_str());
        let derived = if let Some(derived) = (!call).then(|| statistics_relation(&name, session)).flatten() {
            Some(derived)
        } else if name == "pg_control_system" && call {
            let open = name_end + (rest.len() - rest.trim_start().len());
            let close = matching_close(sql, open)?;
            name_end = close + 1;
            Some(control_system())
        } else if (name == "pg_settings" && !call) || (name == "pg_show_all_settings" && call) {
            if call {
                let open = name_end + (rest.len() - rest.trim_start().len());
                name_end = matching_close(sql, open)? + 1;
            }
            let rows: Vec<String> = listed_settings()
                .into_iter()
                .filter_map(|n| (session.setting)(&n.to_ascii_lowercase()).map(|v| (n, v)))
                .map(|(n, v)| {
                    format!(
                        "({n}, {v}, NULL::text, 'Ungrouped', '', NULL::text, 'user', 'string', 'default', NULL::text, NULL::text, NULL::text[], {v}, {v}, NULL::text, NULL::integer, false)",
                        n = literal(n),
                        v = literal(&v)
                    )
                })
                .collect();
            Some(format!(
                "(SELECT * FROM (VALUES {}) AS v(name, setting, unit, category, short_desc, extra_desc, context, vartype, source, \
                 min_val, max_val, enumvals, boot_val, reset_val, sourcefile, sourceline, pending_restart))",
                rows.join(", ")
            ))
        } else if call && (name == "pg_get_keywords" || SCALAR_RELATIONS.contains(&name.as_str())) {
            let open = name_end + (rest.len() - rest.trim_start().len());
            let close = matching_close(sql, open)?;
            let args = &sql[open..=close];
            name_end = close + 1;
            if name == "pg_get_keywords" {
                let rows: Vec<String> = crate::core::sql_scan::RESERVED_WORDS
                    .iter()
                    .map(|w| format!("({}, 'R', false, 'reserved', 'requires AS')", literal(&w.to_ascii_lowercase())))
                    .collect();
                Some(format!(
                    "(SELECT * FROM (VALUES {}) AS v(word, catcode, barelabel, catdesc, baredesc))",
                    rows.join(", ")
                ))
            } else {
                Some(format!("(SELECT {name}{args} AS {})", scalar_column(&name, &sql[name_end..])))
            }
        } else if bare {
            Some(format!("(SELECT {name} AS {})", scalar_column(&name, rest)))
        } else {
            None
        };
        let Some(derived) = derived else {
            previous = Some(word);
            i = j;
            continue;
        };
        out.push_str(&sql[copied..name_start]);
        out.push_str(&derived);
        // Named as the relation was, unless the statement names it itself.
        let after = sql[name_end..].trim_start();
        let next_word: String = after.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect::<String>().to_ascii_lowercase();
        let aliased = after.starts_with('"')
            || (!next_word.is_empty()
                && !matches!(
                    next_word.as_str(),
                    "where" | "join" | "left" | "right" | "inner" | "full" | "cross" | "natural" | "on" | "using" | "group"
                        | "order" | "limit" | "offset" | "union" | "intersect" | "except" | "having" | "window" | "for"
                        | "fetch" | "returning"
                ));
        if !aliased {
            out.push_str(&format!(" AS \"{name}\""));
        }
        copied = name_end;
        changed = true;
        previous = Some(String::new());
        i = name_end;
    }
    if !changed {
        return None;
    }
    out.push_str(&sql[copied..]);
    // `relation::regclass`, how every query on locks shows its table: these
    // relations are no catalogue view, whose statements have it rewritten.
    if contains_ignore_ascii_case(sql, b"pg_locks") && contains_ignore_ascii_case(sql, b"::") {
        out = crate::core::rql::catalog_views::rewrite_reg_casts(&out);
    }
    Some(out)
}

/// The column of the function `name` read as a relation, `rest` being what
/// follows it: the relation's alias, where it has one (`FROM now() n`).
fn scalar_column(name: &str, rest: &str) -> String {
    let item = format!("SELECT 1 FROM f() {rest}");
    let alias = crate::core::rql::lock_set::function_references(&item).first().filter(|f| f.aliased).and_then(|f| {
        let after = item[f.span.end..].trim_start();
        let after = if crate::core::sql_scan::starts_with_keyword(after, "AS") { after[2..].trim_start() } else { after };
        let end = if after.starts_with('"') {
            skip_quoted(after.as_bytes(), 0)?
        } else {
            after.bytes().take_while(|b| is_identifier_byte(*b)).count()
        };
        after.get(..end).filter(|alias| !alias.is_empty()).map(str::to_string)
    });
    alias.unwrap_or_else(|| format!("\"{name}\""))
}

/// Whether `sql` is `SHOW SESSIONS` (any case, any spacing, a `;` after).
fn is_show_sessions(sql: &str) -> bool {
    let words: Vec<&str> = sql.trim().trim_end_matches(';').split_whitespace().take(3).collect();
    matches!(words.as_slice(), [a, b] if a.eq_ignore_ascii_case("show") && b.eq_ignore_ascii_case("sessions"))
}

/// `rdb_sessions`: every connection on every protocol, one row each, what
/// `pg_stat_activity` says and what it leaves to arithmetic: the protocol,
/// and how long the session has been connected, in its transaction, in its
/// statement and idle, in milliseconds. A superuser sees every database's
/// (its own alone where a tenancy policy holds it to that);
/// any other role its own database's, with another role's client, times
/// and statement left out, as `pg_stat_activity` shows them.
fn sessions_relation(session: &Session) -> String {
    let columns = [
        ("pid", "integer"), ("protocol", "text"), ("database", "text"), ("role", "text"),
        ("application", "text"), ("client", "text"), ("state", "text"), ("connected_at", "timestamptz"),
        ("connected_ms", "double precision"), ("transaction_ms", "double precision"),
        ("statement_ms", "double precision"), ("idle_ms", "double precision"), ("statement", "text"),
    ];
    let now = std::time::SystemTime::now();
    let ms = |t: std::time::SystemTime| format!("{:.3}", now.duration_since(t).unwrap_or_default().as_secs_f64() * 1000.0);
    let null = || "NULL".to_string();
    let sees = session.sees();
    let everywhere = session.sees_every_database();
    let rows = crate::core::cancel::activities()
        .into_iter()
        .filter(|(_, a)| a.state != "starting")
        .filter(|(_, a)| everywhere || a.database == session.database)
        .map(|(pid, a)| {
            let shown = sees(&a.user);
            let active = a.state == "active";
            let client = match (a.client_addr, a.client_port) {
                (Some(ip), Some(port)) => format!("{ip}:{port}"),
                (Some(ip), None) => ip.to_string(),
                _ => "local".to_string(),
            };
            vec![
                pid.to_string(),
                literal(a.protocol),
                literal(&a.database),
                literal(&a.user),
                literal(&a.application_name),
                if shown { literal(&client) } else { null() },
                if shown { literal(a.state) } else { null() },
                if shown { timestamp_sql(a.backend_start) } else { null() },
                if shown { ms(a.backend_start) } else { null() },
                match a.xact_start {
                    Some(t) if shown => ms(t),
                    _ => null(),
                },
                match a.query_start {
                    Some(t) if shown && active => ms(t),
                    _ => null(),
                },
                if shown && !active { ms(a.state_change) } else { null() },
                literal(if shown { &a.query } else { "<insufficient privilege>" }),
            ]
        })
        .collect();
    typed_relation(&columns, rows)
}

/// `to_timestamp(…)` of `at`, a `timestamptz` the evaluator reads.
fn timestamp_sql(at: std::time::SystemTime) -> String {
    let since = at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    format!("to_timestamp({}.{:06})", since.as_secs(), since.subsec_micros())
}

/// A derived table of `columns` (name and SQL type) holding `rows` (each a
/// list of SQL values), every value cast to its column's type so an empty
/// relation and a NULL describe alike.
fn typed_relation(columns: &[(&str, &str)], rows: Vec<Vec<String>>) -> String {
    let names: Vec<&str> = columns.iter().map(|(n, _)| *n).collect();
    let typed = |row: &[String]| {
        let cells: Vec<String> = row.iter().zip(columns).map(|(v, (_, t))| format!("CAST({v} AS {t})")).collect();
        format!("({})", cells.join(", "))
    };
    // A value of each column's type, never shown: a column of NULLs alone
    // was compared as text (`WHERE objid = 5` on an empty relation:
    // "operator does not exist: text = integer"; `sum(blks_read)` of
    // counters that are not kept: "function sum(text) does not exist").
    let stand_in = |t: &str| match t {
        "text" => "''",
        "integer" | "bigint" | "smallint" | "double precision" => "0",
        "boolean" => "false",
        "timestamptz" => "to_timestamp(0)",
        "inet" => "'0.0.0.0'",
        _ => "NULL",
    };
    let untyped = |c: usize| columns[c].1 != "text" && rows.iter().all(|r| r[c] == "NULL");
    // What the stand-in row is told by among real ones: a first column no
    // row has (an oid, a process id or a kind).
    let apart = match columns[0].1 {
        "integer" | "bigint" => "-1",
        _ => "'rdb no row'",
    };
    let (values, filter) = if rows.is_empty() {
        let row: Vec<String> = columns.iter().map(|(_, t)| stand_in(t).to_string()).collect();
        (typed(&row), " WHERE false".to_string())
    } else {
        let mut all: Vec<String> = rows.iter().map(|r| typed(r)).collect();
        let mut filter = String::new();
        if rows.iter().all(|r| r[0] != "NULL") && (1..columns.len()).any(untyped) {
            let mut row: Vec<String> = columns.iter().map(|(_, t)| stand_in(t).to_string()).collect();
            row[0] = apart.to_string();
            all.push(typed(&row));
            filter = format!(" WHERE {} <> {apart}", columns[0].0);
        }
        (all.join(", "), filter)
    };
    format!("(SELECT * FROM (VALUES {values}) AS v({}){filter})", names.join(", "))
}

/// The statistics views a monitor reads (pgAdmin's dashboard, Studio's
/// PostgreSQL panels, `check_postgres`), as this server can answer them;
/// `None` for any other name.
///
/// - `pg_stat_activity`: one row per live session (`cancel::activities`).
///   As in PostgreSQL, another role's session shows its name, database and
///   application but not what it runs, where from, or since when, unless
///   the reader is a superuser; and a role that is not one sees only its own
///   database's sessions, which a server shared by tenants owes them.
/// - `pg_stat_database`: the current database, with the counters this
///   engine does not keep (block reads, tuple counts) NULL rather than a
///   zero that reads as a measurement.
/// - `pg_stat_gssapi`: one row per live session, none of them signed in or
///   encrypted by GSSAPI, which this server does not have.
/// - `pg_stat_replication`: empty. No PostgreSQL standby streams from this
///   server; its own peers replicate through the engine (`SHOW REPLICATION`).
/// - `pg_stat_archiver`: nothing archived, since `archive_mode` is off.
/// - `pg_cursors`: the session's own cursors.
/// - `pg_prepared_statements`: its prepared statements. The types are texts,
///   an array of `regtype` being none a relation has here; the protocol's
///   runs are not counted.
/// - `pg_prepared_xacts`: this database's prepared transactions that wait for
///   their end. PostgreSQL's lists those of every database.
/// - `pg_locks`: the locks held and waited for, with PostgreSQL's columns.
///   Advisory ones (`advisory::listed`): `classid` and `objid` are the key's
///   high and low halves, `objsubid` 1 for a `bigint` key and 2 for a pair.
///   Table locks (`TableLocks::listed`). A wait for a row, once it has
///   lasted a second, as PostgreSQL shows it: a wait for the transaction
///   that wrote the row. `pid` is NULL for a lock no connection holds (the
///   server's own work). A role that is no superuser sees its own database's.
fn statistics_relation(name: &str, session: &Session) -> Option<String> {
    Some(match name {
        "rdb_sessions" => sessions_relation(session),
        "pg_prepared_statements" => {
            let columns = [
                ("name", "text"), ("statement", "text"), ("prepare_time", "timestamptz"), ("parameter_types", "text[]"),
                ("result_types", "text[]"), ("from_sql", "boolean"), ("generic_plans", "bigint"), ("custom_plans", "bigint"),
            ];
            let array = |types: &[String]| {
                let types: Vec<String> = types
                    .iter()
                    .map(|ty| match ty.bytes().all(|b| is_identifier_byte(b) || matches!(b, b'[' | b']')) {
                        true => ty.clone(),
                        false => format!("\"{}\"", ty.replace('\\', "\\\\").replace('"', "\\\"")),
                    })
                    .collect();
                literal(&format!("{{{}}}", types.join(",")))
            };
            let rows = (session.prepared)()
                .into_iter()
                .map(|p| {
                    vec![
                        literal(&p.name),
                        literal(&p.statement),
                        timestamp_sql(p.made),
                        array(&p.parameters),
                        p.results.as_deref().map_or_else(|| "NULL".to_string(), array),
                        p.from_sql.to_string(),
                        p.plans.0.to_string(),
                        p.plans.1.to_string(),
                    ]
                })
                .collect();
            typed_relation(&columns, rows)
        }
        "pg_prepared_xacts" => {
            let columns = [
                ("transaction", "bigint"), ("gid", "text"), ("prepared", "timestamptz"), ("owner", "text"), ("database", "text"),
            ];
            let null = || "NULL".to_string();
            let rows = session
                .prepared_xacts
                .iter()
                .map(|(tx, gid, at, by)| {
                    vec![
                        tx.to_string(),
                        literal(gid),
                        at.map_or_else(null, timestamp_sql),
                        by.as_deref().map_or_else(null, literal),
                        literal(session.database),
                    ]
                })
                .collect();
            typed_relation(&columns, rows)
        }
        "pg_cursors" => {
            let columns = [
                ("name", "text"), ("statement", "text"), ("is_holdable", "boolean"), ("is_binary", "boolean"),
                ("is_scrollable", "boolean"), ("creation_time", "timestamptz"),
            ];
            let rows = (session.cursors)()
                .into_iter()
                .map(|c| {
                    vec![
                        literal(&c.name),
                        literal(&c.statement),
                        c.hold.to_string(),
                        c.binary.to_string(),
                        c.scroll.to_string(),
                        timestamp_sql(c.created),
                    ]
                })
                .collect();
            typed_relation(&columns, rows)
        }
        "pg_stat_activity" => {
            let columns = [
                ("datid", "bigint"), ("datname", "text"), ("pid", "integer"), ("leader_pid", "integer"),
                ("usesysid", "bigint"), ("usename", "text"), ("application_name", "text"), ("client_addr", "inet"),
                ("client_hostname", "text"), ("client_port", "integer"), ("backend_start", "timestamptz"),
                ("xact_start", "timestamptz"), ("query_start", "timestamptz"), ("state_change", "timestamptz"),
                ("wait_event_type", "text"), ("wait_event", "text"), ("state", "text"), ("backend_xid", "bigint"),
                ("backend_xmin", "bigint"), ("query_id", "bigint"), ("query", "text"), ("backend_type", "text"),
            ];
            let null = || "NULL".to_string();
            let sees = session.sees();
            let everywhere = session.sees_every_database();
            let rows = crate::core::cancel::activities()
                .into_iter()
                .filter(|(_, a)| a.state != "starting")
                .filter(|(_, a)| everywhere || a.database == session.database)
                .map(|(pid, a)| {
                    let shown = sees(&a.user);
                    let at = |t: Option<std::time::SystemTime>| if shown { t.map_or_else(null, timestamp_sql) } else { null() };
                    vec![
                        crate::core::rql::catalog_model::oid_of(&a.database).to_string(),
                        literal(&a.database),
                        pid.to_string(),
                        null(),
                        crate::core::rql::catalog_model::oid_of(&a.user).to_string(),
                        literal(&a.user),
                        literal(&a.application_name),
                        match a.client_addr {
                            Some(ip) if shown => literal(&ip.to_string()),
                            _ => null(),
                        },
                        null(),
                        match (a.client_port, shown) {
                            (Some(port), true) => port.to_string(),
                            (None, true) => "-1".to_string(),
                            _ => null(),
                        },
                        at(Some(a.backend_start)),
                        at(a.xact_start),
                        at(a.query_start),
                        at(Some(a.state_change)),
                        null(),
                        null(),
                        if shown { literal(a.state) } else { null() },
                        null(),
                        null(),
                        null(),
                        literal(if shown { &a.query } else { "<insufficient privilege>" }),
                        literal("client backend"),
                    ]
                })
                .collect();
            typed_relation(&columns, rows)
        }
        "pg_stat_gssapi" => {
            let sees = session.sees();
            let rows = crate::core::cancel::activities()
                .into_iter()
                .filter(|(_, a)| a.state != "starting")
                .filter(|(_, a)| session.sees_every_database() || a.database == session.database)
                .map(|(pid, a)| {
                    let shown = sees(&a.user);
                    let no = if shown { "false" } else { "NULL" }.to_string();
                    vec![pid.to_string(), no.clone(), "NULL".to_string(), no.clone(), no]
                })
                .collect();
            typed_relation(
                &[
                    ("pid", "integer"), ("gss_authenticated", "boolean"), ("principal", "text"), ("encrypted", "boolean"),
                    ("credentials_delegated", "boolean"),
                ],
                rows,
            )
        }
        "pg_locks" => {
            let columns = [
                ("locktype", "text"), ("database", "bigint"), ("relation", "bigint"), ("page", "integer"),
                ("tuple", "smallint"), ("virtualxid", "text"), ("transactionid", "bigint"), ("classid", "bigint"),
                ("objid", "bigint"), ("objsubid", "smallint"), ("virtualtransaction", "text"), ("pid", "integer"),
                ("mode", "text"), ("granted", "boolean"), ("fastpath", "boolean"), ("waitstart", "timestamptz"),
            ];
            // (No catalogue is served by an embedded engine: its one
            // database's locks are the session's.)
            let served = crate::core::database::catalog::served();
            let databases = served.as_ref().map(|c| c.all()).unwrap_or_default();
            let mut rows: Vec<Vec<String>> = crate::pgwire::advisory::listed()
                .into_iter()
                .filter_map(|l| {
                    let name = match &served {
                        Some(_) => databases.iter().find(|d| d.id == l.database).map(|d| d.name.clone())?,
                        None => session.database.to_string(),
                    };
                    if name != session.database && !session.sees_every_database() {
                        return None;
                    }
                    let mut row = vec!["NULL".to_string(); columns.len()];
                    row[0] = literal("advisory");
                    row[1] = crate::core::rql::catalog_model::oid_of(&name).to_string();
                    row[7] = ((l.key as u64) >> 32).to_string();
                    row[8] = ((l.key as u64) & 0xFFFF_FFFF).to_string();
                    row[9] = if l.pair { "2" } else { "1" }.to_string();
                    row[10] = literal(&format!("{}/0", l.pid));
                    row[11] = l.pid.to_string();
                    row[12] = literal("ExclusiveLock");
                    row[13] = l.granted.to_string();
                    row[14] = "false".to_string();
                    Some(row)
                })
                .collect();
            let sessions = crate::core::cancel::lock_owners();
            for db in databases.iter().filter(|d| session.sees_every_database() || d.name == session.database) {
                let pid = |tx: u64| sessions.iter().find(|(_, name, acts_for)| *name == db.name && acts_for.contains(&tx)).map(|s| s.0);
                let row = |kind: &str, tx: u64, mode: &str, granted: bool| {
                    let mut row = vec!["NULL".to_string(); columns.len()];
                    row[0] = literal(kind);
                    row[1] = crate::core::rql::catalog_model::oid_of(&db.name).to_string();
                    row[10] = literal(&format!("{}/{tx}", pid(tx).unwrap_or(0)));
                    row[11] = pid(tx).map_or_else(|| "NULL".to_string(), |p| p.to_string());
                    row[12] = literal(mode);
                    row[13] = granted.to_string();
                    row[14] = "false".to_string();
                    row
                };
                for l in db.row_locks.table_locks().listed() {
                    let mut held = row("relation", l.owner.id(), crate::core::database::table_for::mode_name(l.mode), l.granted);
                    let name = db.resolve_key(&l.table).unwrap_or_else(|| l.table.to_string());
                    held[2] = crate::core::rql::catalog_model::regclass_oid(&name).to_string();
                    held[14] = l.fast.to_string();
                    rows.push(held);
                }
                let waits = db.row_locks.listed_waits();
                let mut waited_for: Vec<u64> = waits.iter().flat_map(|(_, blockers)| blockers.iter().copied()).collect();
                waited_for.sort_unstable();
                waited_for.dedup();
                let on_transaction = |mut row: Vec<String>, tx: u64| {
                    row[1] = "NULL".to_string();
                    row[6] = tx.to_string();
                    row
                };
                for tx in waited_for {
                    rows.push(on_transaction(row("transactionid", tx, "ExclusiveLock", true), tx));
                }
                for (waiter, blockers) in waits {
                    for blocker in blockers {
                        rows.push(on_transaction(row("transactionid", waiter, "ShareLock", false), blocker));
                    }
                }
            }
            typed_relation(&columns, rows)
        }
        "pg_stat_database" => {
            let columns = [
                ("datid", "bigint"), ("datname", "text"), ("numbackends", "integer"), ("xact_commit", "bigint"),
                ("xact_rollback", "bigint"), ("blks_read", "bigint"), ("blks_hit", "bigint"), ("tup_returned", "bigint"),
                ("tup_fetched", "bigint"), ("tup_inserted", "bigint"), ("tup_updated", "bigint"), ("tup_deleted", "bigint"),
                ("conflicts", "bigint"), ("temp_files", "bigint"), ("temp_bytes", "bigint"), ("deadlocks", "bigint"),
                ("checksum_failures", "bigint"), ("checksum_last_failure", "timestamptz"), ("blk_read_time", "double precision"),
                ("blk_write_time", "double precision"), ("session_time", "double precision"),
                ("active_time", "double precision"), ("idle_in_transaction_time", "double precision"),
                ("sessions", "bigint"), ("sessions_abandoned", "bigint"), ("sessions_fatal", "bigint"),
                ("sessions_killed", "bigint"), ("stats_reset", "timestamptz"),
            ];
            let backends = crate::core::cancel::activities()
                .iter()
                .filter(|(_, a)| a.state != "starting" && a.database == session.database)
                .count();
            let mut row = vec!["NULL".to_string(); columns.len()];
            row[0] = crate::core::rql::catalog_model::oid_of(session.database).to_string();
            row[1] = literal(session.database);
            row[2] = backends.to_string();
            // Commits and rollbacks since the server started, which is when
            // its counters were last reset.
            if let Some(db) = crate::core::database::catalog::served().and_then(|c| c.get(session.database)) {
                use std::sync::atomic::Ordering;
                row[3] = db.transactions.committed.load(Ordering::Relaxed).to_string();
                row[4] = db.transactions.aborted.load(Ordering::Relaxed).to_string();
            }
            row[12] = "0".to_string();
            // Rows a statement wrote to a file of its own for want of memory.
            #[cfg(feature = "columnar")]
            if let Some(dir) = crate::core::database::catalog::served().and_then(|c| c.get(session.database)).and_then(|db| db.location.clone()) {
                use std::sync::atomic::Ordering;
                let spilled = crate::core::columnar::exec::room::spilled(std::path::Path::new(&dir));
                row[13] = spilled.files.load(Ordering::Relaxed).to_string();
                row[14] = spilled.bytes.load(Ordering::Relaxed).to_string();
            }
            row[27] = timestamp_sql(crate::core::rql::pg_functions::server_started());
            typed_relation(&columns, vec![row])
        }
        "pg_stat_replication" => typed_relation(
            &[
                ("pid", "integer"), ("usesysid", "bigint"), ("usename", "text"), ("application_name", "text"),
                ("client_addr", "inet"), ("client_hostname", "text"), ("client_port", "integer"),
                ("backend_start", "timestamptz"), ("backend_xmin", "bigint"), ("state", "text"), ("sent_lsn", "text"),
                ("write_lsn", "text"), ("flush_lsn", "text"), ("replay_lsn", "text"), ("write_lag", "interval"),
                ("flush_lag", "interval"), ("replay_lag", "interval"), ("sync_priority", "integer"),
                ("sync_state", "text"), ("reply_time", "timestamptz"),
            ],
            Vec::new(),
        ),
        "pg_stat_archiver" => typed_relation(
            &[
                ("archived_count", "bigint"), ("last_archived_wal", "text"), ("last_archived_time", "timestamptz"),
                ("failed_count", "bigint"), ("last_failed_wal", "text"), ("last_failed_time", "timestamptz"),
                ("stats_reset", "timestamptz"),
            ],
            vec![vec![
                "0".to_string(),
                "NULL".to_string(),
                "NULL".to_string(),
                "0".to_string(),
                "NULL".to_string(),
                "NULL".to_string(),
                timestamp_sql(crate::core::rql::pg_functions::server_started()),
            ]],
        ),
        _ => return None,
    })
}

/// `pg_control_system()`: the control file's version figures, and a system
/// identifier fixed for this server's process (`pg_control_system` is
/// read by monitors to tell one server from another).
fn control_system() -> String {
    let started = crate::core::rql::pg_functions::server_started();
    // Stable for the data directory, as PostgreSQL's is from `initdb` on:
    // the default database's generation (`database::generation`), which a
    // restart keeps. It was the start time, a new one every restart.
    let source = crate::core::database::catalog::served()
        .and_then(|c| c.root_path())
        .and_then(|root| crate::core::database::generation::read(&root))
        .unwrap_or_else(|| format!("{started:?}"));
    let identifier = crate::core::rql::catalog_model::oid_of(&source).unsigned_abs() as i64;
    typed_relation(
        &[
            ("pg_control_version", "integer"),
            ("catalog_version_no", "integer"),
            ("system_identifier", "bigint"),
            ("pg_control_last_modified", "timestamptz"),
        ],
        vec![vec!["1300".to_string(), "202307071".to_string(), identifier.to_string(), timestamp_sql(started)]],
    )
}

fn rewrite_values(sql: &str, session: &Session) -> Result<Option<String>, (&'static str, String)> {
    // Only a statement that runs now: a `DEFAULT current_user`, a view's or
    // a function's body is evaluated later, by whoever runs it, and a
    // literal there would keep the creator's name for everyone.
    let head = sql.trim_start();
    let runs_now = head.starts_with('(')
        || ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "VALUES", "MERGE", "TABLE"]
            .iter()
            .any(|w| head.len() > w.len() && head.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes()) && !is_identifier_byte(head.as_bytes()[w.len()]));
    if !runs_now {
        return Ok(None);
    }
    let bare_user = asks_for_user(sql);
    if !bare_user && !VALUE_WORDS.iter().any(|w| contains_ignore_ascii_case(sql, w.as_bytes()))
    {
        return Ok(None);
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0usize;
    let mut opens: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => {
                opens.push(i);
                i += 1;
                continue;
            }
            b')' => {
                opens.pop();
                i += 1;
                continue;
            }
            _ => {}
        }
        let starts_word = is_identifier_byte(bytes[i])
            && !bytes[i].is_ascii_digit()
            && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.' || bytes[i - 1] == b'"' || bytes[i - 1] == b'$'));
        if !starts_word {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < bytes.len() && is_identifier_byte(bytes[j]) {
            j += 1;
        }
        let word = sql[i..j].to_ascii_lowercase();
        let rest = &sql[j..];
        let next = rest.trim_start();
        let gap = rest.len() - next.len();
        let after_alias_keyword = previous_word(sql, i).is_some_and(|w| w.eq_ignore_ascii_case("AS"));
        if next.starts_with('.') || after_alias_keyword {
            i = j;
            continue;
        }
        let call = next.starts_with('(');
        let replaced: Option<(String, usize)> = match (word.as_str(), call) {
            ("current_user" | "current_role", false) => Some((literal(session.user), j)),
            // Not an alias given without AS: after SELECT, a comma, a
            // parenthesis or an operator.
            ("user", false)
                if bare_user
                    && (sql[..i].trim_end().ends_with(|c: char| "(,=<>|".contains(c))
                        || previous_word(sql, i).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))) =>
            {
                Some((literal(session.user), j))
            }
            ("session_user", false) => Some((literal(session.session_user), j)),
            (f, true) if session.acl.is_some() && PRIVILEGE_FUNCTIONS.contains(&f) => {
                let open = j + gap;
                let Some(close) = matching_close(sql, open) else {
                    i = j;
                    continue;
                };
                privilege_answer(f, sql[open + 1..close].trim(), session).map(|v| (v, close + 1))
            }
            ("current_catalog", false) => Some((literal(session.database), j)),
            // `current_schema` without parentheses is the same keyword
            // function as with them, as in PostgreSQL (Keycloak's changeset
            // 1.9.0: `WHERE n.nspname = current_schema`). This engine has the
            // one schema.
            ("current_schema", false) => Some((literal("public"), j)),
            (
                "current_database" | "pg_backend_pid" | "pg_is_in_recovery" | "current_schemas" | "current_setting" | "pg_current_wal_lsn"
                | "pg_current_wal_flush_lsn" | "pg_current_wal_insert_lsn" | "pg_last_wal_receive_lsn" | "pg_last_wal_replay_lsn"
                | "txid_current" | "pg_current_xact_id" | "inet_client_addr" | "inet_client_port" | "pg_blocking_pids"
                | "pg_safe_snapshot_blocking_pids",
                true,
            ) => {
                let open = j + gap;
                let Some(close) = matching_close(sql, open) else {
                    i = j;
                    continue;
                };
                let args = sql[open + 1..close].trim();
                let value = match word.as_str() {
                    "current_database" if args.is_empty() => Some(literal(session.database)),
                    "pg_backend_pid" if args.is_empty() => Some(session.backend_pid.to_string()),
                    // (No READ ONLY DEFERRABLE transaction waits for its
                    // snapshot here.)
                    "pg_blocking_pids" | "pg_safe_snapshot_blocking_pids" if asks_of_null(args) => Some("NULL::integer[]".to_string()),
                    "pg_safe_snapshot_blocking_pids" if !args.is_empty() => {
                        Some(format!("(CASE WHEN 0 + ({args}) IS NULL THEN NULL::integer[] ELSE '{{}}'::integer[] END)"))
                    }
                    "pg_blocking_pids" if !args.is_empty() => {
                        // (What it asks about may be `pg_backend_pid()`.)
                        let asked = format!("SELECT 0 + ({args})");
                        let asked = rewrite_values(&asked, session)?.unwrap_or(asked);
                        Some(blocking_pids(asked.trim_start_matches("SELECT "), session))
                    }
                    "inet_client_addr" if args.is_empty() => Some(match crate::core::cancel::client_of(session.backend_pid) {
                        // (Not `::inet`, which a text column's default drops.)
                        Some((ip, _)) => format!("CAST('{ip}' AS inet)"),
                        None => "NULL::inet".to_string(),
                    }),
                    "inet_client_port" if args.is_empty() => Some(match crate::core::cancel::client_of(session.backend_pid) {
                        Some((_, port)) => port.to_string(),
                        None => "NULL::integer".to_string(),
                    }),
                    // No server here replays another's log as a hot
                    // standby: a replica applies its peer's commits as
                    // ordinary transactions. `pg_dump` asks this first.
                    "pg_is_in_recovery" if args.is_empty() => Some("FALSE".to_string()),
                    // The change stream's position (`core::cdc`): what a
                    // logical replication consumer (Debezium) reads to know
                    // where the stream stands. Text, as `pg_lsn` prints.
                    "pg_current_wal_lsn" | "pg_current_wal_flush_lsn" | "pg_current_wal_insert_lsn" if args.is_empty() => {
                        Some(literal(&wal_position(session)))
                    }
                    // Never a standby replaying a log (above).
                    "pg_last_wal_receive_lsn" | "pg_last_wal_replay_lsn" if args.is_empty() => Some("NULL".to_string()),
                    "txid_current" | "pg_current_xact_id" if args.is_empty() => Some(session.xact.to_string()),
                    "current_schemas" => match args.to_ascii_lowercase().as_str() {
                        "true" | "'t'" | "'true'" => Some("'{pg_catalog,public}'::text[]".to_string()),
                        "false" | "'f'" | "'false'" => Some("'{public}'::text[]".to_string()),
                        _ => None,
                    },
                    "current_setting" => current_setting(args, session)?,
                    _ => None,
                };
                value.map(|v| (v, close + 1))
            }
            _ => None,
        };
        let Some((value, end)) = replaced else {
            i = j;
            continue;
        };
        out.push_str(&sql[copied..i]);
        let segment_start = opens.last().map_or(0, |p| p + 1);
        if stands_alone_as_select_item(sql, segment_start, i, end, !opens.is_empty()) {
            out.push_str(&format!("{value} AS \"{word}\""));
        } else if word.eq_ignore_ascii_case("current_schemas") {
            // Inside an expression, the constructor form, which `= ANY (…)`
            // reads (Doctrine: `n.nspname = ANY(current_schemas(false))`; the
            // cast literal was "function 'ANY' is not supported yet").
            out.push_str(if value.contains("pg_catalog") { "ARRAY['pg_catalog', 'public']" } else { "ARRAY['public']" });
        } else {
            out.push_str(&value);
        }
        copied = end;
        i = end;
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// `sql`, which runs as `user` inside another role's statement (the body of
/// a `SECURITY DEFINER` function, the policies of what it reads), with that
/// role for `current_user`, and as the role a privilege function that names
/// none asks about. `None` when it names neither. The session's other values
/// are left for [`rewrite`].
pub(crate) fn with_user(sql: &str, user: &str) -> Option<String> {
    let names_the_user = ["current_user", "current_role", "user"].iter().any(|w| contains_ignore_ascii_case(sql, w.as_bytes()));
    if !names_the_user && !names_privilege_function(sql) {
        return None;
    }
    let bare_user = asks_for_user(sql);
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0usize;
    let mut opens: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            opens.push(i);
        } else if bytes[i] == b')' {
            opens.pop();
        }
        let starts_word = is_identifier_byte(bytes[i])
            && !bytes[i].is_ascii_digit()
            && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.' || bytes[i - 1] == b'"' || bytes[i - 1] == b'$'));
        if !starts_word {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < bytes.len() && is_identifier_byte(bytes[j]) {
            j += 1;
        }
        let word = sql[i..j].to_ascii_lowercase();
        let next = sql[j..].trim_start();
        let before = previous_word(sql, i);
        if next.starts_with('(') && PRIVILEGE_FUNCTIONS.contains(&word.as_str()) {
            let open = sql.len() - next.len();
            let named = if word == "has_column_privilege" { 4 } else { 3 };
            let args = matching_close(sql, open).map(|close| crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',').len());
            if args == Some(named - 1) {
                out.push_str(&sql[copied..=open]);
                out.push_str(&format!("{}, ", literal(user)));
                copied = open + 1;
            }
            i = j;
            continue;
        }
        let is_the_user = match word.as_str() {
            "current_user" | "current_role" => true,
            // As [`rewrite_values`] tells it from a column.
            "user" => {
                bare_user
                    && (sql[..i].trim_end().ends_with(|c: char| "(,=<>|".contains(c))
                        || before.is_some_and(|w| w.eq_ignore_ascii_case("SELECT")))
            }
            _ => false,
        };
        if is_the_user && !next.starts_with(['.', '(']) && !before.is_some_and(|w| w.eq_ignore_ascii_case("AS")) {
            out.push_str(&sql[copied..i]);
            out.push_str(&literal(user));
            if stands_alone_as_select_item(sql, opens.last().map_or(0, |p| p + 1), i, j, !opens.is_empty()) {
                out.push_str(&format!(" AS \"{word}\""));
            }
            copied = j;
        }
        i = j;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `NULL`, or `NULL::integer`.
fn asks_of_null(args: &str) -> bool {
    args.split("::").next().is_some_and(|value| value.trim().eq_ignore_ascii_case("null"))
}

/// `pg_blocking_pids(asked)` as things stand: whom each waiting session waits
/// for, for a table, a row or an advisory lock. As in `pg_locks`, a superuser
/// is told of every database's.
fn blocking_pids(asked: &str, session: &Session) -> String {
    let mut waits: std::collections::BTreeMap<i32, std::collections::BTreeSet<i32>> = Default::default();
    let sessions = crate::core::cancel::lock_owners();
    let databases = crate::core::database::catalog::served().map(|c| c.all()).unwrap_or_default();
    let everywhere = session.sees_every_database();
    let here = |name: &str| everywhere || name == session.database;
    for db in databases.iter().filter(|d| here(&d.name)) {
        let pid = |tx: u64| sessions.iter().find(|(_, name, acts_for)| *name == db.name && acts_for.contains(&tx)).map(|s| s.0);
        let locks = db.row_locks.table_locks();
        let tables = locks.listed().into_iter().filter(|l| !l.granted).flat_map(|l| {
            let blockers = locks.blockers(l.owner);
            blockers.into_iter().map(move |by| (l.owner.id(), by.id()))
        });
        let rows = db.row_locks.listed_waits().into_iter().flat_map(|(waiter, by)| by.into_iter().map(move |by| (waiter, by)));
        for (waiter, by) in tables.chain(rows) {
            if let (Some(waiter), Some(by)) = (pid(waiter), pid(by))
                && waiter != by
            {
                waits.entry(waiter).or_default().insert(by);
            }
        }
    }
    let advisory = crate::pgwire::advisory::listed();
    for waiter in advisory.iter().filter(|l| !l.granted) {
        let known = everywhere || databases.iter().any(|d| d.id == waiter.database && here(&d.name));
        let same = |l: &&crate::pgwire::advisory::Listed| l.granted && (l.database, l.pair, l.key) == (waiter.database, waiter.pair, waiter.key);
        if known {
            waits.entry(waiter.pid).or_default().extend(advisory.iter().filter(same).map(|l| l.pid).filter(|pid| *pid != waiter.pid));
        }
    }
    if waits.is_empty() {
        return "'{}'::integer[]".to_string();
    }
    let when = |(waiter, by): (&i32, &std::collections::BTreeSet<i32>)| {
        let by: Vec<String> = by.iter().map(i32::to_string).collect();
        format!(" WHEN {waiter} THEN '{{{}}}'::integer[]", by.join(","))
    };
    format!("(CASE {asked}{} ELSE '{{}}'::integer[] END)", waits.iter().map(when).collect::<String>())
}

/// Where the change stream stands, as `X/Y`: where customers share the
/// server, their own database's.
fn wal_position(session: &Session) -> String {
    #[cfg(feature = "logical_replication")]
    {
        use crate::core::cdc;
        let shared = crate::core::policy_hooks::installed() && !session.sees_every_database();
        cdc::lsn_text(if shared { cdc::position_in(session.database) } else { cdc::position() })
    }
    #[cfg(not(feature = "logical_replication"))]
    {
        let _ = session;
        "0/0".to_string()
    }
}

/// `current_setting('name' [, missing_ok])`: the value as text, `NULL` for a
/// missing one asked for with `missing_ok`, 42704 otherwise. A column's
/// (`pg_settings`' own, as psql's `\dconfig` asks) is told among the settings
/// that are listed. `None` (left as written) for any other expression.
fn current_setting(args: &str, session: &Session) -> Result<Option<String>, (&'static str, String)> {
    let parts = crate::core::sql_scan::split_top_level(args, b',');
    let name = parts.first().map(|p| p.trim()).unwrap_or_default();
    let column = !name.is_empty()
        && !name.as_bytes()[0].is_ascii_digit()
        && name.bytes().all(|b| is_identifier_byte(b) || b == b'.' || b == b'"');
    let missing_ok = match parts.get(1).map(|p| p.trim().to_ascii_lowercase()) {
        None => false,
        Some(flag) => match flag.as_str() {
            "true" | "'t'" | "'true'" => true,
            "false" | "'f'" | "'false'" => false,
            _ => return Ok(None),
        },
    };
    if parts.len() > 2 {
        return Ok(None);
    }
    if column {
        let arms: String = listed_settings()
            .into_iter()
            .map(|n| n.to_ascii_lowercase())
            .filter_map(|n| (session.setting)(&n).map(|v| format!(" WHEN {} THEN {}", literal(&n), literal(&v))))
            .collect();
        // (No CASE without an arm.)
        let arms = if arms.is_empty() { " WHEN '' THEN ''".to_string() } else { arms };
        let other = match missing_ok {
            true => "NULL::text".to_string(),
            false => format!("CASE WHEN {name} IS NOT NULL THEN CAST(CAST('no setting that pg_settings lists: ' || {name} AS integer) AS text) END"),
        };
        return Ok(Some(format!("(CASE lower({name}){arms} ELSE {other} END)")));
    }
    let Some(name) = name.strip_prefix('\'').and_then(|n| n.strip_suffix('\'')) else {
        return Ok(None);
    };
    if name.contains('\'') {
        return Ok(None);
    }
    let key = name.to_ascii_lowercase();
    match (session.setting)(&key) {
        Some(value) => Ok(Some(literal(&value))),
        None if missing_ok => Ok(Some("NULL::text".to_string())),
        None => Err(("42704", format!("unrecognized configuration parameter \"{name}\""))),
    }
}

/// A string literal holding `value`.
fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The word just before `at`, if one ends there (after spaces).
fn previous_word(sql: &str, at: usize) -> Option<&str> {
    let before = sql[..at].trim_end();
    let start = before
        .bytes()
        .rposition(|b| !is_identifier_byte(b))
        .map_or(0, |p| p + 1);
    (start < before.len()).then(|| &before[start..])
}

/// Whether `sql[start..end]` is a whole item of a select list, so its value
/// may take a column name: the list is the segment's last `SELECT` with no
/// `FROM` yet, the item is preceded by that `SELECT` (or `DISTINCT`, `ALL`)
/// or a comma, and followed by a comma or what ends a select list.
fn stands_alone_as_select_item(sql: &str, segment_start: usize, start: usize, end: usize, nested: bool) -> bool {
    let segment = &sql[segment_start..start];
    let mut last_select = None;
    let mut from = 0;
    while let Some(p) = find_keyword(segment, "SELECT", from) {
        last_select = Some(p);
        from = p + "SELECT".len();
    }
    let Some(select) = last_select else { return false };
    if find_keyword(segment, "FROM", select).is_some() {
        return false;
    }
    let before = segment.trim_end();
    let opens_item = before.ends_with(',')
        || previous_word(sql, start).is_some_and(|w| ["SELECT", "DISTINCT", "ALL"].iter().any(|k| w.eq_ignore_ascii_case(k)));
    if !opens_item {
        return false;
    }
    let after = sql[end..].trim_start();
    if after.is_empty() || after.starts_with(',') || after.starts_with(';') || (nested && after.starts_with(')')) {
        return true;
    }
    let next: String = after.bytes().take_while(|b| is_identifier_byte(*b)).map(|b| b as char).collect();
    ["FROM", "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "INTO", "HAVING", "WINDOW", "FOR"]
        .iter()
        .any(|k| next.eq_ignore_ascii_case(k))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn show_sessions_reads_rdb_sessions() {
        assert!(is_show_sessions("SHOW SESSIONS"));
        assert!(is_show_sessions("  show   sessions ;"));
        assert!(!is_show_sessions("SHOW SESSIONS x"));
        assert!(!is_show_sessions("SELECT * FROM sessions"));
        let sql = run("SHOW SESSIONS").unwrap().expect("rewritten");
        assert!(sql.contains("AS \"rdb_sessions\"") && sql.ends_with("ORDER BY pid"), "{sql}");
        // A table of the user's called sessions is left alone.
        assert_eq!(run("SELECT * FROM sessions").unwrap(), None);
    }

    /// PostgreSQL's: a role sees what its own sessions do and those of a role
    /// whose rights it has, and after a `SET ROLE` not what it logged in as.
    #[test]
    fn whose_sessions_a_role_sees() {
        use crate::core::rql::privileges::AclRow;
        let acl: Vec<AclRow> = [("team", "alice"), ("pg_read_all_stats", "eve")]
            .iter()
            .map(|(of, member)| AclRow {
                relation: format!("@role:{of}"),
                grantee: member.to_string(),
                privilege: "MEMBER".into(),
                grantor: String::new(),
                grantable: false,
            })
            .collect();
        let sees = |user: &str, superuser: bool, of: &str| {
            let session = Session {
                user,
                session_user: "login",
                superuser,
                acl: Some(&acl),
                roles: None,
                relation: &|_| Named::Other,
                database: "shop",
                backend_pid: 42,
                xact: 7,
                setting: &|_| None,
                cursors: &|| Vec::new(),
                prepared: &|| Vec::new(),
                prepared_xacts: &[],
                runs: false,
            };
            session.sees()(of)
        };
        assert!(sees("alice", false, "alice") && sees("alice", false, "team"));
        assert!(!sees("alice", false, "login") && !sees("team", false, "alice"));
        assert!(sees("eve", false, "login") && sees("root", true, "login"));
        assert!(names_sessions("SHOW SESSIONS") && names_sessions("select * from PG_STAT_ACTIVITY"));
    }

    /// An argument out of a function's body is under a cast; a name is asked
    /// for among names, an oid among oids.
    #[test]
    fn a_relation_is_asked_for_by_name_or_by_oid() {
        use crate::core::rql::privileges::AclRow;
        let row = |grantee: &str, privilege: &str| AclRow {
            relation: "cu".into(),
            grantee: grantee.into(),
            privilege: privilege.into(),
            grantor: String::new(),
            grantable: false,
        };
        let acl = [row("root", "OWNER"), row("alice", "SELECT")];
        let session = Session {
            user: "alice",
            session_user: "alice",
            superuser: false,
            acl: Some(&acl),
            roles: None,
            relation: &|_| Named::Other,
            database: "shop",
            backend_pid: 42,
            xact: 7,
            setting: &|_| None,
            cursors: &|| Vec::new(),
                prepared: &|| Vec::new(),
                prepared_xacts: &[],
            runs: false,
        };
        let asked = |args: &str| privilege_answer("has_table_privilege", args, &session);
        for named in ["'cu'", "('cu')", "'cu'::text", "CAST(('cu') AS text)", "cast('cu'::name as varchar)", "'cu'::regclass"] {
            assert_eq!(asked(&format!("{named}, 'SELECT'")).as_deref(), Some("TRUE"), "{named}");
            assert_eq!(asked(&format!("{named}, CAST(('INSERT') AS text)")).as_deref(), Some("FALSE"), "{named}");
        }
        let put_together = ["'c' || 'u'", "CAST(('c' || 'u') AS text)", "'public.'::text || relname", "s.nspname || '.' || c.relname"];
        for name in ["CAST((x) AS text)", "x::text", "c.relname", "\"tablename\""].into_iter().chain(put_together) {
            assert_eq!(asked(&format!("{name}, 'SELECT'")), Some(format!("(({name}) IN ('cu', 'public.cu'))")));
        }
        let oid = crate::core::rql::catalog_model::oid_of("cu");
        for by_oid in ["c.oid", "CAST(x AS oid)", "x::text::oid"] {
            assert_eq!(asked(&format!("{by_oid}, 'SELECT'")), Some(format!("(({by_oid}) IN ({oid}))")));
        }
    }

    fn run(sql: &str) -> Result<Option<String>, (&'static str, String)> {
        let setting = |key: &str| match key {
            "server_version_num" => Some("170000".to_string()),
            "application_name" => Some("it's".to_string()),
            _ => None,
        };
        rewrite(
            sql,
            &Session {
                user: "alice",
                session_user: "alice",
                superuser: false,
                acl: None,
                roles: None,
                relation: &|_| Named::Other,
                database: "shop",
                backend_pid: 42,
                xact: 7,
                setting: &setting,
                cursors: &|| Vec::new(),
                prepared: &|| Vec::new(),
                prepared_xacts: &[],
                runs: false,
            },
        )
    }

    /// The one-pass prefilter in [`rewrite`] must find every word the two
    /// passes behind it look for, or a statement naming one would pass
    /// through unrewritten.
    #[test]
    fn the_prefilter_finds_every_word_the_rewrites_look_for() {
        let words = ["pg_settings", "pg_show_all_settings", "pg_get_keywords"]
            .iter()
            .chain(SCALAR_RELATIONS)
            .chain(VALUE_WORDS);
        for w in words {
            assert!(SESSION_WORDS.is_match(w), "{w}");
            assert!(SESSION_WORDS.is_match(&w.to_ascii_uppercase()), "{w} upper-case");
        }
        assert!(!SESSION_WORDS.is_match("SELECT id, name, score, qty FROM bench WHERE id = 5"));
        assert_eq!(run("SELECT id, name FROM bench WHERE id = 5").unwrap(), None);
        assert!(run("select CURRENT_USER").unwrap().is_some());
    }

    #[test]
    fn a_session_value_is_its_literal_and_keeps_its_name() {
        assert_eq!(
            run("SELECT current_user, current_database()").unwrap().as_deref(),
            Some("SELECT 'alice' AS \"current_user\", 'shop' AS \"current_database\"")
        );
        assert_eq!(run("SELECT user").unwrap().as_deref(), Some("SELECT 'alice' AS \"user\""));
        assert_eq!(run("select version(), USER").unwrap().map(|s| s.contains("'alice' AS \"user\"")), Some(true));
        for column in ["SELECT user FROM t", "SELECT u.user FROM u", "SELECT 1 AS user", "SELECT 'a user'", "SELECT 1 user"] {
            assert_eq!(run(column).unwrap(), None, "{column}");
        }
        assert_eq!(
            run("SELECT current_setting('server_version_num')::int >= 90000").unwrap().as_deref(),
            Some("SELECT '170000'::int >= 90000")
        );
        assert_eq!(
            run("SELECT x FROM t WHERE owner = session_user").unwrap().as_deref(),
            Some("SELECT x FROM t WHERE owner = 'alice'")
        );
        assert_eq!(
            run("SELECT coalesce(current_user, 'x') AS u").unwrap().as_deref(),
            Some("SELECT coalesce('alice', 'x') AS u")
        );
        assert_eq!(
            run("SELECT (SELECT pg_backend_pid()) FROM t").unwrap().as_deref(),
            Some("SELECT (SELECT 42 AS \"pg_backend_pid\") FROM t")
        );
        assert_eq!(
            run("SELECT current_setting('application_name')").unwrap().as_deref(),
            Some("SELECT 'it''s' AS \"current_setting\"")
        );
        assert_eq!(
            run("SELECT current_schemas(true)").unwrap().as_deref(),
            Some("SELECT '{pg_catalog,public}'::text[] AS \"current_schemas\"")
        );
    }

    /// Catches a scan that skips a quoted name, or a function form that is
    /// not read.
    #[test]
    fn a_relation_is_found_quoted_and_under_its_schema() {
        for from in [
            "\"pg_settings\"",
            "\"pg_catalog\".\"pg_settings\"",
            "pg_catalog.\"pg_settings\"",
            "/* all */ pg_settings",
        ] {
            let sql = run(&format!("SELECT count(*) FROM {from} s WHERE name = 'port'")).unwrap().expect(from);
            assert!(sql.starts_with("SELECT count(*) FROM ") && sql.contains("(SELECT * FROM (VALUES"), "{sql}");
            assert!(sql.ends_with(") s WHERE name = 'port'") && !sql.contains("pg_settings"), "{sql}");
        }
        let sql = run("SELECT 1 FROM pg_show_all_settings() WHERE name = 'x'").unwrap().expect("rewritten");
        assert!(sql.ends_with(" AS \"pg_show_all_settings\" WHERE name = 'x'"), "{sql}");
        // A name with capitals in quotes is another relation, and so is one
        // that is no relation's.
        for sql in ["SELECT 1 FROM \"PG_SETTINGS\"", "SELECT \"pg_settings\" FROM t", "SELECT 1 FROM \"now\"", "SELECT 1 FROM \"a"] {
            assert_eq!(run(sql).unwrap(), None, "{sql}");
        }
    }

    /// Catches a column of NULLs alone that lost its type: the VALUES list
    /// takes a column's type from its values.
    #[test]
    fn a_column_of_nulls_keeps_its_type() {
        let columns = [("datid", "bigint"), ("name", "text"), ("blks_read", "bigint")];
        let row = |n: &str| vec!["5".to_string(), "'a'".to_string(), n.to_string()];
        assert_eq!(
            typed_relation(&columns, vec![row("NULL")]),
            "(SELECT * FROM (VALUES (CAST(5 AS bigint), CAST('a' AS text), CAST(NULL AS bigint)), \
             (CAST(-1 AS bigint), CAST('' AS text), CAST(0 AS bigint))) AS v(datid, name, blks_read) WHERE datid <> -1)"
        );
        assert!(!typed_relation(&columns, vec![row("NULL"), row("7")]).contains("WHERE"));
        assert!(typed_relation(&columns, Vec::new()).ends_with(" WHERE false)"));
    }

    #[test]
    fn what_is_not_a_session_value_is_left_alone() {
        for sql in [
            "SELECT 'current_user'",
            "SELECT \"current_user\" FROM t",
            "SELECT t.current_user FROM t",
            "SELECT 1 AS current_user",
            "SELECT current_schema()",
            "SELECT current_setting('a.' || name) FROM t",
            "SELECT user FROM t",
            "SELECT current_timestamp",
            "CREATE TABLE t (owner text DEFAULT current_user)",
            "CREATE VIEW v AS SELECT current_user",
        ] {
            assert_eq!(run(sql).unwrap(), None, "{sql}");
        }
    }

    /// psql's `\dconfig`. Breaks when a column's setting is left to an
    /// evaluator that knows no session.
    #[test]
    fn a_columns_setting_is_told_among_those_listed() {
        let sql = run("SELECT s.name, current_setting(s.name) AS v FROM t s").unwrap().expect("rewritten");
        assert!(sql.starts_with("SELECT s.name, (CASE lower(s.name) WHEN 'application_name' THEN 'it''s' WHEN "), "{sql}");
        assert!(sql.ends_with(" END) AS v FROM t s") && sql.contains("CAST("), "{sql}");
        let sql = run("SELECT current_setting(name, true) FROM t").unwrap().expect("rewritten");
        assert!(sql.ends_with(" ELSE NULL::text END) AS \"current_setting\" FROM t"), "{sql}");
        let names = listed_settings();
        assert!(names.contains(&"DateStyle") && !names.contains(&"datestyle") && names.contains(&"work_mem"));
        assert!(names.windows(2).all(|w| w[0].to_ascii_lowercase() < w[1].to_ascii_lowercase()));
    }

    #[test]
    fn the_words_a_privilege_function_knows() {
        for (function, words, unknown) in [
            ("has_table_privilege", "select, INSERT with grant option", None),
            ("has_table_privilege", "select, usage", Some("usage")),
            ("has_table_privilege", "", Some("")),
            ("has_table_privilege", "select with admin option", Some("select with admin option")),
            ("has_column_privilege", "delete", Some("delete")),
            ("has_database_privilege", "temp, connect", None),
            ("pg_has_role", " member , usage with admin option", None),
            ("pg_has_role", "foo", Some("foo")),
        ] {
            assert_eq!(unknown_privilege(function, words), unknown, "{function} {words}");
        }
    }

    /// The rights on a function are kept under its name as it is stored.
    #[test]
    fn a_function_is_asked_for_as_it_is_kept() {
        let key = |written: &str| routine_key(&[], &routine_as_stored(written));
        for (written, kept) in [
            ("f(int)", "@function:f(integer)"),
            ("public.F ( int )", "@function:f(integer)"),
            ("f", "@function:f"),
            ("\"MyF\"(text)", "@function:MyF(text)"),
            ("public.\"my f\"(int)", "@function:my_0x20_f(integer)"),
            ("\"a.b(c\"()", "@function:a_0x2e_b_0x28_c()"),
        ] {
            assert_eq!(key(written), kept, "{written}");
        }
    }

    /// Every role is read only where one is named.
    #[test]
    fn a_role_is_looked_for_where_one_is_named() {
        for (sql, asks) in [
            ("SELECT has_table_privilege('t', 'select')", false),
            ("SELECT has_table_privilege(current_user, 't', 'select')", false),
            ("SELECT has_table_privilege('ra', 't', 'select')", true),
            ("SELECT pg_has_role('ra', 'member')", true),
            ("SELECT 'has_table_privilege(''ra'', 1, 2)'", false),
            ("SELECT 1 -- pg_has_role('ra', 'member')", false),
        ] {
            assert_eq!(asks_of_a_named_role(sql, &[]), asks, "{sql}");
        }
    }

    #[test]
    fn a_missing_setting_is_42704_unless_missing_ok() {
        assert_eq!(run("SELECT current_setting('nope')").unwrap_err().0, "42704");
        assert_eq!(
            run("SELECT current_setting('nope', true)").unwrap().as_deref(),
            Some("SELECT NULL::text AS \"current_setting\"")
        );
    }
}

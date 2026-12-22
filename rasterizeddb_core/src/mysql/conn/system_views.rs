//! MySQL's system views: `information_schema` and the account tables of
//! `mysql`. Each one a statement names is built here from the session's
//! database, as a derived table the translation puts in its place
//! (`Env::mysql_system_view`). A view of something this server has not (an
//! event, a data file) is empty. What a plain role sees of others follows
//! MySQL: its own threads and grants only, and no `mysql.user`.

use super::*;
use crate::mysql::declared;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cell {
    Text,
    Int,
    Json,
    Time,
}
use Cell::{Int as I, Json as J, Text as T, Time as D};

type Columns = &'static [(&'static str, Cell)];

/// A view built for the statement.
#[derive(Debug)]
pub(crate) struct SystemView {
    /// The derived table, without an alias.
    pub(crate) sql: String,
    /// Its columns as MySQL names them.
    pub(crate) columns: Columns,
}

/// The views built here, `mysql`'s with that qualifier.
pub(crate) const VIEWS: &[(&str, Columns)] = &[
    (
        "tables",
        &[
            ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T), ("TABLE_NAME", T), ("TABLE_TYPE", T), ("ENGINE", T), ("VERSION", I), ("ROW_FORMAT", T),
            ("TABLE_ROWS", I), ("AVG_ROW_LENGTH", I), ("DATA_LENGTH", I), ("MAX_DATA_LENGTH", I), ("INDEX_LENGTH", I), ("DATA_FREE", I),
            ("AUTO_INCREMENT", I), ("CREATE_TIME", D), ("UPDATE_TIME", D), ("CHECK_TIME", D), ("TABLE_COLLATION", T), ("CHECKSUM", I),
            ("CREATE_OPTIONS", T), ("TABLE_COMMENT", T),
        ],
    ),
    (
        "views",
        &[
            ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T), ("TABLE_NAME", T), ("VIEW_DEFINITION", T), ("CHECK_OPTION", T), ("IS_UPDATABLE", T),
            ("DEFINER", T), ("SECURITY_TYPE", T), ("CHARACTER_SET_CLIENT", T), ("COLLATION_CONNECTION", T),
        ],
    ),
    (
        "schemata",
        &[
            ("CATALOG_NAME", T), ("SCHEMA_NAME", T), ("DEFAULT_CHARACTER_SET_NAME", T), ("DEFAULT_COLLATION_NAME", T), ("SQL_PATH", T),
            ("DEFAULT_ENCRYPTION", T),
        ],
    ),
    (
        "collations",
        &[
            ("COLLATION_NAME", T), ("CHARACTER_SET_NAME", T), ("ID", I), ("IS_DEFAULT", T), ("IS_COMPILED", T), ("SORTLEN", I),
            ("PAD_ATTRIBUTE", T),
        ],
    ),
    ("character_sets", &[("CHARACTER_SET_NAME", T), ("DEFAULT_COLLATE_NAME", T), ("DESCRIPTION", T), ("MAXLEN", I)]),
    (
        "partitions",
        &[
            ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T), ("TABLE_NAME", T), ("PARTITION_NAME", T), ("SUBPARTITION_NAME", T),
            ("PARTITION_ORDINAL_POSITION", I), ("SUBPARTITION_ORDINAL_POSITION", I), ("PARTITION_METHOD", T), ("SUBPARTITION_METHOD", T),
            ("PARTITION_EXPRESSION", T), ("SUBPARTITION_EXPRESSION", T), ("PARTITION_DESCRIPTION", T), ("TABLE_ROWS", I),
            ("AVG_ROW_LENGTH", I), ("DATA_LENGTH", I), ("MAX_DATA_LENGTH", I), ("INDEX_LENGTH", I), ("DATA_FREE", I), ("CREATE_TIME", D),
            ("UPDATE_TIME", D), ("CHECK_TIME", D), ("CHECKSUM", I), ("PARTITION_COMMENT", T), ("NODEGROUP", T), ("TABLESPACE_NAME", T),
        ],
    ),
    (
        "routines",
        &[
            ("SPECIFIC_NAME", T), ("ROUTINE_CATALOG", T), ("ROUTINE_SCHEMA", T), ("ROUTINE_NAME", T), ("ROUTINE_TYPE", T), ("DATA_TYPE", T),
            ("CHARACTER_MAXIMUM_LENGTH", I), ("CHARACTER_OCTET_LENGTH", I), ("NUMERIC_PRECISION", I), ("NUMERIC_SCALE", I),
            ("DATETIME_PRECISION", I), ("CHARACTER_SET_NAME", T), ("COLLATION_NAME", T), ("DTD_IDENTIFIER", T), ("ROUTINE_BODY", T),
            ("ROUTINE_DEFINITION", T), ("EXTERNAL_NAME", T), ("EXTERNAL_LANGUAGE", T), ("PARAMETER_STYLE", T), ("IS_DETERMINISTIC", T),
            ("SQL_DATA_ACCESS", T), ("SQL_PATH", T), ("SECURITY_TYPE", T), ("CREATED", D), ("LAST_ALTERED", D), ("SQL_MODE", T),
            ("ROUTINE_COMMENT", T), ("DEFINER", T), ("CHARACTER_SET_CLIENT", T), ("COLLATION_CONNECTION", T), ("DATABASE_COLLATION", T),
        ],
    ),
    (
        "triggers",
        &[
            ("TRIGGER_CATALOG", T), ("TRIGGER_SCHEMA", T), ("TRIGGER_NAME", T), ("EVENT_MANIPULATION", T), ("EVENT_OBJECT_CATALOG", T),
            ("EVENT_OBJECT_SCHEMA", T), ("EVENT_OBJECT_TABLE", T), ("ACTION_ORDER", I), ("ACTION_CONDITION", T), ("ACTION_STATEMENT", T),
            ("ACTION_ORIENTATION", T), ("ACTION_TIMING", T), ("ACTION_REFERENCE_OLD_TABLE", T), ("ACTION_REFERENCE_NEW_TABLE", T),
            ("ACTION_REFERENCE_OLD_ROW", T), ("ACTION_REFERENCE_NEW_ROW", T), ("CREATED", D), ("SQL_MODE", T), ("DEFINER", T),
            ("CHARACTER_SET_CLIENT", T), ("COLLATION_CONNECTION", T), ("DATABASE_COLLATION", T),
        ],
    ),
    (
        "events",
        &[
            ("EVENT_CATALOG", T), ("EVENT_SCHEMA", T), ("EVENT_NAME", T), ("DEFINER", T), ("TIME_ZONE", T), ("EVENT_BODY", T),
            ("EVENT_DEFINITION", T), ("EVENT_TYPE", T), ("EXECUTE_AT", D), ("INTERVAL_VALUE", T), ("INTERVAL_FIELD", T), ("SQL_MODE", T),
            ("STARTS", D), ("ENDS", D), ("STATUS", T), ("ON_COMPLETION", T), ("CREATED", D), ("LAST_ALTERED", D), ("LAST_EXECUTED", D),
            ("EVENT_COMMENT", T), ("ORIGINATOR", I), ("CHARACTER_SET_CLIENT", T), ("COLLATION_CONNECTION", T), ("DATABASE_COLLATION", T),
        ],
    ),
    ("check_constraints", &[("CONSTRAINT_CATALOG", T), ("CONSTRAINT_SCHEMA", T), ("CONSTRAINT_NAME", T), ("CHECK_CLAUSE", T)]),
    ("engines", &[("ENGINE", T), ("SUPPORT", T), ("COMMENT", T), ("TRANSACTIONS", T), ("XA", T), ("SAVEPOINTS", T)]),
    (
        "plugins",
        &[
            ("PLUGIN_NAME", T), ("PLUGIN_VERSION", T), ("PLUGIN_STATUS", T), ("PLUGIN_TYPE", T), ("PLUGIN_TYPE_VERSION", T),
            ("PLUGIN_LIBRARY", T), ("PLUGIN_LIBRARY_VERSION", T), ("PLUGIN_AUTHOR", T), ("PLUGIN_DESCRIPTION", T), ("PLUGIN_LICENSE", T),
            ("LOAD_OPTION", T),
        ],
    ),
    ("processlist", &[("ID", I), ("USER", T), ("HOST", T), ("DB", T), ("COMMAND", T), ("TIME", I), ("STATE", T), ("INFO", T)]),
    ("user_privileges", &[("GRANTEE", T), ("TABLE_CATALOG", T), ("PRIVILEGE_TYPE", T), ("IS_GRANTABLE", T)]),
    (
        "schema_privileges",
        &[("GRANTEE", T), ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T), ("PRIVILEGE_TYPE", T), ("IS_GRANTABLE", T)],
    ),
    (
        "table_privileges",
        &[("GRANTEE", T), ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T), ("TABLE_NAME", T), ("PRIVILEGE_TYPE", T), ("IS_GRANTABLE", T)],
    ),
    (
        "column_privileges",
        &[
            ("GRANTEE", T), ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T), ("TABLE_NAME", T), ("COLUMN_NAME", T), ("PRIVILEGE_TYPE", T),
            ("IS_GRANTABLE", T),
        ],
    ),
    (
        "files",
        &[
            ("FILE_ID", I), ("FILE_NAME", T), ("FILE_TYPE", T), ("TABLESPACE_NAME", T), ("TABLE_CATALOG", T), ("TABLE_SCHEMA", T),
            ("TABLE_NAME", T), ("LOGFILE_GROUP_NAME", T), ("LOGFILE_GROUP_NUMBER", I), ("ENGINE", T), ("FULLTEXT_KEYS", T),
            ("DELETED_ROWS", I), ("UPDATE_COUNT", I), ("FREE_EXTENTS", I), ("TOTAL_EXTENTS", I), ("EXTENT_SIZE", I), ("INITIAL_SIZE", I),
            ("MAXIMUM_SIZE", I), ("AUTOEXTEND_SIZE", I), ("CREATION_TIME", D), ("LAST_UPDATE_TIME", D), ("LAST_ACCESS_TIME", D),
            ("RECOVER_TIME", I), ("TRANSACTION_COUNTER", I), ("VERSION", I), ("ROW_FORMAT", T), ("TABLE_ROWS", I), ("AVG_ROW_LENGTH", I),
            ("DATA_LENGTH", I), ("MAX_DATA_LENGTH", I), ("INDEX_LENGTH", I), ("DATA_FREE", I), ("CREATE_TIME", D), ("UPDATE_TIME", D),
            ("CHECK_TIME", D), ("CHECKSUM", I), ("STATUS", T), ("EXTRA", T),
        ],
    ),
    ("column_statistics", &[("SCHEMA_NAME", T), ("TABLE_NAME", T), ("COLUMN_NAME", T), ("HISTOGRAM", J)]),
    (
        "mysql.user",
        &[
            ("Host", T), ("User", T), ("Select_priv", T), ("Insert_priv", T), ("Update_priv", T), ("Delete_priv", T), ("Create_priv", T),
            ("Drop_priv", T), ("Reload_priv", T), ("Shutdown_priv", T), ("Process_priv", T), ("File_priv", T), ("Grant_priv", T),
            ("References_priv", T), ("Index_priv", T), ("Alter_priv", T), ("Show_db_priv", T), ("Super_priv", T),
            ("Create_tmp_table_priv", T), ("Lock_tables_priv", T), ("Execute_priv", T), ("Repl_slave_priv", T), ("Repl_client_priv", T),
            ("Create_view_priv", T), ("Show_view_priv", T), ("Create_routine_priv", T), ("Alter_routine_priv", T), ("Create_user_priv", T),
            ("Event_priv", T), ("Trigger_priv", T), ("Create_tablespace_priv", T), ("ssl_type", T), ("max_questions", I), ("max_updates", I),
            ("max_connections", I), ("max_user_connections", I), ("plugin", T), ("authentication_string", T), ("password_expired", T),
            ("account_locked", T), ("Create_role_priv", T), ("Drop_role_priv", T),
        ],
    ),
    (
        "mysql.db",
        &[
            ("Host", T), ("Db", T), ("User", T), ("Select_priv", T), ("Insert_priv", T), ("Update_priv", T), ("Delete_priv", T),
            ("Create_priv", T), ("Drop_priv", T), ("Grant_priv", T), ("References_priv", T), ("Index_priv", T), ("Alter_priv", T),
            ("Create_tmp_table_priv", T), ("Lock_tables_priv", T), ("Create_view_priv", T), ("Show_view_priv", T), ("Create_routine_priv", T),
            ("Alter_routine_priv", T), ("Execute_priv", T), ("Event_priv", T), ("Trigger_priv", T),
        ],
    ),
];

/// The views of `information_schema` the translation builds itself.
const TRANSLATED: &[&str] = &[
    "COLUMNS",
    "COLLATION_CHARACTER_SET_APPLICABILITY",
    "KEYWORDS",
    "KEY_COLUMN_USAGE",
    "REFERENTIAL_CONSTRAINTS",
    "STATISTICS",
    "TABLE_CONSTRAINTS",
];

/// Views of the engine's `information_schema` that MySQL has not, read as
/// they are.
const ENGINE_OWN: &[&str] = &["sequences", "role_table_grants", "role_column_grants", "usage_privileges", "routine_privileges"];

/// Whether `view` is one of the system database's here.
pub(crate) fn known(database: &str, view: &str) -> bool {
    let view = view.to_ascii_lowercase();
    if database.eq_ignore_ascii_case("mysql") {
        return VIEWS.iter().any(|(name, _)| name.strip_prefix("mysql.") == Some(view.as_str()));
    }
    database.eq_ignore_ascii_case("information_schema")
        && (VIEWS.iter().any(|(name, _)| *name == view)
            || TRANSLATED.iter().any(|name| name.eq_ignore_ascii_case(&view))
            || ENGINE_OWN.contains(&view.as_str()))
}

/// The tables SHOW TABLES lists for one of MySQL's own databases.
pub(super) fn system_tables(database: &str) -> Option<Vec<String>> {
    if database.eq_ignore_ascii_case("mysql") {
        return Some(vec!["db".into(), "user".into()]);
    }
    if !database.eq_ignore_ascii_case("information_schema") {
        return None;
    }
    let mut names: Vec<String> = VIEWS
        .iter()
        .filter(|(name, _)| !name.contains('.'))
        .map(|(name, _)| name.to_ascii_uppercase())
        .chain(TRANSLATED.iter().map(|n| n.to_string()))
        .collect();
    names.sort();
    Some(names)
}

/// The collations a column can be declared in here, with their character
/// set, id and whether they are its default.
const COLLATIONS: &[(&str, &str, u32, bool)] = &[
    ("binary", "binary", 63, true),
    ("utf8mb4_0900_ai_ci", "utf8mb4", 255, false),
    ("utf8mb4_0900_as_ci", "utf8mb4", 305, false),
    ("utf8mb4_0900_as_cs", "utf8mb4", 278, false),
    ("utf8mb4_bin", "utf8mb4", 46, true),
    ("utf8mb4_general_ci", "utf8mb4", 45, false),
    ("utf8mb4_unicode_ci", "utf8mb4", 224, false),
];

type Row = Vec<Option<String>>;

fn some(text: impl Into<String>) -> Option<String> {
    Some(text.into())
}

pub(super) fn collation_rows() -> Vec<Row> {
    COLLATIONS
        .iter()
        .map(|(name, set, id, default)| {
            vec![
                some(*name),
                some(*set),
                some(id.to_string()),
                some(if *default { "Yes" } else { "" }),
                some("Yes"),
                some("1"),
                some(if name.contains("0900") || *name == "binary" { "NO PAD" } else { "PAD SPACE" }),
            ]
        })
        .collect()
}

pub(super) fn engine_rows() -> Vec<Row> {
    vec![vec![some("InnoDB"), some("DEFAULT"), some("RasterizedDB storage, transactional"), some("YES"), some("NO"), some("YES")]]
}

/// `(SELECT * FROM (VALUES …) AS v(…))`: the first row's cells carry their
/// types, for the column's.
fn derived(columns: Columns, rows: &[Row]) -> String {
    let null = |cell: Cell| match cell {
        Cell::Text => "CAST(NULL AS TEXT)",
        Cell::Int => "CAST(NULL AS BIGINT)",
        Cell::Json => "CAST(NULL AS JSONB)",
        Cell::Time => "CAST(NULL AS TIMESTAMP)",
    };
    let value = |cell: Cell, value: &Option<String>, first: bool| -> String {
        let Some(v) = value else { return null(cell).to_string() };
        let quoted = translate::string_sql(v.as_bytes());
        match cell {
            Cell::Text => quoted,
            Cell::Int => match v.parse::<i64>() {
                Ok(n) if first || i32::try_from(n).is_err() => format!("CAST({n} AS BIGINT)"),
                Ok(n) => n.to_string(),
                Err(_) => null(cell).to_string(),
            },
            Cell::Json => format!("CAST({quoted} AS JSONB)"),
            Cell::Time => format!("CAST({quoted} AS TIMESTAMP)"),
        }
    };
    let mut lines: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(k, row)| {
            let cells: Vec<String> = columns.iter().zip(row).map(|((_, cell), v)| value(*cell, v, k == 0)).collect();
            format!("({})", cells.join(", "))
        })
        .collect();
    let none = if lines.is_empty() { " WHERE 1 = 0" } else { "" };
    if lines.is_empty() {
        lines.push(format!("({})", columns.iter().map(|(_, cell)| null(*cell)).collect::<Vec<_>>().join(", ")));
    }
    let names: Vec<String> = columns.iter().map(|(name, _)| crate::sqlcompat::ident_sql(name)).collect();
    format!("(SELECT * FROM (VALUES {}) AS v({}){none})", lines.join(", "), names.join(", "))
}

/// A table or a view, as the listings show one.
pub(super) struct Listed {
    /// The engine's name.
    pub(super) name: String,
    pub(super) shown: String,
    pub(super) view: bool,
    pub(super) kind: String,
    pub(super) rows: u64,
    pub(super) bytes: u64,
    pub(super) next: Option<i64>,
    pub(super) comment: String,
}

/// The privileges a superuser holds on everything.
const GLOBAL_PRIVILEGES: &[&str] = &[
    "SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "PROCESS", "REFERENCES", "INDEX", "ALTER", "SHOW DATABASES", "SUPER",
    "CREATE TEMPORARY TABLES", "LOCK TABLES", "EXECUTE", "CREATE VIEW", "SHOW VIEW", "CREATE ROUTINE", "ALTER ROUTINE", "CREATE USER",
];

/// The engine's table privileges that are MySQL's too.
const MYSQL_PRIVILEGES: &[&str] = &["SELECT", "INSERT", "UPDATE", "DELETE", "REFERENCES", "TRIGGER"];

/// A role as the account listings need it.
pub(super) struct Role {
    pub(super) name: String,
    pub(super) superuser: bool,
    pub(super) login: bool,
    pub(super) creates_roles: bool,
}

fn grantee(role: &str) -> Option<String> {
    Some(format!("'{role}'@'%'"))
}

impl Session {
    /// Builds the system views a statement names. An error is MySQL's own
    /// refusal of one (`mysql.user` for a plain role).
    pub(super) async fn load_system_views(&mut self, tokens: &[Token]) -> Result<(), MyError> {
        self.system_views.clear();
        // Nothing to build in most statements: one look at the tokens.
        if !tokens.iter().any(|t| t.is_op(".")) {
            return Ok(());
        }
        let mut wanted: Vec<(&'static str, Columns)> = Vec::new();
        for w in tokens.windows(3) {
            let (Some(schema), Some(view)) = (w[0].ident(), w[2].ident()) else { continue };
            if !w[1].is_op(".") {
                continue;
            }
            let key = if schema.eq_ignore_ascii_case("information_schema") {
                view.to_ascii_lowercase()
            } else if schema.eq_ignore_ascii_case("mysql") {
                format!("mysql.{}", view.to_ascii_lowercase())
            } else {
                continue;
            };
            if let Some((name, columns)) = VIEWS.iter().find(|(name, _)| *name == key)
                && !wanted.iter().any(|(n, _)| n == name)
            {
                wanted.push((*name, *columns));
            }
        }
        for (name, columns) in wanted {
            // Rare: its state is not part of every statement's.
            let rows = Box::pin(self.system_rows(name, tokens)).await?;
            self.system_views.insert(name, SystemView { sql: derived(columns, &rows), columns });
        }
        Ok(())
    }

    pub(super) async fn system_rows(&mut self, view: &str, tokens: &[Token]) -> Result<Vec<Row>, MyError> {
        let db = self.database_name().to_string();
        let def = || some("def");
        let engine_error = |e: PgNotice| results::error_from_engine(&e);
        Ok(match view {
            "tables" | "partitions" => {
                const FIGURES: &[&str] = &["TABLE_ROWS", "AVG_ROW_LENGTH", "DATA_LENGTH", "INDEX_LENGTH", "AUTO_INCREMENT"];
                // A `*` of the select list, not `count(*)`'s.
                let figures = tokens
                    .iter()
                    .enumerate()
                    .any(|(k, t)| (t.is_op("*") && !(k > 0 && tokens[k - 1].is_op("("))) || t.ident().is_some_and(|w| FIGURES.iter().any(|f| w.eq_ignore_ascii_case(f))));
                let listed = self.listed(figures).await.map_err(engine_error)?;
                if view == "tables" {
                    listed
                        .into_iter()
                        .map(|t| {
                            let table = |v: &str| (!t.view).then(|| v.to_string());
                            let average = t.bytes.checked_div(t.rows).unwrap_or(0).to_string();
                            vec![
                                some(db.as_str()),
                                some(db.as_str()),
                                some(t.shown.as_str()),
                                some(t.kind.as_str()),
                                table("InnoDB"),
                                table("10"),
                                table("Dynamic"),
                                table(&t.rows.to_string()),
                                table(&average),
                                table(&t.bytes.to_string()),
                                table("0"),
                                table("0"),
                                table("0"),
                                t.next.map(|n| n.to_string()),
                                None,
                                None,
                                None,
                                table("utf8mb4_bin"),
                                None,
                                table(""),
                                some(if t.view { "VIEW" } else { t.comment.as_str() }),
                            ]
                        })
                        .collect()
                } else {
                    // A table without partitions is one row, as in MySQL.
                    listed
                        .into_iter()
                        .filter(|t| !t.view)
                        .map(|t| {
                            let mut row: Row = vec![some(db.as_str()), some(db.as_str()), some(t.shown.as_str())];
                            row.extend(std::iter::repeat_n(None, 9));
                            row.extend([
                                some(t.rows.to_string()),
                                some(t.bytes.checked_div(t.rows).unwrap_or(0).to_string()),
                                some(t.bytes.to_string()),
                                some("0"),
                                some("0"),
                                some("0"),
                            ]);
                            row.extend(std::iter::repeat_n(None, 4));
                            row.extend([some(""), some(""), None]);
                            row
                        })
                        .collect()
                }
            }
            "views" => {
                let rows = self
                    .read_guarded("SELECT table_name, view_definition FROM information_schema.views WHERE table_schema = 'public' ORDER BY table_name", false)
                    .await
                    .map_err(engine_error)?;
                let mut owners = self.view_owners().await;
                let mut out = Vec::new();
                for row in rows {
                    let name = row.first().cloned().flatten().unwrap_or_default();
                    if name.starts_with("__") {
                        continue;
                    }
                    let shown = shown_spaces(&name).into_owned();
                    let definition = if self.may_read(&name).await {
                        let text = row.get(1).cloned().flatten().unwrap_or_default();
                        declared::mysql_query(&text).unwrap_or(text)
                    } else {
                        String::new()
                    };
                    let owner = owners.remove(&shown).unwrap_or_else(|| self.default_owner());
                    out.push(vec![
                        some(db.as_str()),
                        some(db.as_str()),
                        Some(shown),
                        Some(definition),
                        some("NONE"),
                        some("NO"),
                        Some(format!("{owner}@%")),
                        some("DEFINER"),
                        some("utf8mb4"),
                        some("utf8mb4_bin"),
                    ]);
                }
                out
            }
            "schemata" => self
                .all_databases()
                .into_iter()
                .map(|n| vec![def(), Some(n), some("utf8mb4"), some("utf8mb4_bin"), None, some("NO")])
                .collect(),
            "collations" => collation_rows(),
            "character_sets" => vec![
                vec![some("binary"), some("binary"), some("Binary pseudo charset"), some("1")],
                vec![some("utf8mb4"), some("utf8mb4_bin"), some("UTF-8 Unicode"), some("4")],
            ],
            "engines" => engine_rows(),
            "plugins" => vec![vec![
                some("caching_sha2_password"),
                some("1.0"),
                some("ACTIVE"),
                some("AUTHENTICATION"),
                None,
                None,
                None,
                None,
                some("Caching sha2 authentication"),
                None,
                some("FORCE"),
            ]],
            "routines" => {
                if !self.has_routines() {
                    return Ok(Vec::new());
                }
                let rows = self
                    .read_guarded(
                        &format!("SELECT name, definition FROM {} WHERE dialect = 'mysql' ORDER BY name", crate::mysql::routine::ROUTINE_TABLE),
                        true,
                    )
                    .await
                    .map_err(engine_error)?;
                let owner = self.default_owner();
                let superuser = self.login.superuser;
                rows.into_iter()
                    .map(|r| {
                        let name = r.first().cloned().flatten();
                        // The body is shown to those who may define one.
                        let body = r.get(1).cloned().flatten().filter(|_| superuser);
                        let mut row: Row = vec![name.clone(), def(), some(db.as_str()), name, some("PROCEDURE"), some("")];
                        row.extend(std::iter::repeat_n(None, 8));
                        row.extend([some("SQL"), body, None, some("SQL"), some("SQL"), some("NO"), some("CONTAINS SQL"), None, some("DEFINER")]);
                        row.extend([None, None, some(""), some(""), Some(format!("{owner}@%"))]);
                        row.extend([some("utf8mb4"), some("utf8mb4_bin"), some("utf8mb4_bin")]);
                        row
                    })
                    .collect()
            }
            "check_constraints" => {
                let database = self.database().clone();
                let mut out = Vec::new();
                for table in self.listed(false).await.map_err(engine_error)? {
                    let Some(view) = database.schema_view(&table.name) else { continue };
                    for check in view.schema().checks.iter().filter(|c| !c.is_deleted && !declared::is_type_check(&c.name)) {
                        let clause = declared::mysql_expression(&check.expression).unwrap_or_else(|| check.expression.clone());
                        out.push(vec![def(), some(db.as_str()), some(check.name.as_str()), Some(format!("({clause})"))]);
                    }
                }
                out
            }
            "processlist" => self.process_rows(),
            "user_privileges" => {
                let mut out = Vec::new();
                for role in self.visible_roles().await? {
                    let held: &[&str] = if role.superuser { GLOBAL_PRIVILEGES } else { &["USAGE"] };
                    for privilege in held {
                        out.push(vec![grantee(&role.name), def(), some(*privilege), some(if role.superuser { "YES" } else { "NO" })]);
                    }
                }
                out
            }
            "table_privileges" | "column_privileges" => {
                let column = if view == "column_privileges" { ", column_name" } else { "" };
                // A table's privilege covers its columns in MySQL without a
                // row for each: only a column's own grant is one here.
                let own = if view == "column_privileges" {
                    " c WHERE NOT EXISTS (SELECT 1 FROM information_schema.table_privileges t WHERE t.grantee = c.grantee \
                     AND t.table_name = c.table_name AND t.privilege_type = c.privilege_type)"
                } else {
                    ""
                };
                let rows = self
                    .read_guarded(&format!("SELECT grantee, table_name, privilege_type, is_grantable{column} FROM information_schema.{view}{own}"), false)
                    .await
                    .map_err(engine_error)?;
                let me = self.user.clone();
                let superuser = self.login.superuser;
                rows.into_iter()
                    .filter_map(|r| {
                        let get = |k: usize| r.get(k).cloned().flatten().unwrap_or_default();
                        let (role, table) = (get(0), get(1));
                        if table.starts_with("__") || table == crate::auth::ROLE_TABLE || role == "PUBLIC" || !(superuser || role == me) || !MYSQL_PRIVILEGES.contains(&get(2).as_str()) {
                            return None;
                        }
                        // `TABLE_SCHEMA` is read as the catalogue's column in
                        // the translation: both hold the database.
                        let mut row = vec![grantee(&role), some(db.as_str()), some(db.as_str()), Some(shown_spaces(&table).into_owned())];
                        if view == "column_privileges" {
                            row.push(Some(shown_spaces(&get(4)).into_owned()));
                        }
                        row.extend([Some(get(2)), Some(get(3))]);
                        Some(row)
                    })
                    .collect()
            }
            "mysql.user" => {
                self.accounts_readable("user")?;
                self.visible_roles()
                    .await?
                    .into_iter()
                    .map(|r| {
                        let yes = |held: bool| some(if held { "Y" } else { "N" });
                        let mut row: Row = vec![some("%"), some(r.name.as_str())];
                        // Every `_priv` to Create_tablespace_priv, in order.
                        row.extend((2..31).map(|k| yes(r.superuser || (k == 27 && r.creates_roles))));
                        row.extend([some(""), some("0"), some("0"), some("0"), some("0")]);
                        // The verifier is never shown.
                        row.extend([some("caching_sha2_password"), some(""), some("N"), yes(!r.login)]);
                        row.extend([yes(r.superuser || r.creates_roles), yes(r.superuser || r.creates_roles)]);
                        row
                    })
                    .collect()
            }
            "mysql.db" => {
                self.accounts_readable("db")?;
                // A grant on `db.*` is kept as one on each table.
                Vec::new()
            }
            // Nothing of the kind: triggers and events of MySQL's, grants on
            // a whole database, histograms, files of a tablespace.
            _ => Vec::new(),
        })
    }

    /// `mysql.user` and `mysql.db` are an administrator's in MySQL.
    fn accounts_readable(&self, table: &str) -> Result<(), MyError> {
        if self.login.superuser {
            return Ok(());
        }
        Err(MyError::new(1142, "42000", format!("SELECT command denied to user '{}'@'%' for table '{table}'", self.user)))
    }

    /// Every role for a superuser, the session's own for another.
    pub(super) async fn visible_roles(&mut self) -> Result<Vec<Role>, MyError> {
        let rows = self
            .read_guarded("SELECT rolname, rolsuper, rolcanlogin, rolcreaterole FROM pg_catalog.pg_roles ORDER BY rolname", false)
            .await
            .map_err(|e| results::error_from_engine(&e))?;
        let superuser = self.login.superuser;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let is = |k: usize| r.get(k).and_then(|v| v.as_deref()).is_some_and(|v| v.starts_with('t'));
                let name = r.first().cloned().flatten()?;
                (superuser || name == self.user).then(|| Role { superuser: is(1), login: is(2), creates_roles: is(3), name })
            })
            .collect())
    }

    /// The databases of the server, MySQL's `information_schema` among them.
    pub(super) fn all_databases(&self) -> Vec<String> {
        let mut names = self.shared.catalog.names();
        names.push("information_schema".into());
        names.sort();
        names.dedup();
        names
    }

    /// The connections of this protocol; a plain role's own only.
    pub(super) fn process_rows(&self) -> Vec<Row> {
        let mut rows: Vec<Row> = crate::mysql::registry()
            .lock()
            .iter()
            .filter(|(_, r)| self.login.superuser || r.user == self.user)
            .map(|(id, r)| {
                let query = r.query.lock().clone();
                vec![
                    Some(id.to_string()),
                    Some(r.user.clone()),
                    Some(r.host.clone()),
                    Some(r.database.lock().clone()),
                    some(if query.is_some() { "Query" } else { "Sleep" }),
                    Some(r.since.elapsed().as_secs().to_string()),
                    some(""),
                    query,
                ]
            })
            .collect();
        rows.sort_by_key(|r| r[0].as_deref().and_then(|v| v.parse::<u32>().ok()));
        rows
    }

    /// The database's tables and views the role may see; with `figures`, each table's rows,
    /// size and next AUTO_INCREMENT id.
    pub(super) async fn listed(&mut self, figures: bool) -> Result<Vec<Listed>, PgNotice> {
        let rows = self
            .read_guarded(
                "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'public' AND table_name <> 'rdb_roles' \
                 AND substring(table_name, 1, 2) <> '__' ORDER BY table_name",
                false,
            )
            .await?;
        let names: Vec<String> = rows.iter().filter_map(|r| r.first()?.as_deref().map(translate::stored_name)).collect();
        let held = self.visible(&names).await?;
        let notes = self.load_notes().await;
        let mut counts: HashMap<String, u64> = HashMap::new();
        if figures {
            counts = self.row_counts().await?;
        }
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let Some(name) = r.first().cloned().flatten() else { continue };
            let kind = r.get(1).cloned().flatten().unwrap_or_default();
            let view = kind == "VIEW";
            let name = translate::stored_name(&name);
            if held.as_ref().is_some_and(|held| !held.contains(&name)) {
                continue;
            }
            let shown = shown_spaces(&name).into_owned();
            let mut listed = Listed {
                comment: notes.table_comment(&name).cloned().unwrap_or_default(),
                shown,
                view,
                kind,
                rows: counts.get(&name).copied().unwrap_or(0),
                bytes: 0,
                next: None,
                name,
            };
            if figures && !view {
                #[cfg(feature = "storage_pools")]
                {
                    let database = self.database().clone();
                    listed.bytes = database.table_bytes(&listed.name).await;
                }
                // A large table's largest id is not searched for here.
                let name = listed.name.clone();
                listed.next = self.next_id(&name, listed.rows <= 10_000).await;
            }
            out.push(listed);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Mutations: an empty view given its row of NULLs, a reserved column
    /// name (`user`) left bare.
    #[test]
    fn a_view_is_a_typed_list_of_rows() {
        let columns: Columns = &[("USER", T), ("N", I)];
        assert_eq!(
            derived(columns, &[]),
            "(SELECT * FROM (VALUES (CAST(NULL AS TEXT), CAST(NULL AS BIGINT))) AS v(\"user\", n) WHERE 1 = 0)"
        );
        assert_eq!(
            derived(columns, &[vec![some("o'k"), some("1")], vec![None, some("5000000000")], vec![None, some("2")]]),
            "(SELECT * FROM (VALUES ('o''k', CAST(1 AS BIGINT)), (CAST(NULL AS TEXT), CAST(5000000000 AS BIGINT)), (CAST(NULL AS TEXT), 2)) AS v(\"user\", n))"
        );
    }

    #[test]
    fn mysqls_own_databases_list_their_tables() {
        let views = system_tables("information_schema").unwrap();
        assert!(views.contains(&"TABLES".to_string()) && views.contains(&"COLUMNS".to_string()), "{views:?}");
        assert_eq!(system_tables("mysql").unwrap(), ["db", "user"]);
        assert!(system_tables("shop").is_none());
    }

    /// Mutation: a column added to a view's list and not to its rows, which
    /// moves every value after it.
    #[test]
    fn fixed_rows_have_a_cell_per_column() {
        let width = |name: &str| VIEWS.iter().find(|(n, _)| *n == name).unwrap().1.len();
        assert!(collation_rows().iter().all(|r| r.len() == width("collations")));
        assert!(engine_rows().iter().all(|r| r.len() == width("engines")));
        // mysql.user: the host, the name, 29 privileges, and what follows.
        let user = VIEWS.iter().find(|(n, _)| *n == "mysql.user").unwrap().1;
        assert_eq!((user[27].0, user[30].0, user.len()), ("Create_user_priv", "Create_tablespace_priv", 42));
    }
}

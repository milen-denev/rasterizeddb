//! Tables and views as MySQL shows them: SHOW COLUMNS, SHOW CREATE TABLE,
//! SHOW CREATE VIEW and `information_schema.columns`. What a column was
//! declared as, its comment and its ON UPDATE are read from this front end's
//! records ([`Notes`]); what the engine has and MySQL has no words for (an
//! array, a `::` cast) is given the nearest type that loads, or left out and
//! named in a comment.

use std::collections::HashSet;

use super::*;
use crate::mysql::declared;
use crate::mysql::translate::stored_name;

/// What this front end recorded about columns: keyed by table and column as
/// shown (lower case, spaces as spaces).
#[derive(Default)]
pub(super) struct Notes {
    /// The declared type, and the engine type's MySQL name when it was
    /// recorded.
    types: HashMap<(String, String), (String, String)>,
    on_update: HashSet<(String, String)>,
    /// Column `""` is the table's own.
    comments: HashMap<(String, String), String>,
}

impl Notes {
    pub(super) fn table_comment(&self, table: &str) -> Option<&String> {
        self.comments.get(&(shown_spaces(table).into_owned(), String::new()))
    }
}

/// The type's name alone: `int unsigned` → `int`, `enum('a')` → `enum`.
pub(super) fn base_type(mysql_type: &str) -> &str {
    mysql_type.split(['(', ' ']).next().unwrap_or(mysql_type)
}

/// Whether a type is one MySQL gives no literal DEFAULT and no whole-value
/// index (1101, 1170).
fn is_long(base: &str) -> bool {
    matches!(
        base,
        "tinytext" | "text" | "mediumtext" | "longtext" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "json"
    )
}

/// What `information_schema.columns` says of a type besides its name.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Facts {
    pub(super) length: Option<i64>,
    pub(super) octets: Option<i64>,
    pub(super) precision: Option<i64>,
    pub(super) scale: Option<i64>,
    pub(super) fraction: Option<i64>,
}

pub(super) fn facts(mysql_type: &str) -> Facts {
    let arguments = mysql_type.split_once('(').and_then(|(_, rest)| rest.rsplit_once(')')).map(|(inner, _)| inner);
    let after = mysql_type.rsplit(')').next().unwrap_or("");
    let unsigned = after.contains(" unsigned");
    let number = |k: usize| arguments.and_then(|a| a.split(',').nth(k)).and_then(|n| n.trim().parse::<i64>().ok());
    let text = |length: i64| Facts { length: Some(length), octets: Some(length.saturating_mul(4)), ..Default::default() };
    let bytes = |length: i64| Facts { length: Some(length), octets: Some(length), ..Default::default() };
    let whole = |precision: i64| Facts { precision: Some(precision), scale: Some(0), ..Default::default() };
    let time = |fraction: i64| Facts { fraction: Some(fraction), ..Default::default() };
    match base_type(mysql_type) {
        "char" | "varchar" => text(number(0).unwrap_or(1)),
        "enum" | "set" => {
            // The members' lengths, their quotes and doubled quotes off.
            let mut lengths = vec![0i64];
            let mut inside = false;
            let mut chars = arguments.unwrap_or("").chars().peekable();
            while let Some(ch) = chars.next() {
                match ch {
                    '\'' if inside && chars.peek() == Some(&'\'') => {
                        chars.next();
                        *lengths.last_mut().expect("never empty") += 1;
                    }
                    '\\' if inside => {
                        chars.next();
                        *lengths.last_mut().expect("never empty") += 1;
                    }
                    '\'' => inside = !inside,
                    ',' if !inside => lengths.push(0),
                    _ if inside => *lengths.last_mut().expect("never empty") += 1,
                    _ => {}
                }
            }
            text(if mysql_type.starts_with("enum") {
                lengths.iter().copied().max().unwrap_or(0)
            } else {
                lengths.iter().sum::<i64>() + lengths.len() as i64 - 1
            })
        }
        "binary" | "varbinary" => bytes(number(0).unwrap_or(1)),
        "tinytext" | "tinyblob" => bytes(255),
        "text" | "blob" => bytes(65_535),
        "mediumtext" | "mediumblob" => bytes(16_777_215),
        "longtext" | "longblob" => bytes(4_294_967_295),
        "tinyint" => whole(3),
        "smallint" => whole(5),
        "mediumint" => whole(7),
        "int" => whole(10),
        "bigint" => whole(if unsigned { 20 } else { 19 }),
        "bit" => Facts { precision: Some(number(0).unwrap_or(1)), ..Default::default() },
        "decimal" => Facts { precision: Some(number(0).unwrap_or(10)), scale: Some(number(1).unwrap_or(0)), ..Default::default() },
        "float" => Facts { precision: Some(12), ..Default::default() },
        "double" => Facts { precision: Some(22), ..Default::default() },
        "datetime" | "timestamp" | "time" => time(number(0).unwrap_or(0)),
        _ => Facts::default(),
    }
}

/// Completes a column described from the engine's type and default
/// (`Described::expression`) with what was recorded about it.
pub(super) fn settle(c: &mut Described, table: &str, notes: &Notes) {
    let key = (shown_spaces(table).into_owned(), shown_spaces(&c.name).into_owned());
    if let Some((declared, engine)) = notes.types.get(&key)
        && *engine == c.mysql_type
    {
        c.mysql_type = declared.clone();
    }
    if let Some(comment) = notes.comments.get(&key) {
        c.comment = comment.clone();
    }
    let base = base_type(&c.mysql_type).to_string();
    // MySQL wants the clock's precision to be the column's (1067).
    let clock = matches!(base.as_str(), "datetime" | "timestamp").then(|| {
        let fraction = c.mysql_type.split_once('(').map_or(String::new(), |(_, n)| format!("({n}"));
        format!("CURRENT_TIMESTAMP{fraction}")
    });
    if let Some(expression) = c.expression.clone().filter(|_| !c.auto) {
        let text = crate::core::rql::column_default::strip_redundant_cast(&expression).to_string();
        let text = text.trim();
        let lower = text.to_ascii_lowercase();
        let now = matches!(
            lower.as_str(),
            "now()" | "current_timestamp" | "current_timestamp()" | "localtimestamp" | "transaction_timestamp()" | "statement_timestamp()"
        ) || lower
            .strip_prefix("current_timestamp(")
            .and_then(|r| r.strip_suffix(')'))
            .is_some_and(|n| n.bytes().all(|b| b.is_ascii_digit()));
        let literal = text
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .filter(|s| !s.replace("''", "").contains('\''))
            .map(|s| s.replace("''", "'"));
        match (now, &clock) {
            (true, Some(clock)) => {
                c.default = Some(clock.clone());
                c.default_sql = Some(clock.clone());
                c.extra = "DEFAULT_GENERATED".into();
            }
            _ if lower == "null" || lower.starts_with("null::") => {}
            _ if literal.is_some() => {
                let value = literal.unwrap_or_default();
                let quoted = declared::mysql_string(&value);
                c.default_sql = Some(if is_long(&base) { format!("({quoted})") } else { quoted });
                c.default = Some(value);
            }
            _ if matches!(lower.as_str(), "true" | "false") => {
                let value = if lower == "true" { "1" } else { "0" };
                c.default = Some(value.into());
                c.default_sql = Some(value.into());
            }
            _ if text.parse::<f64>().is_ok() => {
                c.default = Some(text.to_string());
                c.default_sql = Some(text.to_string());
            }
            _ => {
                let words = declared::mysql_expression(text);
                c.default_sql = words.as_ref().map(|w| format!("({w})"));
                c.default = Some(words.unwrap_or_else(|| text.to_string()));
                c.extra = "DEFAULT_GENERATED".into();
            }
        }
    }
    if notes.on_update.contains(&key) {
        let clock = clock.unwrap_or_else(|| "CURRENT_TIMESTAMP".into());
        if !c.extra.is_empty() {
            c.extra.push(' ');
        }
        c.extra.push_str(&format!("on update {clock}"));
        c.on_update = Some(clock);
    }
}

fn no_table(database: &str, table: &str) -> MyError {
    MyError::new(1146, "42S02", format!("Table '{database}.{table}' doesn't exist"))
}

impl Session {
    /// A read for a listing. Inside a transaction it runs under a savepoint
    /// of its own, so that its failure does not end the block.
    pub(super) async fn read_guarded(&mut self, sql: &str, system: bool) -> Result<Vec<Vec<Option<String>>>, PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            let _ = self.silent("SAVEPOINT rdb_mysql_read").await;
        }
        let read = self.fetch_as(sql, system).await;
        if guard {
            if read.is_err() {
                let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_read").await;
            }
            let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_read").await;
        }
        read.map(|(_, rows)| rows)
    }

    pub(super) async fn load_notes(&mut self) -> Notes {
        let mut notes = Notes::default();
        let database = self.database().clone();
        if database.has_table(declared::TYPES_TABLE)
            && let Ok(rows) = self.read_guarded(&format!("SELECT tbl, col, decl, engine FROM {}", declared::TYPES_TABLE), true).await
        {
            for row in rows {
                if let [Some(t), Some(c), Some(d), Some(e)] = row.as_slice() {
                    notes
                        .types
                        .insert((shown_spaces(t).into_owned(), shown_spaces(c).into_owned()), (d.clone(), e.clone()));
                }
            }
        }
        if database.has_table(translate::ON_UPDATE_TABLE)
            && let Ok(rows) = self.read_guarded(&format!("SELECT tbl, col FROM {}", translate::ON_UPDATE_TABLE), true).await
        {
            for row in rows {
                if let [Some(t), Some(c)] = row.as_slice() {
                    notes.on_update.insert((shown_spaces(t).into_owned(), shown_spaces(c).into_owned()));
                }
            }
        }
        use crate::core::rql::comments::Target;
        for c in crate::core::rql::comments::load(&database, None).await {
            // MySQL has comments on tables and columns only.
            let (table, column) = match &c.target {
                Target::Relation(name) => (name, ""),
                Target::Column { table, column } => (table, column.as_str()),
                _ => continue,
            };
            notes.comments.insert((shown_spaces(table).into_owned(), shown_spaces(column).into_owned()), c.body);
        }
        notes
    }

    /// The result columns of a query, without running it.
    pub(super) async fn describe_sql(&mut self, sql: &str) -> Result<Vec<PgField>, PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            let _ = self.silent("SAVEPOINT rdb_mysql_describe").await;
        }
        let read = self.describe_unguarded(sql).await;
        if guard {
            if read.is_err() {
                let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_describe").await;
            }
            let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_describe").await;
        }
        read
    }

    async fn describe_unguarded(&mut self, sql: &str) -> Result<Vec<PgField>, PgNotice> {
        let b = self.bridge();
        b.parse("", sql, &[]);
        b.describe(b'S', "");
        b.sync();
        let mut error = None;
        let mut fields = Vec::new();
        loop {
            let frame = b.next().await.map_err(|e| PgNotice {
                code: "08006".into(),
                message: e.to_string(),
                ..Default::default()
            })?;
            match frame.tag {
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'T' => fields = parse_row_description(frame.body).unwrap_or_default(),
                b'Z' => break,
                _ => {}
            }
        }
        match error {
            Some(e) => Err(e),
            None => Ok(fields),
        }
    }

    /// The view a name is, `None` when it is a table or nothing.
    pub(super) async fn view_named(&mut self, name: &str) -> Result<Option<crate::core::rql::views::ViewDef>, MyError> {
        let database = self.database().clone();
        let name = stored_name(name);
        if database.schema_view(&name).is_some() {
            return Ok(None);
        }
        crate::core::rql::views::lookup(&database, &name, None).await.map_err(|e| MyError::new(1105, "HY000", e))
    }

    /// A query's columns as SHOW COLUMNS describes them: a view's.
    pub(super) async fn query_columns(&mut self, sql: &str) -> Result<Vec<Described>, MyError> {
        let fields = self.describe_sql(sql).await.map_err(|e| results::error_from_engine(&e))?;
        Ok(fields.into_iter().map(|f| described_field(&f)).collect())
    }

    /// A table's or a view's columns as SHOW COLUMNS describes them.
    pub(super) async fn describe_table(&mut self, table: &str) -> Result<Vec<Described>, MyError> {
        if let Some((schema, view)) = table.split_once('.')
            && crate::mysql::databases::is_system(schema)
        {
            return self.describe_system_view(schema, view).await;
        }
        self.load_names(&[Token::op("*")]).await;
        let notes = self.load_notes().await;
        self.describe_with(table, &notes).await
    }

    async fn describe_with(&mut self, table: &str, notes: &Notes) -> Result<Vec<Described>, MyError> {
        let name = stored_name(table);
        let database = self.database().clone();
        let Some(schema) = database.schema_view(&name).map(|v| v.schema().clone()) else {
            if self.view_named(&name).await?.is_none() {
                return Err(no_table(self.database_name(), table));
            }
            self.may_see(&name).await?;
            return self.query_columns(&format!("SELECT * FROM {}", crate::sqlcompat::ident_sql(&name))).await;
        };
        self.may_see(&name).await?;
        // The engine's view shows a name's spaces as spaces.
        let mut spellings = vec![translate::string_sql(name.as_bytes())];
        let spaced = shown_spaces(&name).into_owned();
        if spaced != name {
            spellings.push(translate::string_sql(spaced.as_bytes()));
        }
        let rows = self
            .read_guarded(
                &format!("SELECT {ENGINE_COLUMNS} FROM information_schema.columns WHERE table_name IN ({}) ORDER BY ordinal_position", spellings.join(", ")),
                false,
            )
            .await
            .map_err(|e| results::error_from_engine(&e))?;
        let mut described = described_from(&schema, rows, &name, notes);
        if let Some(declared) = self.names.get(&spaced) {
            for c in &mut described {
                if let Some(shown) = declared.get(&c.name) {
                    c.name = shown.clone();
                }
            }
        }
        Ok(described)
    }

    async fn describe_system_view(&mut self, schema: &str, view: &str) -> Result<Vec<Described>, MyError> {
        let tokens = vec![
            Token::word("SELECT"),
            Token::op("*"),
            Token::word("FROM"),
            Token::word(schema),
            Token::op("."),
            Token::word(view),
        ];
        self.load_columns_view(&tokens).await;
        self.load_system_views(&tokens).await?;
        let forward = self.translated(b"", tokens, false)?;
        let sql = forward.statements.first().cloned().unwrap_or_default();
        self.query_columns(&sql).await
    }

    /// Whether the session's role may read `name`: a definition is shown to
    /// those only, as MySQL's SHOW VIEW privilege has it.
    pub(super) async fn may_read(&mut self, name: &str) -> bool {
        if self.login.superuser {
            return true;
        }
        let name = translate::string_sql(crate::sqlcompat::ident_sql(name).as_bytes());
        matches!(
            self.read_guarded(&format!("SELECT has_table_privilege({name}, 'SELECT')"), false).await,
            Ok(rows) if rows.first().and_then(|r| r.first()).and_then(|v| v.as_deref()).is_some_and(|v| v.starts_with('t'))
        )
    }

    /// Those of `names` the session's role holds some privilege on, a
    /// column's among them: MySQL shows a plain account no other table.
    /// `None`: all of them, for a superuser. A temporary table is the
    /// session's own.
    pub(super) async fn visible(&mut self, names: &[String]) -> Result<Option<HashSet<String>>, PgNotice> {
        if self.login.superuser {
            return Ok(None);
        }
        let (own, asked): (Vec<&String>, Vec<&String>) = names.iter().partition(|n| n.starts_with(crate::sqlcompat::TEMP_PREFIX));
        let mut held: HashSet<String> = own.into_iter().cloned().collect();
        for part in asked.chunks(200) {
            let calls: Vec<String> = part
                .iter()
                .map(|n| {
                    let name = translate::string_sql(crate::sqlcompat::ident_sql(n).as_bytes());
                    format!(
                        "has_any_column_privilege({name}, 'SELECT, INSERT, UPDATE, REFERENCES') OR has_table_privilege({name}, 'DELETE, TRIGGER, TRUNCATE')"
                    )
                })
                .collect();
            let rows = self.read_guarded(&format!("SELECT {}", calls.join(", ")), false).await?;
            let answers = rows.into_iter().next().unwrap_or_default();
            held.extend(part.iter().zip(answers).filter(|(_, a)| a.as_deref().is_some_and(|a| a.starts_with('t'))).map(|(n, _)| n.to_string()));
        }
        Ok(Some(held))
    }

    /// Refuses a relation the role holds nothing on ([`Self::visible`]).
    async fn may_see(&mut self, name: &str) -> Result<(), MyError> {
        let held = self.visible(&[name.to_string()]).await.map_err(|e| results::error_from_engine(&e))?;
        if held.is_none_or(|held| held.contains(name)) {
            return Ok(());
        }
        Err(MyError::new(1142, "42000", format!("SELECT command denied to user '{}'@'%' for table '{}'", self.user, shown_spaces(name))))
    }

    /// Each view's owner, as `role@host`; one without a recorded owner is
    /// the bootstrap role's.
    pub(super) async fn view_owners(&mut self) -> HashMap<String, String> {
        self.read_guarded(
            "SELECT c.relname, r.rolname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_roles r ON r.oid = c.relowner WHERE c.relkind IN ('v', 'm')",
            false,
        )
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|r| match r.as_slice() {
            [Some(view), Some(owner)] => Some((shown_spaces(view).into_owned(), owner.clone())),
            _ => None,
        })
        .collect()
    }

    pub(super) fn default_owner(&self) -> String {
        self.shared.config.bootstrap_user.clone()
    }

    /// `SHOW CREATE VIEW`'s text.
    pub(super) async fn create_view_text(&mut self, view: &crate::core::rql::views::ViewDef) -> Result<String, MyError> {
        let shown = shown_spaces(&view.name).into_owned();
        if !self.may_read(&view.name).await {
            return Err(MyError::new(
                1142,
                "42000",
                format!("SHOW VIEW command denied to user '{}'@'%' for table '{shown}'", self.user),
            ));
        }
        let owner = self.view_owners().await.remove(&shown).unwrap_or_else(|| self.default_owner());
        let query = match declared::mysql_query(&view.definition) {
            Some(query) => query,
            None => format!("/* in the engine's SQL */ {}", view.definition),
        };
        Ok(format!(
            "CREATE ALGORITHM=UNDEFINED DEFINER={}@`%` SQL SECURITY DEFINER VIEW {} AS {query}",
            declared::mysql_name(&owner),
            declared::mysql_name(&shown),
        ))
    }

    /// `SHOW CREATE TABLE`'s text: a statement MySQL loads.
    pub(super) async fn create_table_text(&mut self, table: &str) -> Result<String, MyError> {
        self.load_names(&[Token::op("*")]).await;
        let notes = self.load_notes().await;
        let described = self.describe_with(table, &notes).await?;
        let name = stored_name(table);
        let shown_table = shown_spaces(&name).into_owned();
        let database = self.database().clone();
        let quoted = declared::mysql_name;
        let declared_names = self.names.get(&shown_table).cloned().unwrap_or_default();
        let spelled = |column: &str| {
            let column = shown_spaces(column).into_owned();
            declared_names.get(&column).cloned().unwrap_or(column)
        };
        // What MySQL has no words for.
        let mut left_out: Vec<String> = Vec::new();
        let mut lines: Vec<String> = Vec::new();
        for c in &described {
            let mut line = format!("  {} {}", quoted(&c.name), c.mysql_type);
            // A case-insensitive column says so, so a dump made from
            // this loads as the same column.
            if c.text && c.collation != "utf8mb4_bin" {
                line.push_str(&format!(" COLLATE {}", c.collation));
            }
            if !c.nullable {
                line.push_str(" NOT NULL");
            } else if base_type(&c.mysql_type) == "timestamp" {
                line.push_str(" NULL");
            }
            if c.auto {
                line.push_str(" AUTO_INCREMENT");
            } else if let Some(d) = &c.default_sql {
                line.push_str(&format!(" DEFAULT {d}"));
            } else if let Some(d) = &c.default {
                left_out.push(format!("{} DEFAULT {d}", quoted(&c.name)));
            } else if c.nullable {
                line.push_str(" DEFAULT NULL");
            }
            if let Some(clock) = &c.on_update {
                line.push_str(&format!(" ON UPDATE {clock}"));
            }
            if !c.comment.is_empty() {
                line.push_str(&format!(" COMMENT {}", declared::mysql_string(&c.comment)));
            }
            lines.push(line);
        }
        let rows = self.index_rows(&name)?;
        let mut keys: Vec<(String, bool, Vec<String>, bool)> = Vec::new();
        for r in rows {
            let key = r[2].clone().unwrap_or_default();
            let non_unique = r[1].as_deref() == Some("1");
            let column = r[4].clone().unwrap_or_default();
            let fulltext = r[10].as_deref() == Some("FULLTEXT");
            match keys.iter_mut().find(|k| k.0 == key) {
                Some(k) => k.2.push(column),
                None => keys.push((key, non_unique, vec![column], fulltext)),
            }
        }
        for (key, non_unique, columns, fulltext) in keys {
            let base = |column: &str| {
                let column = spelled(column);
                described.iter().find(|c| c.name == column).map(|c| base_type(&c.mysql_type)).unwrap_or("")
            };
            let shown_key = declared_names.get(&translate::index_name_key(&key)).cloned().unwrap_or_else(|| shown_spaces(&key).into_owned());
            if columns.iter().any(|c| base(c) == "json") {
                left_out.push(format!("KEY {} over a json column", quoted(&shown_key)));
                continue;
            }
            // A TEXT or BLOB key needs a length (1170), of 768 characters at
            // most in all.
            let prefix = 768 / columns.len().max(1);
            let cols = columns
                .iter()
                .map(|c| if !fulltext && is_long(base(c)) { format!("{}({prefix})", quoted(&spelled(c))) } else { quoted(&spelled(c)) })
                .collect::<Vec<_>>()
                .join(",");
            lines.push(if key == "PRIMARY" {
                format!("  PRIMARY KEY ({cols})")
            } else if fulltext {
                format!("  FULLTEXT KEY {} ({cols})", quoted(&shown_key))
            } else if non_unique {
                format!("  KEY {} ({cols})", quoted(&shown_key))
            } else {
                format!("  UNIQUE KEY {} ({cols})", quoted(&shown_key))
            });
        }
        if let Some(view) = database.schema_view(&name) {
            use crate::core::rql::foreign_key::ReferentialAction as A;
            let action = |a: &A| match a {
                A::NoAction => None,
                A::Restrict => Some("RESTRICT"),
                A::Cascade => Some("CASCADE"),
                A::SetNull => Some("SET NULL"),
                A::SetDefault => Some("SET DEFAULT"),
            };
            for fk in view.schema().foreign_keys.iter().filter(|f| !f.is_deleted) {
                let parent = shown_spaces(&fk.parent_table).into_owned();
                let parent_names = self.names.get(&parent);
                let own = fk.columns.iter().map(|c| quoted(&spelled(c))).collect::<Vec<_>>().join(", ");
                let theirs = fk
                    .parent_columns
                    .iter()
                    .map(|c| {
                        let c = shown_spaces(c).into_owned();
                        quoted(parent_names.and_then(|n| n.get(&c)).unwrap_or(&c))
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut line =
                    format!("  CONSTRAINT {} FOREIGN KEY ({own}) REFERENCES {} ({theirs})", quoted(&fk.name), quoted(&parent));
                if let Some(a) = action(&fk.on_delete) {
                    line.push_str(&format!(" ON DELETE {a}"));
                }
                if let Some(a) = action(&fk.on_update) {
                    line.push_str(&format!(" ON UPDATE {a}"));
                }
                lines.push(line);
            }
            for check in view.schema().checks.iter().filter(|c| !c.is_deleted && !declared::is_type_check(&c.name)) {
                match declared::mysql_expression(&check.shown()) {
                    Some(words) => lines.push(format!("  CONSTRAINT {} CHECK ({words})", quoted(&check.name))),
                    None => left_out.push(format!("CONSTRAINT {} CHECK ({})", quoted(&check.name), check.shown())),
                }
            }
        }
        let counter = match self.next_id(&name, true).await {
            Some(n) if n > 1 => format!(" AUTO_INCREMENT={n}"),
            _ => String::new(),
        };
        let comment =
            notes.table_comment(&name).map(|c| format!(" COMMENT={}", declared::mysql_string(c))).unwrap_or_default();
        let left_out = if left_out.is_empty() {
            String::new()
        } else {
            format!(" /* not in MySQL's words: {} */", left_out.join("; ").replace("*/", "* /").replace("/*", "/ *"))
        };
        Ok(format!(
            "CREATE TABLE {} (\n{}\n) ENGINE=InnoDB{counter} DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin{comment}{left_out}",
            quoted(&shown_table),
            lines.join(",\n")
        ))
    }

    /// The next AUTO_INCREMENT id of a table; `None` without such a column,
    /// or when only a scan of a large table could tell (`scan` false) after
    /// a restart.
    pub(super) async fn next_id(&mut self, table: &str, scan: bool) -> Option<i64> {
        use crate::core::rql::sequence;
        let database = self.database().clone();
        let column = translate::auto_increment_column(&database, table)?;
        let expression = database
            .schema_view(table)?
            .schema()
            .defaults
            .iter()
            .filter(|d| !d.is_deleted && d.column == column)
            .map(|d| d.expression.clone())
            .next_back()?;
        let name = sequence::parse_nextval(&expression);
        if let Some(last) = name.as_deref().and_then(|name| sequence::current(database.id, name)) {
            return Some(last.saturating_add(1));
        }
        // Not drawn from since the server started: past the largest id, and
        // past the table's record of the counter.
        if !scan {
            return None;
        }
        let ident = crate::sqlcompat::ident_sql;
        let rows = self.read_guarded(&format!("SELECT max({}) FROM {}", ident(&column), ident(table)), false).await.ok()?;
        let largest = rows.first().and_then(|r| r.first()).cloned().flatten().and_then(|n| n.parse::<i64>().ok()).unwrap_or(0);
        let floor = name.and_then(|name| crate::core::rql::sequence_catalog::implicit_floor(&database, table, &name));
        Some(largest.max(floor.unwrap_or(0)).max(0).saturating_add(1))
    }
}

/// A result's column as SHOW COLUMNS describes a view's.
fn described_field(f: &PgField) -> Described {
    let m = f.type_modifier;
    let clock = |name: &str| if (0..6).contains(&m) { format!("{name}({m})").replace("(0)", "") } else { format!("{name}(6)") };
    let (mysql_type, text) = match f.type_oid {
        16 => ("tinyint(1)".to_string(), false),
        21 => ("smallint".into(), false),
        23 => ("int".into(), false),
        20 | 26 => ("bigint".into(), false),
        700 => ("float".into(), false),
        701 => ("double".into(), false),
        1700 if m >= 4 => (format!("decimal({},{})", ((m - 4) >> 16) & 0xffff, (m - 4) & 0xffff), false),
        1700 => ("decimal(65,30)".into(), false),
        1042 | 1043 if m > 4 => (format!("varchar({})", m - 4), true),
        1082 => ("date".into(), false),
        1083 | 1266 => (clock("time"), false),
        1114 => (clock("datetime"), false),
        1184 => (clock("timestamp"), false),
        17 => ("longblob".into(), false),
        114 | 3802 => ("json".into(), false),
        2950 => ("char(36)".into(), true),
        _ => ("text".into(), true),
    };
    Described {
        name: shown_spaces(&f.name).into_owned(),
        mysql_type,
        text,
        collation: "utf8mb4_bin",
        nullable: true,
        key: String::new(),
        expression: None,
        default: None,
        default_sql: None,
        extra: String::new(),
        on_update: None,
        comment: String::new(),
        auto: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(mysql_type: &str, expression: Option<&str>) -> Described {
        Described {
            name: "c".into(),
            mysql_type: mysql_type.into(),
            text: mysql_type.starts_with("varchar") || mysql_type == "text",
            collation: "utf8mb4_bin",
            nullable: true,
            key: String::new(),
            expression: expression.map(str::to_string),
            default: None,
            default_sql: None,
            extra: String::new(),
            on_update: None,
            comment: String::new(),
            auto: false,
        }
    }

    /// Mutations: the clock printed without the column's precision (MySQL
    /// refuses it, 1067), a function printed as a string, a TEXT default
    /// without its parentheses (1101).
    #[test]
    fn defaults_are_what_mysql_loads() {
        for (ty, expression, shown, sql) in [
            ("datetime(6)", "now()", "CURRENT_TIMESTAMP(6)", Some("CURRENT_TIMESTAMP(6)")),
            ("datetime(6)", "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP(6)", Some("CURRENT_TIMESTAMP(6)")),
            ("char(36)", "gen_random_uuid()", "uuid()", Some("(uuid())")),
            ("varchar(20)", "'it''s'", "it's", Some("'it''s'")),
            ("text", "'x'", "x", Some("('x')")),
            ("tinyint(1)", "true", "1", Some("1")),
            ("int", "5", "5", Some("5")),
            ("text", "my_function(1)", "my_function(1)", None),
        ] {
            let mut c = column(ty, Some(expression));
            settle(&mut c, "t", &Notes::default());
            assert_eq!((c.default.as_deref(), c.default_sql.as_deref()), (Some(shown), sql), "{ty} {expression}");
        }
    }

    /// Mutation: a declared type kept after another front end retyped the
    /// column.
    #[test]
    fn a_declared_type_holds_while_the_engines_does() {
        let mut notes = Notes::default();
        notes.types.insert(("t".into(), "c".into()), ("int unsigned".into(), "bigint".into()));
        notes.on_update.insert(("t".into(), "c".into()));
        let mut c = column("bigint", None);
        settle(&mut c, "t", &notes);
        assert_eq!(c.mysql_type, "int unsigned");
        let mut c = column("text", None);
        settle(&mut c, "t", &notes);
        assert_eq!(c.mysql_type, "text");
        let mut c = column("datetime(3)", Some("now()"));
        settle(&mut c, "t", &notes);
        assert_eq!(c.extra, "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)");
    }

    #[test]
    fn type_facts() {
        assert_eq!(base_type("int unsigned"), "int");
        assert_eq!(facts("enum('a','it''s')").length, Some(4));
        assert_eq!(facts(r"enum('a\\b')").length, Some(3));
        assert_eq!(facts("set('x','yz')").length, Some(4));
        assert_eq!(facts("bigint unsigned").precision, Some(20));
        assert_eq!((facts("decimal(10,2)").precision, facts("decimal(10,2)").scale), (Some(10), Some(2)));
        assert_eq!(facts("datetime(3)").fraction, Some(3));
        assert_eq!((facts("varchar(20)").length, facts("varchar(20)").octets), (Some(20), Some(80)));
    }
}

//! The reports a MySQL client reads that are no table: EXPLAIN in MySQL's
//! forms, CHECK / ANALYZE / OPTIMIZE / REPAIR TABLE, SHOW GRANTS, SLEEP, and
//! which table and column each column of a result comes from.

use super::*;
use crate::mysql::declared::mysql_name;
use crate::mysql::results::Origin;

/// The FROM of the statement being run: what a result's columns are
/// labelled with. Empty for a statement over one table without an alias.
#[derive(Debug, Default)]
pub(super) struct Labels {
    /// (label, table)
    relations: Vec<(String, String)>,
    /// An outer join: any column can be NULL, whatever its table says.
    outer: bool,
}

/// [`Labels`] of a SELECT.
pub(super) fn labels_of(tokens: &[Token]) -> Labels {
    if !tokens.first().is_some_and(|t| t.is_word("SELECT")) {
        return Labels::default();
    }
    let Some(from) = translate::find_top(tokens, 1, &["FROM"]) else { return Labels::default() };
    // `FROM t`, `FROM t WHERE …`: the table is its own label.
    if tokens.get(from + 1).is_some_and(|t| t.ident().is_some())
        && tokens.get(from + 2).is_none_or(|t| ["WHERE", "ORDER", "GROUP", "LIMIT", "FOR"].iter().any(|w| t.is_word(w)))
    {
        return Labels::default();
    }
    Labels {
        relations: translate::from_relations(tokens, from).into_iter().filter_map(|(label, table)| Some((label, table?))).collect(),
        outer: tokens[from..].iter().any(|t| t.is_word("LEFT") || t.is_word("RIGHT") || t.is_word("FULL")),
    }
}

/// How long the origins read from the schemas are kept: another session's
/// ALTER is seen after it.
const ORIGINS_TTL: std::time::Duration = std::time::Duration::from_secs(5);

/// A result column's origin, by the engine's table and column numbers.
#[derive(Default)]
pub(super) struct Origins {
    database: String,
    read: Option<std::time::Instant>,
    known: HashMap<(u32, i16), Option<StdArc<Origin>>>,
}

impl Origins {
    pub(super) fn forget(&mut self) {
        self.read = None;
    }
}

/// How a statement asked to be explained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    Traditional,
    Json,
    /// The engine's plan, a step on each line: MySQL's FORMAT=TREE, which
    /// EXPLAIN ANALYZE answers too.
    Tree,
}

/// One relation a plan reads.
#[derive(Debug, Default, PartialEq)]
struct Step {
    kind: &'static str,
    /// The engine's name; `None` for a plan that reads no table.
    table: Option<String>,
    label: String,
    condition: Option<String>,
    temporary: bool,
    sorted: bool,
}

/// The relations of the engine's plan (`pgwire::explain`), as MySQL lists
/// them. What the engine decides only as it runs (the index used) is not in
/// it, and stays unknown.
fn steps(lines: &[String]) -> Vec<Step> {
    let mut out: Vec<Step> = Vec::new();
    let mut kind = "SIMPLE";
    let (mut sorted, mut temporary) = (false, false);
    // Whether a `Filter:` read now is a HAVING's, and a join's own filter.
    let mut grouped = false;
    let mut joined: Option<String> = None;
    // Within the scan of a view, before that of the first table it reads.
    let mut viewed = false;
    for line in lines {
        let line = line.trim();
        for (verb, name) in [("Insert on ", "INSERT"), ("Update on ", "UPDATE"), ("Delete on ", "DELETE")] {
            if let Some(table) = line.strip_prefix(verb) {
                kind = name;
                if name == "INSERT" {
                    out.push(Step { kind, table: Some(table.to_string()), label: table.to_string(), ..Default::default() });
                }
            }
        }
        if line == "Sort" {
            sorted = true;
        } else if line == "HashAggregate" || line == "Aggregate" {
            temporary |= line == "HashAggregate";
            grouped = true;
        } else if line == "Hash Join" {
            grouped = false;
        } else if line.starts_with("Subquery Scan on ") {
            (grouped, viewed) = (false, true);
        } else if let Some(scan) = line.strip_prefix("Scan on ") {
            (grouped, viewed) = (false, false);
            let (table, label) = scan.split_once(' ').unwrap_or((scan, scan));
            out.push(Step { kind, table: Some(table.to_string()), label: label.to_string(), ..Default::default() });
        } else if let Some(from) = line.strip_prefix("Scan: ") {
            grouped = false;
            out.push(Step { kind, table: None, label: from.to_string(), ..Default::default() });
        } else if let Some(condition) = line.strip_prefix("Filter: ").or_else(|| line.strip_prefix("Scan Filter: ")) {
            match out.last_mut().filter(|s| s.kind != "INSERT" || s.condition.is_none()) {
                _ if grouped || viewed => {}
                Some(step) => step.condition = Some(condition.to_string()),
                None => joined = Some(condition.to_string()),
            }
        }
    }
    if out.is_empty() {
        out.push(Step { kind, ..Default::default() });
    }
    if let Some(first) = out.first_mut() {
        first.sorted = sorted;
        first.temporary = temporary;
        if first.condition.is_none() {
            first.condition = joined;
        }
    }
    out
}

/// `EXPLAIN [FORMAT = x | ANALYZE | EXTENDED | PARTITIONS] statement`: the
/// form, whether to run it, and where the statement starts.
fn explained(tokens: &[Token]) -> Result<(Format, bool, usize), MyError> {
    let (mut format, mut analyze, mut at) = (Format::Traditional, false, 1);
    loop {
        let Some(t) = tokens.get(at) else { return Err(MyError::syntax("EXPLAIN needs a statement")) };
        if t.is_word("ANALYZE") {
            analyze = true;
            format = Format::Tree;
            at += 1;
        } else if t.is_word("EXTENDED") || t.is_word("PARTITIONS") {
            at += 1;
        } else if t.is_word("FORMAT") && tokens.get(at + 1).is_some_and(|e| e.is_op("=")) {
            let name = tokens.get(at + 2).and_then(|n| n.ident()).unwrap_or("").to_string();
            format = match name.to_ascii_uppercase().as_str() {
                "TRADITIONAL" => Format::Traditional,
                "JSON" if analyze => return Err(MyError::unsupported("EXPLAIN ANALYZE with JSON format")),
                "JSON" => Format::Json,
                "TREE" => Format::Tree,
                _ => return Err(MyError::new(1791, "HY000", format!("Unknown EXPLAIN format name: '{name}'"))),
            };
            at += 3;
        } else {
            return Ok((format, analyze, at));
        }
    }
}

/// Whether a statement calls SLEEP.
pub(super) fn sleeps(tokens: &[Token]) -> bool {
    // A table may have the name: `INSERT INTO sleep (id) …`.
    const NAMES: &[&str] = &["INTO", "TABLE", "EXISTS", "INSERT", "REPLACE", "IGNORE", "REFERENCES", "ON"];
    tokens.iter().enumerate().any(|(i, t)| {
        t.is_word("SLEEP")
            && tokens.get(i + 1).is_some_and(|p| p.is_op("("))
            && !(i > 0 && (tokens[i - 1].is_op(".") || NAMES.iter().any(|w| tokens[i - 1].is_word(w))))
    })
}

/// Whether a prepared statement is run from its text at each execute: one
/// this session answers itself.
pub(super) fn answered_here(tokens: &[Token]) -> bool {
    tokens.first().is_some_and(|t| ["EXPLAIN", "DESCRIBE", "DESC"].iter().any(|w| t.is_word(w))) || sleeps(tokens)
}

/// `SELECT SLEEP(1), …` without a FROM: each item that is a SLEEP alone (its
/// place and its argument). One within an expression or run for each row is
/// refused: the engine sleeps for a statement, not for a value.
fn sleep_items(tokens: &[Token]) -> Result<Vec<(usize, Vec<Token>)>, MyError> {
    let refused = || MyError::unsupported("SLEEP other than as an item of a SELECT without FROM");
    let doing = tokens.first().is_some_and(|t| t.is_word("DO"));
    if !(doing || tokens.first().is_some_and(|t| t.is_word("SELECT"))) || translate::find_top(tokens, 1, &["FROM", "UNION", "WHERE"]).is_some() {
        return Err(refused());
    }
    let mut out = Vec::new();
    for (k, item) in lex::split_commas(&tokens[1..]).into_iter().enumerate() {
        if !sleeps(&item) {
            continue;
        }
        let close = item.get(1).filter(|p| p.is_op("(")).and_then(|_| lex::matching_paren(&item, 1));
        let alone = item[0].is_word("SLEEP")
            && close.is_some_and(|c| {
                let rest = &item[c + 1..];
                rest.is_empty() || (rest.len() == 1 && rest[0].ident().is_some()) || (rest.len() == 2 && rest[0].is_word("AS"))
            });
        let argument = item[2..close.unwrap_or(2)].to_vec();
        if !alone || argument.is_empty() || sleeps(&argument) {
            return Err(refused());
        }
        out.push((k, argument));
    }
    Ok(out)
}

impl Session {
    /// The columns of a result, each with the table and column it is of.
    pub(super) fn describe_fields(&mut self, fields: &[PgField]) -> Vec<MyColumn> {
        let mut columns: Vec<MyColumn> = fields.iter().map(results::column_for).collect();
        if !fields.iter().any(|f| f.table_oid != 0) {
            return columns;
        }
        let fresh = self.origins.read.is_some_and(|at| at.elapsed() < ORIGINS_TTL) && self.origins.database == self.database_name();
        if !fresh {
            self.origins =
                Origins { database: self.database_name().to_string(), read: Some(std::time::Instant::now()), known: HashMap::new() };
        }
        let unknown: Vec<(i64, i64)> = fields
            .iter()
            .filter(|f| f.table_oid != 0 && !self.origins.known.contains_key(&(f.table_oid, f.column)))
            .map(|f| (i64::from(f.table_oid), i64::from(f.column)))
            .collect();
        if !unknown.is_empty() {
            self.read_origins(&unknown);
        }
        for (column, f) in columns.iter_mut().zip(fields) {
            if f.table_oid == 0 {
                continue;
            }
            let Some(origin) = self.origins.known.get(&(f.table_oid, f.column)).cloned().flatten() else { continue };
            column.flags |= origin.flags;
            if self.labels.outer {
                column.flags &= !results::F_NOT_NULL;
            }
            // Two labels of one table (a self join): the engine does not say
            // which, and the table's name is not wrong of either.
            let mut labels = self.labels.relations.iter().filter(|(_, table)| *table == origin.table);
            if let (Some((label, _)), None) = (labels.next(), labels.next())
                && *label != origin.table
            {
                column.label = Some(label.clone());
            }
            column.origin = Some(origin);
        }
        columns
    }

    fn read_origins(&mut self, pairs: &[(i64, i64)]) {
        let database = self.database().clone();
        for (oid, attnum) in pairs {
            if let (Ok(oid), Ok(attnum)) = (u32::try_from(*oid), i16::try_from(*attnum)) {
                self.origins.known.insert((oid, attnum), None);
            }
        }
        for (oid, table, named) in crate::core::rql::catalog_model::origin_names(&database, pairs) {
            let Some(view) = database.schema_view(&table) else { continue };
            let schema = view.schema();
            let keys = index_rows_of(&database, &table).unwrap_or_default();
            let auto = translate::auto_increment_column(&database, &table);
            let shown_table = shown_spaces(&table).into_owned();
            for (attnum, name) in named {
                let shown = shown_spaces(&name).into_owned();
                let stored = shown.replace(' ', crate::core::sql_scan::SPACE_IN_NAME);
                let mut flags = 0;
                for r in keys.iter().filter(|r| r[4].as_deref() == Some(shown.as_str())) {
                    let key = r[2].as_deref().unwrap_or_default();
                    let first = r[3].as_deref() == Some("1");
                    // How many columns the key has.
                    let columns = keys.iter().filter(|k| k[2] == r[2]).count();
                    if key == "PRIMARY" {
                        flags |= results::F_PRI_KEY | results::F_NOT_NULL;
                    } else if first && r[1].as_deref() == Some("0") && columns == 1 {
                        flags |= results::F_UNIQUE_KEY;
                    } else if first {
                        flags |= results::F_MULTIPLE_KEY;
                    }
                }
                if !crate::core::rql::nullable::is_nullable(&stored, &schema.fields) {
                    flags |= results::F_NOT_NULL;
                }
                if auto.as_deref() == Some(stored.as_str()) {
                    flags |= results::F_AUTO_INCREMENT;
                }
                let column = self.names.get(&shown_table).and_then(|n| n.get(&shown)).cloned().unwrap_or(shown);
                if let (Ok(oid), Ok(attnum)) = (u32::try_from(oid), i16::try_from(attnum)) {
                    self.origins
                        .known
                        .insert((oid, attnum), Some(StdArc::new(Origin { table: shown_table.clone(), column, flags })));
                }
            }
        }
    }

    /// The rows the engine counts in each table, by its own name.
    pub(super) async fn row_counts(&mut self) -> Result<HashMap<String, u64>, PgNotice> {
        let rows = self.read_guarded("SELECT relname, reltuples FROM pg_catalog.pg_class", false).await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| match r.as_slice() {
                // -1 where nothing was counted yet.
                [Some(name), Some(n)] => {
                    Some((translate::stored_name(name), n.parse::<f64>().unwrap_or(0.0).max(0.0) as u64))
                }
                _ => None,
            })
            .collect())
    }

    /// EXPLAIN of a statement, in the form MySQL answers. The plan is the
    /// engine's; what it does not know (the index a scan will use) is NULL.
    pub(super) async fn explain(&mut self, sql: &[u8], tokens: Vec<Token>, more: bool, rows_mode: Rows) -> io::Result<bool> {
        match self.explain_rows(sql, tokens).await {
            Ok((columns, rows)) => self.send_rows(columns, rows, Filter::default(), more, rows_mode).await,
            Err(e) => {
                self.err(&e);
                Ok(false)
            }
        }
    }

    async fn explain_rows(&mut self, sql: &[u8], tokens: Vec<Token>) -> Result<(Vec<MyColumn>, Vec<Vec<Option<String>>>), MyError> {
        let (format, analyze, at) = explained(&tokens)?;
        if analyze && !(tokens[at].is_word("SELECT") || tokens[at].is_word("WITH")) {
            // It would run the write.
            return Err(MyError::unsupported("EXPLAIN ANALYZE of a statement that writes"));
        }
        let mut plain = vec![Token::word("EXPLAIN")];
        plain.extend(tokens[at..].iter().cloned());
        self.load_columns_view(&plain).await;
        self.load_system_views(&plain).await?;
        let forward = self.translated(sql, plain, false)?;
        let mut statement = forward.statements.first().cloned().unwrap_or_default();
        if analyze {
            statement = statement.replacen("EXPLAIN ", "EXPLAIN ANALYZE ", 1);
        }
        let lines: Vec<String> = self
            .read_guarded(&statement, false)
            .await
            .map_err(|e| results::error_from_engine(&e))?
            .into_iter()
            .filter_map(|r| r.into_iter().next().flatten())
            .collect();
        let report = |text: String| (vec![MyColumn::text("EXPLAIN")], vec![vec![Some(text)]]);
        if format == Format::Tree {
            return Ok(report(lines.join("\n")));
        }
        let counts = self.row_counts().await.unwrap_or_default();
        let steps = steps(&lines);
        let rows_of = |s: &Step| s.table.as_deref().and_then(|t| counts.get(translate::stored_key(t).as_ref())).copied();
        if format == Format::Json {
            let mut read: Vec<serde_json::Value> = steps
                .iter()
                .filter(|s| !s.label.is_empty())
                .map(|s| {
                    let mut table = serde_json::json!({ "table_name": shown_spaces(&s.label) });
                    if let Some(n) = rows_of(s) {
                        table["rows_examined_per_scan"] = n.into();
                    }
                    if let Some(c) = &s.condition {
                        table["attached_condition"] = c.as_str().into();
                    }
                    serde_json::json!({ "table": table })
                })
                .collect();
            let mut block = serde_json::json!({ "select_id": 1 });
            match read.len() {
                0 => block["message"] = "No tables used".into(),
                1 => block["table"] = read.remove(0)["table"].take(),
                _ => block["nested_loop"] = read.into(),
            }
            if steps[0].sorted {
                block["using_filesort"] = true.into();
            }
            if steps[0].temporary {
                block["using_temporary_table"] = true.into();
            }
            // The engine's own words, which say more than MySQL's form has
            // room for.
            block["plan"] = lines.into();
            let text = serde_json::to_string_pretty(&serde_json::json!({ "query_block": block })).unwrap_or_default();
            return Ok(report(text));
        }
        let (t, i) = (MyColumn::text, MyColumn::int);
        let columns = vec![
            i("id"),
            t("select_type"),
            t("table"),
            t("partitions"),
            t("type"),
            t("possible_keys"),
            t("key"),
            t("key_len"),
            t("ref"),
            i("rows"),
            t("filtered"),
            t("Extra"),
        ];
        let rows = steps
            .iter()
            .map(|s| {
                let mut extra = Vec::new();
                if s.condition.is_some() {
                    extra.push("Using where");
                }
                if s.temporary {
                    extra.push("Using temporary");
                }
                if s.sorted {
                    extra.push("Using filesort");
                }
                if s.label.is_empty() {
                    extra.push("No tables used");
                }
                // Without a condition every row is read; with one, how is
                // decided as the scan runs.
                let whole = s.condition.is_none() && s.table.is_some() && s.kind != "INSERT";
                vec![
                    Some("1".to_string()),
                    Some(s.kind.to_string()),
                    (!s.label.is_empty()).then(|| shown_spaces(&s.label).into_owned()),
                    None,
                    whole.then(|| "ALL".to_string()),
                    None,
                    None,
                    None,
                    None,
                    rows_of(s).filter(|_| s.kind != "INSERT").map(|n| n.to_string()),
                    whole.then(|| "100.00".to_string()),
                    (!extra.is_empty()).then(|| extra.join("; ")),
                ]
            })
            .collect();
        Ok((columns, rows))
    }

    /// CHECK, ANALYZE, OPTIMIZE and REPAIR TABLE: MySQL answers rows, a
    /// status for each table. What the engine has no counterpart for says
    /// so in them.
    pub(super) async fn maintain(&mut self, op: &'static str, tables: Vec<String>, more: bool, rows_mode: Rows) -> io::Result<bool> {
        let analyzes = matches!(op, "analyze" | "optimize");
        if op != "check" {
            if let Err(e) = self.implicit_commit().await {
                self.err(&e);
                return Ok(false);
            }
        }
        let db = self.database_name().to_string();
        let mut rows = Vec::new();
        for table in tables {
            let name = translate::stored_name(&table);
            let full = format!("{db}.{}", shown_spaces(&name));
            let mut say = |kind: &str, text: String| {
                rows.push(vec![Some(full.clone()), Some(op.to_string()), Some(kind.to_string()), Some(text)]);
            };
            if self.database().schema_view(&name).is_none() || name.starts_with("__") {
                if matches!(self.view_named(&name).await, Ok(Some(_))) && !name.starts_with("__") {
                    if op == "check" {
                        say("status", "OK".into());
                    } else {
                        say("Error", format!("'{full}' is not BASE TABLE"));
                        say("status", "Operation failed".into());
                    }
                } else {
                    say("Error", format!("Table '{full}' doesn't exist"));
                    say("status", "Operation failed".into());
                }
                continue;
            }
            if !analyzes {
                // The engine checks a page as it reads it and repairs from
                // its log at open: it has no such statement.
                say("note", format!("The storage engine for the table doesn't support {op}"));
                continue;
            }
            if op == "optimize" {
                say("note", "Space is reclaimed in the background; the statistics are read again".into());
            }
            match self.silent(&format!("ANALYZE {}", crate::sqlcompat::ident_sql(&name))).await {
                Ok(_) => say("status", "OK".into()),
                Err(e) => {
                    say("Error", results::error_from_engine(&e).message);
                    say("status", "Operation failed".into());
                }
            }
        }
        let columns = ["Table", "Op", "Msg_type", "Msg_text"].map(MyColumn::text).to_vec();
        self.send_rows(columns, rows, Filter::default(), more, rows_mode).await
    }

    /// SHOW GRANTS: the session's own, or another account's for a
    /// superuser.
    pub(super) async fn grants(&mut self, user: Option<String>) -> Result<(String, Vec<Vec<Option<String>>>), MyError> {
        let user = user.unwrap_or_else(|| self.user.clone());
        if user != self.user && !self.login.superuser {
            return Err(MyError::new(1044, "42000", format!("Access denied for user '{}'@'%' to database 'mysql'", self.user)));
        }
        let Some(role) = self.visible_roles().await?.into_iter().find(|r| r.name == user) else {
            if user == self.user {
                // A `trust` login without a role of its own.
                let held = if self.login.superuser { "ALL PRIVILEGES" } else { "USAGE" };
                return Ok((user.clone(), vec![vec![Some(format!("GRANT {held} ON *.* TO {}@`%`", mysql_name(&user)))]]));
            }
            return Err(MyError::new(1141, "42000", format!("There is no such grant defined for user '{user}' on host '%'")));
        };
        let to = format!("TO {}@`%`", mysql_name(&user));
        let mut lines = Vec::new();
        if role.superuser || (user == self.user && self.login.superuser) {
            lines.push(format!("GRANT ALL PRIVILEGES ON *.* {to} WITH GRANT OPTION"));
        } else {
            lines.push(format!("GRANT USAGE ON *.* {to}"));
            let db = mysql_name(self.database_name());
            let account = format!("'{user}'@'%'");
            // (table, may grant it on) → the privileges.
            let mut held: BTreeMap<(String, bool), Vec<String>> = BTreeMap::new();
            for r in self.system_rows("table_privileges", &[]).await? {
                if let [Some(grantee), _, _, Some(table), Some(privilege), Some(on)] = r.as_slice()
                    && *grantee == account
                {
                    held.entry((table.clone(), on == "YES")).or_default().push(privilege.clone());
                }
            }
            for r in self.system_rows("column_privileges", &[]).await? {
                if let [Some(grantee), _, _, Some(table), Some(column), Some(privilege), Some(on)] = r.as_slice()
                    && *grantee == account
                {
                    held.entry((table.clone(), on == "YES")).or_default().push(format!("{privilege} ({})", mysql_name(column)));
                }
            }
            for ((table, on), privileges) in held {
                lines.push(format!(
                    "GRANT {} ON {db}.{} {to}{}",
                    privileges.join(", "),
                    mysql_name(&table),
                    if on { " WITH GRANT OPTION" } else { "" }
                ));
            }
        }
        let member = translate::string_sql(user.as_bytes());
        let of = self
            .read_guarded(
                &format!(
                    "SELECT g.rolname, m.admin_option FROM pg_catalog.pg_auth_members m JOIN pg_catalog.pg_roles g ON g.oid = m.roleid \
                     JOIN pg_catalog.pg_roles u ON u.oid = m.member WHERE u.rolname = {member} ORDER BY g.rolname"
                ),
                false,
            )
            .await
            .map_err(|e| results::error_from_engine(&e))?;
        for r in of {
            if let [Some(group), admin] = r.as_slice() {
                let admin = admin.as_deref().is_some_and(|a| a.starts_with('t'));
                lines.push(format!("GRANT {}@`%` {to}{}", mysql_name(group), if admin { " WITH ADMIN OPTION" } else { "" }));
            }
        }
        Ok((user, lines.into_iter().map(|l| vec![Some(l)]).collect()))
    }

    /// The SLEEPs of `SELECT SLEEP(1)`, slept here in order, as the engine
    /// sleeps for a statement; the statement with each one's answer (0, or 1
    /// when a KILL QUERY ended it) in its place.
    pub(super) async fn sleep(&mut self, sql: &[u8], tokens: Vec<Token>) -> Result<Vec<Token>, MyError> {
        let slept = sleep_items(&tokens)?;
        let mut answers = Vec::new();
        for (k, argument) in slept {
            let wrong = || MyError::new(1210, "HY000", "Incorrect arguments to sleep");
            let seconds = self
                .evaluate(&argument)
                .await?
                .and_then(|v| v.text())
                .and_then(|v| v.trim().parse::<f64>().ok())
                .filter(|s| s.is_finite() && *s >= 0.0)
                .ok_or_else(wrong)?;
            let answer = match self.read_guarded(&format!("SELECT pg_sleep({seconds})"), false).await {
                Ok(_) => "0",
                Err(e) if e.code == "57014" => "1",
                Err(e) => return Err(results::error_from_engine(&e)),
            };
            answers.push((k, answer));
        }
        let mut out = vec![tokens[0].clone()];
        for (k, item) in lex::split_commas(&tokens[1..]).into_iter().enumerate() {
            if k > 0 {
                out.push(Token::op(","));
            }
            let Some((_, answer)) = answers.iter().find(|(n, _)| *n == k) else {
                out.extend(item);
                continue;
            };
            let close = lex::matching_paren(&item, 1).unwrap_or(item.len() - 1);
            out.push(Token::new(Tok::Num(answer.to_string())));
            if close + 1 < item.len() {
                out.extend(item[close + 1..].iter().cloned());
            } else {
                let name = translate::written_text(sql, &item);
                out.push(Token::word("AS"));
                out.push(Token::new(Tok::Quoted(if name.is_empty() { "SLEEP".into() } else { name })));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lexed(sql: &str) -> Vec<Token> {
        lex::lex(sql.as_bytes(), Default::default()).unwrap()
    }

    /// Mutations: an alias read as the table, an outer join's columns kept
    /// NOT NULL.
    #[test]
    fn a_from_labels_its_columns() {
        assert!(labels_of(&lexed("SELECT id FROM c")).relations.is_empty());
        assert!(labels_of(&lexed("SELECT id FROM c WHERE id = 1")).relations.is_empty());
        let one = labels_of(&lexed("SELECT id FROM c x"));
        assert_eq!((one.relations, one.outer), (vec![("x".to_string(), "c".to_string())], false));
        let two = labels_of(&lexed("SELECT * FROM shop.c AS x LEFT JOIN o ON o.cid = x.id"));
        assert_eq!(two.relations, [("x".to_string(), "c".to_string()), ("o".to_string(), "o".to_string())]);
        assert!(two.outer);
    }

    /// Mutations: a HAVING taken for a scan's condition, a join's WHERE
    /// lost, `EXPLAIN SELECT 1` without its row.
    #[test]
    fn a_plan_is_a_row_for_each_relation() {
        let plan = |lines: &[&str]| steps(&lines.iter().map(|l| l.to_string()).collect::<Vec<_>>());
        let one = plan(&["Sort", "  Sort Key: n", "  HashAggregate", "    Group Key: n", "    Filter: (count(*) > 1)", "    Scan on c x"]);
        assert_eq!(
            one,
            [Step { kind: "SIMPLE", table: Some("c".into()), label: "x".into(), condition: None, temporary: true, sorted: true }]
        );
        let two = plan(&["Hash Join", "  Inner join o: x.id = o.cid", "  Filter: (x.id > 1)", "  Scan on c x", "  Scan on o"]);
        assert_eq!(two.len(), 2);
        assert_eq!((two[0].condition.as_deref(), two[1].condition.as_deref()), (Some("(x.id > 1)"), None));
        assert_eq!(plan(&["Result"]), [Step { kind: "SIMPLE", ..Default::default() }]);
        // A view's table, without the filter over the view.
        let view = plan(&["Subquery Scan on v", "  Filter: (k = 1)", "  Scan on c", "    Filter: (id > 2)"]);
        assert_eq!(view.len(), 1);
        assert_eq!((view[0].table.as_deref(), view[0].condition.as_deref()), (Some("c"), Some("(id > 2)")));
        let update = plan(&["Update on c", "  Scan on c", "    Filter: (id = 1)"]);
        assert_eq!((update.len(), update[0].kind), (1, "UPDATE"));
    }

    #[test]
    fn explains_forms() {
        assert_eq!(explained(&lexed("EXPLAIN SELECT 1")).unwrap(), (Format::Traditional, false, 1));
        assert_eq!(explained(&lexed("EXPLAIN FORMAT=JSON SELECT 1")).unwrap(), (Format::Json, false, 4));
        assert_eq!(explained(&lexed("EXPLAIN ANALYZE SELECT 1")).unwrap(), (Format::Tree, true, 2));
        assert_eq!(explained(&lexed("EXPLAIN FORMAT=XML SELECT 1")).unwrap_err().code, 1791);
    }

    /// Mutation: a SLEEP inside an expression or over a table's rows
    /// answered without its wait.
    #[test]
    fn a_sleep_is_an_item_of_its_own() {
        assert_eq!(sleep_items(&lexed("SELECT 1, SLEEP(0.01) AS s")).unwrap().len(), 1);
        assert_eq!(sleep_items(&lexed("DO SLEEP(1)")).unwrap()[0].0, 0);
        for sql in ["SELECT SLEEP(1) FROM t", "SELECT 1 + SLEEP(1)", "SELECT IF(SLEEP(1), 1, 2)", "SELECT (1) + SLEEP(1)", "UPDATE t SET a = SLEEP(1)", "SELECT SLEEP()"] {
            assert!(sleep_items(&lexed(sql)).is_err(), "{sql}");
        }
        assert!(!sleeps(&lexed("INSERT INTO sleep (id) VALUES (1)")), "a table of that name");
    }
}

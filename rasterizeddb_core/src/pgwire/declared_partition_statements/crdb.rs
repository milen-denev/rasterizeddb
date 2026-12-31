//! `.crdb` files on the wire (`core::columnar::crdb`): a table's rows
//! written as one, and one taken into a table.
//!
//! ```sql
//! EXPORT CRDB FROM events INTO pieces [DRAIN] [META '<hex>'] [FILE ID '<hex>'];
//! IMPORT CRDB INTO events FROM pieces [ONCE] [SET (tenant_id = 7, site = 'a')] [PUBLISH TO topic];
//! ```
//!
//! A file travels as the rows of a table of pieces, `(seq INTEGER PRIMARY
//! KEY, piece BYTEA NOT NULL)`, numbered from 0: every client that can read
//! and write a `bytea` can carry one, and a file larger than memory is never
//! held whole on either side. `EXPORT` makes that table and fills it;
//! `IMPORT` reads one the client filled. Dropping it is the client's.
//!
//! `EXPORT … DRAIN` deletes what it wrote, in the same transaction: inside a
//! block, a client reads the pieces, makes its file durable, and only then
//! commits. On a node with replication peers they are sent the keys of the
//! rows that went, so it is refused for a table without one, or with
//! `DELETE` triggers. `META` is the caller's block of the file's header, kept byte for
//! byte. `FILE ID` names the file (16 bytes; a random one otherwise).
//! `pg_dump` carries the list of files taken as the rows of a table named
//! `rdb_imported_files`, which `ONCE` asks too once it is restored.
//!
//! `COPY … (FORMAT crdb)` takes the same options in its brackets, and the
//! columns to carry (`copy_out`, `copy_in`): the file goes to the client, or
//! comes from it, with no table of pieces on the way.
//!
//! `IMPORT` matches the file's columns to the table's by name: one the table
//! does not have is refused, one the file does not have takes its default,
//! or NULL. `SET` gives a column the same value in every row. `ONCE` takes a
//! file id once per table, however its name is written and with its
//! partitions as part of it: a repeat is answered `IMPORT 0`, one of a file
//! that was taken without `ONCE` too. Two nodes that replicate to each other
//! and take the same file `ONCE` before either has heard of it each keep
//! their own copy and pass over the other's (`replication::server`). `PUBLISH TO`
//! sends one message to a broker topic when the import has committed, as
//! the session's user: a JSON object of the table, the file's id, hash and
//! caller's block, and its rows. The message commits with the import
//! (`broker_outbox`): a crash after the commit sends it at the next start,
//! once; none is sent for an import that did not commit, or for a repeat.
//!
//! A column-only table gives and takes its row groups as they are stored;
//! any other table goes through a column-only table of its own, made for the
//! statement and dropped by it.
//!
//! The session's role needs, on the table it names, what the statement does
//! to it: SELECT for `EXPORT`, DELETE too for `DRAIN`, INSERT for `IMPORT`;
//! the pieces table is its own to make, and SELECT is needed on one it
//! reads. What the statement makes for itself is the role's for as long as
//! it runs (`SessionState::own_tables`), and gives it nothing else.

use super::*;
use crate::core::columnar::{chunk, crdb, group, store};
use crate::core::database::relation::Relation;
use crate::core::mvcc::owner::{self, OwnerKind};
use crate::core::row::table::Table;
use crate::core::rql::executor;
use crate::core::storage_providers::backend::DbStorageProvider;
use tokio::sync::mpsc::Sender;

/// A piece's bytes: what one row of the pieces table carries.
const PIECE: usize = 512 << 10;
/// The pieces an import reads at a time.
const PIECES_AT_ONCE: i64 = 8;

/// `(table, file id)` of every file an `IMPORT` took: under one key with
/// `ONCE` ([`file_key`]), under another without ([`plain_key`]).
pub(crate) const FILES_TABLE: &str = "__rdb_crdb_files";
const FILES_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_crdb_files (id TEXT PRIMARY KEY, tbl TEXT NOT NULL, file_id TEXT NOT NULL, \
                               row_count BIGINT NOT NULL, sha256 TEXT NOT NULL, taken_at TIMESTAMPTZ NOT NULL)";

/// The table a dump carries [`FILES_TABLE`] in: an ordinary one, which any
/// PostgreSQL restores. What it says is asked beside the list itself, where
/// its owner may say so ([`restored_counts`]).
pub(crate) const RESTORED_TABLE: &str = "rdb_imported_files";
/// Its columns, and those of the list, in order.
pub(crate) const FILES_COLUMNS: [(&str, &str); 6] =
    [("id", "TEXT"), ("tbl", "TEXT"), ("file_id", "TEXT"), ("row_count", "BIGINT"), ("sha256", "TEXT"), ("taken_at", "TIMESTAMPTZ")];

pub(crate) type Own = Arc<Table<DbStorageProvider>>;

#[derive(Debug, PartialEq)]
pub(crate) enum Statement {
    Export { table: String, pieces: String, drain: bool, meta: Vec<u8>, file_id: Option<[u8; 16]> },
    Import { table: String, pieces: String, once: bool, set: Vec<(String, String)>, publish: Option<String> },
}

fn syntax(message: impl Into<String>) -> Failure {
    refuse("42601", message)
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let text = text.strip_prefix("\\x").unwrap_or(text);
    let digits: Vec<u8> = text.bytes().filter(|b| *b != b'-').collect();
    if digits.len() % 2 != 0 {
        return None;
    }
    digits
        .chunks(2)
        .map(|pair| Some(((pair[0] as char).to_digit(16)? * 16 + (pair[1] as char).to_digit(16)?) as u8))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 15) as usize] as char);
    }
    out
}

/// The inside of a `'…'` literal.
fn string(text: &str) -> Option<String> {
    let inner = text.strip_prefix('\'')?.strip_suffix('\'')?;
    Some(inner.replace("''", "'"))
}

/// A statement's tokens, each with where it is.
type Spanned<'a, 't> = [(&'a Tok<'t>, &'a std::ops::Range<usize>)];

/// The name at `i`, perhaps after its schema's (one namespace here).
fn name_at(tokens: &Spanned<'_, '_>, i: &mut usize) -> Option<String> {
    let Some((Tok::Word { text, quoted }, _)) = tokens.get(*i) else { return None };
    let mut name = if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() };
    *i += 1;
    if let (Some((Tok::Punct('.'), _)), Some((Tok::Word { text, quoted }, _))) = (tokens.get(*i), tokens.get(*i + 1)) {
        name = if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() };
        *i += 2;
    }
    Some(name)
}

/// The bytes a `META` gives as hex digits.
fn meta_block(text: Option<String>) -> Result<Vec<u8>, Failure> {
    let Some(bytes) = text.and_then(|s| unhex(&s)) else {
        return Err(syntax("META takes the block as hex digits in quotes"));
    };
    if bytes.len() > crdb::META_MOST {
        return Err(refuse("54000", format!("a META block of {} bytes; a file takes {}", bytes.len(), crdb::META_MOST)));
    }
    Ok(bytes)
}

/// The 16 bytes a file is named by.
fn file_name(text: Option<String>, option: &str) -> Result<[u8; 16], Failure> {
    text.and_then(|s| unhex(&s))
        .and_then(|b| <[u8; 16]>::try_from(b).ok())
        .ok_or_else(|| syntax(format!("{option} takes 16 bytes as hex digits in quotes (a uuid is one)")))
}

/// `column = value, …)` from `i` on, past the bracket that closes it.
fn set_values(sql: &str, tokens: &Spanned<'_, '_>, i: &mut usize) -> Result<Vec<(String, String)>, Failure> {
    let mut set: Vec<(String, String)> = Vec::new();
    loop {
        let Some(column) = name_at(tokens, i) else {
            return Err(syntax("SET takes (column = value, …)"));
        };
        if !matches!(tokens.get(*i), Some((Tok::Punct('='), _))) {
            return Err(syntax("SET takes (column = value, …)"));
        }
        *i += 1;
        let from = *i;
        let mut depth = 0usize;
        while *i < tokens.len() {
            match tokens[*i].0 {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') if depth > 0 => depth -= 1,
                Tok::Punct(',') | Tok::Punct(')') if depth == 0 => break,
                _ => {}
            }
            *i += 1;
        }
        let value: Vec<&Tok> = tokens[from..*i].iter().map(|(t, _)| *t).collect();
        if *i >= tokens.len() || !constant(&value) {
            return Err(syntax(format!(
                "SET {column}: a value is a literal (a number, a quoted string, TRUE, FALSE, NULL), perhaps with a ::type, or now()"
            )));
        }
        if set.iter().any(|(c, _)| *c == column) {
            return Err(refuse("42701", format!("column \"{column}\" is set twice")));
        }
        set.push((column, sql[tokens[from].1.start..tokens[*i - 1].1.end].to_string()));
        *i += 1;
        if matches!(tokens[*i - 1].0, Tok::Punct(')')) {
            return Ok(set);
        }
    }
}

/// An option of `COPY … (FORMAT crdb, …)` that this file reads the value of:
/// `value` as it is written, `text` when it is one word or string.
pub(in crate::pgwire) fn copy_option(
    options: &mut crate::pgwire::copy::CrdbOptions,
    option: &str,
    value: &str,
    text: Option<String>,
) -> Result<(), Failure> {
    match option {
        "META" => options.meta = meta_block(text)?,
        "FILE_ID" => options.file_id = Some(file_name(text, "FILE_ID")?),
        "SET" => {
            let (tokens, spans) = lock_set::tokens_spanned(value);
            let tokens: Vec<_> = tokens.iter().zip(&spans).collect();
            if !matches!(tokens.first(), Some((Tok::Punct('('), _))) {
                return Err(syntax("SET takes (column = value, …)"));
            }
            let mut i = 1;
            options.set = set_values(value, &tokens, &mut i)?;
            if i != tokens.len() {
                return Err(syntax("SET takes (column = value, …)"));
            }
        }
        _ => {}
    }
    Ok(())
}

/// The statement `sql` is, when it is one of these.
pub(crate) fn parse(sql: &str) -> Option<Result<Statement, Failure>> {
    let head = sql.trim_start();
    let export = head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("EXPORT"));
    if !export && !head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("IMPORT")) {
        return None;
    }
    let (tokens, spans) = lock_set::tokens_spanned(sql);
    let tokens: Vec<_> = tokens.iter().zip(&spans).filter(|(t, _)| **t != Tok::Punct(';')).collect();
    let kw = |i: usize, word: &str| matches!(tokens.get(i), Some((Tok::Word { text, quoted: false }, _)) if text.eq_ignore_ascii_case(word));
    if !kw(1, "CRDB") {
        return None;
    }
    let name = |i: &mut usize| name_at(&tokens, i);
    let text = |i: usize| tokens.get(i).map(|(_, span)| &sql[(*span).clone()]);
    let (first, second) = if export { ("FROM", "INTO") } else { ("INTO", "FROM") };
    let usage = if export {
        "EXPORT CRDB FROM table INTO pieces_table [DRAIN] [META 'hex'] [FILE ID 'hex']"
    } else {
        "IMPORT CRDB INTO table FROM pieces_table [ONCE] [SET (column = value, …)] [PUBLISH TO topic]"
    };
    let mut i = 2;
    let mut names = Vec::new();
    for word in [first, second] {
        if !kw(i, word) {
            return Some(Err(syntax(format!("expected {usage}"))));
        }
        i += 1;
        match name(&mut i) {
            Some(n) => names.push(n),
            None => return Some(Err(syntax(format!("expected {usage}")))),
        }
    }
    let pieces = names.pop().expect("two names");
    let table = names.pop().expect("two names");
    if table == pieces {
        return Some(Err(syntax("the table of pieces is the table itself")));
    }
    let (mut drain, mut meta, mut file_id, mut once, mut set) = (false, Vec::new(), None, false, Vec::new());
    let mut publish = None;
    while i < tokens.len() {
        if export && kw(i, "DRAIN") {
            drain = true;
            i += 1;
        } else if export && kw(i, "META") {
            match meta_block(text(i + 1).and_then(string)) {
                Ok(bytes) => meta = bytes,
                Err(failure) => return Some(Err(failure)),
            }
            i += 2;
        } else if export && kw(i, "FILE") && kw(i + 1, "ID") {
            match file_name(text(i + 2).and_then(string), "FILE ID") {
                Ok(id) => file_id = Some(id),
                Err(failure) => return Some(Err(failure)),
            }
            i += 3;
        } else if !export && kw(i, "ONCE") {
            once = true;
            i += 1;
        } else if !export && kw(i, "PUBLISH") && kw(i + 1, "TO") {
            i += 2;
            match name(&mut i) {
                Some(topic) => publish = Some(topic),
                None => return Some(Err(syntax("PUBLISH TO takes a broker topic's name"))),
            }
        } else if !export && kw(i, "SET") && matches!(tokens.get(i + 1), Some((Tok::Punct('('), _))) {
            i += 2;
            match set_values(sql, &tokens, &mut i) {
                Ok(values) => {
                    if let Some((column, _)) = values.iter().find(|(c, _)| set.iter().any(|(had, _): &(String, String)| had == c)) {
                        return Some(Err(refuse("42701", format!("column \"{column}\" is set twice"))));
                    }
                    set.extend(values)
                }
                Err(failure) => return Some(Err(failure)),
            }
        } else {
            return Some(Err(syntax(format!("expected {usage}"))));
        }
    }
    Some(Ok(if export { Statement::Export { table, pieces, drain, meta, file_id } } else { Statement::Import { table, pieces, once, set, publish } }))
}

/// Whether a `SET` value is one this statement writes into its own
/// `INSERT … SELECT`, which runs as the engine's: a constant, and nothing
/// that reads a table.
fn constant(value: &[&Tok]) -> bool {
    let word = |t: &Tok, w: &str| matches!(t, Tok::Word { text, quoted: false } if text.eq_ignore_ascii_case(w));
    let (value, cast) = match value {
        [rest @ .., Tok::Punct(':'), Tok::Punct(':'), Tok::Word { .. }] => (rest, true),
        other => (other, false),
    };
    let _ = cast;
    match value {
        [Tok::Other] | [Tok::Punct('-'), Tok::Other] => true,
        [w] => word(w, "TRUE") || word(w, "FALSE") || word(w, "NULL"),
        [w, Tok::Punct('('), Tok::Punct(')')] => word(w, "now"),
        _ => false,
    }
}

/// Answers `stmt` when it is one of these statements.
pub(in crate::pgwire) async fn statement<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<Option<()>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(parsed) = parse(stmt) else { return Ok(None) };
    // (The block's end is `work`'s too: nothing this future holds runs a
    // statement, which keeps it out of the statement path's own type.)
    match work(database, state, parsed.map(Ask::Statement)).await? {
        Ok(tag) => send_command_complete(stream, &tag).await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
    .map(Some)
}

/// What is to be done: a statement, or a `COPY … TO STDOUT (FORMAT crdb)`.
enum Ask {
    Statement(Statement),
    CopyOut(Export, Sender<Vec<u8>>),
}

/// A table's rows to be written as a file.
struct Export {
    table: String,
    /// The columns the file has; none for all of them.
    columns: Vec<String>,
    drain: bool,
    meta: Vec<u8>,
    file_id: Option<[u8; 16]>,
}

/// What the statement does, in a block of its own unless one is open. Its
/// future is named as `Send` here: what it runs comes back through the
/// statement path that called it, and the compiler is not left to work that
/// circle out.
fn work<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    parsed: Result<Ask, Failure>,
) -> analytics::Boxed<'a, io::Result<Result<String, Failure>>> {
    Box::pin(async move {
        // What it says is said with its answer: each statement it runs
        // inside itself, its own COMMIT too, would drop it (`notice::hold`).
        let _notices = crate::core::notice::hold();
        // What the statement makes for itself is its own until here.
        let had = state.own_tables.len();
        let ran = run(database, state, parsed).await;
        state.own_tables.truncate(had);
        let (own_block, mut result) = ran?;
        if own_block {
            let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let ended = run_internal(database, state, end).await?;
            if result.is_ok()
                && let Err(e) = ended
            {
                result = Err(engine(e));
            }
        }
        Ok(result)
    })
}

async fn run(database: &Arc<Database>, state: &mut SessionState, parsed: Result<Ask, Failure>) -> io::Result<(bool, Result<String, Failure>)> {
    let ask = match parsed {
        Ok(ask) => ask,
        Err(failure) => return Ok((false, Err(failure))),
    };
    // What it does, asked as the statements that do it.
    let read = |table: &str, columns: &[String]| {
        let list = if columns.is_empty() { "*".to_string() } else { columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ") };
        format!("SELECT {list} FROM {}", quote_ident(table))
    };
    let (word, table, pieces, probes) = match &ask {
        Ask::Statement(Statement::Export { table, pieces, drain, .. }) => {
            let mut probes = vec![read(table, &[]), format!("CREATE TABLE {} (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)", quote_ident(pieces))];
            if *drain {
                probes.push(format!("DELETE FROM {}", quote_ident(table)));
            }
            ("EXPORT CRDB", table.clone(), None, probes)
        }
        Ask::CopyOut(export, _) => {
            let mut probes = vec![read(&export.table, &export.columns)];
            if export.drain {
                probes.push(format!("DELETE FROM {}", quote_ident(&export.table)));
            }
            ("COPY (FORMAT crdb)", export.table.clone(), None, probes)
        }
        Ask::Statement(Statement::Import { table, pieces, .. }) => {
            let probes = vec![read(pieces, &[]), format!("INSERT INTO {} DEFAULT VALUES", quote_ident(table))];
            ("IMPORT CRDB", table.clone(), Some(pieces.clone()), probes)
        }
    };
    // A file for the client changes nothing of the user's, as a `COPY … TO` of
    // any format: a read-only transaction has it too.
    let only_reads = matches!(&ask, Ask::CopyOut(export, _) if !export.drain);
    if read_only(state) && !only_reads {
        return Ok((false, Err(refuse("25006", read_only_message(word)))));
    }
    if let Some(refusal) = no_right(database, state, word, &table, pieces.as_ref(), probes).await {
        return Ok((false, Err(refusal)));
    }
    let own_block = match begin_own(database, state).await? {
        Ok(own) => own,
        Err(failure) => return Ok((false, Err(failure))),
    };
    // What the export writes on the way (a table of its own that it drops
    // again, waiting rows into groups) is the engine's.
    let held_to_reads = state.transaction.as_mut().is_some_and(|t| only_reads && std::mem::replace(&mut t.read_only, false));
    let ran = perform(database, state, ask).await;
    if held_to_reads && let Some(t) = state.transaction.as_mut() {
        t.read_only = true;
    }
    Ok((own_block, ran?))
}

async fn perform(database: &Arc<Database>, state: &mut SessionState, ask: Ask) -> io::Result<Result<String, Failure>> {
    Ok(match ask {
        Ask::Statement(Statement::Export { table, pieces, drain, meta, file_id }) => {
            let what = Export { table, columns: Vec::new(), drain, meta, file_id };
            let done = Box::pin(export(database, state, what, To::Table(pieces.clone()))).await?;
            // Owned by who made it, as a table of `CREATE TABLE` is: with no
            // owner, no grant on it counts and only a superuser reads it.
            if done.is_ok() {
                privilege_statements::record_owner(database, state, &pieces).await;
            }
            done
        }
        Ask::CopyOut(what, to) => Box::pin(export(database, state, what, To::Client(to))).await?,
        Ask::Statement(Statement::Import { table, pieces, once, set, publish }) => {
            Box::pin(import(database, state, table, &pieces, once, set, publish)).await?
        }
    })
}

/// Why the session's role may not do what `probes` do, or what a file does
/// past the policies of `table` and of `pieces`.
async fn no_right(
    database: &Arc<Database>,
    state: &SessionState,
    word: &str,
    table: &str,
    pieces: Option<&String>,
    probes: Vec<String>,
) -> Option<Failure> {
    // (In a function's or a `DO` block's body too: `role_rights`.)
    if !state.role_rights() || state.principal.may_administer() {
        return None;
    }
    for probe in probes {
        if let Some((code, message)) = privilege_statements::check(database, state, &probe).await {
            return Some((code.to_string(), message));
        }
    }
    policy_refusal(database, state, word, table, pieces).await
}

/// The refusal of a role a row-level security policy holds on a table the
/// statement reads or writes: a file's rows are carried whole, past the
/// policies. A partitioned table's are on its partitions.
async fn policy_refusal(database: &Arc<Database>, state: &SessionState, word: &str, table: &str, pieces: Option<&String>) -> Option<Failure> {
    use crate::core::rql::policies;
    let tx = state.current_tx();
    let mut names = vec![quote_ident(table)];
    names.extend(pieces.map(|p| quote_ident(p)));
    if database.declared_partitions.contains(table) {
        match dp::partition_names(database, table, tx).await {
            Ok(partitions) => names.extend(partitions.iter().map(|p| quote_ident(p))),
            Err(e) => return Some(engine(e)),
        }
    }
    let probe = format!("SELECT * FROM {}", names.join(", "));
    let actor = policies::Actor { role: &state.principal.name, superuser: false };
    match policies::context(database, &probe, &actor, tx).await {
        Ok(None) => None,
        Ok(Some(_)) => Some(refuse(
            "0A000",
            format!("{word}: row-level security holds role \"{}\" on \"{table}\", and a file carries rows past its policies: \
                     its owner, or a role with BYPASSRLS, can run this", state.principal.name),
        )),
        Err((code, message)) => Some(refuse(code, message)),
    }
}

/// Whether `text` is a type as a file's header writes one: words, perhaps
/// a quoted name, and numbers in brackets (`numeric(15,2)`,
/// `character varying(40)`, `double precision`). It goes into a statement of
/// the engine's own, and the file is the client's.
fn is_type(text: &str) -> bool {
    if text.contains("--") || text.contains("/*") || text.contains('\'') {
        return false;
    }
    let mut depth = 0usize;
    let (tokens, _) = lock_set::tokens_spanned(text);
    let first = matches!(tokens.first(), Some(Tok::Word { .. }));
    let each = tokens.iter().all(|t| match t {
        Tok::Word { .. } | Tok::Punct('.' | '[' | ']') => depth == 0,
        Tok::Punct('(') => {
            depth += 1;
            depth == 1
        }
        Tok::Punct(')') => {
            let open = depth == 1;
            depth = 0;
            open
        }
        Tok::Punct(',' | '-') | Tok::Other => depth == 1,
        _ => false,
    });
    first && each && depth == 0
}

fn no_table(name: &str) -> Failure {
    refuse("42P01", format!("relation \"{name}\" does not exist"))
}

fn io_failure(e: io::Error) -> Failure {
    engine(e.to_string())
}

/// The plain table `name`, locked for the block in `mode`.
async fn plain(database: &Arc<Database>, tx: TxId, name: &str, mode: TableMode) -> Result<Own, Failure> {
    owner::under(&database.transactions, tx, OwnerKind::Block, async {
        match Box::pin(database.relation_for(name, owner::current(), mode)).await {
            Ok(Some(Relation::Plain(table))) => Ok(table),
            Ok(Some(_)) => Err(refuse("0A000", format!("\"{name}\" is a hash-partitioned table, which gives and takes no .crdb file here"))),
            Ok(None) => Err(no_table(name)),
            Err(e) => Err(engine(e)),
        }
    })
    .await
}

/// Whether a column declared `ty` holds JSON documents.
fn is_json(ty: &str) -> bool {
    ty.eq_ignore_ascii_case("JSON") || ty.eq_ignore_ascii_case("JSONB")
}

fn staging_name() -> String {
    // (Not one of the engine's own `__rdb_` names: it is made, filled and
    // dropped by statements, as the session's.)
    format!("{}{}", store::STAGE_PREFIX, hex(&crate::core::value_codec::random_uuid_v4()[..8]))
}

macro_rules! tri {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(failure) => return Ok(Err(failure)),
        }
    };
}

/// Whether what this database writes is sent on: to a replica as its
/// statements, to a shard's Raft group as row images. Row groups written or
/// dropped as they are reach neither, so a file's rows come and go by
/// statements there, run or noted ([`note_group`]). (A change stream is told of each row of a group as it
/// is written or dropped: `store::append`.)
fn sent_on(database: &Arc<Database>) -> bool {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::capture::active() {
        return true;
    }
    database.replication.is_active()
}

/// Whether `name` is a table a statement here made for itself, and what is
/// done to it stays on this node: it holds nothing another node needs, and
/// a replica that was sent its making kept it. (A shard's Raft group takes a
/// transaction's writes whole, so there it travels with the rest.)
fn stays_here(name: &str) -> bool {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::capture::active() {
        return false;
    }
    store::is_stage(name.trim_matches('"'))
}

/// [`run_plain`], as this node's alone when `name` is a table of the
/// statement's own ([`stays_here`]).
async fn run_own(database: &Arc<Database>, state: &mut SessionState, name: &str, sql: &str, ddl: bool) -> io::Result<Result<String, Failure>> {
    // A name nobody else may take (`cte::reserved_name_refusal`).
    if ddl && state.own_tables.iter().any(|t| t == name) {
        let ran = crate::core::rql::cte::allowing_temporaries(run_plain(database, state, sql, ddl));
        return if stays_here(name) { crate::replication::Replication::local_only(ran).await } else { ran.await };
    }
    if stays_here(name) {
        crate::replication::Replication::local_only(run_plain(database, state, sql, ddl)).await
    } else {
        run_plain(database, state, sql, ddl).await
    }
}

/// Rows of one `INSERT` that carries a file's rows by their values.
const ROWS_PER_INSERT: usize = 500;
/// The most text one such `INSERT` holds, about.
const BYTES_PER_INSERT: usize = 1 << 20;

/// Carries the rows of `staging` into `table` by `INSERT … VALUES`
/// statements, each row's values as their text: what a replica replays and a
/// change stream reports. `at` is the one instant of every row and every
/// replica. How many rows.
async fn carry_by_values(
    database: &Arc<Database>,
    state: &mut SessionState,
    tx: TxId,
    table: &str,
    staging: &str,
    columns: &[String],
    set: &[(String, String)],
    at: &str,
) -> io::Result<Result<u64, Failure>> {
    let mut targets: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
    let mut fixed = String::new();
    for (column, value) in set {
        targets.push(quote_ident(column));
        fixed.push_str(", ");
        fixed.push_str(&settling::at_instant(value, at));
    }
    let head = format!("INSERT INTO {} ({}) VALUES ", quote_ident(table), targets.join(", "));
    // Each value as the wire would write it in text, the form a dump
    // restores from.
    let (scales, bytea): (Vec<Option<u32>>, Vec<bool>) = {
        let Some(view) = database.schema_view(staging) else { return Ok(Err(no_table(staging))) };
        let of = |c: &String| field(&view.schema().fields, c);
        (columns.iter().map(|c| of(c).and_then(|f| f.scale)).collect(), columns.iter().map(|c| of(c).is_some_and(|f| f.db_type == DbType::BYTEA)).collect())
    };
    let read: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
    let select = if read.is_empty() {
        format!("SELECT 1 FROM {}", quote_ident(staging))
    } else {
        format!("SELECT {} FROM {}", read.join(", "), quote_ident(staging))
    };
    let response = tri!(dp::run(database, &select, Some(tx)).await.map_err(engine));
    if response.first() != Some(&2) {
        return Ok(Ok(0));
    }
    // Taken apart a row at a time: a decoded row takes over a kilobyte.
    let mut rows = tri!(crate::core::rql::row_pieces::HeldRows::of_answer(response).map_err(engine));
    let mut carried = 0u64;
    let mut sql = head.clone();
    let mut held = 0usize;
    while let Some(row) = tri!(rows.next_row().map_err(engine)) {
        if held > 0 {
            sql.push_str(", ");
        }
        sql.push('(');
        for (i, _) in columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            match row.columns.get(i) {
                Some(c) if c.column_type != DbType::NULL => {
                    let ty = if bytea[i] { DbType::BYTEA } else { c.column_type.clone() };
                    tri!(push_value(&mut sql, ty, c.data.into_slice(), scales[i], &columns[i]));
                }
                _ => sql.push_str("NULL"),
            }
        }
        if columns.is_empty() {
            sql.push_str(fixed.trim_start_matches(", "));
        } else {
            sql.push_str(&fixed);
        }
        sql.push(')');
        held += 1;
        if held == ROWS_PER_INSERT || sql.len() >= BYTES_PER_INSERT {
            let tag = tri!(run_internal(database, state, &sql).await?.map_err(engine));
            carried += tag_count(&tag);
            sql.truncate(head.len());
            held = 0;
        }
    }
    if held > 0 {
        let tag = tri!(run_internal(database, state, &sql).await?.map_err(engine));
        carried += tag_count(&tag);
    }
    Ok(Ok(carried))
}

/// Adds a value of column `name` to `sql` as a literal: its text, as the wire
/// would write it.
fn push_value(sql: &mut String, ty: DbType, bytes: &[u8], scale: Option<u32>, name: &str) -> Result<(), Failure> {
    if ty == DbType::BYTEA {
        sql.push_str("'\\x");
        sql.push_str(&hex(bytes));
        sql.push_str("'::bytea");
        return Ok(());
    }
    let Some(text) = crate::pgwire::format_column_text_scaled(ty, bytes, scale) else {
        return Err(refuse("0A000", format!("a value of column \"{name}\" has no text form to send on")));
    };
    sql.push_str(&crate::auth::quote(&text));
    Ok(())
}

/// Keeps the rows of a row group that goes into `table` as it is, for the
/// peers of a node that replicates by statements: the `INSERT`s that would
/// have written them. `fields` are the file's columns; one the group has no
/// chunk of (`orders`, `metas`) is NULL.
#[allow(clippy::too_many_arguments)]
fn note_group(
    database: &Arc<Database>,
    tx: TxId,
    table: &str,
    fields: &[SchemaField],
    bytes: &[u8],
    orders: &[u64],
    metas: &[group::ChunkMeta],
    rows: u32,
) -> Result<(), Failure> {
    let mut columns = Vec::with_capacity(fields.len());
    for f in fields {
        columns.push(match orders.iter().position(|o| *o == f.write_order) {
            Some(at) => Some(group::decode_column(bytes, &metas[at]).map_err(bad_file)?),
            None => None,
        });
    }
    let names: Vec<String> = fields.iter().map(|f| quote_ident(&f.name)).collect();
    let head = format!("INSERT INTO {} ({}) VALUES ", quote_ident(table), names.join(", "));
    let mut sql = head.clone();
    let mut held = 0usize;
    let mut cell = Vec::new();
    for i in 0..rows as usize {
        sql.push_str(if held > 0 { ", (" } else { "(" });
        for (k, (f, column)) in fields.iter().zip(&columns).enumerate() {
            if k > 0 {
                sql.push_str(", ");
            }
            cell.clear();
            if column.as_ref().is_some_and(|c| chunk::cell_bytes(store::class_for(f), c, i, &mut cell)) {
                push_value(&mut sql, f.literal_type(), &cell, f.scale, &f.name)?;
            } else {
                sql.push_str("NULL");
            }
        }
        sql.push(')');
        held += 1;
        if held == ROWS_PER_INSERT || sql.len() >= BYTES_PER_INSERT || i + 1 == rows as usize {
            database.replication.note_statement(tx, &sql, Some(table));
            sql.truncate(head.len());
            held = 0;
        }
    }
    Ok(())
}

/// The count a command tag ends with.
fn tag_count(tag: &str) -> u64 {
    tag.rsplit(' ').next().and_then(|n| n.parse().ok()).unwrap_or(0)
}

/// The pieces table as an export fills it.
struct Pieces {
    table: String,
    next: i64,
    pending: Vec<u8>,
}

impl Pieces {
    async fn put(&mut self, database: &Arc<Database>, state: &mut SessionState, bytes: Vec<u8>, last: bool) -> io::Result<Result<(), Failure>> {
        if self.pending.is_empty() {
            self.pending = bytes;
        } else {
            self.pending.extend_from_slice(&bytes);
        }
        let mut at = 0;
        while self.pending.len() - at >= PIECE || (last && at < self.pending.len()) {
            let end = (at + PIECE).min(self.pending.len());
            let sql = format!("INSERT INTO {} (seq, piece) VALUES ({}, '\\x{}'::bytea)", self.table, self.next, hex(&self.pending[at..end]));
            tri!(run_own(database, state, &self.table, &sql, false).await?);
            self.next += 1;
            at = end;
        }
        self.pending.drain(..at);
        Ok(Ok(()))
    }
}

/// Where an export is asked to write its file.
enum To {
    /// Into a table of pieces, made for it.
    Table(String),
    /// To the client of a `COPY`, which [`copy_out`]'s caller sends each
    /// piece to as it is made.
    Client(Sender<Vec<u8>>),
}

/// [`To`], as it is written.
enum Out {
    Pieces(Pieces),
    Client(Sender<Vec<u8>>),
}

impl Out {
    async fn put(&mut self, database: &Arc<Database>, state: &mut SessionState, bytes: Vec<u8>, last: bool) -> io::Result<Result<(), Failure>> {
        match self {
            Out::Pieces(pieces) => pieces.put(database, state, bytes, last).await,
            Out::Client(client) => {
                for piece in bytes.chunks(PIECE) {
                    if client.send(piece.to_vec()).await.is_err() {
                        return Ok(Err(refuse("08006", "the client went away before it had the whole file")));
                    }
                }
                Ok(Ok(()))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// COPY … (FORMAT crdb)
// ---------------------------------------------------------------------------

/// Opens the block a `COPY … FROM STDIN (FORMAT crdb)` does all its work in,
/// unless the session has one open: a file that turns out to be cut short
/// leaves nothing of the groups that came before.
pub(in crate::pgwire) async fn copy_begin(database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<bool, Failure>> {
    begin_own(database, state).await
}

/// Ends the block [`copy_begin`] opened.
pub(in crate::pgwire) async fn copy_end(database: &Arc<Database>, state: &mut SessionState, own: bool, ok: bool) -> io::Result<Result<(), Failure>> {
    if !own {
        return Ok(Ok(()));
    }
    let ended = run_internal(database, state, if ok { "COMMIT" } else { "ROLLBACK" }).await?;
    Ok(if ok { ended.map(|_| ()).map_err(engine) } else { Ok(()) })
}

/// `COPY table TO STDOUT (FORMAT crdb)`: the table's rows as one file, whose
/// bytes go to `to` as they are made, the first when nothing is left that
/// would refuse the statement. How many rows. There is no second copy of the
/// file on the server.
pub(in crate::pgwire) fn copy_out<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    table: &str,
    columns: &[String],
    options: &crate::pgwire::copy::CrdbOptions,
    to: Sender<Vec<u8>>,
) -> analytics::Boxed<'a, io::Result<Result<u64, Failure>>> {
    let export = Export {
        table: table.to_string(),
        columns: columns.to_vec(),
        drain: options.drain,
        meta: options.meta.clone(),
        file_id: options.file_id,
    };
    Box::pin(async move { Ok(work(database, state, Ok(Ask::CopyOut(export, to))).await?.map(|tag| tag_count(&tag))) })
}

/// `COPY table FROM STDIN (FORMAT crdb)`: what takes the file as it arrives.
/// (Each step's future is named as `Send`, as [`work`]'s is.)
pub(in crate::pgwire) fn copy_in<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    table: &str,
    columns: &[String],
    options: &crate::pgwire::copy::CrdbOptions,
) -> analytics::Boxed<'a, io::Result<Result<Importer, Failure>>> {
    let (table, columns, options) = (table.to_string(), columns.to_vec(), options.clone());
    Box::pin(async move {
        let probes = vec![format!("INSERT INTO {} DEFAULT VALUES", quote_ident(&table))];
        if let Some(refusal) = no_right(database, state, "COPY (FORMAT crdb)", &table, None, probes).await {
            return Ok(Err(refusal));
        }
        Importer::begin(database, state, table, columns, options.once, options.set, options.publish).await
    })
}

/// The file's next bytes.
pub(in crate::pgwire) fn copy_push<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    file: &'a mut Importer,
    bytes: Vec<u8>,
) -> analytics::Boxed<'a, io::Result<Result<(), Failure>>> {
    Box::pin(async move { file.push(database, state, &bytes).await })
}

/// The file is whole: how many rows it gave the table.
pub(in crate::pgwire) fn copy_done<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    file: Importer,
) -> analytics::Boxed<'a, io::Result<Result<u64, Failure>>> {
    Box::pin(async move { file.finish(database, state).await })
}

/// The file is not taken: what was taken of it goes with the block.
pub(in crate::pgwire) fn copy_abandon(state: &mut SessionState, file: Importer) {
    state.own_tables.truncate(file.had);
}

/// Locks `table` against every write until the transaction ends: no row
/// comes, goes or changes between what is written and what is deleted.
/// A partitioned table's rows are written under its partitions' locks and
/// not its own, so each of them is locked too: with the parent alone, an
/// upsert that committed in between was deleted and in no file. The parent
/// first, which a partition being made needs.
async fn hold_still(database: &Arc<Database>, state: &mut SessionState, table: &str) -> io::Result<Result<(), Failure>> {
    let lock = |name: &str| format!("LOCK TABLE {} IN EXCLUSIVE MODE", quote_ident(name));
    tri!(run_plain(database, state, &lock(table), false).await?);
    if !database.declared_partitions.contains(table) {
        return Ok(Ok(()));
    }
    // Those committed by now, and this transaction's own.
    let mut names = tri!(dp::partition_names(database, table, None).await.map_err(engine));
    if let Some(loaded) = tri!(load(database, state, table).await) {
        names.extend(loaded.parent.partitions.into_iter().map(|p| p.name));
    }
    names.sort_unstable();
    names.dedup();
    for name in names.iter().filter(|n| database.has_table(n)) {
        tri!(run_plain(database, state, &lock(name), false).await?);
    }
    Ok(Ok(()))
}

/// The most rows one statement of a drain names to the peers.
const DRAINED_AT_ONCE: usize = 500;

/// What a drain on a node with peers takes the rows of: `table`, or each of
/// its partitions, and the key its rows are named to the peers by. A
/// `DELETE` of all there is took the rows a peer had been given meanwhile,
/// which are in no file.
async fn drained(database: &Arc<Database>, state: &SessionState, table: &str) -> Result<Vec<(String, TableSchema, Vec<settling::KeyColumn>)>, Failure> {
    use crate::core::rql::triggers::{self, Event};
    let tables = match load(database, state, table).await? {
        Some(loaded) => loaded.partition_names(),
        None => vec![table.to_string()],
    };
    let mut fired = tables.clone();
    fired.push(table.to_string());
    let deletes = triggers::load(database, None, state.current_tx()).await.map_err(engine)?;
    if deletes.iter().any(|t| t.events.contains(&Event::Delete) && fired.iter().any(|name| name.eq_ignore_ascii_case(&t.table))) {
        return Err(refuse(
            "0A000",
            format!("EXPORT CRDB with DRAIN: \"{table}\" has DELETE triggers, and this node has replication peers: \
                     export it without DRAIN, and delete the rows of the file with a statement"),
        ));
    }
    let mut each = Vec::with_capacity(tables.len());
    for name in tables {
        let Some(view) = database.schema_view(&name) else { return Err(no_table(&name)) };
        let schema = view.schema().clone();
        drop(view);
        let key = settling::key_columns(&schema);
        if schema.special.is_column_only() {
            return Err(refuse(
                "0A000",
                format!("EXPORT CRDB with DRAIN: \"{name}\" is column-only, and this node has replication peers, to which the rows of such \
                         a table are not named by a key: export it without DRAIN"),
            ));
        }
        if key.is_empty() {
            return Err(refuse(
                "0A000",
                format!("EXPORT CRDB with DRAIN: \"{name}\" has no key to name the rows of the file by, and this node has replication peers, \
                         which would delete rows that are not in it: export it without DRAIN"),
            ));
        }
        each.push((name, schema, key));
    }
    Ok(each)
}

/// The values of `key` of every row of `table`, as text.
async fn keys_of(database: &Arc<Database>, tx: TxId, table: &str, schema: &TableSchema, key: &[settling::KeyColumn]) -> Result<Vec<Vec<Option<String>>>, Failure> {
    let columns: Vec<&str> = key.iter().map(|c| c.quoted.as_str()).collect();
    let sql = format!("SELECT {} FROM {}", columns.join(", "), quote_ident(table));
    let response = dp::run(database, &sql, Some(tx)).await.map_err(engine)?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| engine(e.to_string()))?;
    let scales: Vec<Option<u32>> = key.iter().map(|c| field(&schema.fields, &c.name).and_then(|f| f.scale)).collect();
    let mut keys = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut values = Vec::with_capacity(key.len());
        for (at, column) in key.iter().enumerate() {
            let text = match row.columns.get(at) {
                Some(c) if c.column_type == DbType::BYTEA => Some(format!("\\x{}", hex(c.data.into_slice()))),
                Some(c) if c.column_type != DbType::NULL => crate::pgwire::format_column_text_scaled(c.column_type.clone(), c.data.into_slice(), scales[at]),
                _ => None,
            };
            if text.is_none() {
                return Err(refuse(
                    "0A000",
                    format!("EXPORT CRDB with DRAIN: a row of \"{table}\" has no value in \"{}\", which its replication peers would find it by", column.name),
                ));
            }
            values.push(text);
        }
        keys.push(values);
    }
    Ok(keys)
}

/// The columns of `table` a file is to have, in its order: those `named`, or
/// all of them.
fn columns_named(schema: &TableSchema, table: &str, named: &[String]) -> Result<Vec<SchemaField>, Failure> {
    let fields = visible_fields(schema);
    if named.is_empty() {
        return Ok(fields);
    }
    let mut out: Vec<SchemaField> = Vec::with_capacity(named.len());
    for name in named {
        let Some(f) = field(&fields, name) else {
            return Err(refuse("42703", format!("column \"{name}\" of relation \"{table}\" does not exist")));
        };
        if out.iter().any(|o| o.write_order == f.write_order) {
            return Err(refuse("42701", format!("column \"{name}\" specified more than once")));
        }
        out.push(f.clone());
    }
    Ok(out)
}

async fn export(database: &Arc<Database>, state: &mut SessionState, what: Export, to: To) -> io::Result<Result<String, Failure>> {
    let Export { table, columns: named, drain, meta, file_id } = what;
    let table = table.as_str();
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to export in".to_string()))) };
    let parent = tri!(load(database, state, table).await).is_some();
    let Some(view) = database.schema_view(table) else { return Ok(Err(no_table(table))) };
    let schema = view.schema().clone();
    drop(view);
    let fields = tri!(columns_named(&schema, table, &named));
    // (Sent on, a drain is the `DELETE` the other nodes are sent; and it is
    // one where a trigger waits for it, or a foreign key references a row.)
    let mut direct = !parent && schema.special.is_column_only() && !(drain && (sent_on(database) || has_triggers(database, table).await));
    if drain && direct {
        let (keys, _) = tri!(dp::referencing_now(database, table, tx).await.map_err(engine));
        direct = keys.iter().all(|(_, fk)| fk.is_deleted);
    }
    let mut told = None;
    if drain && !direct {
        tri!(hold_still(database, state, table).await?);
        if sent_by_statements(database) && database.replication.peer_count() > 0 {
            told = Some(tri!(drained(database, state, table).await));
        }
    }
    let mut out = match to {
        To::Table(pieces) => {
            if tri!(sequence_statements::taken_for_a_table(database, state, &pieces).await.map_err(engine)) {
                return Ok(Err(refuse("42P07", format!("relation \"{pieces}\" already exists"))));
            }
            let create = format!("CREATE TABLE {} (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)", quote_ident(&pieces));
            tri!(run_own(database, state, &pieces, &create, true).await?);
            // The role's that ran the statement, as a table it makes itself is.
            privilege_statements::record_owner(database, state, &pieces).await;
            Out::Pieces(Pieces { table: quote_ident(&pieces), next: 0, pending: Vec::new() })
        }
        To::Client(client) => Out::Client(client),
    };
    let source = if direct {
        table.to_string()
    } else {
        let staging = staging_name();
        // Each column's name, its type in the file, and the cast it is read
        // with. A document that is kept in a table of its own is declared as
        // the id it is found by, and is read as the document. (A table
        // of this name keeps a document whole on every server.)
        let typed: Vec<(String, String, &str)> = fields
            .iter()
            .map(|f| {
                let apart = schema.json_columns.iter().any(|j| !j.is_deleted && j.column.eq_ignore_ascii_case(&f.name));
                let declared = crate::core::introspect::declared_type(f, &schema);
                let (ty, cast) = match apart || is_json(&declared) {
                    true if apart => ("JSONB".to_string(), "::jsonb"),
                    _ => (declared, ""),
                };
                (quote_ident(&f.name), ty, cast)
            })
            .collect();
        let columns: Vec<String> = typed.iter().map(|(name, ty, _)| format!("{name} {ty}")).collect();
        let create = format!("CREATE TABLE {} ({}) USING column_only", quote_ident(&staging), columns.join(", "));
        state.own_tables.push(staging.clone());
        tri!(run_own(database, state, &staging, &create, true).await?);
        let names: Vec<&str> = typed.iter().map(|(name, _, _)| name.as_str()).collect();
        let names = names.join(", ");
        let read: Vec<String> = typed.iter().map(|(name, _, cast)| format!("{name}{cast}")).collect();
        let fill = format!("INSERT INTO {} ({names}) SELECT {} FROM {}", quote_ident(&staging), read.join(", "), quote_ident(table));
        let filled = if stays_here(&staging) {
            crate::replication::Replication::local_only(run_internal(database, state, &fill)).await?
        } else {
            run_internal(database, state, &fill).await?
        };
        tri!(filled.map_err(engine));
        staging
    };
    let from = tri!(plain(database, tx, &source, TableMode::RowExclusive).await);
    if drain && direct {
        // Asked again under the lock, which keeps a new foreign key out: one
        // may have come since, and its rows must be looked for.
        let (keys, _) = tri!(dp::referencing_now(database, table, tx).await.map_err(engine));
        if keys.iter().any(|(_, fk)| !fk.is_deleted) {
            return Ok(Err((
                "40001".to_string(),
                format!("could not serialize access: a foreign key that references \"{table}\" was added meanwhile"),
            )));
        }
    }
    if !direct {
        // (All of the staging table's rows wait. Nobody else can name it.)
        let moved = owner::under(&database.transactions, tx, OwnerKind::Block, store::move_waiting(&from, tx)).await;
        tri!(moved.map_err(io_failure));
    }
    // The groups' bytes stay where they are while they are read.
    let held = store::held(&from).await;
    let visibility = from.visibility_for(tx);
    let mut groups = tri!(store::seen(&from, &visibility).await.map_err(io_failure));
    groups.retain(|(g, gone)| store::rows_left(g, gone) > 0);
    // The rows that wait in the row files stay there, and are further groups
    // of the file. Its header says how many rows and groups there are, so
    // they are cut into groups once before they are written.
    let mut waiting = tri!(store::stored::Waiting::new(&from, &visibility).await.map_err(io_failure));
    let (mut loose, mut loose_groups) = (0u64, 0u32);
    while let Some(some) = tri!(waiting.next_group(&from, &visibility).await.map_err(io_failure)) {
        loose += some.rows() as u64;
        loose_groups += 1;
    }
    waiting.rewind();
    let rows: u64 = groups.iter().map(|(g, gone)| store::rows_left(g, gone)).sum::<u64>() + loose;
    let mut columns = store::group_fields(&from.schema.fields);
    if direct && !named.is_empty() {
        // Those asked for, in the order they were asked for in.
        columns = fields.iter().filter_map(|f| columns.iter().find(|(c, _)| c.write_order == f.write_order).cloned()).collect();
    }
    let header = crdb::Header {
        file_id: file_id.unwrap_or_else(crate::core::value_codec::random_uuid_v4),
        made_at: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as i64),
        rows,
        groups: groups.len() as u32 + loose_groups,
        meta,
        table: table.to_string(),
        columns: columns
            .iter()
            .map(|(f, class)| crdb::FileColumn {
                name: f.name.clone(),
                sql_type: crate::core::introspect::declared_type(f, &from.schema),
                class: *class,
            })
            .collect(),
    };
    let mut writer = tri!(crdb::Writer::new(&header).map_err(engine));
    let file_group = |bytes: &[u8], fields: &[u64], metas: &[group::ChunkMeta], rows: u32| -> Result<crdb::FileGroup, Failure> {
        let mut chunks = Vec::with_capacity(fields.len());
        for (order, meta) in fields.iter().zip(metas) {
            // A column dropped since the group was written is not the
            // file's.
            let Some(at) = columns.iter().position(|(f, _)| f.write_order == *order) else { continue };
            let chunk = bytes.get(meta.offset as usize..meta.offset as usize + meta.len as usize);
            let class = chunk.and_then(|c| chunk::header(c).ok()).map(|h| h.class);
            let Some(chunk) = chunk.filter(|_| class.is_some_and(|c| chunk::class_holds(columns[at].1, c))) else {
                return Err(engine(format!("a row group of \"{table}\" does not hold column \"{}\" as the table declares it", columns[at].0.name)));
            };
            chunks.push(crdb::FileChunk { column: at as u16, encoding: meta.encoding, stats: meta.stats.clone(), bytes: chunk.to_vec() });
        }
        if chunks.is_empty() && !named.is_empty() {
            return Err(no_column_of(&format!("\"{table}\"")));
        }
        chunks.sort_by_key(|c| c.column);
        Ok(crdb::FileGroup { rows, chunks })
    };
    for (g, gone) in &groups {
        let made = match gone {
            None => {
                let bytes = tri!(store::read_group(&from.io_schema, g).await.map_err(io_failure));
                tri!(file_group(&bytes, &g.fields, &g.columns, g.rows))
            }
            // Rows deleted from it are not the file's.
            Some(gone) => {
                let left = tri!(store::rewrite::without(&from, g, gone).await.map_err(io_failure));
                let (bytes, metas, fields) = left.parts();
                tri!(file_group(bytes, fields, metas, left.rows()))
            }
        };
        tri!(writer.group(&made).map_err(engine));
        tri!(out.put(database, state, writer.take(), false).await?);
    }
    let mut written = (0u64, 0u32);
    while let Some(some) = tri!(waiting.next_group(&from, &visibility).await.map_err(io_failure)) {
        let Some(some) = tri!(some.encode().map_err(io_failure)) else { continue };
        let (bytes, metas, fields) = some.parts();
        let made = tri!(file_group(bytes, fields, metas, some.rows()));
        written = (written.0 + some.rows() as u64, written.1 + 1);
        tri!(writer.group(&made).map_err(engine));
        tri!(out.put(database, state, writer.take(), false).await?);
    }
    if written != (loose, loose_groups) {
        return Ok(Err(engine(format!("{} rows of \"{table}\" were written of {loose} that wait in its row files", written.0))));
    }
    let end = tri!(writer.finish().map_err(engine));
    tri!(out.put(database, state, end, true).await?);
    if drain {
        if direct {
            let addrs: Vec<u64> = groups.iter().map(|(g, _)| g.addr).collect();
            let deleted = owner::under(&database.transactions, tx, OwnerKind::Block, async {
                let dropped = store::drop_exported(&from, &visibility, tx, &addrs).await?;
                let taken = if loose > 0 { from.delete_waiting_rows(tx, visibility.clone(), None, None).await? } else { 0 };
                Ok::<u64, io::Error>(dropped + taken)
            })
            .await;
            // (The file may be with its reader already: the statement is not
            // run again after a conflict.)
            let deleted = tri!(deleted.map_err(|e| engine(e.to_string().replace(Table::<DbStorageProvider>::CONFLICT_RETRYABLE, ""))));
            if deleted != rows {
                return Ok(Err(refuse(
                    "40001",
                    format!("could not serialize access: {rows} rows of \"{table}\" were written and {deleted} were there to delete"),
                )));
            }
            store::reclaim_soon(from.clone());
        } else {
            let mut gone = Vec::new();
            for (name, schema, key) in told.iter().flatten() {
                gone.push((name, key, tri!(keys_of(database, tx, name, schema, key).await)));
            }
            let sql = format!("DELETE FROM {}", quote_ident(table));
            let delete = run_internal(database, state, &sql);
            let done = if told.is_some() { crate::replication::Replication::local_only(delete).await? } else { delete.await? };
            let tag = tri!(done.map_err(engine));
            // The peers are told which rows went.
            for (name, key, keys) in &gone {
                for some in keys.chunks(DRAINED_AT_ONCE.min(settling::named_at_once(key))) {
                    let sql = format!("DELETE FROM {} WHERE {}", quote_ident(name), settling::named(key, some));
                    database.replication.note_statement(tx, &sql, Some(name));
                }
            }
            if tag_count(&tag) != rows {
                return Ok(Err(refuse(
                    "40001",
                    format!("could not serialize access: {rows} rows of \"{table}\" were written and {} were there to delete", tag_count(&tag)),
                )));
            }
        }
    }
    drop(held);
    if direct
        && drain
        && loose > 0
        && let Some(block) = state.transaction.as_mut()
        && !block.compact_after.iter().any(|t| Arc::ptr_eq(t, &from))
    {
        block.compact_after.push(from.clone());
    }
    drop(from);
    if !direct {
        tri!(run_own(database, state, &source, &format!("DROP TABLE {}", quote_ident(&source)), true).await?);
    }
    Ok(Ok(format!("EXPORT {rows}")))
}

/// A row group with none of the columns a statement names: they were added
/// after its rows were written, and a file has no group without a column.
fn no_column_of(what: &str) -> Failure {
    refuse(
        "0A000",
        format!("rows of {what} were written before every column named here was added: name one more column that was there"),
    )
}

/// Whether `table` may have triggers. (They are kept by the name in lower
/// case, and a quoted name may be written otherwise.)
async fn has_triggers(database: &Arc<Database>, table: &str) -> bool {
    use crate::core::rql::triggers::may_have_triggers;
    may_have_triggers(database, table).await || may_have_triggers(database, &table.to_ascii_lowercase()).await
}

/// Whether rows may be added to column-only `table` as row groups: no
/// constraint, no trigger and no partition's bound has a say about one. An
/// `INSERT` asks them, and groups added as they are ask nothing.
pub(crate) async fn takes_groups(database: &Arc<Database>, tx: Option<TxId>, table: &str, schema: &TableSchema) -> Result<bool, String> {
    // (A column of a domain with no check has a `CHECK (TRUE)`.)
    let checked = schema.checks.iter().any(|c| !c.is_deleted && !c.expression.trim().eq_ignore_ascii_case("TRUE"));
    let references = schema.foreign_keys.iter().any(|k| !k.is_deleted);
    if checked || references || has_triggers(database, table).await {
        return Ok(false);
    }
    Ok(dp::parent_of(database, table, tx).await?.is_none())
}

/// What the rows of a file that goes into partition `table` have to meet:
/// the partition's bound, over the file's columns and the values `set`
/// gives. `None` for a table that is no partition.
async fn bound_on(
    database: &Arc<Database>,
    state: &SessionState,
    tx: TxId,
    table: &str,
    header: &crdb::Header,
    set: &[(String, String)],
    has_default: &(dyn Fn(&str) -> bool + Sync),
) -> Result<Option<String>, Failure> {
    let Some(parent) = dp::parent_of(database, table, Some(tx)).await.map_err(engine)? else { return Ok(None) };
    let Some(loaded) = load(database, state, &parent).await? else { return Ok(None) };
    let Some(partition) = loaded.parent.partitions.iter().find(|p| p.name.eq_ignore_ascii_case(table)) else { return Ok(None) };
    let mut keys = Vec::with_capacity(loaded.parent.keys.len());
    for (key, cast) in loaded.parent.keys.iter().zip(&loaded.casts) {
        let value = if let Some((_, value)) = set.iter().find(|(c, _)| c.eq_ignore_ascii_case(key)) {
            value.clone()
        } else if let Some(c) = header.columns.iter().find(|c| c.name.eq_ignore_ascii_case(key)) {
            quote_ident(&c.name)
        } else if has_default(key) {
            return Err(refuse(
                "0A000",
                format!("the file has no column \"{key}\", which places a row in a partition, and its default is not known before the row is stored: import it into \"{parent}\""),
            ));
        } else {
            "NULL".to_string()
        };
        keys.push(format!("CAST({value} AS {cast})"));
    }
    if let Some(n) = loaded.parent.buckets() {
        keys[0] = format!("{}({}, {n})", crate::core::rql::analytics::BUCKET_FUNCTION, keys[0]);
    }
    Ok(Some(loaded.parent.condition(partition, &keys, &loaded.bound_casts())))
}

/// How an import takes the file's groups.
struct Plan {
    /// The table the groups are added to: the target, or the one made for
    /// the statement.
    into: Own,
    /// Per column of the file, the write order of the field that takes it.
    orders: Vec<u64>,
    /// The fields of `into` no row may leave NULL.
    required: Vec<(u64, String)>,
    /// The table made for the statement, and the statement that carries its
    /// rows on.
    staged: Option<(String, String)>,
    /// Whether the target has triggers. The rows go on in one statement
    /// then: a statement's trigger fires once for an import.
    fires: bool,
    /// The bound the staged rows have to meet ([`bound_on`]).
    bound: Option<String>,
    /// The file's columns that are carried, when the rows go on by their
    /// values ([`carry_by_values`]).
    by_values: Option<Vec<String>>,
    /// The row of [`FILES_TABLE`] an `ONCE` wrote.
    remembered: Option<String>,
    /// The fields of the file's columns, when the groups go into the target
    /// as they are and the peers are told of their rows ([`note_group`]).
    noted: Option<Vec<SchemaField>>,
}

/// Makes the list of files taken, by a statement of its own: an empty table
/// outliving a rolled-back block holds nothing. Another session may be
/// making it.
async fn make_files_table(database: &Arc<Database>) -> Result<(), Failure> {
    if database.has_table(FILES_TABLE) {
        return Ok(());
    }
    match dp::run(database, FILES_TABLE_DDL, None).await {
        Err(e) if !database.has_table(FILES_TABLE) => Err(engine(e)),
        _ => Ok(()),
    }
}

/// The statement that writes a file on the list as `id`, of table `memory`.
fn list_file(id: &str, memory: &str, file: &[u8; 16], rows: u64, sha256: &str, or_nothing: bool) -> String {
    use crate::auth::quote;
    format!(
        "INSERT INTO {FILES_TABLE} (id, tbl, file_id, row_count, sha256, taken_at) VALUES ({}, {}, {}, {rows}, {}, {}){}",
        quote(id),
        quote(memory),
        quote(&hex(file)),
        quote(sha256),
        // One instant on every node.
        quote(&settling::instant(crate::core::rql::analytics::now())),
        if or_nothing { " ON CONFLICT (id) DO NOTHING" } else { "" }
    )
}

/// The rows a write's answer counts.
fn written(response: &[u8]) -> u64 {
    match response {
        [0, count @ ..] => count.get(..8).and_then(|c| c.try_into().ok()).map_or(0, u64::from_le_bytes),
        _ => 0,
    }
}

/// Whether this database's writes go to its peers as statements, noted as
/// they run: a statement run as this node's alone and another noted in its
/// place is then what they get. (A shard's Raft group takes a transaction's
/// writes whole, and the first would drop them all.)
fn sent_by_statements(database: &Arc<Database>) -> bool {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::capture::active() {
        return false;
    }
    database.replication.is_active()
}

/// The quoted literals of a statement on the list of files.
fn quoted(statement: &str) -> Vec<String> {
    let (tokens, spans) = lock_set::tokens_spanned(statement);
    tokens.iter().zip(spans).filter(|(t, _)| **t == Tok::Other).filter_map(|(_, span)| string(&statement[span])).collect()
}

/// The id a peer's `IMPORT … ONCE` writes on the list as it begins. What it
/// writes until [`told`] is the file's.
pub(crate) fn begun(statement: &str) -> Option<String> {
    let rest = statement.trim_start().strip_prefix("INSERT INTO ")?.strip_prefix(FILES_TABLE)?;
    if !rest.starts_with(' ') || crate::core::sql_scan::contains_ignore_ascii_case(rest, b"ON CONFLICT") {
        return None;
    }
    quoted(statement).into_iter().next()
}

/// The id and the hash a peer's `IMPORT … ONCE` writes when the file is in.
pub(crate) fn told(statement: &str) -> Option<(String, String)> {
    let rest = statement.trim_start().strip_prefix("UPDATE ")?.strip_prefix(FILES_TABLE)?;
    if !rest.starts_with(" SET row_count = ") {
        return None;
    }
    let mut literals = quoted(statement).into_iter();
    let sha256 = literals.next()?;
    Some((literals.next()?, sha256))
}

/// The hash of the file this node's list has under `id`.
pub(crate) async fn hash_on_list(database: &Arc<Database>, id: &str) -> Result<Option<String>, String> {
    let sql = format!("SELECT sha256 FROM {FILES_TABLE} WHERE id = {}", crate::auth::quote(id));
    Ok(dp::rows(database, &sql, None).await?.into_iter().next().and_then(|r| r.into_iter().next()))
}

fn bad_file(e: String) -> Failure {
    // No room to unpack it, or the statement was stopped: not the file's
    // fault.
    if matches!(sqlstate_for(&e), "53200" | "57014") {
        return engine(e);
    }
    refuse("22P04", format!("not a .crdb file this server takes: {e}"))
}

/// Asked before anything is written, and before each group: a file's groups
/// go into the store without a statement that would ask.
fn room_to_write() -> Result<(), Failure> {
    use crate::core::write_floor;
    if !write_floor::is_low() {
        crate::core::tenant_limits::adding();
        return Ok(());
    }
    Err(refuse("53100", write_floor::refusal().trim_start_matches("53100: ").to_string()))
}

/// The rows of `sql`, each column's bytes as stored.
async fn raw_rows(database: &Arc<Database>, sql: &str, tx: TxId) -> Result<Vec<Vec<Vec<u8>>>, Failure> {
    let response = dp::run(database, sql, Some(tx)).await.map_err(engine)?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| engine(e.to_string()))?;
    Ok(rows.into_iter().map(|row| row.columns.iter().map(|c| c.data.into_slice().to_vec()).collect()).collect())
}

/// Why nothing can be sent to `topic`: by the code the broker's words have
/// (42501 for a right the role lacks), and else as a topic that is not
/// there.
#[cfg(feature = "broker")]
fn not_published(topic: &str, why: &str) -> Failure {
    let code = match sqlstate_for(why) {
        "42501" => "42501",
        "XX000" => "42704",
        _ if why.contains("does not exist") => "42704",
        code => code,
    };
    refuse(code, format!("PUBLISH TO {topic}: {why}"))
}

/// A file on its way into a table, fed as its bytes arrive: from a table of
/// pieces, or from a `COPY`'s client.
pub(in crate::pgwire) struct Importer {
    tx: TxId,
    table: String,
    /// The columns to take of the file; none for all of them.
    columns: Vec<String>,
    once: bool,
    set: Vec<(String, String)>,
    publish: Option<String>,
    reader: crdb::Reader,
    plan: Option<Plan>,
    /// Per column of the file, its place among those taken, when only some
    /// are.
    kept: Option<Vec<Option<u16>>>,
    rows: u64,
    /// The file was taken before: nothing is, and its bytes are passed over.
    passed: bool,
    /// How many tables the session's statement had made for itself before.
    had: usize,
    carried: Carried,
}

/// How far the rows in the table made for an import went on into the target.
#[derive(Default)]
struct Carried {
    /// Those in it now, and about what they take written out.
    waiting: u64,
    bytes: u64,
    /// Whether any went on, and how many the target stored.
    any: bool,
    stored: u64,
    /// The checks of the target's keys onto itself that wait for the last row.
    deferred: Vec<executor::DeferredSelfReferences>,
    /// What one `INSERT` works out once.
    pieces: Option<executor::InsertPieces>,
    /// The instant of every row, once one was asked.
    at: Option<String>,
}

/// So many rows wait in the table made for an import before they go on: about
/// a row group's, which is what is read of it at once.
fn carried_at_once() -> u64 {
    100 * crate::core::rql::row_pieces::piece_rows() as u64
}

/// And so many bytes of them, about: they are read as rows, and written once
/// more as they are given to a partition.
fn carried_bytes() -> u64 {
    (32 << 10) * crate::core::rql::row_pieces::piece_rows() as u64
}

/// `groups`, none with more rows than go on at once.
fn cut_to_carry(groups: Vec<crdb::FileGroup>) -> Result<Vec<crdb::FileGroup>, String> {
    let mut out = Vec::with_capacity(groups.len());
    for g in groups {
        let parts = g.written_out()?.div_ceil(carried_bytes());
        if parts <= 1 {
            out.push(g);
        } else {
            out.extend(g.cut((g.rows as u64).div_ceil(parts) as u32)?);
        }
    }
    Ok(out)
}

/// Writes the rows that wait in the table made for the import into `table`.
async fn carry_on(
    database: &Arc<Database>,
    state: &mut SessionState,
    tx: TxId,
    table: &str,
    plan: &Plan,
    set: &[(String, String)],
    carried: &mut Carried,
) -> io::Result<Result<(), Failure>> {
    let Some((staging, _)) = &plan.staged else { return Ok(Ok(())) };
    let rows = std::mem::take(&mut carried.waiting);
    let bytes = std::mem::take(&mut carried.bytes);
    carried.any = true;
    if let Some(bound) = &plan.bound {
        // (As text: `dp::rows` gives a number's stored bytes.)
        let sql = format!("SELECT count(*)::text FROM {} WHERE {bound}", quote_ident(staging));
        let within = tri!(dp::rows(database, &sql, Some(tx)).await.map_err(engine));
        if within.first().and_then(|r| r.first()).and_then(|n| n.parse::<u64>().ok()) != Some(rows) {
            return Ok(Err(refuse("23514", format!("new row for relation \"{table}\" violates partition constraint"))));
        }
    }
    // What fires triggers holds every row of the statement, taken apart.
    let mut room = crate::core::large_memory::Growth::default();
    if plan.fires {
        tri!(room.reach(rows.saturating_mul(plan.orders.len() as u64 * TRIGGERED_VALUE).saturating_add(bytes)).map_err(engine));
    }
    let at = carried.at.get_or_insert_with(|| settling::instant(crate::core::rql::analytics::now())).clone();
    let mut run = carry(database, state, tx, table, plan, set, at);
    if !plan.fires {
        let known = carried.pieces.take().unwrap_or_else(|| executor::InsertPieces::of(vec![table.to_string()]));
        let pieces = &mut carried.pieces;
        run = Box::pin(async move {
            let (ran, known) = executor::pieces_of_one_insert(known, run).await;
            *pieces = Some(known);
            ran
        });
    }
    // A row may name one of a later group as its parent.
    let ran = if database.may_reference_itself() {
        match executor::statement_foreign_keys_scope(run).await {
            Ok((ran, deferred)) => {
                if !deferred.is_empty() {
                    carried.deferred.push(deferred);
                }
                ran?
            }
            Err(ran) => ran?,
        }
    } else {
        run.await?
    };
    let stored = tri!(ran);
    // (A trigger may keep a row out, or a rule of its own put it
    // elsewhere: what is counted is what was stored.)
    if stored != rows && !has_triggers(database, table).await {
        return Ok(Err(engine(format!("{rows} rows were read from the file and {stored} were stored in \"{table}\""))));
    }
    carried.stored += stored;
    Ok(Ok(()))
}

/// About what one value takes in a statement whose rows fire triggers.
const TRIGGERED_VALUE: u64 = 300;

/// The statement, or the statements, of [`carry_on`]. Boxed with its type
/// hidden, as [`copy_push`] is.
fn carry<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    tx: TxId,
    table: &'a str,
    plan: &'a Plan,
    set: &'a [(String, String)],
    at: String,
) -> analytics::Boxed<'a, io::Result<Result<u64, Failure>>> {
    Box::pin(async move {
        let Some((staging, carry)) = &plan.staged else { return Ok(Ok(0)) };
        match &plan.by_values {
            Some(columns) => carry_by_values(database, state, tx, table, staging, columns, set, &at).await,
            None => Ok(run_internal(database, state, carry).await?.map(|tag| tag_count(&tag)).map_err(engine)),
        }
    })
}

/// Leaves `header` the columns `named`, in the file's order. Per column it
/// had, its place among them.
fn keep_columns(header: &mut crdb::Header, named: &[String]) -> Result<Vec<Option<u16>>, Failure> {
    for (at, name) in named.iter().enumerate() {
        if !header.columns.iter().any(|c| c.name.eq_ignore_ascii_case(name)) {
            return Err(refuse("42703", format!("the file has no column \"{name}\": nothing of it was taken")));
        }
        if named[..at].iter().any(|n| n.eq_ignore_ascii_case(name)) {
            return Err(refuse("42701", format!("column \"{name}\" specified more than once")));
        }
    }
    let mut next = 0u16;
    let kept = header
        .columns
        .iter()
        .map(|c| {
            named.iter().any(|n| n.eq_ignore_ascii_case(&c.name)).then(|| {
                next += 1;
                next - 1
            })
        })
        .collect::<Vec<Option<u16>>>();
    let mut place = kept.iter();
    header.columns.retain(|_| place.next().is_some_and(Option::is_some));
    Ok(kept)
}

impl Importer {
    async fn begin(
        database: &Arc<Database>,
        state: &mut SessionState,
        table: String,
        columns: Vec<String>,
        once: bool,
        set: Vec<(String, String)>,
        publish: Option<String>,
    ) -> io::Result<Result<Importer, Failure>> {
        let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to import in".to_string()))) };
        tri!(room_to_write());
        if let Some(topic) = publish.as_deref() {
            // Asked now, of the session's user: after the commit is too late to
            // refuse.
            #[cfg(feature = "broker")]
            {
                let probe = format!("BROKER SHOW PARTITIONS {}", crate::auth::quote(topic));
                let answer = privilege_statements::broker_statement(database, state, &probe).await;
                if answer.first() == Some(&3) {
                    return Ok(Err(not_published(topic, &String::from_utf8_lossy(&answer[1..]))));
                }
            }
            #[cfg(not(feature = "broker"))]
            return Ok(Err(refuse("0A000", format!("PUBLISH TO {topic}: this build has no message broker"))));
        }
        if database.schema_view(&table).is_none() {
            return Ok(Err(no_table(&table)));
        }
        let had = state.own_tables.len();
        Ok(Ok(Importer { tx, table, columns, once, set, publish, reader: crdb::Reader::default(), plan: None, kept: None, rows: 0, passed: false, had, carried: Carried::default() }))
    }

    async fn push(&mut self, database: &Arc<Database>, state: &mut SessionState, bytes: &[u8]) -> io::Result<Result<(), Failure>> {
        if self.passed {
            return Ok(Ok(()));
        }
        let (tx, table) = (self.tx, self.table.as_str());
        let mut groups = tri!(self.reader.push(bytes).map_err(bad_file));
        if self.plan.is_none()
            && let Some(header) = self.reader.header()
        {
            let mut header = header.clone();
            if !self.columns.is_empty() {
                self.kept = Some(tri!(keep_columns(&mut header, &self.columns)));
            }
            match tri!(Box::pin(plan_for(database, state, tx, table, &header, self.once, &self.set)).await?) {
                Some(made) => self.plan = Some(made),
                None => {
                    crate::core::notice::push(
                        "NOTICE",
                        "00000",
                        format!("file {} was imported into \"{table}\" before: nothing is taken from it again", hex(&header.file_id)),
                    );
                    self.passed = true;
                    return Ok(Ok(()));
                }
            }
        }
        if groups.is_empty() {
            return Ok(Ok(()));
        }
        if let Some(kept) = &self.kept {
            for g in &mut groups {
                g.chunks.retain_mut(|c| match kept[c.column as usize] {
                    Some(at) => {
                        c.column = at;
                        true
                    }
                    None => false,
                });
                if g.chunks.is_empty() && g.rows > 0 {
                    return Ok(Err(no_column_of("the file")));
                }
            }
        }
        tri!(room_to_write());
        let plan = self.plan.as_ref().expect("a group follows the header");
        let staged = plan.staged.is_some();
        if staged && !plan.fires {
            groups = tri!(cut_to_carry(groups).map_err(bad_file));
        }
        let mut encoded = Vec::with_capacity(groups.len());
        for g in &groups {
            let size = if staged { tri!(g.written_out().map_err(bad_file)) } else { 0 };
            // The rows of a table that takes no groups go on when there are
            // enough of them, and are gone from the table made for them.
            let enough = self.carried.waiting >= carried_at_once()
                || (self.carried.waiting > 0 && self.carried.bytes.saturating_add(size) > carried_bytes());
            if enough && !plan.fires {
                let added = owner::under(&database.transactions, tx, OwnerKind::Block, store::append(&plan.into, std::mem::take(&mut encoded), tx)).await;
                tri!(added.map_err(io_failure));
                tri!(carry_on(database, state, tx, table, plan, &self.set, &mut self.carried).await?);
                let staging = plan.staged.as_ref().map_or("", |(staging, _)| staging);
                tri!(run_own(database, state, staging, &format!("DELETE FROM {}", quote_ident(staging)), false).await?);
            }
            for (order, name) in &plan.required {
                let filled = g.chunks.iter().any(|c| plan.orders[c.column as usize] == *order && c.stats.nulls == 0);
                if !filled && g.rows > 0 {
                    return Ok(Err(refuse("23502", format!("null value in column \"{name}\" of relation \"{table}\" violates not-null constraint"))));
                }
            }
            let (bytes, metas) = g.stored();
            let fields: Vec<u64> = g.chunks.iter().map(|c| plan.orders[c.column as usize]).collect();
            if let Some(noted) = &plan.noted {
                tri!(note_group(database, tx, table, noted, &bytes, &fields, &metas, g.rows));
            }
            self.rows += g.rows as u64;
            self.carried.waiting += if staged { g.rows as u64 } else { 0 };
            self.carried.bytes += size;
            encoded.push(store::Encoded::from_parts(bytes, metas, g.rows, fields));
        }
        let added = owner::under(&database.transactions, tx, OwnerKind::Block, store::append(&plan.into, encoded, tx)).await;
        tri!(added.map_err(io_failure));
        store::reclaim_soon(plan.into.clone());
        Ok(Ok(()))
    }

    /// The file is whole. How many rows the table has of it.
    async fn finish(self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<u64, Failure>> {
        let had = self.had;
        let done = self.end(database, state).await;
        state.own_tables.truncate(had);
        done
    }

    async fn end(self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<u64, Failure>> {
        if self.passed {
            return Ok(Ok(0));
        }
        let Importer { tx, table, set, publish, reader, plan, mut rows, mut carried, .. } = self;
        let table = table.as_str();
        let (header, sha256) = tri!(reader.finish().map_err(bad_file));
        debug_assert_eq!(header.rows, rows);
        let Some(plan) = plan else { return Ok(Err(bad_file("the file ends early".to_string()))) };
        if plan.staged.is_some() && (carried.waiting > 0 || !carried.any) {
            tri!(carry_on(database, state, tx, table, &plan, &set, &mut carried).await?);
        }
        for deferred in std::mem::take(&mut carried.deferred) {
            tri!(executor::check_deferred_self_references_in_txn(database, deferred, tx).await.map_err(engine));
        }
        let Plan { into, staged, remembered, .. } = plan;
        drop(into);
        if let Some((staging, _)) = staged {
            rows = carried.stored;
            tri!(run_own(database, state, &staging, &format!("DROP TABLE {}", quote_ident(&staging)), true).await?);
        }
        if let Some(id) = remembered {
            // The row `plan_for` wrote says how much the file held.
            let sql = format!(
                "UPDATE {FILES_TABLE} SET row_count = {rows}, sha256 = '{}' WHERE id = {}",
                hex(&sha256),
                crate::auth::quote(&id)
            );
            tri!(dp::run(database, &sql, Some(tx)).await.map_err(engine));
        } else if !table.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) {
            // For an `ONCE` that comes later. It keeps no one from taking the
            // file: two of these are two copies, on every node. (A temporary
            // table is gone with its session, and nothing would clear its rows.)
            tri!(make_files_table(database).await);
            let memory = tri!(memory_of(database, Some(tx), table).await.map_err(engine));
            let sql = list_file(&plain_key(&memory, &header.file_id), &memory, &header.file_id, rows, &hex(&sha256), true);
            tri!(dp::run(database, &sql, Some(tx)).await.map_err(engine));
        }
        #[cfg(feature = "broker")]
        if let Some(topic) = publish.as_deref() {
            let message = serde_json::json!({
                "table": table,
                "file_id": hex(&header.file_id),
                "sha256": hex(&sha256),
                "rows": rows,
                "made_at": header.made_at,
                "meta": hex(&header.meta),
            })
            .to_string();
            let send = format!("BROKER PUBLISH {} {} KEY {}", crate::auth::quote(topic), crate::auth::quote(&message), crate::auth::quote(table));
            if let Err(e) = crate::pgwire::broker_outbox::publish(database, state, &send).await {
                return Ok(Err(not_published(topic, &e)));
            }
        }
        #[cfg(not(feature = "broker"))]
        let _ = publish;
        Ok(Ok(rows))
    }
}

async fn import(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: String,
    pieces: &str,
    once: bool,
    set: Vec<(String, String)>,
    publish: Option<String>,
) -> io::Result<Result<String, Failure>> {
    let mut file = tri!(Importer::begin(database, state, table, Vec::new(), once, set, publish).await?);
    if database.schema_view(pieces).is_none() {
        return Ok(Err(no_table(pieces)));
    }
    let mut at = 0i64;
    loop {
        let sql = format!("SELECT piece FROM {} WHERE seq >= {at} AND seq < {} ORDER BY seq", quote_ident(pieces), at + PIECES_AT_ONCE);
        let got = tri!(raw_rows(database, &sql, file.tx).await);
        let n = got.len() as i64;
        for row in got {
            let Some(piece) = row.into_iter().next() else { continue };
            tri!(file.push(database, state, &piece).await?);
        }
        if n < PIECES_AT_ONCE || file.passed {
            break;
        }
        at += PIECES_AT_ONCE;
    }
    let rows = tri!(file.finish(database, state).await?);
    Ok(Ok(format!("IMPORT {rows}")))
}

/// The files a dropped table took are forgotten with it (a table made
/// again under its name takes them again), and a renamed table's follow it.
pub(super) async fn after_table_ddl(database: &Arc<Database>, tx: Option<TxId>, ddl: &crate::core::rql::views::TableDdl) {
    use crate::core::rql::views::TableDdl;
    let done = match ddl {
        TableDdl::Drop { names, .. } => forget(database, tx, names).await,
        TableDdl::Alter { name, rename_to: Some(to) } => follow(database, tx, name, to).await,
        _ => return,
    };
    if let Err(e) = done {
        crate::core::notice::push("WARNING", "01000", format!("the list of imported files did not follow the statement: {e}"));
    }
}

/// The lists of imported files there are: the database's own, and the one a
/// dump brought.
fn lists(database: &Database) -> Vec<&'static str> {
    let mut lists = Vec::new();
    if database.has_table(FILES_TABLE) {
        lists.push(FILES_TABLE);
    }
    if is_restored_list(database) {
        lists.push(RESTORED_TABLE);
    }
    lists
}

/// Whether the table named [`RESTORED_TABLE`] is a list of files, and not
/// one a user made for something else.
pub(crate) fn is_restored_list(database: &Database) -> bool {
    if !database.has_table(RESTORED_TABLE) {
        return false;
    }
    let Some(view) = database.schema_view(RESTORED_TABLE) else { return false };
    let schema = view.schema();
    let fields = visible_fields(schema);
    fields.len() == FILES_COLUMNS.len()
        && FILES_COLUMNS
            .iter()
            .all(|(name, ty)| field(&fields, name).is_some_and(|f| crate::core::introspect::declared_type(f, schema) == *ty))
}

/// Whether what [`RESTORED_TABLE`] says of `table` counts: when its owner is
/// a superuser, or owns `table` too. Any role that may make a table could
/// otherwise have others' imports pass over a file.
async fn restored_counts(database: &Arc<Database>, tx: TxId, table: &str) -> Result<bool, String> {
    use crate::core::rql::privileges;
    let rows = privileges::load_shared(database, Some(tx)).await?;
    // (One with no owner is from before owners were kept: no role made it.)
    let Some(owner) = privileges::owner_of(&rows, RESTORED_TABLE) else { return Ok(true) };
    let name = database.schema_view(table).map_or_else(|| table.to_string(), |v| v.schema().name.clone());
    if privileges::owner_of(&rows, &name) == Some(owner) {
        return Ok(true);
    }
    // An owner the catalogue does not have is the server's own administrator,
    // who restored the dump: a role that owns a table cannot be dropped.
    Ok(crate::auth::lookup_role_in(database, owner, Some(tx)).await.is_none_or(|role| role.is_superuser))
}

/// Every file on either list, as [`FILES_COLUMNS`], for a dump: each once,
/// under the name its table has now. Those of a table the session's role may
/// not read are left out.
pub(in crate::pgwire) async fn files_for_dump(database: &Arc<Database>, state: &SessionState) -> Result<Vec<Vec<String>>, String> {
    let tx = state.current_tx();
    let mut of: std::collections::HashMap<String, Option<String>> = Default::default();
    let mut had = std::collections::HashSet::new();
    let mut out = Vec::new();
    for list in lists(database) {
        let sql = format!("SELECT id, tbl, file_id, row_count, sha256, taken_at FROM {list}");
        let response = dp::run(database, &sql, tx).await?;
        if response.first() != Some(&2) {
            continue;
        }
        for row in crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())? {
            let mut cells: Vec<String> = row
                .columns
                .iter()
                .map(|c| match c.column_type {
                    DbType::NULL => String::new(),
                    _ => crate::pgwire::format_column_text_scaled(c.column_type.clone(), c.data.into_slice(), None).unwrap_or_default(),
                })
                .collect();
            if cells.len() != FILES_COLUMNS.len() {
                continue;
            }
            let memory = match of.get(&cells[1]) {
                Some(memory) => memory.clone(),
                None => {
                    let probe = format!("SELECT * FROM {}", quote_ident(&cells[1]));
                    let memory = match privilege_statements::check(database, state, &probe).await {
                        None => Some(memory_of(database, tx, &cells[1]).await?),
                        Some(_) => None,
                    };
                    of.insert(cells[1].clone(), memory.clone());
                    memory
                }
            };
            let Some(memory) = memory else { continue };
            let plain = if cells[0].starts_with(PLAIN) { PLAIN } else { "" };
            cells[0] = format!("{plain}{}/{memory}", cells[2]);
            cells[1] = memory;
            if had.insert(cells[0].clone()) {
                out.push(cells);
            }
        }
    }
    Ok(out)
}

/// The names list `list` of imported files has for the tables `names`:
/// written in lower case now, and as the statement wrote them by earlier
/// versions.
async fn spellings(database: &Arc<Database>, tx: Option<TxId>, list: &str, names: &[String]) -> Result<Vec<String>, String> {
    let found = dp::rows(database, &format!("SELECT DISTINCT tbl FROM {list}"), tx).await?;
    Ok(found.into_iter().filter_map(|r| r.into_iter().next()).filter(|t| names.iter().any(|n| n.eq_ignore_ascii_case(t))).collect())
}

fn listed(names: &[String]) -> String {
    names.iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ")
}

async fn forget(database: &Arc<Database>, tx: Option<TxId>, names: &[String]) -> Result<(), String> {
    for list in lists(database) {
        // (The list itself may be what was dropped.)
        if names.iter().any(|n| n.eq_ignore_ascii_case(list)) {
            continue;
        }
        let known = spellings(database, tx, list, names).await?;
        if !known.is_empty() {
            dp::run(database, &format!("DELETE FROM {list} WHERE tbl IN ({})", listed(&known)), tx).await?;
        }
    }
    Ok(())
}

/// The files `from` took are `to`'s from here on: it was renamed, or is a
/// partition of `to` now. A file both took is on a list once.
async fn follow(database: &Arc<Database>, tx: Option<TxId>, from: &str, to: &str) -> Result<(), String> {
    OLD_NAMES.lock().unwrap_or_else(|e| e.into_inner()).remove(&database.id);
    for list in lists(database) {
        if from.eq_ignore_ascii_case(list) || to.eq_ignore_ascii_case(list) {
            continue;
        }
        follow_on(database, tx, list, from, to).await?;
    }
    Ok(())
}

/// [`follow`] on one of the [`lists`].
async fn follow_on(database: &Arc<Database>, tx: Option<TxId>, list: &str, from: &str, to: &str) -> Result<(), String> {
    use crate::auth::quote;
    let to = to.to_ascii_lowercase();
    let known: Vec<String> = spellings(database, tx, list, &[from.to_string()]).await?.into_iter().filter(|n| *n != to).collect();
    if known.is_empty() {
        return Ok(());
    }
    let known = listed(&known);
    let pairs = |rows: Vec<Vec<String>>| {
        rows.into_iter().filter_map(|r| {
            let mut r = r.into_iter();
            Some((r.next()?, r.next()?))
        })
    };
    let has = dp::rows(database, &format!("SELECT id, file_id FROM {list} WHERE tbl = {}", quote(&to)), tx).await?;
    // (One taken with `ONCE` and one without are two rows.)
    let mut has: std::collections::HashSet<(bool, String)> = pairs(has).map(|(id, file)| (id.starts_with(PLAIN), file)).collect();
    let moved = dp::rows(database, &format!("SELECT id, file_id FROM {list} WHERE tbl IN ({known})"), tx).await?;
    let twice: Vec<String> = pairs(moved).filter(|(id, file)| !has.insert((id.starts_with(PLAIN), file.clone()))).map(|(id, _)| id).collect();
    // (Only the database's own list holds an id once; a dump of the other
    // writes it once.)
    for some in twice.chunks(500).filter(|_| list == FILES_TABLE) {
        dp::run(database, &format!("DELETE FROM {list} WHERE id IN ({})", listed(some)), tx).await?;
    }
    let (table, key) = (quote(&to), quote(&format!("/{to}")));
    for (form, only) in [("file_id", "NOT LIKE"), ("'plain:' || file_id", "LIKE")] {
        let sql = format!("UPDATE {list} SET tbl = {table}, id = {form} || {key} WHERE tbl IN ({known}) AND id {only} 'plain:%'");
        dp::run(database, &sql, tx).await?;
    }
    Ok(())
}

/// [`follow`] for a table attached to a partitioned one.
pub(super) async fn after_attach(database: &Arc<Database>, tx: Option<TxId>, name: &str, parent: &str) -> Result<(), String> {
    follow(database, tx, name, parent).await
}

fn file_key(table: &str, id: &[u8; 16]) -> String {
    format!("{}/{}", hex(id), table)
}

/// What the key of a file taken without `ONCE` begins with.
const PLAIN: &str = "plain:";

/// The key of a file taken without `ONCE`: `ONCE` looks for it too, and it
/// is never the one a peer's `ONCE` meets.
fn plain_key(table: &str, id: &[u8; 16]) -> String {
    format!("{PLAIN}{}", file_key(table, id))
}

/// The names an earlier version wrote into a database's list of files,
/// each under the table whose memory it is now ([`memory_of`]): read once,
/// for nothing writes one any more.
type OldNames = std::collections::HashMap<u64, StdArc<Vec<(String, String)>>>;
static OLD_NAMES: std::sync::LazyLock<std::sync::Mutex<OldNames>> = std::sync::LazyLock::new(Default::default);

/// Has them read again, as a restart does.
#[cfg(test)]
pub(crate) fn forget_old_names(database: &Database) {
    OLD_NAMES.lock().unwrap_or_else(|e| e.into_inner()).remove(&database.id);
}

/// The table whose memory of files `table`'s is: itself, by one name however
/// it is written, or the partitioned table it is a partition of. A file goes
/// into a table once, whether by the table's name or by a partition's.
async fn memory_of(database: &Arc<Database>, tx: Option<TxId>, table: &str) -> Result<String, String> {
    let parent = dp::parent_of(database, table, tx).await?;
    Ok(parent.as_deref().unwrap_or(table).to_ascii_lowercase())
}

/// Every key the file `id` may be remembered under for `table`, the one to
/// write first.
async fn file_keys(database: &Arc<Database>, tx: TxId, table: &str, id: &[u8; 16]) -> Result<Vec<String>, String> {
    let memory = memory_of(database, Some(tx), table).await?;
    let known = OLD_NAMES.lock().unwrap_or_else(|e| e.into_inner()).get(&database.id).cloned();
    let old = match known {
        Some(old) => old,
        None => {
            let mut old = Vec::new();
            for name in dp::rows(database, &format!("SELECT DISTINCT tbl FROM {FILES_TABLE}"), None).await?.into_iter().flatten() {
                let of = memory_of(database, None, &name).await?;
                if of != name {
                    old.push((of, name));
                }
            }
            let old = StdArc::new(old);
            OLD_NAMES.lock().unwrap_or_else(|e| e.into_inner()).insert(database.id, old.clone());
            old
        }
    };
    let mut names = vec![memory.clone()];
    names.extend(old.iter().filter(|(of, _)| *of == memory).map(|(_, name)| name.clone()));
    Ok(names.iter().map(|n| file_key(n, id)).collect())
}

/// How the file `header` describes is taken into `table`; `None` when
/// `once` and it was taken before.
async fn plan_for(
    database: &Arc<Database>,
    state: &mut SessionState,
    tx: TxId,
    table: &str,
    header: &crdb::Header,
    once: bool,
    set: &[(String, String)],
) -> io::Result<Result<Option<Plan>, Failure>> {
    use crate::auth::quote;
    let parent = tri!(load(database, state, table).await).is_some();
    let Some(view) = database.schema_view(table) else { return Ok(Err(no_table(table))) };
    let schema = view.schema().clone();
    drop(view);
    let fields = visible_fields(&schema);
    for (column, _) in set {
        if field(&fields, column).is_none() {
            return Ok(Err(refuse("42703", format!("column \"{column}\" of relation \"{table}\" does not exist"))));
        }
    }
    let mut taken = Vec::with_capacity(header.columns.len());
    for c in &header.columns {
        let Some(f) = field(&fields, &c.name) else {
            return Ok(Err(refuse(
                "42703",
                format!("the file's column \"{}\" is not a column of \"{table}\": nothing of the file was taken", c.name),
            )));
        };
        taken.push(f);
    }
    let has_default = |name: &str| {
        schema.defaults.iter().any(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(name))
            || schema.generated.iter().any(|g| g.column.eq_ignore_ascii_case(name))
    };
    let in_file = |name: &str| header.columns.iter().any(|c| c.name.eq_ignore_ascii_case(name));
    let is_set = |name: &str| set.iter().any(|(c, _)| c.eq_ignore_ascii_case(name));
    let not_null = |name: &str| !crate::core::rql::nullable::is_nullable(name, &schema.fields);
    for f in &fields {
        if not_null(&f.name) && !in_file(&f.name) && !is_set(&f.name) && !has_default(&f.name) {
            return Ok(Err(refuse(
                "23502",
                format!("column \"{}\" of \"{table}\" is NOT NULL and the file has no such column: nothing of the file was taken", f.name),
            )));
        }
    }
    let mut remembered = None;
    if once {
        tri!(make_files_table(database).await);
        let keys = tri!(file_keys(database, tx, table, &header.file_id).await.map_err(engine));
        for key in &keys {
            let sql = format!("SELECT id FROM {FILES_TABLE} WHERE id IN ({}, {})", quote(key), quote(&format!("{PLAIN}{key}")));
            if !tri!(dp::rows(database, &sql, Some(tx)).await.map_err(engine)).is_empty() {
                return Ok(Ok(None));
            }
        }
        let id = &keys[0];
        if is_restored_list(database) {
            // (A dump writes each file under the key of now.)
            let sql = format!("SELECT id FROM {RESTORED_TABLE} WHERE id IN ({}, {})", quote(id), quote(&format!("{PLAIN}{id}")));
            if !tri!(dp::rows(database, &sql, Some(tx)).await.map_err(engine)).is_empty() {
                if tri!(restored_counts(database, tx, table).await.map_err(engine)) {
                    return Ok(Ok(None));
                }
                crate::core::notice::push(
                    "WARNING",
                    "01000",
                    format!(
                        "\"{RESTORED_TABLE}\" says that file {} was imported into \"{table}\" before, and is not believed: its owner is \
                         neither a superuser nor the owner of \"{table}\"; the file is imported",
                        hex(&header.file_id)
                    ),
                );
            }
        }
        let memory = id.split_once('/').map_or(table, |(_, name)| name);
        // Another session may be taking it: this waits for its end, and has
        // nothing to take when it committed.
        let sql = list_file(id, memory, &header.file_id, 0, "", true);
        let insert = dp::run(database, &sql, Some(tx));
        let ran = if sent_by_statements(database) { crate::replication::Replication::local_only(insert).await } else { insert.await };
        if written(&tri!(ran.map_err(engine))) == 0 {
            return Ok(Ok(None));
        }
        if sent_by_statements(database) {
            // A peer that took the file itself has to meet its own row here,
            // and not pass over this one alone.
            database.replication.note_statement(tx, &list_file(id, memory, &header.file_id, 0, "", false), Some(FILES_TABLE));
        }
        remembered = Some(id.clone());
    }
    // As they are, when the table stores them as the file does and nothing
    // is to be computed for a row.
    let same = |f: &SchemaField, c: &crdb::FileColumn| {
        store::class_for(f) == c.class && crate::core::introspect::declared_type(f, &schema).eq_ignore_ascii_case(&c.sql_type)
    };
    // (To peers as the statements noted for the groups as they pass. A
    // shard's Raft group is given what the row files are.)
    let sent_on = sent_on(database);
    let by_notes = sent_by_statements(database);
    let direct = (!sent_on || by_notes)
        && !parent
        && schema.special.is_column_only()
        && set.is_empty()
        && taken.iter().zip(&header.columns).all(|(f, c)| same(f, c))
        && !fields.iter().any(|f| !in_file(&f.name) && has_default(&f.name))
        && !schema.generated.iter().any(|g| in_file(&g.column))
        && tri!(takes_groups(database, Some(tx), table, &schema).await.map_err(engine));
    if direct {
        let into = tri!(plain(database, tx, table, TableMode::RowExclusive).await);
        let required = taken.iter().filter(|f| not_null(&f.name)).map(|f| (f.write_order, f.name.clone())).collect();
        let noted = by_notes.then(|| taken.iter().map(|f| (*f).clone()).collect());
        return Ok(Ok(Some(Plan { into, orders: taken.iter().map(|f| f.write_order).collect(), required, staged: None, fires: false, bound: None, by_values: None, remembered, noted })));
    }
    let bound = if parent { None } else { tri!(bound_on(database, state, tx, table, header, set, &has_default).await) };
    let staging = staging_name();
    if let Some(c) = header.columns.iter().find(|c| !is_type(&c.sql_type)) {
        return Ok(Err(bad_file(format!("its column \"{}\" has no type this server reads: {:?}", c.name, c.sql_type))));
    }
    let columns: Vec<String> = header.columns.iter().map(|c| format!("{} {}", quote_ident(&c.name), c.sql_type)).collect();
    if columns.is_empty() {
        return Ok(Err(bad_file("it has no columns".to_string())));
    }
    let create = format!("CREATE TABLE {} ({}) USING column_only", quote_ident(&staging), columns.join(", "));
    state.own_tables.push(staging.clone());
    tri!(run_own(database, state, &staging, &create, true).await?);
    let into = tri!(plain(database, tx, &staging, TableMode::RowExclusive).await);
    let mut orders = Vec::with_capacity(header.columns.len());
    for c in &header.columns {
        match field(&into.schema.fields, &c.name) {
            Some(f) if store::class_for(f) == c.class => orders.push(f.write_order),
            _ => {
                return Ok(Err(refuse(
                    "0A000",
                    format!("the file's column \"{}\" ({}) is stored in a way this server does not store that type", c.name, c.sql_type),
                )));
            }
        }
    }
    let mut targets = Vec::new();
    let mut values = Vec::new();
    for (c, f) in header.columns.iter().zip(&taken) {
        if !is_set(&c.name) {
            targets.push(quote_ident(&c.name));
            // A document goes into a column that keeps it otherwise as the
            // text it is, as one from a file that has it as text does.
            let as_text = is_json(&c.sql_type) && !crate::core::introspect::declared_type(f, &schema).eq_ignore_ascii_case(&c.sql_type);
            values.push(format!("{}{}", quote_ident(&c.name), if as_text { "::text" } else { "" }));
        }
    }
    for (column, value) in set {
        targets.push(quote_ident(column));
        values.push(value.clone());
    }
    let carry = format!(
        "INSERT INTO {} ({}) SELECT {} FROM {}",
        quote_ident(table),
        targets.join(", "),
        values.join(", "),
        quote_ident(&staging)
    );
    let fires = has_triggers(database, table).await;
    let by_values = sent_on.then(|| header.columns.iter().filter(|c| !is_set(&c.name)).map(|c| c.name.clone()).collect());
    Ok(Ok(Some(Plan { into, orders, required: Vec::new(), staged: Some((staging, carry)), fires, bound, by_values, remembered, noted: None })))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The groups go into the store without a statement that would ask.
    #[tokio::test]
    async fn an_import_into_a_full_database_is_refused() {
        use crate::core::tenant_limits;
        let name = "crdb_import_full";
        let registration = crate::core::cancel::register_session(*b"crdb");
        registration.session.activity.lock().unwrap().database = name.to_string();
        let session = registration.session.clone();
        tenant_limits::note(name, 2, Some(1));
        crate::pgwire::with_session_cancel(session.clone(), async {
            let (code, message) = room_to_write().unwrap_err();
            assert_eq!(code, "53100");
            assert!(message.starts_with("database \"crdb_import_full\" holds"), "{message}");
        })
        .await;
        tenant_limits::note(name, 0, None);
        crate::pgwire::with_session_cancel(session, async { assert!(room_to_write().is_ok()) }).await;
    }

    /// The header's types go into a statement of the engine's own.
    #[test]
    fn a_files_type_is_a_type_and_nothing_more() {
        for good in ["bigint", "numeric(15,2)", "double precision", "character varying(40)", "timestamp(3) without time zone", "\"Mood\"", "public.mood", "text[]"] {
            assert!(is_type(good), "{good}");
        }
        for bad in [
            "",
            "int) USING column_only AS SELECT s FROM secret",
            "int, x int",
            "int DEFAULT (SELECT 1)",
            "int CHECK (f(1) > 0)",
            "int DEFAULT 'a'",
            "int --",
            "int; DROP TABLE t",
            "numeric(15,2",
            "(1)",
        ] {
            assert!(!is_type(bad), "{bad}");
        }
    }

    #[test]
    fn a_peers_import_is_known_by_its_first_and_last_statement() {
        let id = "00ff/it's";
        assert_eq!(begun(&list_file(id, "it's", &[1; 16], 0, "", false)).as_deref(), Some(id));
        assert_eq!(begun(&list_file(id, "it's", &[1; 16], 0, "", true)), None);
        // As 1.2.9 writes it.
        let old = "INSERT INTO __rdb_crdb_files (id, tbl, file_id, row_count, sha256, taken_at) VALUES ('ab/t', 't', 'ab', 0, '', now())";
        assert_eq!(begun(old).as_deref(), Some("ab/t"));
        assert_eq!(begun("INSERT INTO t VALUES ('ab/t')"), None);
        assert_eq!(told("UPDATE __rdb_crdb_files SET row_count = 5, sha256 = 'c0de' WHERE id = '00ff/it''s'"), Some((id.to_string(), "c0de".to_string())));
        assert_eq!(told("UPDATE __rdb_crdb_files SET tbl = 'a', id = file_id || '/a' WHERE tbl IN ('b')"), None);
    }

    #[test]
    fn statements_are_read() {
        assert!(parse("SELECT 1").is_none());
        assert!(parse("EXPORT something").is_none());
        assert_eq!(
            parse("export crdb from Events into p drain meta '00ff' file id '00112233-4455-6677-8899-aabbccddeeff';").unwrap().unwrap(),
            Statement::Export {
                table: "events".into(),
                pieces: "p".into(),
                drain: true,
                meta: vec![0, 255],
                file_id: Some([0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff]),
            }
        );
        assert_eq!(
            parse("IMPORT CRDB INTO public.\"Ev\" FROM p ONCE SET (tenant_id = 7, site = 'a,b)', at = now(), n = -1.5::numeric, u = NULL) PUBLISH TO imports")
                .unwrap()
                .unwrap(),
            Statement::Import {
                table: "Ev".into(),
                pieces: "p".into(),
                publish: Some("imports".into()),
                once: true,
                set: vec![
                    ("tenant_id".into(), "7".into()),
                    ("site".into(), "'a,b)'".into()),
                    ("at".into(), "now()".into()),
                    ("n".into(), "-1.5::numeric".into()),
                    ("u".into(), "NULL".into()),
                ],
            }
        );
        for bad in [
            "EXPORT CRDB events INTO p",
            "EXPORT CRDB FROM events INTO events",
            "EXPORT CRDB FROM events INTO p META 'xyz'",
            "EXPORT CRDB FROM events INTO p FILE ID '00'",
            "EXPORT CRDB FROM events INTO p ONCE",
            "IMPORT CRDB INTO events FROM p DRAIN",
            "IMPORT CRDB INTO events FROM p SET (a = (SELECT 1))",
            "IMPORT CRDB INTO events FROM p SET (a = b)",
            "IMPORT CRDB INTO events FROM p SET (a = 1, a = 2)",
            "IMPORT CRDB INTO events FROM p SET (a = 1",
        ] {
            assert!(parse(bad).unwrap().is_err(), "{bad}");
        }
    }
}

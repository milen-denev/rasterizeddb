//! `pg_logical_slot_get_changes` and `pg_logical_slot_peek_changes`: their
//! arguments, the walk over a slot's transactions, and what a statement that
//! calls one of them in a `FROM` keeps of it.
//!
//! The call alone is sent as it is read (`pgwire::logical_replication`). In
//! any other statement it is a computed `FROM` item (`rql::table_functions`):
//! its rows are read once and kept with the statement, which may evaluate the
//! item again, and what was read is confirmed once the statement has
//! succeeded (`pgwire::execute_recorded`), or its batch or a `COMMIT` in its
//! body has committed.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::core::cancel::{self, StatementCancel};
use crate::core::cdc::{self, Slot, Transaction};
use crate::core::database::Database;
use crate::core::rql::expr::Value;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, split_top_level, string_literal_end};

/// An SQLSTATE and what it says.
pub(crate) type Refusal = (&'static str, String);

/// The most rows one call gives a statement, and the most bytes: they are
/// held until they are in the item's table.
const MOST_ROWS: usize = 1_000_000;
const MOST_BYTES: u64 = 512 << 20;

/// Whether `sql` holds the name of one of the two.
pub(crate) fn named_in(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, b"pg_logical_slot_")
}

/// The function's name.
fn function(consume: bool) -> &'static str {
    if consume { "pg_logical_slot_get_changes" } else { "pg_logical_slot_peek_changes" }
}

// --------------------------------------------------------------- arguments

/// A constant argument: `None` is NULL.
type Given = Option<String>;

/// The value of an argument written as a plain constant, with or without a
/// cast to a type these functions take.
pub(crate) fn plain(text: &str) -> Option<Given> {
    const TYPES: [&str; 13] = [
        "text", "varchar", "name", "pg_lsn", "int", "integer", "int2", "int4", "int8", "smallint", "bigint", "bool", "boolean",
    ];
    let text = text.trim();
    // `CAST('0/1' AS pg_lsn)`, as a bound value may be written.
    if crate::core::sql_scan::starts_with_keyword(text, "CAST")
        && let Some(inside) = text[4..].trim_start().strip_prefix('(').and_then(|t| t.strip_suffix(')'))
        && let Some(at) = crate::core::rql::join::find_keyword(inside, "AS", 0)
    {
        return plain(&format!("{}::{}", inside[..at].trim(), inside[at + 2..].trim()));
    }
    let (value, mut rest) = if text.starts_with('\'') {
        let end = string_literal_end(text.as_bytes(), 0, false);
        let inner = text.get(..end)?.strip_prefix('\'')?.strip_suffix('\'')?;
        (Some(inner.replace("''", "'")), &text[end..])
    } else {
        let end = text.find("::").unwrap_or(text.len());
        let word = text[..end].trim();
        let digits = word.strip_prefix('-').unwrap_or(word);
        let value = if word.eq_ignore_ascii_case("NULL") {
            None
        } else if word.eq_ignore_ascii_case("TRUE") || word.eq_ignore_ascii_case("FALSE") {
            Some(word.to_ascii_lowercase())
        } else if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
            Some(word.to_string())
        } else {
            return None;
        };
        (value, &text[end..])
    };
    loop {
        rest = rest.trim_start();
        if rest.is_empty() {
            return Some(value);
        }
        let cast = rest.strip_prefix("::")?.trim_start();
        let end = cast.bytes().take_while(|b| is_identifier_byte(*b)).count();
        if !TYPES.iter().any(|t| cast[..end].eq_ignore_ascii_case(t)) {
            return None;
        }
        rest = &cast[end..];
    }
}

/// An argument's value, computed where it is no plain constant.
fn given(text: &str, what: &str) -> Result<Given, Refusal> {
    if let Some(value) = plain(text) {
        return Ok(value);
    }
    match crate::core::rql::table_functions::constant(text, what) {
        Ok(Value::Null) => Ok(None),
        Ok(value) => Ok(Some(crate::core::rql::pg_functions::text_of(&value))),
        // As it is said: a `LATERAL` item is known by it.
        Err(e) => Err(("0A000", e)),
    }
}

/// `args` in the places of `names`, by position or by `name => value`, and
/// the ones past them.
pub(crate) fn placed<'a, const N: usize>(args: &'a [String], names: [&str; N]) -> Result<([Option<&'a str>; N], Vec<&'a str>), Refusal> {
    let mut places = [None; N];
    let mut more = Vec::new();
    for (i, arg) in args.iter().enumerate() {
        let arg = arg.trim();
        let end = arg.bytes().take_while(|b| is_identifier_byte(*b)).count();
        let named = arg[end..].trim_start().strip_prefix("=>").filter(|_| end > 0);
        let (at, value) = match named {
            Some(value) => match names.iter().position(|n| arg[..end].eq_ignore_ascii_case(n)) {
                Some(at) => (at, value.trim()),
                None => return Err(("42883", format!("the function has no argument named \"{}\"", &arg[..end]))),
            },
            None => (i, arg),
        };
        match places.get_mut(at) {
            Some(place @ None) => *place = Some(value),
            Some(_) => return Err(("42883", format!("argument \"{}\" is given more than once", names[at]))),
            None => more.push(value),
        }
    }
    Ok((places, more))
}

/// PostgreSQL's `parse_bool`: a word or the beginning of one.
pub(crate) fn boolean(text: &str) -> Option<bool> {
    let word = text.trim().to_ascii_lowercase();
    match word.as_str() {
        "" | "o" => None,
        "1" | "on" => Some(true),
        "0" | "of" | "off" => Some(false),
        w if "true".starts_with(w) || "yes".starts_with(w) => Some(true),
        w if "false".starts_with(w) || "no".starts_with(w) => Some(false),
        _ => None,
    }
}

/// The elements of what follows `VARIADIC`.
fn array_of(text: &str, what: &str) -> Result<Vec<Given>, Refusal> {
    let text = text.trim();
    if text.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ARRAY"))
        && let Some(open) = text[5..].trim_start().strip_prefix('[')
        && let Some((inside, cast)) = open.rsplit_once(']')
        // (`::text[]` behind it has a bracket of its own.)
        && let (inside, true) = match cast.is_empty().then(|| inside.rsplit_once(']')).flatten() {
            Some((elements, cast)) if cast.trim().to_ascii_lowercase().replace(' ', "") == "::text[" => (elements, true),
            _ => (inside, cast.trim().is_empty()),
        }
    {
        if inside.trim().is_empty() {
            return Ok(Vec::new());
        }
        return split_top_level(inside, b',').into_iter().map(|e| given(e, what)).collect();
    }
    let literal = text.strip_suffix("[]").map_or(text, str::trim_end);
    match plain(literal) {
        Some(Some(array)) => crate::core::rql::pg_functions::array_elements_of(&array).map_err(|e| ("22P02", e)),
        Some(None) => Err(("22023", "options array must not be null".to_string())),
        None => Err(("0A000", format!("{what}: its options are constants, 'name', 'value', …"))),
    }
}

/// What a call asks for.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Call {
    pub(crate) slot: String,
    /// The last position to read, itself included.
    upto_lsn: Option<u64>,
    /// No transaction is begun once this many rows were given.
    upto_nchanges: Option<i64>,
    /// `include-xids`: whether BEGIN and COMMIT tell the transaction.
    xids: bool,
    /// `include-timestamp`: whether COMMIT tells when.
    timestamp: bool,
    /// `skip-empty-xacts`: a transaction without a change is left out.
    pub(crate) skip_empty: bool,
}

impl Call {
    /// `f(slot_name, upto_lsn, upto_nchanges, VARIADIC options)`.
    pub(crate) fn parse(args: &[String], consume: bool) -> Result<Call, Refusal> {
        let what = function(consume);
        let ([slot, upto_lsn, upto_nchanges], options) = placed(args, ["slot_name", "upto_lsn", "upto_nchanges"])?;
        let Some(slot) = slot else {
            return Err(("42883", format!("{what}(slot_name, upto_lsn, upto_nchanges [, option, value …])")));
        };
        let Some(slot) = given(slot, what)? else {
            return Err(("22023", "slot name must not be null".to_string()));
        };
        let value = |arg: Option<&str>| arg.map_or(Ok(None), |arg| given(arg, what));
        // Zero is no limit, for the one and for the other.
        let upto_lsn = match value(upto_lsn)? {
            None => None,
            Some(text) => match cdc::parse_lsn(&text) {
                Some(lsn) => Some(lsn).filter(|lsn| *lsn != 0),
                None => return Err(("22P02", format!("invalid input syntax for type pg_lsn: \"{text}\""))),
            },
        };
        let upto_nchanges = match value(upto_nchanges)? {
            None => None,
            Some(text) => match text.trim().parse::<i64>() {
                Ok(n) => Some(n).filter(|n| *n != 0),
                Err(_) => return Err(("22P02", format!("invalid input syntax for type integer: \"{text}\""))),
            },
        };
        let variadic = |arg: &str| arg.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("VARIADIC")) && !arg[8..].starts_with(|c: char| c.is_alphanumeric() || c == '_');
        let options = match options.as_slice() {
            [one] if variadic(*one) => array_of(&one[8..], what)?,
            all => all.iter().map(|o| given(o, what)).collect::<Result<Vec<_>, _>>()?,
        };
        let mut call = Call { slot, upto_lsn, upto_nchanges, xids: true, timestamp: false, skip_empty: false };
        call.take_options(options)?;
        Ok(call)
    }

    /// The options of `test_decoding`. One that is not honoured is refused,
    /// unless it asks for what is done anyway.
    fn take_options(&mut self, options: Vec<Given>) -> Result<(), Refusal> {
        if options.len() % 2 != 0 {
            return Err(("22023", "array must have even number of elements".to_string()));
        }
        for pair in options.chunks(2) {
            let (Some(name), Some(value)) = (&pair[0], &pair[1]) else {
                return Err(("22023", "array must not contain nulls".to_string()));
            };
            let known = ["include-xids", "include-timestamp", "skip-empty-xacts", "include-rewrites", "only-local", "force-binary", "stream-changes"];
            if !known.contains(&name.as_str()) {
                return Err(("22023", format!("option \"{name}\" = \"{value}\" is unknown")));
            }
            let Some(on) = boolean(value) else {
                return Err(("22023", format!("could not parse value \"{value}\" for parameter \"{name}\"")));
            };
            match name.as_str() {
                "include-xids" => self.xids = on,
                "include-timestamp" => self.timestamp = on,
                "skip-empty-xacts" => self.skip_empty = on,
                _ if on => return Err(("0A000", format!("option \"{name}\" is not supported"))),
                _ => {}
            }
        }
        Ok(())
    }

    /// The line a transaction opens with.
    pub(crate) fn begin_line(&self, t: &Transaction) -> String {
        if self.xids { format!("BEGIN {}", t.xid) } else { "BEGIN".to_string() }
    }

    /// The line a transaction ends with.
    pub(crate) fn commit_line(&self, t: &Transaction) -> String {
        let mut line = if self.xids { format!("COMMIT {}", t.xid) } else { "COMMIT".to_string() };
        if self.timestamp {
            let at = crate::core::value_codec::format_timestamp_us(t.commit_micros);
            line.push_str(&format!(" (at {}+00)", at.trim_end_matches("+00")));
        }
        line
    }
}

// --------------------------------------------------------------- the walk

/// The refusal of a call on a slot there is none of.
pub(crate) fn missing(name: &str) -> Refusal {
    ("42704", format!("replication slot \"{name}\" does not exist"))
}

/// The refusal of a call on a slot someone else reads.
pub(crate) fn in_use(name: &str) -> Refusal {
    ("55006", format!("replication slot \"{name}\" is active"))
}

/// The refusal of a call whose changes could not be read back.
pub(crate) fn unreadable(name: &str, e: &std::io::Error) -> Refusal {
    ("58030", format!("replication slot \"{name}\": its change stream spool could not be read: {e}"))
}

/// A slot kept from every other reader for as long as this lives.
pub(crate) struct Using(Arc<Slot>);

impl Using {
    /// `None` when it has a reader.
    pub(crate) fn take(slot: &Arc<Slot>) -> Option<Using> {
        (!slot.streaming.swap(true, Ordering::AcqRel)).then(|| Using(slot.clone()))
    }
}

impl Drop for Using {
    fn drop(&mut self) {
        self.0.streaming.store(false, Ordering::Release);
    }
}

/// A slot's transactions as a call asks for them, a few in memory at a time.
pub(crate) struct Walk {
    slot: Arc<Slot>,
    /// What is committed when the call begins: a busy database does not keep
    /// it reading.
    horizon: u64,
    from: u64,
    upto_lsn: Option<u64>,
    upto_nchanges: Option<i64>,
    batch: std::collections::VecDeque<Arc<Transaction>>,
    /// The rows given, which the caller counts.
    pub(crate) given: usize,
    /// The position after the last transaction given.
    pub(crate) next: Option<u64>,
}

impl Walk {
    /// From the slot's confirmed position, or from `from` where that is later.
    pub(crate) fn new(slot: Arc<Slot>, call: &Call, from: u64) -> Walk {
        Walk {
            horizon: slot.horizon(),
            slot,
            from,
            upto_lsn: call.upto_lsn,
            upto_nchanges: call.upto_nchanges,
            batch: Default::default(),
            given: 0,
            next: None,
        }
    }

    /// The next transaction; `None` after the last one asked for.
    pub(crate) fn transaction(&mut self) -> Result<Option<Arc<Transaction>>, Refusal> {
        if self.next.is_some() && self.upto_nchanges.is_some_and(|n| self.given as i64 >= n) {
            return Ok(None);
        }
        if self.batch.is_empty() {
            self.batch = self.slot.pending(self.from, 64).map_err(|e| ("55000", e))?.into();
        }
        let past = |t: &Arc<Transaction>| t.lsn > self.horizon || self.upto_lsn.is_some_and(|upto| t.lsn > upto);
        if self.batch.front().is_none_or(past) {
            return Ok(None);
        }
        let t = self.batch.pop_front();
        if let Some(t) = &t {
            self.from = t.lsn + 1;
            self.next = Some(self.from);
        }
        Ok(t)
    }
}

// ----------------------------------------------------- with the statement

/// The rows of a call, as SQL literals.
pub(crate) type Rows = Arc<Vec<Vec<String>>>;

/// The session's role may use replication slots: kept with the statement,
/// where no text can say so.
struct MayRead;

/// Lets the running statement read slots: its session's role may.
pub(crate) fn let_statement_read() {
    if let Some(statement) = cancel::current().map(|s| s.outermost())
        && !statement.holds(|_: &MayRead| true)
    {
        statement.hold(Arc::new(MayRead));
    }
}

tokio::task_local! {
    static DESCRIBED: ();
}

/// Runs `describe` with no slot read under it: a description gives the
/// columns alone.
pub(crate) async fn describing<F: Future>(describe: F) -> F::Output {
    DESCRIBED.scope((), describe).await
}

/// One call a statement made.
struct Read {
    consume: bool,
    args: String,
    slot: Arc<Slot>,
    /// Kept for the item to be evaluated again; let go of once the statement
    /// of a routine's body that made the call is over.
    rows: Option<Rows>,
    charged: u64,
    /// The position after what was read.
    next: Option<u64>,
    /// Of a call that consumes: the slot is this statement's until the
    /// position is confirmed, or the read is taken back.
    using: Option<Arc<Using>>,
}

/// The calls a client's statement has made, its own and those of the
/// statements it runs, in their order.
#[derive(Default)]
pub(crate) struct Reads {
    made: parking_lot::Mutex<Vec<Read>>,
    /// How many of them were made before the body that runs now began: they
    /// are of the statements around it, whose rows are not its own.
    around: AtomicUsize,
}

impl Reads {
    /// Those of the statement `signal` is of, if it made any.
    pub(crate) fn of(signal: &StatementCancel) -> Option<Arc<Reads>> {
        signal.held::<Reads>()
    }

    fn len(&self) -> usize {
        self.made.lock().len()
    }

    /// The rows an equal call of this statement was given.
    fn again(&self, consume: bool, args: &str) -> Option<Rows> {
        let around = self.around.load(Ordering::Acquire);
        self.made.lock().iter().skip(around).find(|r| r.consume == consume && r.rows.is_some() && r.args == args).and_then(|r| r.rows.clone())
    }

    /// Where the next read of `slot` begins, and the hold this statement has
    /// on it.
    fn so_far(&self, slot: &Arc<Slot>) -> (u64, Option<Arc<Using>>) {
        let reads = self.made.lock();
        let mine = || reads.iter().filter(|r| r.consume && Arc::ptr_eq(&r.slot, slot));
        (mine().filter_map(|r| r.next).max().unwrap_or(0), mine().find_map(|r| r.using.clone()))
    }

    /// The statements that made the calls from the `from`th on are over: an
    /// equal call after them reads on, and their rows are not needed.
    pub(crate) fn settle(&self, statement: &StatementCancel, from: usize) {
        let mut reads = self.made.lock();
        if reads.len() <= from {
            return;
        }
        let over: Vec<Read> = reads.drain(from..).collect();
        for mut read in over {
            read.rows = None;
            statement.give_back(std::mem::take(&mut read.charged));
            if !read.consume {
                continue;
            }
            // One for a slot, or a long loop would gather them.
            let same = reads[from..].iter().position(|r| Arc::ptr_eq(&r.slot, &read.slot));
            match same {
                Some(at) => {
                    let kept = &mut reads[from + at];
                    kept.next = kept.next.max(read.next);
                }
                None => reads.push(read),
            }
        }
    }

    /// Takes back the calls from the `from`th on: nothing of them is
    /// confirmed.
    fn back_to(&self, statement: &StatementCancel, from: usize) {
        let mut reads = self.made.lock();
        if reads.len() > from {
            for read in reads.drain(from..) {
                statement.give_back(read.charged);
            }
        }
    }

    /// Nothing of them is confirmed.
    pub(crate) fn let_go(&self) {
        let reads = std::mem::take(&mut *self.made.lock());
        drop(reads);
    }

    /// [`Reads::confirm`] for a statement that goes on. The calls keep their
    /// places in the list, which a [`Body`] and a [`mark`] count by; to
    /// confirm one again changes nothing.
    fn confirm_so_far(&self, statement: &StatementCancel) {
        let mut taken = Vec::new();
        for read in self.made.lock().iter_mut() {
            read.rows = None;
            statement.give_back(std::mem::take(&mut read.charged));
            if let Some(next) = read.next.filter(|_| read.consume) {
                taken.push((read.slot.clone(), next));
            }
        }
        for (slot, next) in taken {
            slot.confirm(next);
        }
    }

    /// What was read to consume it is taken from its slots.
    pub(crate) fn confirm(&self) {
        let reads = std::mem::take(&mut *self.made.lock());
        for read in reads {
            if let Some(next) = read.next.filter(|_| read.consume) {
                read.slot.confirm(next);
            }
        }
    }
}

/// How many calls the running statement has made: for [`back_to`].
pub(crate) fn mark() -> usize {
    cancel::current().and_then(|s| Reads::of(&s.outermost())).map_or(0, |reads| reads.len())
}

/// What ran since `mark` was undone and may run again: its reads are taken
/// back, as if never made.
pub(crate) fn back_to(mark: usize) {
    if let Some(statement) = cancel::current().map(|s| s.outermost())
        && let Some(reads) = Reads::of(&statement)
    {
        reads.back_to(&statement, mark);
    }
}

/// A `COMMIT` in a body has made durable what its statements wrote: what they
/// read to consume it is confirmed with it. Left to the end, an error after it
/// would give the committed changes again.
pub(crate) fn committed_in_body() {
    if let Some(statement) = cancel::current().map(|s| s.outermost())
        && let Some(reads) = Reads::of(&statement)
    {
        reads.confirm_so_far(&statement);
    }
}

/// The statements of a routine's body, each of which reads a slot for itself:
/// a loop that takes changes until there are none gets the next ones at
/// each turn. Nor are they given the rows of the statement around the body,
/// a `FOR` loop's query or the one that fired a trigger.
pub(crate) struct Body {
    statement: Option<Arc<StatementCancel>>,
    from: usize,
    /// [`Reads::around`] as it was, for when the body is over.
    before: usize,
}

impl Body {
    pub(crate) fn begin() -> Body {
        let statement = cancel::current().map(|s| s.outermost());
        let (from, before) = statement.as_ref().and_then(|s| Reads::of(s)).map_or((0, 0), |reads| {
            let from = reads.len();
            (from, reads.around.swap(from, Ordering::AcqRel))
        });
        Body { statement, from, before }
    }

    /// The body's statements up to here are over.
    pub(crate) fn settle(&self) {
        if let Some(statement) = &self.statement
            && let Some(reads) = Reads::of(statement)
        {
            reads.settle(statement, self.from);
        }
    }
}

impl Drop for Body {
    fn drop(&mut self) {
        self.settle();
        if let Some(reads) = self.statement.as_ref().and_then(|s| Reads::of(s)) {
            reads.around.store(self.before, Ordering::Release);
        }
    }
}

/// The rows of the call with `args` in the running statement's `FROM`: lsn,
/// xid and data, read the first time they are asked for.
pub(crate) async fn rows(args: &[String], consume: bool, database: &rclite::Arc<Database>) -> Result<Rows, String> {
    if DESCRIBED.try_with(|_| ()).is_ok() {
        return Ok(Rows::default());
    }
    let told = |(code, message): Refusal| match crate::core::rql::lateral::is_outer_reference_refusal(&message) {
        true => message,
        false => format!("{code}: {message}"),
    };
    let what = function(consume);
    let Some(statement) = cancel::current().map(|s| s.outermost()).filter(|s| s.holds(|_: &MayRead| true)) else {
        return Err(format!(
            "0A000: {what} reads as the role of the session that runs the statement; it cannot be called from a stored definition"
        ));
    };
    let call = Call::parse(args, consume).map_err(told)?;
    let reads = Reads::of(&statement).unwrap_or_else(|| {
        let reads = Arc::new(Reads::default());
        statement.hold(reads.clone());
        reads
    });
    let args = args.join(", ");
    if let Some(rows) = reads.again(consume, &args) {
        return Ok(rows);
    }
    let slot = cdc::slot(database.id, &call.slot).ok_or_else(|| told(missing(&call.slot)))?;
    let (from, mine) = reads.so_far(&slot);
    let using = match mine {
        Some(using) => using,
        None => Arc::new(Using::take(&slot).ok_or_else(|| told(in_use(&call.slot)))?),
    };
    let mut walk = Walk::new(slot.clone(), &call, from);
    let mut charged = 0u64;
    let rows = match gather(database, &mut walk, &call, what, &statement, &mut charged).await {
        Ok(rows) => Arc::new(rows),
        Err(refusal) => {
            statement.give_back(charged);
            return Err(told(refusal));
        }
    };
    reads.made.lock().push(Read {
        consume,
        args,
        slot,
        rows: Some(rows.clone()),
        charged,
        next: walk.next,
        using: consume.then_some(using),
    });
    Ok(rows)
}

/// Every row of `walk`, charged to `statement`.
async fn gather(
    database: &rclite::Arc<Database>,
    walk: &mut Walk,
    call: &Call,
    what: &str,
    statement: &StatementCancel,
    charged: &mut u64,
) -> Result<Vec<Vec<String>>, Refusal> {
    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut names = cdc::Names::default();
    while let Some(t) = walk.transaction()? {
        let lsn = crate::auth::quote(&cdc::lsn_text(t.lsn));
        let xid = crate::auth::quote(&t.xid.to_string());
        let mut add = |lines: Vec<String>| -> Result<(), Refusal> {
            let mut bytes = 0u64;
            walk.given += lines.len();
            for line in lines {
                let row = vec![lsn.clone(), xid.clone(), crate::auth::quote(&line)];
                bytes += row.iter().map(|c| (c.len() + std::mem::size_of::<String>()) as u64).sum::<u64>();
                rows.push(row);
            }
            *charged += bytes;
            statement.charge(bytes);
            let over = if rows.len() > MOST_ROWS {
                format!("{MOST_ROWS} rows")
            } else if *charged > MOST_BYTES {
                format!("{} MB", MOST_BYTES >> 20)
            } else {
                // Also ends here when it is cancelled, or past its budget.
                return cancel::go_on().map_err(|e| (stop_code(), e));
            };
            Err(("54000", format!("{what} of \"{}\" returns more than {over}; read it in parts with upto_nchanges", call.slot)))
        };
        let mut begun = false;
        if !call.skip_empty {
            add(vec![call.begin_line(&t)])?;
            begun = true;
        }
        let mut changes = t.read();
        while let Some(block) = changes.next_block().map_err(|e| unreadable(&call.slot, &e))? {
            for some in block.chunks(256) {
                if !begun {
                    add(vec![call.begin_line(&t)])?;
                    begun = true;
                }
                if some.iter().any(|change| names.lacks(t.lsn, change)) {
                    names = cdc::Names::read(database, t.lsn).await.map_err(|e| ("XX000", e))?;
                }
                add(some.iter().map(|change| cdc::text_change(change, &names)).collect())?;
            }
            drop(block);
            tokio::task::yield_now().await;
        }
        if begun {
            add(vec![call.commit_line(&t)])?;
        }
    }
    Ok(rows)
}

/// The SQLSTATE of the reason the running statement is to stop for.
fn stop_code() -> &'static str {
    match cancel::tripped() {
        Some(cancel::CancelReason::MemoryBudget | cancel::CancelReason::OutOfMemory) => "53200",
        _ => "57014",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(args: &str) -> Result<Call, Refusal> {
        let args: Vec<String> = split_top_level(args, b',').iter().map(|a| a.trim().to_string()).collect();
        Call::parse(&args, true)
    }

    #[test]
    fn arguments_are_read_as_postgresql_reads_them() {
        let c = call("'it''s', NULL, NULL").unwrap();
        assert_eq!((c.slot.as_str(), c.upto_lsn, c.upto_nchanges, c.xids, c.skip_empty), ("it's", None, None, true, false));
        let c = call("'s'::name, '1/2A'::pg_lsn, 10::int").unwrap();
        assert_eq!((c.upto_lsn, c.upto_nchanges), (Some((1 << 32) | 0x2A), Some(10)));
        // Zero is no limit, and names may be given.
        let c = call("upto_nchanges => 0, slot_name => 's', upto_lsn => '0/0'").unwrap();
        assert_eq!((c.slot.as_str(), c.upto_lsn, c.upto_nchanges), ("s", None, None));
        assert_eq!(call("'s', NULL, 5 + 5").unwrap().upto_nchanges, Some(10));
        for (args, code) in [
            ("NULL, NULL, NULL", "22023"),
            ("'s', 'x', NULL", "22P02"),
            ("'s', NULL, 'ten'", "22P02"),
            ("'s', NULL, NULL, slot_name => 't'", "42883"),
            ("'s', other => 1", "42883"),
        ] {
            assert_eq!(call(args).unwrap_err().0, code, "{args}");
        }
    }

    #[test]
    fn options_are_honoured_or_refused() {
        let c = call("'s', NULL, NULL, 'include-xids', '0', 'skip-empty-xacts', 'on', 'include-timestamp', 'yes'").unwrap();
        assert!(!c.xids && c.skip_empty && c.timestamp);
        for array in ["VARIADIC ARRAY['include-xids', 'false']", "VARIADIC ARRAY['include-xids', 'false']::text[]", "VARIADIC '{include-xids,false}'"] {
            assert!(!call(&format!("'s', NULL, NULL, {array}")).unwrap().xids, "{array}");
        }
        assert!(call("'s', NULL, NULL, VARIADIC '{}'").unwrap().xids);
        // What is done anyway may be asked for.
        call("'s', NULL, NULL, 'only-local', 'false', 'include-rewrites', '0'").unwrap();
        for (options, code, what) in [
            ("'only-local', '1'", "0A000", "only-local"),
            ("'include-rewrites', 'true'", "0A000", "include-rewrites"),
            ("'no-such', '1'", "22023", "is unknown"),
            ("'include-xids', 'maybe'", "22023", "could not parse value"),
            ("'include-xids'", "22023", "even number"),
            ("'include-xids', NULL", "22023", "nulls"),
        ] {
            let (got, message) = call(&format!("'s', NULL, NULL, {options}")).unwrap_err();
            assert!(got == code && message.contains(what), "{options}: {got} {message}");
        }
    }

    #[test]
    fn plain_constants_are_told_from_expressions() {
        assert_eq!(plain("'a::b'"), Some(Some("a::b".into())));
        assert_eq!(plain(" null::pg_lsn "), Some(None));
        assert_eq!(plain("-1"), Some(Some("-1".into())));
        assert_eq!(plain("CAST('0/1A' AS pg_lsn)"), Some(Some("0/1A".into())));
        for text in ["t.x", "1 + 1", "'a' || 'b'", "$1", "pg_current_wal_lsn()", "'", "'a'::jsonb", ""] {
            assert_eq!(plain(text), None, "{text}");
        }
    }
}

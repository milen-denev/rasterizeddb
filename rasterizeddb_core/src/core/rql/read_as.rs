//! Whom the body of a function reads as, once it is written into the
//! statement that calls it (`rql::functions`).
//!
//! A `SECURITY DEFINER` function runs as its owner: the owner's policies and
//! privileges hold what it reads, and it is `current_user` there. Any other
//! runs as who calls it, and that is not always who the text around the call
//! is read as: a policy held for a view's owner reads the tables it names as
//! the owner, and what its functions read is the reader's, as in PostgreSQL.
//!
//! So a body is made ready before it is put in: the calls and the views in it
//! are written out for the role it runs as, and each table with row-level
//! security that it reads is given a mark (`rql::view_marks`). So is each
//! sequence that an owner's body takes values from (`rql::sequence_rights`).

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::functions::{self, Routine};
use crate::core::rql::privileges::{self, AclRow};
use crate::core::rql::sequence_rights;
use crate::core::rql::view_marks::{Marks, Who};
use crate::core::rql::views;
use rclite::Arc;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};

type Refusal = (&'static str, String);

/// How many times a body's calls and views are written out in turn: a view
/// may call a function that reads a view.
const PASSES: usize = 32;
/// How deep bodies call each other, and how many are read for one statement.
const DEPTH: usize = 32;
const BODIES: usize = 4096;

/// The role a text runs as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reader {
    pub who: Who,
    /// It is not the statement's own role: `current_user` is another there.
    pub apart: bool,
}

impl Reader {
    /// [`crate::core::rql::view_marks::Read::user`] of what it reads.
    pub fn user(&self) -> Option<&Who> {
        self.apart.then_some(&self.who)
    }
}

/// Whose privileges are asked while bodies are put in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ask {
    /// Each role's, on what is read as it.
    Each,
    /// The same, but for the functions the text itself calls: they were asked
    /// for before, on the text with its calls. What those call, and what the
    /// views they read call, was not in it.
    Deeper,
    /// Nobody's: the engine's own statement, or an owner without a role.
    Nobody,
}

/// Which of the session's temporary views a body reads by their names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Temporaries {
    /// None. What a policy reads is the same for every session: a role would
    /// choose the rows it may see by a temporary relation of its own. (Those
    /// in a column's default are named apart: `pgwire::in_a_default`.)
    Unseen,
    /// Each, as the statement that calls it does.
    Seen,
    /// The same in the body of a `SECURITY DEFINER` function, where one that
    /// neither its owner nor a superuser made is refused
    /// (`pgwire::temp_views::of_a_caller`).
    Definers,
}

/// How the bodies of the functions a text calls are put into it.
#[derive(Clone, Copy)]
pub(crate) struct Bodies<'a> {
    pub marks: &'a Marks,
    pub reader: &'a Reader,
    /// Whether what a function that runs as its caller reads is marked as
    /// `reader`'s too: the text around the call is read as somebody else.
    pub callers: bool,
    pub ask: Ask,
    pub temporaries: Temporaries,
    /// The functions this text is in the body of.
    pub within: &'a [String],
    /// How many bodies were read.
    pub read: &'a AtomicUsize,
    /// The roles whose text it is, by whom a name that the engine answers may
    /// be meant for a routine of theirs (`functions::marked_for`): none for one
    /// that has its marks, or that is not one role's.
    pub writers: &'a [String],
    /// Marks the sequence calls in the body of a `SECURITY DEFINER` function
    /// as its owner's to be allowed. `None` where the text is not run.
    pub asked: Option<&'a sequence_rights::Asked>,
}

/// `routine` with a body that reads as it has to wherever it is put; `None`
/// when it does as it is. `rows` is the ACL.
pub(crate) fn body<'a>(
    database: &'a Arc<Database>,
    routine: &'a Routine,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    bodies: &'a Bodies<'a>,
) -> Pin<Box<dyn Future<Output = Result<Option<Routine>, Refusal>> + Send + 'a>> {
    Box::pin(async move {
        let key = super::routine_rights::key(routine);
        let definer = privileges::is_definer(rows, &key);
        if !definer && !bodies.callers {
            if bodies.temporaries == Temporaries::Unseen {
                return Ok(None);
            }
            let named = crate::pgwire::in_a_body(database, &routine.body);
            if bodies.temporaries == Temporaries::Definers
                && let Some(text) = &named
                && let Some(refusal) = crate::pgwire::of_a_caller(database, text, &bodies.reader.who.role, tx).await
            {
                return Err(refusal);
            }
            return Ok(named.map(|body| Routine { body, ..routine.clone() }));
        }
        // One that cannot be put in is refused where it would be. A
        // JavaScript body reads nothing.
        let Some(routine) = functions::by_position(routine) else { return Ok(None) };
        let owner = match (definer, privileges::owner_of(rows, &key)) {
            (false, _) => bodies.reader.clone(),
            (true, Some(owner)) => {
                let superuser = crate::auth::is_superuser(database, owner, tx).await;
                Reader { who: Who { role: owner.to_string(), superuser }, apart: true }
            }
            (true, None) if bodies.callers => {
                return Err(("42501", format!("permission denied for function {}: a SECURITY DEFINER function with no owner", routine.name)));
            }
            (true, None) => return Ok(None),
        };
        let too_deep = bodies.within.len() >= DEPTH
            || bodies.within.iter().any(|name| name == routine.called_as())
            || bodies.read.fetch_add(1, Ordering::Relaxed) >= BODIES;
        if too_deep {
            return Err(("54001", "stack depth limit exceeded: a function calls itself".to_string()));
        }
        crate::core::stack_limit::check().map_err(|e| ("54001", e))?;
        let mut within = bodies.within.to_vec();
        within.push(routine.called_as().to_string());
        // `TABLE t` as the SELECT it is.
        let text = crate::core::sql_scan::statement_shorthands(&routine.body).into_owned();
        let temporaries = match bodies.temporaries {
            Temporaries::Seen if definer => Temporaries::Definers,
            as_around => as_around,
        };
        let own = match temporaries {
            Temporaries::Unseen => None,
            _ => crate::pgwire::in_a_body(database, &text),
        };
        if temporaries == Temporaries::Definers
            && let Some(text) = &own
            && let Some(refusal) = crate::pgwire::of_a_caller(database, text, &owner.who.role, tx).await
        {
            return Err(refusal);
        }
        let text = own.unwrap_or(text);
        // An owner without a role of its own made it where there were none.
        let of_no_role = definer
            && bodies.ask == Ask::Each
            && !owner.who.superuser
            && !crate::pgwire::privilege_statements::is_ordinary_role(database, &owner.who.role, tx).await;
        let ask = if bodies.ask == Ask::Nobody || of_no_role { Ask::Nobody } else { Ask::Each };
        if ask == Ask::Each
            && bodies.ask == Ask::Each
            && let Some(refusal) = refusal(database, &text, tx, &owner.who, temporaries).await
        {
            return Err(refusal);
        }
        // What it calls and the views it reads look where it does.
        let permanent_first = routine.temporaries_last();
        let temporaries = if permanent_first { Temporaries::Unseen } else { temporaries };
        // What it calls is its owner's to mean, and who called it has no say.
        let writers: &[String] = if definer { &[] } else { bodies.writers };
        let inside = Bodies { marks: bodies.marks, reader: &owner, callers: true, ask, temporaries, within: &within, read: bodies.read, writers, asked: bodies.asked };
        let mut written = written_out(database, &text, tx, &inside).await?;
        if permanent_first {
            written = crate::pgwire::permanent_first(database, &written).unwrap_or(written);
        }
        // Those of a function it calls that is another owner's have a mark.
        if definer && let Some(asked) = bodies.asked {
            let mark = asked.lend((!owner.who.superuser).then_some(owner.who.role.as_str()));
            written = functions::lent_calls(&written, &mark, &|_: &str| false, true);
        }
        let user = if definer { crate::pgwire::with_user(&written, &owner.who.role) } else { None };
        // With the calls in it put in as this role's: left in the body, they
        // would be put in as the role's around it.
        let body = match user {
            Some(body) => body,
            None if written != routine.body => written,
            None => return Ok(None),
        };
        Ok(Some(Routine { body, ..routine }))
    })
}

/// `text`, which runs as `bodies.reader`, with the calls and the views in it
/// written out, and a mark on each table it reads that has row-level
/// security.
async fn written_out(database: &Arc<Database>, text: &str, tx: Option<TxId>, bodies: &Bodies<'_>) -> Result<String, Refusal> {
    let who = &bodies.reader.who;
    // EXECUTE on what it calls, a view's functions too: they run as who reads
    // the view. What each of them reads is asked for in [`body`].
    let asked = (bodies.ask != Ask::Nobody && !who.superuser).then_some(who.role.as_str());
    let mut text = text.to_string();
    let mut done = false;
    for pass in 0..PASSES {
        // (After the first, what calls are left are those of the views.)
        let bodies = &Bodies { writers: if pass == 0 { bodies.writers } else { &[] }, ..*bodies };
        if let Some(inlined) = functions::inline_calls_as(database, &text, tx, asked, bodies).await? {
            text = inlined;
        }
        let options = views::ExpandOptions { marks: Some(bodies.marks), user: bodies.reader.user(), ..Default::default() };
        match views::expand(database, &text, tx, options).await? {
            Some(expanded) => text = expanded,
            None => {
                done = true;
                break;
            }
        }
    }
    if !done {
        return Err(("54001", "stack depth limit exceeded: a function and a view read each other".to_string()));
    }
    // What is left is read as the role itself.
    let reads = views::Reads { owner: who, user: bodies.reader.user(), bare_for: None, by: "a function" };
    views::with_marks(database, text, &reads, bodies.marks, tx).await
}

/// The refusal of what `text` names as `who`, its views and functions still
/// named.
async fn refusal(database: &Arc<Database>, text: &str, tx: Option<TxId>, who: &Who, temporaries: Temporaries) -> Option<Refusal> {
    use crate::pgwire::privilege_statements;
    if !who.superuser
        && !crate::core::rql::lock_set::relation_references(text).is_empty()
        && let Some(refusal) = privilege_statements::check_role(database, &who.role, tx, text).await
    {
        return Some(refusal);
    }
    privilege_statements::definer_refusal_of(database, (!who.superuser).then_some(who.role.as_str()), tx, text, temporaries).await
}

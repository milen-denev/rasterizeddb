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
//! security that it reads is given a mark (`rql::view_marks`).

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::functions::{self, Routine};
use crate::core::rql::privileges::{self, AclRow};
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

/// How the bodies of the functions a text calls are put into it.
pub(crate) struct Bodies<'a> {
    pub marks: &'a Marks,
    pub reader: &'a Reader,
    /// Whether what a function that runs as its caller reads is marked as
    /// `reader`'s too: the text around the call is read as somebody else.
    pub callers: bool,
    /// Whether each role is asked for its privileges on what is read as it.
    /// Without it that was done before, on the text with its calls.
    pub ask: bool,
    /// The functions this text is in the body of.
    pub within: &'a [String],
    /// How many bodies were read.
    pub read: &'a AtomicUsize,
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
        let key = format!("@function:{}", routine.name);
        let definer = privileges::is_definer(rows, &key);
        if !definer && !bodies.callers {
            return Ok(None);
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
            || bodies.within.contains(&routine.name)
            || bodies.read.fetch_add(1, Ordering::Relaxed) >= BODIES;
        if too_deep {
            return Err(("54001", "stack depth limit exceeded: a function calls itself".to_string()));
        }
        crate::core::stack_limit::check().map_err(|e| ("54001", e))?;
        let mut within = bodies.within.to_vec();
        within.push(routine.name.clone());
        // `TABLE t` as the SELECT it is.
        let text = crate::core::sql_scan::statement_shorthands(&routine.body).into_owned();
        // An owner without a role of its own made it where there were none.
        let ask = bodies.ask && (!definer || crate::pgwire::privilege_statements::is_ordinary_role(database, &owner.who.role, tx).await);
        let inside = Bodies { marks: bodies.marks, reader: &owner, callers: true, ask, within: &within, read: bodies.read };
        let written = written_out(database, &text, tx, &inside).await?;
        let user = if definer { crate::pgwire::with_user(&written, &owner.who.role) } else { None };
        let text = match user {
            Some(text) => text,
            None if crate::core::rql::view_marks::may_be_in(&written) => written,
            // Nothing in it is read as anybody in particular.
            None => return Ok(None),
        };
        Ok(Some(Routine { body: text, ..routine }))
    })
}

/// `text`, which runs as `bodies.reader`, with the calls and the views in it
/// written out, and a mark on each table it reads that has row-level
/// security.
async fn written_out(database: &Arc<Database>, text: &str, tx: Option<TxId>, bodies: &Bodies<'_>) -> Result<String, Refusal> {
    let who = &bodies.reader.who;
    if bodies.ask
        && let Some(refusal) = refusal(database, text, tx, who).await
    {
        return Err(refusal);
    }
    let asked = (bodies.ask && !who.superuser).then_some(who.role.as_str());
    let mut text = text.to_string();
    let mut done = false;
    for pass in 0..PASSES {
        // A view's functions run as who reads the view.
        if pass > 0
            && bodies.ask
            && let Some(refusal) = crate::pgwire::privilege_statements::definer_refusal_of(database, asked, tx, &text).await
        {
            return Err(refusal);
        }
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
pub(crate) async fn refusal(database: &Arc<Database>, text: &str, tx: Option<TxId>, who: &Who) -> Option<Refusal> {
    use crate::pgwire::privilege_statements;
    if !who.superuser
        && !crate::core::rql::lock_set::relation_references(text).is_empty()
        && let Some(refusal) = privilege_statements::check_role(database, &who.role, tx, text).await
    {
        return Some(refusal);
    }
    privilege_statements::definer_refusal_of(database, (!who.superuser).then_some(who.role.as_str()), tx, text).await
}

//! Whose row-level security policies hold what a view reads: its owner's, as
//! in PostgreSQL, whoever reads the view, unless it was made
//! `WITH (security_invoker = true)`.
//!
//! A view is put into the statement as its query (`rql::views::expand`), and
//! the statement is held to the policies of the tables it names afterwards
//! (`rql::policies`), when nothing tells the view's tables from the reader's
//! any more. So a table with row-level security that a view reads is put in
//! as `(SELECT * FROM t AS mark)`, and the mark says whose policies hold it.
//! It is taken out again as they are put in. What the body of a `SECURITY
//! DEFINER` function reads is marked as its owner's (`rql::read_as`).
//!
//! A mark is good only while the statement that made it runs, and has 128
//! random bits in it: one that a client writes is a name like any other, and
//! what is read under it is held to the client's own policies.

use crate::core::database::Database;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

const PREFIX: &str = "view_reads_";

/// The name that stands in a mark's place once it was read.
pub const TAKEN: &str = "view_read";

/// A role, and whether it is a superuser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Who {
    pub role: String,
    pub superuser: bool,
}

/// What is read under a mark, and as whom.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    pub relation: String,
    pub owner: Who,
    /// What `current_user` is there, when it is not the statement's: in the
    /// body of a `SECURITY DEFINER` function. The functions a policy calls
    /// run as that role.
    pub user: Option<Who>,
    /// Its rows are locked: they are held to the UPDATE policies as well.
    pub locks: bool,
}

#[derive(Debug)]
struct Made {
    database: u64,
    reads: parking_lot::Mutex<Vec<Read>>,
}

/// The marks of the statements that run now, by their random part.
static MADE: LazyLock<parking_lot::Mutex<HashMap<String, Arc<Made>>>> = LazyLock::new(Default::default);
/// How many statements have some.
static LIVE: AtomicUsize = AtomicUsize::new(0);

/// The marks of one statement, no longer good once this is dropped. Nothing
/// is made before the first of them.
#[derive(Debug)]
pub struct Marks {
    database: u64,
    made: OnceLock<(String, Arc<Made>)>,
}

impl Marks {
    pub fn new(database: &Database) -> Marks {
        Marks { database: database.id, made: OnceLock::new() }
    }

    /// The mark for `read`: one for all that is read alike, so a view written
    /// out twice is the same text.
    pub fn of(&self, read: Read) -> String {
        let (random, made) = self.made.get_or_init(|| {
            let random = format!("{:032x}", rand::random::<u128>());
            let made = Arc::new(Made { database: self.database, reads: parking_lot::Mutex::new(Vec::new()) });
            MADE.lock().insert(random.clone(), made.clone());
            LIVE.fetch_add(1, Ordering::SeqCst);
            (random, made)
        });
        let mut reads = made.reads.lock();
        let at = reads.iter().position(|r| *r == read).unwrap_or_else(|| {
            reads.push(read);
            reads.len() - 1
        });
        format!("{PREFIX}{random}_{at}")
    }

    /// All that was marked.
    pub fn reads(&self) -> Vec<Read> {
        self.made.get().map(|(_, made)| made.reads.lock().clone()).unwrap_or_default()
    }
}

impl Drop for Marks {
    fn drop(&mut self) {
        if let Some((random, _)) = self.made.get() {
            MADE.lock().remove(random);
            LIVE.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Whether `sql` may have a mark in it: all that a statement without one pays.
pub fn may_be_in(sql: &str) -> bool {
    LIVE.load(Ordering::SeqCst) != 0 && sql.contains(PREFIX)
}

/// What the name `label` marks in `database`; `None` for any other name.
pub fn read_of(database: &Database, label: &str) -> Option<Read> {
    let (random, at) = label.strip_prefix(PREFIX)?.split_once('_')?;
    let made = MADE.lock().get(random).cloned()?;
    if made.database != database.id {
        return None;
    }
    let read = made.reads.lock().get(at.parse::<usize>().ok()?).cloned();
    read
}

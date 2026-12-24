//! Work that changes where a column-only table keeps its rows, and no row.
//!
//! Rows go from the row files into row groups, out of them for a statement
//! that changes them, and back, each time deleted in one place and written
//! in the other. A change stream is told nothing of it, and neither is a
//! Raft group: where a member keeps its rows is its own affair, and sent on,
//! each would be deleted and written on every other member too.
//!
//! What keeps a move and a member's applied entries apart is the table's
//! lock. A mover asks for SHARE by trying, and an entry's writes
//! (`shard::column_rows`) hold ROW EXCLUSIVE to the end of their transaction,
//! as a statement's do. Only the mover of a table whose rows have piled up
//! takes ROW EXCLUSIVE too, and runs beside them: the two may want one row,
//! and the entry then waits for that mover ([`is_mover`]), which waits for
//! nobody.

use std::future::Future;

/// Runs `work` with none of its writes told to a change stream or to a Raft
/// group.
#[cfg(all(feature = "logical_replication", feature = "sharding_raft"))]
pub(crate) async fn carried<F: Future>(work: F) -> F::Output {
    crate::core::cdc::unstreamed(crate::core::shard::certified::uncaptured(work)).await
}

#[cfg(all(feature = "logical_replication", not(feature = "sharding_raft")))]
pub(crate) async fn carried<F: Future>(work: F) -> F::Output {
    crate::core::cdc::unstreamed(work).await
}

#[cfg(all(not(feature = "logical_replication"), feature = "sharding_raft"))]
pub(crate) async fn carried<F: Future>(work: F) -> F::Output {
    crate::core::shard::certified::uncaptured(work).await
}

#[cfg(not(any(feature = "logical_replication", feature = "sharding_raft")))]
pub(crate) async fn carried<F: Future>(work: F) -> F::Output {
    work.await
}

/// The transactions that move rows now, by database.
#[cfg(feature = "sharding_raft")]
static MOVERS: std::sync::LazyLock<dashmap::DashSet<(u64, u64)>> = std::sync::LazyLock::new(dashmap::DashSet::new);

/// Says that a transaction moves rows, for as long as it is kept.
pub(crate) struct Mover {
    #[cfg(feature = "sharding_raft")]
    of: (u64, u64),
}

impl Mover {
    pub(crate) fn new(database: u64, tx: u64) -> Mover {
        #[cfg(feature = "sharding_raft")]
        {
            MOVERS.insert((database, tx));
            Mover { of: (database, tx) }
        }
        #[cfg(not(feature = "sharding_raft"))]
        {
            let _ = (database, tx);
            Mover {}
        }
    }
}

#[cfg(feature = "sharding_raft")]
impl Drop for Mover {
    fn drop(&mut self) {
        MOVERS.remove(&self.of);
    }
}

/// Whether transaction `tx` of `database` moves rows and does nothing else.
#[cfg(feature = "sharding_raft")]
pub(crate) fn is_mover(database: u64, tx: u64) -> bool {
    MOVERS.contains(&(database, tx))
}

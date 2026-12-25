//! A shard's side of sharding (sharding-plan.md §4): its ownership of
//! level-0 block ranges, and (from B1a) admission, classification and the
//! virtual-session endpoint the gateway talks to.
//!
//! Built with the `sharding` feature, dormant until the server starts with
//! `--role shard`.

pub mod classify;
pub mod clock;
pub mod ddl;
pub mod deadlock;
pub mod map_state;
pub mod merge;
pub mod ownership;
pub mod reference;
#[cfg(feature = "sharding_raft")]
pub(crate) mod alike;
#[cfg(feature = "sharding_raft")]
pub mod capture;
#[cfg(feature = "sharding_raft")]
pub mod certified;
#[cfg(feature = "sharding_raft")]
pub mod certify;
#[cfg(all(test, feature = "sharding_raft"))]
mod certified_sim;
#[cfg(feature = "sharding_raft")]
mod column_rows;
#[cfg(feature = "sharding_raft")]
pub mod entry_text;
#[cfg(feature = "sharding_raft")]
pub mod members;
#[cfg(feature = "sharding_raft")]
pub mod raft_apply;
#[cfg(feature = "sharding_raft")]
pub mod raft_group;
#[cfg(feature = "sharding_raft")]
pub mod raft_net;
#[cfg(feature = "sharding_raft")]
pub mod raft_store;
#[cfg(feature = "sharding_raft")]
pub mod raft_snapshot;
pub mod rshard;
pub mod signing;
pub mod start;
pub mod topn;
pub mod topn_ext;

//! Columnar analytics tables (`.claude/plans/columnar.md`).
//!
//! A columnar table keeps its rows column by column in immutable, compressed
//! row groups. Everything here is our own code: no Arrow, Parquet or encoding
//! crates (the user's rule, 2026-12-15).
//!
//! - [`bits`]: bit-packing and validity bitmaps.
//! - [`types`]: how each storage type is held in a chunk (number, fixed bytes,
//!   variable bytes).
//! - [`chunk`]: one column of one row group, encoded the smallest way.
//! - [`group`]: row groups and the manifest records that find, prune and
//!   version them.
//!
//! Built under the `columnar` Cargo feature, which is in `default` and costs
//! nothing until a columnar table exists.

pub mod bits;
pub mod chunk;
pub mod group;
pub mod types;

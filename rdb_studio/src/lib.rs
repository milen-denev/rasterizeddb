//! rdb_studio's guts, as a library.
//!
//! The binary is a thin `main` over this. Splitting them is what lets the
//! dialect layer be tested against real servers: an integration test can drive
//! `dialect` and `conn` directly, which a binary-only crate cannot expose.

pub mod analytics;
pub mod app;
pub mod bench;
pub mod complete;
pub mod conn;
pub mod dialect;
pub mod export;
pub mod files;
pub mod functions;
pub mod icon;
pub mod import;
pub mod model;
pub mod monitor;
pub mod palette;
pub mod profiles;
pub mod search;
pub mod shortcuts;
pub mod sqledit;
pub mod sqlfmt;
pub mod sqlhl;
pub mod sqllex;
pub mod sqllint;
pub mod theme;
pub mod types;
pub mod views;
pub mod workbench;

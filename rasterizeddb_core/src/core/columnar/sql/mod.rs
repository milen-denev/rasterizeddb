//! The engine's own SQL front end for queries (plan §3.5): tokens, a tree for
//! the SELECT language and a parser. Statements it refuses run on the row
//! executor; it never changes what a statement means.

pub mod ast;
pub mod lexer;
pub mod parser;

pub use parser::{parse_answered, parse_query};

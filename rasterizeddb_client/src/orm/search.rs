//! `search_text` columns: a search box over a model's text.
//!
//! A field marked `#[rdb(search)]` is a `search_text` column: text the
//! server searches as a search engine does, forgiving typos, completing the
//! last word and ranking the rows. `#[rdb(search = "semantic")]` also finds
//! a row by what its text means.
//!
//! ```no_run
//! use rasterizeddb_client::prelude::*;
//! use rasterizeddb_client::orm::{Search, SearchMode};
//!
//! #[derive(Model, Debug)]
//! struct Product {
//!     #[rdb(primary_key)]
//!     id: i64,
//!     #[rdb(search)]
//!     title: String,
//!     #[rdb(search = "semantic")]
//!     body: String,
//!     price: i64,
//! }
//!
//! # async fn demo(client: &Client) -> Result<()> {
//! // Best first; a typo in "knight" still finds it.
//! let found = Product::query()
//!     .search(Search::text("dark knigth").on(Product::title).on(Product::body))
//!     .filter(Product::price.lt(50))
//!     .limit(20)
//!     .all(client)
//!     .await?;
//!
//! // With each row's score, and only by the words.
//! let hits = Product::query()
//!     .search(Search::text("dark knigth").on(Product::title).mode(SearchMode::Keyword))
//!     .hits(client)
//!     .await?;
//! for hit in &hits {
//!     println!("{:.2} {}", hit.score, hit.model.title);
//! }
//! # Ok(()) }
//! ```
//!
//! Highlights and snippets are SQL functions of the same statement:
//! `SELECT id, search_highlight(title), search_snippet(body, 30) FROM product
//! WHERE search(title, body, $1) ORDER BY search_score() DESC`.

use std::marker::PhantomData;

use super::query::{Column, Expr, Order};
use crate::params::{push_ident, push_param};
use crate::to_sql::ToSql;

/// How a search compares a row with the text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchMode {
    /// By its words: typos, prefixes, stems.
    Keyword,
    /// By its meaning: the columns declared semantic.
    Semantic,
    /// Both, mixed by [`Search::ratio`]. The default when a column is
    /// semantic.
    Hybrid,
}

/// A search of model `M`'s `search_text` columns for a text, for
/// [`Select::search`](super::Select::search) or, as a predicate alone,
/// [`Search::expr`].
#[derive(Clone, Debug)]
pub struct Search<M> {
    columns: Vec<&'static str>,
    text: String,
    mode: Option<SearchMode>,
    any: bool,
    typos: Option<bool>,
    prefix: Option<bool>,
    ratio: Option<f32>,
    _model: PhantomData<fn() -> M>,
}

impl<M> Search<M> {
    /// A search for `text`, as typed into a search box: words, a `"quoted
    /// phrase"`, a `-excluded` word.
    pub fn text(text: impl Into<String>) -> Self {
        Search {
            columns: Vec::new(),
            text: text.into(),
            mode: None,
            any: false,
            typos: None,
            prefix: None,
            ratio: None,
            _model: PhantomData,
        }
    }

    /// Searches `column` too. A column named earlier weighs more.
    pub fn on<T>(mut self, column: Column<M, T>) -> Self {
        self.columns.push(column.name());
        self
    }

    /// By words, by meaning, or both.
    pub fn mode(mut self, mode: SearchMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// A row with any of the words is found, not only one with all of them.
    pub fn any_word(mut self) -> Self {
        self.any = true;
        self
    }

    /// Whether a word may be a letter or two off (on by default).
    pub fn typos(mut self, on: bool) -> Self {
        self.typos = Some(on);
        self
    }

    /// Whether the last word is completed as a prefix (on by default).
    pub fn prefix(mut self, on: bool) -> Self {
        self.prefix = Some(on);
        self
    }

    /// The meaning's share of a hybrid score, from 0 to 1 (0.5 by default).
    pub fn ratio(mut self, ratio: f32) -> Self {
        self.ratio = Some(ratio);
        self
    }

    /// The search as a predicate: `search(title, body, 'text', …)`.
    pub fn expr(&self) -> Expr {
        let mut out = String::from("search(");
        let built = (|| {
            if self.columns.is_empty() {
                return Err(crate::Error::Param("a search names at least one column (Search::on)".to_string()));
            }
            for column in &self.columns {
                push_ident(&mut out, column)?;
                out.push_str(", ");
            }
            push_param(&mut out, &self.text.to_param())?;
            if let Some(mode) = self.mode {
                out.push_str(match mode {
                    SearchMode::Keyword => ", mode => 'keyword'",
                    SearchMode::Semantic => ", mode => 'semantic'",
                    SearchMode::Hybrid => ", mode => 'hybrid'",
                });
            }
            if self.any {
                out.push_str(", match => 'any'");
            }
            if let Some(typos) = self.typos {
                out.push_str(if typos { ", typos => true" } else { ", typos => false" });
            }
            if let Some(prefix) = self.prefix {
                out.push_str(if prefix { ", prefix => true" } else { ", prefix => false" });
            }
            if let Some(ratio) = self.ratio {
                if !(0.0..=1.0).contains(&ratio) {
                    return Err(crate::Error::Param("a search's ratio is from 0 to 1".to_string()));
                }
                out.push_str(&format!(", ratio => {ratio}"));
            }
            out.push(')');
            Ok(())
        })();
        match built {
            Ok(()) => Expr::trusted(out),
            Err(e) => Expr::failed(e),
        }
    }
}

impl<M> From<Search<M>> for Expr {
    fn from(search: Search<M>) -> Expr {
        search.expr()
    }
}

impl Order {
    /// Best match first: `ORDER BY search_score() DESC`, for a query whose
    /// filter has one search.
    pub fn search_score() -> Order {
        Order::expression(Ok("search_score()".to_string()), "DESC")
    }
}

/// A row a search found, with its score: from 0 to 1, higher is better.
#[derive(Clone, Debug)]
pub struct SearchHit<M> {
    pub model: M,
    pub score: f64,
}

//! The SEARCH page: the columns declared `search_text`, what each is
//! searched by, and a box to try a search in. RasterizedDB only.

use iced::Task;

use crate::app::{Message, Refresh, Status, Studio};
use crate::dialect::{quote_ident, quote_literal};
use crate::model::Grid;

pub const COLUMNS_SQL: &str = "SELECT * FROM pg_rdb_search_columns";

#[derive(Debug, Clone, PartialEq, Default)]
pub struct SearchColumn {
    pub table: String,
    pub column: String,
    /// `english`, `simple`.
    pub configuration: String,
    /// Empty when the column is searched by its words alone.
    pub embedding: String,
    pub declaration: String,
    /// Rows whose embedding is still to be computed.
    pub pending: Option<u64>,
}

impl SearchColumn {
    pub fn semantic(&self) -> bool {
        !matches!(self.embedding.as_str(), "" | "none" | "off")
    }
}

pub fn parse_columns(grid: &Grid) -> Vec<SearchColumn> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    (0..grid.rows.len())
        .map(|row| SearchColumn {
            table: text(row, "table_name"),
            column: text(row, "column_name"),
            configuration: text(row, "configuration"),
            embedding: text(row, "embedding"),
            declaration: text(row, "declaration"),
            pending: grid.number(row, "pending"),
        })
        .collect()
}

/// Makes a text column a search column, or changes how one is searched.
pub fn set_search_sql(table: &str, column: &str, configuration: &str, semantic: bool) -> String {
    format!(
        "ALTER TABLE {} ALTER COLUMN {} SET SEARCH ({}{})",
        quote_ident(table),
        quote_ident(column),
        quote_literal(configuration),
        if semantic { ", semantic" } else { "" }
    )
}

pub fn drop_search_sql(table: &str, column: &str) -> String {
    format!("ALTER TABLE {} ALTER COLUMN {} DROP SEARCH", quote_ident(table), quote_ident(column))
}

/// What the ranking is by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mode {
    /// The server's own choice for the columns.
    #[default]
    Default,
    Keyword,
    Semantic,
    Hybrid,
}

impl Mode {
    pub const ALL: [Mode; 4] = [Mode::Default, Mode::Keyword, Mode::Semantic, Mode::Hybrid];

    pub fn label(&self) -> &'static str {
        match self {
            Mode::Default => "DEFAULT",
            Mode::Keyword => "KEYWORD",
            Mode::Semantic => "SEMANTIC",
            Mode::Hybrid => "HYBRID",
        }
    }
}

/// The search box.
#[derive(Debug, Clone, PartialEq)]
pub struct Form {
    pub text: String,
    pub mode: Mode,
    /// Every word, or any of them.
    pub all_words: bool,
    pub typos: bool,
    pub prefix: bool,
}

impl Default for Form {
    fn default() -> Self {
        Form { text: String::new(), mode: Mode::Default, all_words: true, typos: true, prefix: true }
    }
}

impl Form {
    /// The search of `columns` of `table`, best first. An option left at the
    /// server's default is not written.
    pub fn sql(&self, table: &str, columns: &[&str]) -> Result<String, String> {
        if self.text.trim().is_empty() {
            return Err("type what to search for".to_string());
        }
        if columns.is_empty() {
            return Err("pick a column to search".to_string());
        }
        let mut arguments: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
        arguments.push(quote_literal(self.text.trim()));
        if self.mode != Mode::Default {
            arguments.push(format!("mode => '{}'", self.mode.label().to_lowercase()));
        }
        if !self.all_words {
            arguments.push("match => 'any'".to_string());
        }
        if !self.typos {
            arguments.push("typos => false".to_string());
        }
        if !self.prefix {
            arguments.push("prefix => false".to_string());
        }
        let snippets: Vec<String> = columns
            .iter()
            .map(|c| format!("search_snippet({}, 12, '«', '»') AS {}", quote_ident(c), quote_ident(&format!("{c}_found"))))
            .collect();
        Ok(format!(
            "SELECT search_score() AS score, {}, *\nFROM {}\nWHERE search({})\nORDER BY search_score() DESC\nLIMIT 50",
            snippets.join(", "),
            quote_ident(table),
            arguments.join(", ")
        ))
    }
}

#[derive(Debug, Default)]
pub struct Page {
    /// `None` until read; the error of a server without search columns.
    pub columns: Option<Result<Vec<SearchColumn>, String>>,
    /// The table searched.
    pub table: Option<String>,
    /// Its columns searched, all of them unless picked.
    pub left_out: Vec<String>,
    pub form: Form,
    pub result: Option<Result<Grid, String>>,
    pub searching: bool,
    /// The form that declares a column.
    pub new_column: Option<String>,
    pub simple: bool,
    pub semantic: bool,
}

impl Page {
    pub fn listed(&self) -> &[SearchColumn] {
        match &self.columns {
            Some(Ok(columns)) => columns,
            _ => &[],
        }
    }

    pub fn searched(&self) -> Vec<&str> {
        self.listed()
            .iter()
            .filter(|c| Some(&c.table) == self.table.as_ref() && !self.left_out.contains(&c.column))
            .map(|c| c.column.as_str())
            .collect()
    }

    pub fn sql(&self) -> Result<String, String> {
        let table = self.table.as_deref().ok_or("no table has a search column yet")?;
        self.form.sql(table, &self.searched())
    }
}

#[derive(Debug, Clone)]
pub enum Msg {
    Reload,
    Loaded(Result<Vec<SearchColumn>, String>),
    Table(String),
    Column(String),
    Text(String),
    Mode(Mode),
    AllWords(bool),
    Typos(bool),
    Prefix(bool),
    Run,
    Found(Result<Grid, String>),
    ToEditor,
    NewColumn(String),
    Simple(bool),
    Semantic(bool),
    Declare,
}

impl Studio {
    pub(crate) fn load_search(&self) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        Task::perform(async move { session.query(COLUMNS_SQL).await.map(|g| parse_columns(&g)) }, |read| {
            Message::Search(Msg::Loaded(read))
        })
    }

    pub(crate) fn update_search(&mut self, msg: Msg) -> Task<Message> {
        let page = &mut self.search;
        match msg {
            Msg::Reload => return self.load_search(),
            Msg::Loaded(read) => {
                page.columns = Some(read);
                if !page.listed().iter().any(|c| Some(&c.table) == page.table.as_ref()) {
                    page.table = page.listed().first().map(|c| c.table.clone());
                    page.result = None;
                }
            }
            Msg::Table(table) => {
                page.table = Some(table);
                page.left_out.clear();
                page.result = None;
            }
            Msg::Column(column) => match page.left_out.iter().position(|c| *c == column) {
                Some(at) => {
                    page.left_out.remove(at);
                }
                None => page.left_out.push(column),
            },
            Msg::Text(v) => page.form.text = v,
            Msg::Mode(v) => page.form.mode = v,
            Msg::AllWords(v) => page.form.all_words = v,
            Msg::Typos(v) => page.form.typos = v,
            Msg::Prefix(v) => page.form.prefix = v,
            Msg::Run => {
                let sql = match page.sql() {
                    Ok(sql) => sql,
                    Err(why) => {
                        self.status = Status::Failed(why);
                        return Task::none();
                    }
                };
                let Some(session) = self.session.clone() else { return Task::none() };
                page.searching = true;
                return Task::perform(async move { session.query(&sql).await }, |found| {
                    Message::Search(Msg::Found(found))
                });
            }
            Msg::Found(found) => {
                page.searching = false;
                page.result = Some(found);
            }
            Msg::ToEditor => match page.sql() {
                Ok(sql) => {
                    self.open_doc(Some("search".to_string()), None, &format!("{sql};"));
                    self.tab = crate::app::Tab::Query;
                }
                Err(why) => self.status = Status::Failed(why),
            },
            Msg::NewColumn(column) => page.new_column = Some(column),
            Msg::Simple(v) => page.simple = v,
            Msg::Semantic(v) => page.semantic = v,
            Msg::Declare => {
                let (Some(table), Some(column)) = (&self.selected_table, &page.new_column) else {
                    return Task::none();
                };
                let sql =
                    set_search_sql(table, column, if page.simple { "simple" } else { "english" }, page.semantic);
                return self.statement(sql, Refresh::Search);
            }
        }
        Task::none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_search_writes_only_what_differs_from_the_default() {
        let mut form = Form { text: "dark kni".into(), ..Form::default() };
        assert_eq!(
            form.sql("films", &["title", "body"]).unwrap(),
            "SELECT search_score() AS score, search_snippet(\"title\", 12, '«', '»') AS \"title_found\", \
             search_snippet(\"body\", 12, '«', '»') AS \"body_found\", *\nFROM \"films\"\n\
             WHERE search(\"title\", \"body\", 'dark kni')\nORDER BY search_score() DESC\nLIMIT 50"
        );
        form.mode = Mode::Hybrid;
        form.all_words = false;
        form.typos = false;
        assert!(form.sql("films", &["title"]).unwrap().contains(
            "search(\"title\", 'dark kni', mode => 'hybrid', match => 'any', typos => false)"
        ));
        form.text = " ".into();
        assert!(form.sql("films", &["title"]).is_err());
    }

    #[test]
    fn a_column_is_declared_and_dropped() {
        assert_eq!(
            set_search_sql("t", "body", "english", true),
            "ALTER TABLE \"t\" ALTER COLUMN \"body\" SET SEARCH ('english', semantic)"
        );
        assert_eq!(drop_search_sql("t", "body"), "ALTER TABLE \"t\" ALTER COLUMN \"body\" DROP SEARCH");
    }
}

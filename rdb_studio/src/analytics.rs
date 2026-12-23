//! The ANALYTICS page: tables kept in columns, tables partitioned by time,
//! summaries that keep themselves up to date, settling tables, and moving
//! rows as `.crdb` files.
//!
//! The SQL and the reading of the answers are here, without a widget or a
//! connection, so they are tested; [`crate::views::analytics`] draws them.
//! RasterizedDB only: the tab is hidden for a PostgreSQL profile.
//!
//! # What the server does not say
//!
//! A settling table's rule cannot be read back (its catalogue is refused to
//! every client), so the rule editor starts empty and says why. When a server
//! reports it, [`SettlingTable`] is the place for it and
//! [`Msg::Loaded`] the place to fill the editor from.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use iced::Task;
use rasterizeddb_client::crdb;

use crate::app::{Message, NewColumn, Refresh, Status, Studio};
use crate::dialect::{quote_ident, quote_literal};
use crate::model::{Grid, count, duration};

// ---------------------------------------------------------------------------
// What the page reads
// ---------------------------------------------------------------------------

/// Every relation's access method and options.
pub const RELATIONS_SQL: &str = "SELECT c.relname, a.amname, c.relkind, c.reloptions FROM pg_class c \
     LEFT JOIN pg_am a ON a.oid = c.relam WHERE c.relkind IN ('r', 'm', 'p') ORDER BY c.relname";

pub const PARTITIONS_SQL: &str = "SELECT * FROM pg_rdb_columnar_partitions";
pub const TABLES_SQL: &str = "SELECT * FROM pg_rdb_analytics_tables";
pub const JOBS_SQL: &str = "SELECT * FROM pg_rdb_analytics_jobs";
pub const MATVIEWS_SQL: &str = "SELECT matviewname, definition FROM pg_matviews";

/// One table's columns as they are stored.
pub fn columns_sql(table: &str) -> String {
    format!("SELECT * FROM pg_rdb_columnar_columns WHERE table_name = {}", quote_literal(table))
}

/// How a table's rows are kept: its access method.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    Rows,
    Columnar,
    ColumnOnly,
}

impl Method {
    pub const ALL: [Method; 3] = [Method::Rows, Method::Columnar, Method::ColumnOnly];

    /// From `pg_am.amname`; anything unknown is a row table.
    pub fn of(amname: &str) -> Self {
        match amname.trim() {
            "columnar" => Method::Columnar,
            "column_only" => Method::ColumnOnly,
            _ => Method::Rows,
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Method::Rows => "ROWS",
            Method::Columnar => "COLUMNAR",
            Method::ColumnOnly => "COLUMN ONLY",
        }
    }

    /// The name `SET ACCESS METHOD` takes.
    pub fn keyword(&self) -> &'static str {
        match self {
            Method::Rows => "heap",
            Method::Columnar => "columnar",
            Method::ColumnOnly => "column_only",
        }
    }

    /// What converting a table to this method means for it.
    pub fn consequence(&self) -> &'static str {
        match self {
            Method::Rows => {
                "Every row is written back to row files and the column copy is dropped. Keys, indexes \
                 and updates work again; analytics queries read rows."
            }
            Method::Columnar => {
                "The rows stay in row files, with their keys and indexes, and a column copy is written \
                 beside them for analytics queries to read."
            }
            Method::ColumnOnly => {
                "Every row is moved into column files and the row files are emptied. The table then takes \
                 no UPDATE, and the server refuses the change while it has a key, an index or a JSON \
                 column."
            }
        }
    }
}

pub fn convert_sql(table: &str, to: Method) -> String {
    format!("ALTER TABLE {} SET ACCESS METHOD {}", quote_ident(table), to.keyword())
}

/// A relation, how it is kept, and the options it was made with.
#[derive(Debug, Clone, PartialEq)]
pub struct Relation {
    pub name: String,
    pub method: Method,
    /// `r`, `m` or `p`, as `pg_class.relkind`.
    pub kind: char,
    pub options: Vec<(String, String)>,
}

impl Relation {
    pub fn option(&self, name: &str) -> Option<&str> {
        self.options.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    /// A materialized view the server keeps up to date itself.
    pub fn continuous(&self) -> bool {
        self.kind == 'm' && self.option("refresh") == Some("continuous")
    }
}

/// `pg_class.reloptions` as text, `{analytics=true,"retention=3 years"}`.
pub fn parse_options(text: &str) -> Vec<(String, String)> {
    let inner = text.trim().trim_start_matches('{').trim_end_matches('}');
    let mut items = vec![String::new()];
    let mut quoted = false;
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => quoted = !quoted,
            '\\' => {
                if let Some(next) = chars.next() {
                    items.last_mut().expect("never empty").push(next);
                }
            }
            ',' if !quoted => items.push(String::new()),
            _ => items.last_mut().expect("never empty").push(c),
        }
    }
    items
        .into_iter()
        .filter_map(|item| item.split_once('=').map(|(k, v)| (k.trim().to_string(), v.to_string())))
        .collect()
}

pub fn parse_relations(grid: &Grid) -> Vec<Relation> {
    (0..grid.rows.len())
        .filter_map(|row| {
            Some(Relation {
                name: grid.value(row, "relname")?.to_string(),
                method: Method::of(grid.value(row, "amname").unwrap_or_default()),
                kind: grid.value(row, "relkind").and_then(|k| k.trim().chars().next()).unwrap_or('r'),
                options: parse_options(grid.value(row, "reloptions").unwrap_or_default()),
            })
        })
        .collect()
}

/// One partition's column copy (or a whole table's, which is its own only
/// partition).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Partition {
    pub table: String,
    pub name: String,
    pub from: String,
    pub to: String,
    pub row_groups: u64,
    pub in_columns: u64,
    /// Rows written since the column copy was, read from the row files.
    pub outside: u64,
    pub columnar_bytes: u64,
    /// The row files, keys and pointers.
    pub row_bytes: u64,
}

pub fn parse_partitions(grid: &Grid) -> Vec<Partition> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    (0..grid.rows.len())
        .map(|row| Partition {
            table: text(row, "table_name"),
            name: text(row, "partition_name"),
            from: text(row, "range_from"),
            to: text(row, "range_to"),
            row_groups: grid.number(row, "row_groups").unwrap_or(0),
            in_columns: grid.number(row, "rows_in_columns").unwrap_or(0),
            outside: grid.number(row, "rows_outside").unwrap_or(0),
            columnar_bytes: grid.number(row, "columnar_bytes").unwrap_or(0),
            row_bytes: grid.number(row, "total_bytes").unwrap_or(0),
        })
        .collect()
}

/// A table's partitions added up, for the storage list.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Footprint {
    pub partitions: usize,
    pub row_groups: u64,
    pub in_columns: u64,
    pub outside: u64,
    pub columnar_bytes: u64,
    pub row_bytes: u64,
}

impl Footprint {
    pub fn of<'a>(partitions: impl Iterator<Item = &'a Partition>) -> Self {
        partitions.fold(Footprint::default(), |mut sum, p| {
            sum.partitions += 1;
            sum.row_groups += p.row_groups;
            sum.in_columns += p.in_columns;
            sum.outside += p.outside;
            sum.columnar_bytes += p.columnar_bytes;
            sum.row_bytes += p.row_bytes;
            sum
        })
    }

    /// Bytes one row takes in columns, which is what compression comes to.
    pub fn bytes_per_row(&self) -> Option<f64> {
        (self.in_columns > 0).then(|| self.columnar_bytes as f64 / self.in_columns as f64)
    }

    /// How much of the table a query reads from columns, 0 to 1.
    pub fn covered(&self) -> Option<f64> {
        let all = self.in_columns + self.outside;
        (all > 0).then(|| self.in_columns as f64 / all as f64)
    }
}

/// A column as it is stored, added up over the table's partitions.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredColumn {
    pub name: String,
    /// `dictionary: 3, delta: 1`: encodings and the chunks that chose them.
    pub encodings: String,
    pub nulls: u64,
    pub bytes: u64,
}

pub fn parse_columns(grid: &Grid) -> Vec<StoredColumn> {
    let mut out: Vec<(StoredColumn, Vec<(String, u64)>)> = Vec::new();
    for row in 0..grid.rows.len() {
        let name = grid.value(row, "column_name").unwrap_or_default().to_string();
        let at = match out.iter().position(|(c, _)| c.name == name) {
            Some(at) => at,
            None => {
                out.push((StoredColumn { name, encodings: String::new(), nulls: 0, bytes: 0 }, Vec::new()));
                out.len() - 1
            }
        };
        let (column, encodings) = &mut out[at];
        column.nulls += grid.number(row, "nulls").unwrap_or(0);
        column.bytes += grid.number(row, "bytes").unwrap_or(0);
        for part in grid.value(row, "encodings").unwrap_or_default().split(',') {
            let Some((encoding, chunks)) = part.split_once(':') else { continue };
            let chunks: u64 = chunks.trim().parse().unwrap_or(0);
            match encodings.iter_mut().find(|(e, _)| e == encoding.trim()) {
                Some((_, n)) => *n += chunks,
                None => encodings.push((encoding.trim().to_string(), chunks)),
            }
        }
    }
    out.into_iter()
        .map(|(mut column, mut encodings)| {
            encodings.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            column.encodings =
                encodings.iter().map(|(e, n)| format!("{e}: {n}")).collect::<Vec<_>>().join(", ");
            column
        })
        .collect()
}

/// A table made with `CREATE ANALYTICS TABLE`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct AnalyticsTable {
    pub name: String,
    pub time_column: String,
    pub partition_interval: String,
    pub partitions: u64,
    pub from: String,
    pub to: String,
    pub in_columns: u64,
    pub outside: u64,
    pub columnar_bytes: u64,
    pub row_bytes: u64,
}

pub fn parse_tables(grid: &Grid) -> Vec<AnalyticsTable> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    (0..grid.rows.len())
        .map(|row| AnalyticsTable {
            name: text(row, "table_name"),
            time_column: text(row, "time_column"),
            partition_interval: text(row, "partition_interval"),
            partitions: grid.number(row, "partitions").unwrap_or(0),
            from: text(row, "range_from"),
            to: text(row, "range_to"),
            in_columns: grid.number(row, "rows_in_columns").unwrap_or(0),
            outside: grid.number(row, "rows_outside").unwrap_or(0),
            columnar_bytes: grid.number(row, "columnar_bytes").unwrap_or(0),
            row_bytes: grid.number(row, "total_bytes").unwrap_or(0),
        })
        .collect()
}

/// A background job of an analytics table.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Job {
    pub table: String,
    pub job: String,
    pub every_seconds: u64,
    pub last_run: String,
    pub last_took_ms: String,
    pub last_partitions: String,
    pub last_error: String,
    pub next_run: String,
}

pub fn parse_jobs(grid: &Grid) -> Vec<Job> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    (0..grid.rows.len())
        .map(|row| Job {
            table: text(row, "table_name"),
            job: text(row, "job"),
            every_seconds: grid.number(row, "every_seconds").unwrap_or(0),
            last_run: text(row, "last_run"),
            last_took_ms: text(row, "last_took_ms"),
            last_partitions: text(row, "last_partitions"),
            last_error: text(row, "last_error"),
            next_run: text(row, "next_run"),
        })
        .collect()
}

/// A settling table, known by the three relations its statement makes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlingTable {
    pub name: String,
}

impl SettlingTable {
    pub fn settled(&self) -> String {
        format!("{}_settled", self.name)
    }

    pub fn all(&self) -> String {
        format!("{}_all", self.name)
    }
}

/// The settling tables among `relations`: a row table whose settled side is
/// column-only, with the view over both.
pub fn settling_tables(relations: &[Relation], views: &[String]) -> Vec<SettlingTable> {
    relations
        .iter()
        .filter(|r| r.method == Method::Rows)
        .map(|r| SettlingTable { name: r.name.clone() })
        .filter(|t| {
            relations.iter().any(|r| r.name == t.settled() && r.method == Method::ColumnOnly)
                && views.contains(&t.all())
        })
        .collect()
}

pub const VIEWS_SQL: &str = "SELECT viewname FROM pg_views";

/// A materialized view the server refreshes on its own.
#[derive(Debug, Clone, PartialEq)]
pub struct Summary {
    pub name: String,
    pub every: String,
    pub definition: String,
}

/// Everything the page reads in one go.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    /// The server has the columnar catalogue views; without them it is a
    /// build or a version without column storage.
    pub supported: bool,
    pub relations: Vec<Relation>,
    pub partitions: Vec<Partition>,
    pub tables: Vec<AnalyticsTable>,
    pub jobs: Vec<Job>,
    pub summaries: Vec<Summary>,
    pub settling: Vec<SettlingTable>,
}

impl Snapshot {
    pub fn relation(&self, name: &str) -> Option<&Relation> {
        self.relations.iter().find(|r| r.name == name)
    }

    pub fn footprint(&self, table: &str) -> Footprint {
        Footprint::of(self.partitions.iter().filter(|p| p.table == table))
    }

    /// The tables whose rows a person converts or exports: not the
    /// partitions of another one, which follow their parent.
    pub fn own_tables(&self) -> impl Iterator<Item = &Relation> {
        self.relations
            .iter()
            .filter(|r| r.kind != 'm')
            .filter(|r| !self.partitions.iter().any(|p| p.name == r.name && p.table != r.name))
    }
}

// ---------------------------------------------------------------------------
// CREATE ANALYTICS TABLE
// ---------------------------------------------------------------------------

/// The options of an analytics table, as the forms hold them: blank is unset.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    pub partition_interval: String,
    pub columnar_after: String,
    pub column_only_after: String,
    pub retention: String,
    pub partition_by: String,
    pub partitions: String,
    pub row_group_size: String,
    pub store: String,
    pub store_after: String,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            partition_interval: "1 month".to_string(),
            columnar_after: String::new(),
            column_only_after: "1 day".to_string(),
            retention: String::new(),
            partition_by: String::new(),
            partitions: String::new(),
            row_group_size: String::new(),
            store: String::new(),
            store_after: String::new(),
        }
    }
}

/// One option of an analytics table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionKey {
    PartitionInterval,
    ColumnarAfter,
    ColumnOnlyAfter,
    Retention,
    PartitionBy,
    Partitions,
    RowGroupSize,
    Store,
    StoreAfter,
}

impl OptionKey {
    pub const ALL: [OptionKey; 9] = [
        OptionKey::PartitionInterval,
        OptionKey::ColumnarAfter,
        OptionKey::ColumnOnlyAfter,
        OptionKey::Retention,
        OptionKey::PartitionBy,
        OptionKey::Partitions,
        OptionKey::RowGroupSize,
        OptionKey::Store,
        OptionKey::StoreAfter,
    ];

    /// What `ALTER TABLE … SET` is offered for on a table that exists.
    pub const CHANGEABLE: [OptionKey; 6] = [
        OptionKey::Retention,
        OptionKey::ColumnarAfter,
        OptionKey::ColumnOnlyAfter,
        OptionKey::RowGroupSize,
        OptionKey::Store,
        OptionKey::StoreAfter,
    ];

    pub fn name(&self) -> &'static str {
        match self {
            OptionKey::PartitionInterval => "partition_interval",
            OptionKey::ColumnarAfter => "columnar_after",
            OptionKey::ColumnOnlyAfter => "column_only_after",
            OptionKey::Retention => "retention",
            OptionKey::PartitionBy => "partition_by",
            OptionKey::Partitions => "partitions",
            OptionKey::RowGroupSize => "row_group_size",
            OptionKey::Store => "store",
            OptionKey::StoreAfter => "store_after",
        }
    }

    pub fn placeholder(&self) -> &'static str {
        match self {
            OptionKey::PartitionInterval => "1 month",
            OptionKey::ColumnarAfter => "7 days",
            OptionKey::ColumnOnlyAfter => "1 day, or 0",
            OptionKey::Retention => "kept for ever",
            OptionKey::PartitionBy => "a column",
            OptionKey::Partitions => "2 to 256",
            OptionKey::RowGroupSize => "server default",
            OptionKey::Store => "a store's name",
            OptionKey::StoreAfter => "90 days",
        }
    }

    pub fn help(&self) -> &'static str {
        match self {
            OptionKey::PartitionInterval => "the time one partition covers",
            OptionKey::ColumnarAfter => "an older partition gets a column copy and stays updatable",
            OptionKey::ColumnOnlyAfter => "an older partition is kept in columns alone; 0 is from the start",
            OptionKey::Retention => "a partition wholly older than this is dropped, with its rows",
            OptionKey::PartitionBy => "also split each partition by the hash of this column",
            OptionKey::Partitions => "into this many parts",
            OptionKey::RowGroupSize => "rows per column group, 1,024 to 122,880",
            OptionKey::Store => "where old partitions are moved",
            OptionKey::StoreAfter => "how old a partition is when it moves",
        }
    }

    /// Whether the value is checked, and with what.
    fn check(&self, value: &str) -> Result<(), String> {
        match self {
            OptionKey::PartitionInterval
            | OptionKey::ColumnarAfter
            | OptionKey::Retention
            | OptionKey::StoreAfter => interval(self.name(), value),
            OptionKey::ColumnOnlyAfter if value == "0" => Ok(()),
            OptionKey::ColumnOnlyAfter => interval(self.name(), value),
            OptionKey::Partitions => whole(self.name(), value, 2, 256),
            OptionKey::RowGroupSize => whole(self.name(), value, 1024, 122_880),
            OptionKey::PartitionBy | OptionKey::Store => Ok(()),
        }
    }

    fn written(&self, value: &str) -> String {
        match self {
            OptionKey::Partitions | OptionKey::RowGroupSize => value.to_string(),
            _ => quote_literal(value),
        }
    }
}

fn whole(name: &str, value: &str, least: u32, most: u32) -> Result<(), String> {
    match value.parse::<u32>() {
        Ok(n) if (least..=most).contains(&n) => Ok(()),
        _ => Err(format!("{name} takes a whole number from {} to {}", count(least.into()), count(most.into()))),
    }
}

/// `1 day`, `3 years`, `1 day 12 hours`: a number and a unit, as often as
/// wanted.
fn interval(name: &str, value: &str) -> Result<(), String> {
    const UNITS: [&str; 8] = ["second", "minute", "hour", "day", "week", "month", "year", "min"];
    let words: Vec<&str> = value.split_whitespace().collect();
    let good = !words.is_empty()
        && words.len() % 2 == 0
        && words.chunks(2).all(|pair| {
            pair[0].parse::<u32>().is_ok_and(|n| n > 0)
                && UNITS.contains(&pair[1].to_ascii_lowercase().trim_end_matches('s'))
        });
    if good { Ok(()) } else { Err(format!("{name} takes a time such as '1 day' or '3 months', not `{value}`")) }
}

impl Options {
    pub fn get(&self, key: OptionKey) -> &str {
        match key {
            OptionKey::PartitionInterval => &self.partition_interval,
            OptionKey::ColumnarAfter => &self.columnar_after,
            OptionKey::ColumnOnlyAfter => &self.column_only_after,
            OptionKey::Retention => &self.retention,
            OptionKey::PartitionBy => &self.partition_by,
            OptionKey::Partitions => &self.partitions,
            OptionKey::RowGroupSize => &self.row_group_size,
            OptionKey::Store => &self.store,
            OptionKey::StoreAfter => &self.store_after,
        }
    }

    pub fn set(&mut self, key: OptionKey, value: String) {
        *match key {
            OptionKey::PartitionInterval => &mut self.partition_interval,
            OptionKey::ColumnarAfter => &mut self.columnar_after,
            OptionKey::ColumnOnlyAfter => &mut self.column_only_after,
            OptionKey::Retention => &mut self.retention,
            OptionKey::PartitionBy => &mut self.partition_by,
            OptionKey::Partitions => &mut self.partitions,
            OptionKey::RowGroupSize => &mut self.row_group_size,
            OptionKey::Store => &mut self.store,
            OptionKey::StoreAfter => &mut self.store_after,
        } = value;
    }

    /// What the options of an existing table are, for its form.
    pub fn of(relation: &Relation) -> Self {
        let mut options = Options { partition_interval: String::new(), column_only_after: String::new(), ..Options::default() };
        for key in OptionKey::ALL {
            if let Some(value) = relation.option(key.name()) {
                options.set(key, value.to_string());
            }
        }
        options
    }

    /// ` WITH (…)`, each option checked for what the form can see.
    pub fn with_clause(&self) -> Result<String, String> {
        let set = |key: OptionKey| self.get(key).trim();
        if set(OptionKey::PartitionInterval).is_empty() {
            return Err("partition_interval is needed: the time one partition covers".to_string());
        }
        if set(OptionKey::PartitionBy).is_empty() != set(OptionKey::Partitions).is_empty() {
            return Err("partition_by and partitions go together: the column, and how many parts".to_string());
        }
        if set(OptionKey::Store).is_empty() != set(OptionKey::StoreAfter).is_empty() {
            return Err("store and store_after go together: where old partitions go, and when".to_string());
        }
        let mut items = Vec::new();
        for key in OptionKey::ALL {
            let value = set(key);
            if value.is_empty() {
                continue;
            }
            key.check(value)?;
            items.push(format!("{} = {}", key.name(), key.written(value)));
        }
        Ok(format!(" WITH ({})", items.join(", ")))
    }

    /// The statements that take an existing table from `was` to these.
    pub fn alter_sql(&self, table: &str, was: &Options) -> Result<String, String> {
        let mut set = Vec::new();
        let mut reset = Vec::new();
        for key in OptionKey::CHANGEABLE {
            let (new, old) = (self.get(key).trim(), was.get(key).trim());
            if new == old {
                continue;
            }
            if new.is_empty() {
                reset.push(key.name());
            } else {
                key.check(new)?;
                set.push(format!("{} = {}", key.name(), key.written(new)));
            }
        }
        let table = quote_ident(table);
        let mut statements = Vec::new();
        if !set.is_empty() {
            statements.push(format!("ALTER TABLE {table} SET ({})", set.join(", ")));
        }
        if !reset.is_empty() {
            statements.push(format!("ALTER TABLE {table} RESET ({})", reset.join(", ")));
        }
        if statements.is_empty() { Err("nothing is changed".to_string()) } else { Ok(statements.join(";\n")) }
    }
}

/// Whether the analytics table's columns have a time to partition by: the
/// first `TIMESTAMPTZ NOT NULL`, which is what the server takes.
pub fn time_column(columns: &[NewColumn]) -> Option<&NewColumn> {
    columns.iter().find(|c| !c.name.trim().is_empty() && !c.nullable && is_timestamptz(&c.data_type()))
}

/// What the new-analytics-table dialog starts with: the time, not null.
pub fn starting_columns(flavor: crate::model::Flavor) -> Vec<NewColumn> {
    let mut time = NewColumn::new(flavor);
    time.name = "ts".to_string();
    if let Some(choice) = crate::types::choices(flavor)
        .into_iter()
        .find(|choice| is_timestamptz(&crate::types::render(*choice, "", "", "")))
    {
        time.choose(choice);
    }
    time.nullable = false;
    vec![time, NewColumn::new(flavor)]
}

fn is_timestamptz(data_type: &str) -> bool {
    let upper = data_type.trim().to_ascii_uppercase();
    upper.starts_with("TIMESTAMPTZ") || (upper.starts_with("TIMESTAMP") && upper.contains("WITH TIME ZONE"))
}

/// What an analytics table's columns must be, before the server is asked.
pub fn check_analytics(columns: &[NewColumn], options: &Options) -> Result<(), String> {
    if time_column(columns).is_none() {
        return Err("an analytics table is partitioned by time: give it a TIMESTAMPTZ column that is NOT NULL".to_string());
    }
    if options.column_only_after.trim() == "0"
        && columns.iter().any(|c| !c.name.trim().is_empty() && (c.primary_key || c.unique))
    {
        return Err(
            "column_only_after = 0 keeps no row files, so the table takes no primary key or unique column".to_string(),
        );
    }
    let by = options.partition_by.trim();
    if !by.is_empty() && !columns.iter().any(|c| c.name.trim() == by) {
        return Err(format!("partition_by names `{by}`, which is not a column here"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Settling tables
// ---------------------------------------------------------------------------

/// A rule as `SETTLE WHEN (…)` and `WHERE (…)` take it: one condition, its
/// brackets and quotes closed, no second statement after it. The server
/// checks the rest against the table.
pub fn check_rule(rule: &str) -> Result<&str, String> {
    let rule = rule.trim();
    if rule.is_empty() {
        return Err("write the rule: a condition that is true once a row is done".to_string());
    }
    let mut depth = 0i32;
    let mut chars = rule.chars().peekable();
    let mut quote: Option<char> = None;
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') => {
                depth -= 1;
                if depth < 0 {
                    return Err("the rule closes a bracket it did not open".to_string());
                }
            }
            (None, ';') => return Err("the rule is one condition, without a `;`".to_string()),
            (None, '-') if chars.peek() == Some(&'-') => {
                return Err("the rule cannot hold a `--` comment".to_string());
            }
            _ => {}
        }
    }
    if quote.is_some() {
        return Err("the rule has a quote that is not closed".to_string());
    }
    if depth != 0 {
        return Err("the rule has a bracket that is not closed".to_string());
    }
    Ok(rule)
}

/// The rows a rule would move now, and all of them.
pub fn preview_rule_sql(table: &str, rule: &str) -> Result<String, String> {
    let rule = check_rule(rule)?;
    let table = quote_ident(table);
    Ok(format!("SELECT (SELECT count(*) FROM {table} WHERE ({rule})) AS settles, (SELECT count(*) FROM {table}) AS all_rows"))
}

pub fn alter_rule_sql(table: &str, rule: &str) -> Result<String, String> {
    Ok(format!("ALTER SETTLING TABLE {} SETTLE WHEN ({})", quote_ident(table), check_rule(rule)?))
}

pub fn settle_now_sql(table: &str) -> String {
    format!("SETTLE TABLE {}", quote_ident(table))
}

pub fn drop_settling_sql(table: &str) -> String {
    format!("DROP SETTLING TABLE {}", quote_ident(table))
}

// ---------------------------------------------------------------------------
// Summaries: continuous materialized views
// ---------------------------------------------------------------------------

/// The aggregates a continuous view keeps partials of.
pub const AGGREGATES: [&str; 12] = [
    "count", "sum", "avg", "min", "max", "bool_and", "bool_or", "count_if", "arg_min", "arg_max", "first", "last",
];

/// The summary builder's form.
#[derive(Debug, Clone, PartialEq)]
pub struct SummaryForm {
    pub source: String,
    pub name: String,
    pub bucket: String,
    pub every: String,
    /// The time column, from the source.
    pub time: String,
    /// Columns grouped by beside the bucket, comma separated.
    pub group_by: String,
    /// `sum(value)`, `avg(ms)`: comma separated, `count(*)` always there.
    pub aggregates: String,
    pub filter: String,
}

impl Default for SummaryForm {
    fn default() -> Self {
        SummaryForm {
            source: String::new(),
            name: String::new(),
            bucket: "1 hour".to_string(),
            every: "1 hour".to_string(),
            time: String::new(),
            group_by: String::new(),
            aggregates: String::new(),
            filter: String::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummaryField {
    Name,
    Bucket,
    Every,
    Time,
    GroupBy,
    Aggregates,
    Filter,
}

/// The comma-separated parts of a list, commas inside brackets or quotes
/// left alone.
pub fn split_list(text: &str) -> Vec<String> {
    let mut parts = vec![String::new()];
    let (mut depth, mut quote) = (0i32, None);
    for c in text.chars() {
        match (quote, c) {
            (Some(q), _) if c == q => quote = None,
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') => depth -= 1,
            (None, ',') if depth == 0 => {
                parts.push(String::new());
                continue;
            }
            _ => {}
        }
        parts.last_mut().expect("never empty").push(c);
    }
    parts.iter().map(|p| p.trim().to_string()).filter(|p| !p.is_empty()).collect()
}

/// `sum(event_count)` → `sum_event_count`, a name for a column nobody named.
fn aggregate_name(call: &str) -> String {
    let mut out = String::new();
    for c in call.chars() {
        if c.is_alphanumeric() || c == '_' {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    out.trim_matches('_').to_string()
}

impl SummaryForm {
    pub fn sql(&self) -> Result<String, String> {
        if self.source.is_empty() {
            return Err("pick the analytics table to summarise".to_string());
        }
        if self.name.trim().is_empty() {
            return Err("the summary needs a name".to_string());
        }
        if self.time.trim().is_empty() {
            return Err("name the time column to bucket by".to_string());
        }
        interval("the bucket", self.bucket.trim())?;
        interval("the refresh", self.every.trim())?;
        let mut select = vec![format!(
            "time_bucket({}, {}) AS bucket",
            quote_literal(self.bucket.trim()),
            quote_ident(self.time.trim())
        )];
        let mut groups = vec!["1".to_string()];
        for (at, column) in split_list(&self.group_by).iter().enumerate() {
            select.push(quote_ident(column.trim_matches('"')));
            groups.push((at + 2).to_string());
        }
        select.push("count(*) AS rows".to_string());
        for call in split_list(&self.aggregates) {
            check_rule(&call).map_err(|e| e.replace("the rule", "an aggregate"))?;
            let function = call.split('(').next().unwrap_or_default().trim().to_ascii_lowercase();
            if !call.contains('(') || !AGGREGATES.contains(&function.as_str()) {
                return Err(format!(
                    "`{call}` is not an aggregate a continuous view keeps: {}",
                    AGGREGATES.join(", ")
                ));
            }
            // An alias the user wrote stays.
            if call.trim_end().ends_with(')') {
                select.push(format!("{call} AS {}", quote_ident(&aggregate_name(&call))));
            } else {
                select.push(call);
            }
        }
        let filter = if self.filter.trim().is_empty() {
            String::new()
        } else {
            format!(
                "\nWHERE {}",
                check_rule(&self.filter).map_err(|e| e.replace("the rule", "the filter"))?
            )
        };
        Ok(format!(
            "CREATE MATERIALIZED VIEW {} WITH (refresh = 'continuous', refresh_every = {}) AS\nSELECT {}\nFROM {}{}\nGROUP BY {}",
            quote_ident(self.name.trim()),
            quote_literal(self.every.trim()),
            select.join(",\n       "),
            quote_ident(&self.source),
            filter,
            groups.join(", ")
        ))
    }
}

// ---------------------------------------------------------------------------
// The page's state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Section {
    #[default]
    Storage,
    Tables,
    Summaries,
    Settling,
    Transfer,
}

impl Section {
    pub const ALL: [Section; 5] =
        [Section::Storage, Section::Tables, Section::Summaries, Section::Settling, Section::Transfer];

    pub fn label(&self) -> &'static str {
        match self {
            Section::Storage => "STORAGE",
            Section::Tables => "ANALYTICS TABLES",
            Section::Summaries => "SUMMARIES",
            Section::Settling => "SETTLING",
            Section::Transfer => "TRANSFER",
        }
    }
}

/// A `.crdb` file picked for import, with what its header says.
#[derive(Debug, Clone, PartialEq)]
pub struct PickedFile {
    pub path: PathBuf,
    pub bytes: u64,
    pub info: crdb::FileInfo,
}

/// A transfer in flight.
#[derive(Debug, Clone)]
pub struct Running {
    pub what: String,
    pub started: Instant,
    pub progress: crdb::Progress,
    /// The file's length for an import; an export's is not known before it
    /// is written.
    pub total: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct TransferForm {
    pub file: Option<PickedFile>,
    /// A file imported here before is not taken again.
    pub once: bool,
    /// A column given one value in every imported row, or `now()`.
    pub set_column: String,
    pub set_value: String,
    pub publish_to: String,
    pub running: Option<Running>,
    /// What the session's transfers came to, newest first.
    pub log: Vec<(bool, String)>,
}

impl Default for TransferForm {
    fn default() -> Self {
        TransferForm {
            file: None,
            once: true,
            set_column: String::new(),
            set_value: String::new(),
            publish_to: String::new(),
            running: None,
            log: Vec::new(),
        }
    }
}

/// The page.
#[derive(Debug, Default)]
pub struct Page {
    pub section: Section,
    /// `None` until it is first read.
    pub snapshot: Option<Snapshot>,
    pub loading: bool,
    /// The table the lower half of STORAGE and the forms are about.
    pub picked: Option<String>,
    /// The picked table's columns, and the table they are for.
    pub columns: Option<(String, Result<Vec<StoredColumn>, String>)>,
    /// The picked analytics table's options, being edited.
    pub options: Option<Options>,
    pub summary: SummaryForm,
    pub rule: String,
    /// What the preview of the rule found: rows that would settle, all rows.
    pub rule_preview: Option<Result<(u64, u64), String>>,
    pub transfer: TransferForm,
}

#[derive(Debug, Clone)]
pub enum Msg {
    Section(Section),
    /// The page, at how one table is kept.
    Open(String),
    Reload,
    Loaded(Box<Snapshot>),
    Pick(String),
    ColumnsLoaded(String, Result<Vec<StoredColumn>, String>),
    Convert(String, Method),
    Option(OptionKey, String),
    ApplyOptions,
    SummarySource(String),
    Summary(SummaryField, String),
    CreateSummary,
    RefreshSummary(String),
    Rule(String),
    PreviewRule,
    RulePreviewed(String, Result<(u64, u64), String>),
    ApplyRule,
    Settle(String),
    /// Write the picked table to a file; `true` deletes the rows it holds.
    Export(bool),
    /// The table is the one the button was pressed for: another may be
    /// picked while the save dialog is open.
    ExportTo(String, bool, Option<PathBuf>),
    PickFile,
    FilePicked(Option<Result<PickedFile, String>>),
    Once(bool),
    SetColumn(String),
    SetValue(String),
    PublishTo(String),
    Import,
    /// Redraws the progress.
    Tick,
    Finished(Result<String, String>, Duration),
}

fn send(msg: Msg) -> Message {
    Message::Analytics(msg)
}

/// The import's options from the form.
pub fn import_options(form: &TransferForm) -> Result<crdb::Import, String> {
    let mut options = crdb::Import::new().once(form.once);
    let column = form.set_column.trim();
    if !column.is_empty() {
        let value = form.set_value.trim();
        options = if value.eq_ignore_ascii_case("now()") {
            options.set_now(column)
        } else if value.is_empty() {
            return Err(format!("give `{column}` a value, or now()"));
        } else {
            options.set(column, &value.to_string())
        }
        .map_err(|e| e.to_string())?;
    }
    let topic = form.publish_to.trim();
    if !topic.is_empty() {
        options = options.publish_to(topic);
    }
    Ok(options)
}

impl Studio {
    /// Reads everything the page shows. Each query stands alone: a server
    /// with column storage and no analytics jobs still shows the storage.
    pub(crate) fn load_analytics(&mut self) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        self.analytics.loading = true;
        Task::perform(
            async move {
                let mut snapshot = Snapshot::default();
                if let Ok(grid) = session.query(PARTITIONS_SQL).await {
                    snapshot.supported = grid.column_index("row_groups").is_some();
                    snapshot.partitions = parse_partitions(&grid);
                }
                if !snapshot.supported {
                    return Box::new(snapshot);
                }
                if let Ok(grid) = session.query(RELATIONS_SQL).await {
                    snapshot.relations = parse_relations(&grid);
                }
                if let Ok(grid) = session.query(TABLES_SQL).await {
                    snapshot.tables = parse_tables(&grid);
                }
                if let Ok(grid) = session.query(JOBS_SQL).await {
                    snapshot.jobs = parse_jobs(&grid);
                }
                if let Ok(grid) = session.query(MATVIEWS_SQL).await {
                    snapshot.summaries = (0..grid.rows.len())
                        .filter_map(|row| {
                            let name = grid.value(row, "matviewname")?;
                            let relation = snapshot.relation(name).filter(|r| r.continuous())?;
                            Some(Summary {
                                name: name.to_string(),
                                every: relation.option("refresh_every").unwrap_or_default().to_string(),
                                definition: grid.value(row, "definition").unwrap_or_default().to_string(),
                            })
                        })
                        .collect();
                }
                if let Ok(grid) = session.query(VIEWS_SQL).await {
                    let views: Vec<String> =
                        (0..grid.rows.len()).filter_map(|row| grid.value(row, "viewname").map(str::to_string)).collect();
                    snapshot.settling = settling_tables(&snapshot.relations, &views);
                }
                Box::new(snapshot)
            },
            |snapshot| send(Msg::Loaded(snapshot)),
        )
    }

    fn load_stored_columns(&self, table: String) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        Task::perform(
            async move {
                let read = session.query(&columns_sql(&table)).await.map(|grid| parse_columns(&grid));
                (table, read)
            },
            |(table, read)| send(Msg::ColumnsLoaded(table, read)),
        )
    }

    fn fail(&mut self, why: String) -> Task<Message> {
        self.status = Status::Failed(why);
        Task::none()
    }

    pub(crate) fn update_analytics(&mut self, msg: Msg) -> Task<Message> {
        match msg {
            Msg::Section(section) => {
                self.analytics.section = section;
                Task::none()
            }
            Msg::Open(table) => {
                self.analytics.section = Section::Storage;
                self.analytics.picked = Some(table);
                self.step(Message::SelectTab(crate::app::Tab::Analytics))
            }
            Msg::Reload => self.load_analytics(),
            Msg::Loaded(snapshot) => {
                let page = &mut self.analytics;
                page.loading = false;
                // A table dropped meanwhile is not picked any more.
                if page.picked.as_ref().is_some_and(|p| snapshot.relation(p).is_none()) {
                    page.picked = None;
                    page.columns = None;
                }
                if page.summary.source.is_empty()
                    && let Some(first) = snapshot.tables.first()
                {
                    page.summary.source = first.name.clone();
                    page.summary.time = first.time_column.clone();
                }
                let first = snapshot
                    .own_tables()
                    .find(|r| r.method != Method::Rows)
                    .or_else(|| snapshot.own_tables().next())
                    .map(|r| r.name.clone());
                page.snapshot = Some(*snapshot);
                match page.picked.clone().or(first) {
                    Some(table) => self.update_analytics(Msg::Pick(table)),
                    None => Task::none(),
                }
            }
            Msg::Pick(table) => {
                let page = &mut self.analytics;
                if page.picked.as_deref() != Some(table.as_str()) {
                    page.rule.clear();
                    page.rule_preview = None;
                    page.columns = None;
                }
                page.options = page.snapshot.as_ref().and_then(|s| s.relation(&table)).map(Options::of);
                page.picked = Some(table.clone());
                self.load_stored_columns(table)
            }
            Msg::ColumnsLoaded(table, read) => {
                if self.analytics.picked.as_deref() == Some(table.as_str()) {
                    self.analytics.columns = Some((table, read));
                }
                Task::none()
            }
            Msg::Convert(table, to) => self.step(Message::Confirm {
                title: format!("Keep {table} as {}", to.label().to_ascii_lowercase()),
                body: format!("{} It rewrites the table, which takes a while on a large one.", to.consequence()),
                statement: convert_sql(&table, to),
                refresh: Refresh::Analytics,
            }),
            Msg::Option(key, value) => {
                if let Some(options) = &mut self.analytics.options {
                    options.set(key, value);
                }
                Task::none()
            }
            Msg::ApplyOptions => {
                let Some(sql) = self.analytics.options_sql() else { return Task::none() };
                match sql {
                    Err(why) => self.fail(why),
                    // A shorter retention drops partitions: said first.
                    Ok(sql) if sql.contains("retention") => {
                        let table = self.analytics.picked.clone().unwrap_or_default();
                        self.step(Message::Confirm {
                            title: format!("Change the options of {table}"),
                            body: format!(
                                "Every partition wholly older than the retention is dropped with its rows at \
                                 the next run of the background job.\n\n{sql}"
                            ),
                            statement: sql,
                            refresh: Refresh::Analytics,
                        })
                    }
                    Ok(sql) => self.statement(sql, Refresh::Analytics),
                }
            }
            Msg::SummarySource(table) => {
                let time = self
                    .analytics
                    .snapshot
                    .as_ref()
                    .and_then(|s| s.tables.iter().find(|t| t.name == table))
                    .map(|t| t.time_column.clone())
                    .unwrap_or_default();
                let form = &mut self.analytics.summary;
                form.source = table;
                form.time = time;
                Task::none()
            }
            Msg::Summary(field, value) => {
                let form = &mut self.analytics.summary;
                *match field {
                    SummaryField::Name => &mut form.name,
                    SummaryField::Bucket => &mut form.bucket,
                    SummaryField::Every => &mut form.every,
                    SummaryField::Time => &mut form.time,
                    SummaryField::GroupBy => &mut form.group_by,
                    SummaryField::Aggregates => &mut form.aggregates,
                    SummaryField::Filter => &mut form.filter,
                } = value;
                Task::none()
            }
            Msg::CreateSummary => match self.analytics.summary.sql() {
                Ok(sql) => self.statement(sql, Refresh::Analytics),
                Err(why) => self.fail(why),
            },
            Msg::RefreshSummary(name) => {
                self.statement(format!("REFRESH MATERIALIZED VIEW {}", quote_ident(&name)), Refresh::Analytics)
            }
            Msg::Rule(rule) => {
                self.analytics.rule = rule;
                self.analytics.rule_preview = None;
                Task::none()
            }
            Msg::PreviewRule => {
                let (Some(session), Some(table)) = (self.session.clone(), self.analytics.picked.clone()) else {
                    return Task::none();
                };
                let sql = match preview_rule_sql(&table, &self.analytics.rule) {
                    Ok(sql) => sql,
                    Err(why) => {
                        self.analytics.rule_preview = Some(Err(why));
                        return Task::none();
                    }
                };
                let rule = self.analytics.rule.clone();
                Task::perform(
                    async move {
                        session.query(&sql).await.and_then(|grid| {
                            match (grid.number(0, "settles"), grid.number(0, "all_rows")) {
                                (Some(settles), Some(all)) => Ok((settles, all)),
                                _ => Err("the server did not count the rows".to_string()),
                            }
                        })
                    },
                    move |counted| send(Msg::RulePreviewed(rule.clone(), counted)),
                )
            }
            Msg::RulePreviewed(rule, counted) => {
                // For the rule as it stood; typing on made it another.
                if self.analytics.rule == rule {
                    self.analytics.rule_preview = Some(counted);
                }
                Task::none()
            }
            Msg::ApplyRule => {
                let Some(table) = self.analytics.picked.clone() else { return Task::none() };
                match alter_rule_sql(&table, &self.analytics.rule) {
                    Err(why) => self.fail(why),
                    Ok(sql) => self.step(Message::Confirm {
                        title: format!("Change the rule of {table}"),
                        body: format!(
                            "The next move takes every row this holds for. A settled row is final: it cannot \
                             be updated or moved back.\n\n{sql}"
                        ),
                        statement: sql,
                        refresh: Refresh::Analytics,
                    }),
                }
            }
            Msg::Settle(table) => self.statement(settle_now_sql(&table), Refresh::Analytics),
            Msg::Export(drain) => {
                let Some(table) = self.analytics.picked.clone() else { return Task::none() };
                if self.analytics.transfer.running.is_some() {
                    return self.fail("a transfer is already running".to_string());
                }
                let named = table.clone();
                Task::perform(
                    async move {
                        let name = crate::files::suggested_name(&table, "crdb");
                        crate::files::pick_save(crate::files::SaveSpec::new(name, "CRDB", &["crdb"])).await
                    },
                    move |path| send(Msg::ExportTo(named, drain, path)),
                )
            }
            Msg::ExportTo(_, _, None) => Task::none(),
            Msg::ExportTo(table, false, Some(path)) => self.start_export(table, path, false),
            Msg::ExportTo(table, true, Some(path)) => {
                self.modal = Some(crate::app::Modal::ConfirmDrain { table, path });
                self.modal_pending = false;
                Task::none()
            }
            Msg::PickFile => Task::perform(
                async {
                    let path = crate::files::pick_open("CRDB", &["crdb"]).await?;
                    Some(read_header(path).await)
                },
                |picked| send(Msg::FilePicked(picked)),
            ),
            Msg::FilePicked(None) => Task::none(),
            Msg::FilePicked(Some(Err(why))) => self.fail(why),
            Msg::FilePicked(Some(Ok(file))) => {
                self.analytics.transfer.file = Some(file);
                Task::none()
            }
            Msg::Once(once) => {
                self.analytics.transfer.once = once;
                Task::none()
            }
            Msg::SetColumn(v) => {
                self.analytics.transfer.set_column = v;
                Task::none()
            }
            Msg::SetValue(v) => {
                self.analytics.transfer.set_value = v;
                Task::none()
            }
            Msg::PublishTo(v) => {
                self.analytics.transfer.publish_to = v;
                Task::none()
            }
            Msg::Import => {
                let (Some(table), Some(file)) =
                    (self.analytics.picked.clone(), self.analytics.transfer.file.clone())
                else {
                    return Task::none();
                };
                match import_options(&self.analytics.transfer) {
                    Ok(options) => self.start_import_crdb(table, file, options),
                    Err(why) => self.fail(why),
                }
            }
            Msg::Tick => Task::none(),
            Msg::Finished(result, elapsed) => {
                self.analytics.transfer.running = None;
                let (failed, said) = match result {
                    Ok(said) => (false, format!("{said} in {}", duration(elapsed))),
                    Err(why) => (true, why),
                };
                self.analytics.transfer.log.insert(0, (failed, said.clone()));
                self.analytics.transfer.log.truncate(50);
                self.status = if failed { Status::Failed(said) } else { Status::Done(said) };
                self.data_total = None;
                Task::batch([self.load_analytics(), self.load_tables(), self.load_page()])
            }
        }
    }

    /// Writes `table` to `path`, counting the bytes for the page.
    pub(crate) fn start_export(&mut self, table: String, path: PathBuf, drain: bool) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        if self.analytics.transfer.running.is_some() {
            return self.fail("a transfer is already running".to_string());
        }
        let progress = crdb::Progress::new();
        self.analytics.transfer.running = Some(Running {
            what: format!("{} {table} to {}", if drain { "draining" } else { "exporting" }, path.display()),
            started: Instant::now(),
            progress: progress.clone(),
            total: None,
        });
        self.status = Status::Busy(format!("writing {}", path.display()));
        Task::perform(
            async move {
                let started = Instant::now();
                let options = crdb::Export::new().drain(drain).progress(progress);
                let result = session.export_crdb(&table, &path, &options).await.map(|done| {
                    format!(
                        "{} row{} of {table} written to {} ({}){}",
                        count(done.rows),
                        if done.rows == 1 { "" } else { "s" },
                        path.display(),
                        crate::model::bytes(done.bytes),
                        if drain { " and deleted from the table" } else { "" }
                    )
                });
                (result, started.elapsed())
            },
            |(result, elapsed)| send(Msg::Finished(result, elapsed)),
        )
    }

    /// Takes `file` into `table`, counting the bytes for the page.
    pub(crate) fn start_import_crdb(&mut self, table: String, file: PickedFile, options: crdb::Import) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        if self.analytics.transfer.running.is_some() {
            return self.fail("a transfer is already running".to_string());
        }
        let progress = crdb::Progress::new();
        self.analytics.transfer.running = Some(Running {
            what: format!("importing {} into {table}", file.path.display()),
            started: Instant::now(),
            progress: progress.clone(),
            total: Some(file.bytes),
        });
        self.status = Status::Busy(format!("importing {}", file.path.display()));
        Task::perform(
            async move {
                let started = Instant::now();
                let options = options.progress(progress);
                let result = session.import_crdb(&table, &file.path, &options).await.map(|done| {
                    if done.repeat {
                        format!("{} was imported into {table} before: nothing was taken", file.path.display())
                    } else {
                        format!(
                            "{} row{} imported into {table}",
                            count(done.rows),
                            if done.rows == 1 { "" } else { "s" }
                        )
                    }
                });
                (result, started.elapsed())
            },
            |(result, elapsed)| send(Msg::Finished(result, elapsed)),
        )
    }
}

impl Page {
    /// What changing the picked table's options would run; `None` when it is
    /// not an analytics table.
    pub fn options_sql(&self) -> Option<Result<String, String>> {
        let table = self.picked.as_deref()?;
        let relation = self.snapshot.as_ref()?.relation(table)?;
        relation.option("analytics")?;
        Some(self.options.as_ref()?.alter_sql(table, &Options::of(relation)))
    }
}

/// A file's header and length, off the interface's thread.
pub async fn read_header(path: PathBuf) -> Result<PickedFile, String> {
    tokio::task::spawn_blocking(move || {
        let info = crdb::info(&path).map_err(|e| e.to_string())?;
        let bytes = std::fs::metadata(&path).map_err(|e| format!("{}: {e}", path.display()))?.len();
        Ok(PickedFile { path, bytes, info })
    })
    .await
    .map_err(|e| e.to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Flavor;

    fn grid(columns: &[&str], rows: &[&[&str]]) -> Grid {
        Grid {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|v| (*v != "NULL").then(|| v.to_string())).collect())
                .collect(),
            tag: String::new(),
            total: None,
        }
    }

    /// As the server writes them.
    #[test]
    fn options_are_read_from_their_array() {
        let options = parse_options(
            r#"{analytics=true,"partition_interval=1 month","retention=3 years","column_only_after=1 day"}"#,
        );
        assert_eq!(options.len(), 4);
        assert_eq!(options[0], ("analytics".into(), "true".into()));
        assert_eq!(options[2], ("retention".into(), "3 years".into()));
        assert!(parse_options("").is_empty());
        assert!(parse_options("{}").is_empty());
        assert_eq!(parse_options(r#"{"a=x\"y,z"}"#), vec![("a".into(), "x\"y,z".into())]);
    }

    #[test]
    fn relations_carry_their_method_and_kind() {
        let relations = parse_relations(&grid(
            &["relname", "amname", "relkind", "reloptions"],
            &[
                &["orders", "heap", "r", "NULL"],
                &["orders_settled", "column_only", "r", "NULL"],
                &["facts", "columnar", "r", "NULL"],
                &["hourly", "heap", "m", r#"{refresh=continuous,"refresh_every=1 hour"}"#],
            ],
        ));
        assert_eq!(
            relations.iter().map(|r| r.method).collect::<Vec<_>>(),
            [Method::Rows, Method::ColumnOnly, Method::Columnar, Method::Rows]
        );
        assert!(relations[3].continuous());
        assert_eq!(relations[3].option("refresh_every"), Some("1 hour"));

        // Settling needs all three: the row table, the settled side, the view.
        assert!(settling_tables(&relations, &[]).is_empty());
        assert_eq!(
            settling_tables(&relations, &["orders_all".to_string(), "facts_all".to_string()]),
            vec![SettlingTable { name: "orders".into() }]
        );
    }

    #[test]
    fn a_footprint_adds_partitions_up() {
        let partitions = parse_partitions(&grid(
            &["table_name", "partition_name", "row_groups", "rows_in_columns", "rows_outside", "columnar_bytes", "total_bytes"],
            &[&["e", "e_1", "2", "300", "0", "600", "50"], &["e", "e_2", "1", "0", "100", "0", "900"]],
        ));
        let sum = Footprint::of(partitions.iter());
        assert_eq!((sum.partitions, sum.row_groups, sum.in_columns, sum.outside), (2, 3, 300, 100));
        assert_eq!(sum.bytes_per_row(), Some(2.0));
        assert_eq!(sum.covered(), Some(0.75));
        // Nothing in columns has no size per row rather than an infinite one.
        assert_eq!(Footprint::default().bytes_per_row(), None);
        assert_eq!(Footprint::default().covered(), None);
    }

    /// One row per partition and column from the server; one per column here.
    #[test]
    fn stored_columns_add_their_encodings_up() {
        let columns = parse_columns(&grid(
            &["table_name", "partition_name", "column_name", "encodings", "nulls", "bytes"],
            &[
                &["e", "e_1", "kind", "dictionary: 1, plain: 2", "1", "10"],
                &["e", "e_2", "kind", "dictionary: 4", "2", "30"],
                &["e", "e_1", "ts", "delta: 1", "0", "5"],
            ],
        ));
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].encodings, "dictionary: 5, plain: 2");
        assert_eq!((columns[0].nulls, columns[0].bytes), (3, 40));
    }

    #[test]
    fn the_with_clause_names_what_is_set() {
        let mut options = Options::default();
        assert_eq!(
            options.with_clause().unwrap(),
            " WITH (partition_interval = '1 month', column_only_after = '1 day')"
        );
        options.set(OptionKey::ColumnOnlyAfter, "0".into());
        options.set(OptionKey::PartitionBy, "tenant".into());
        assert!(options.with_clause().is_err(), "a column without a number of parts");
        options.set(OptionKey::Partitions, "8".into());
        options.set(OptionKey::RowGroupSize, "4096".into());
        assert_eq!(
            options.with_clause().unwrap(),
            " WITH (partition_interval = '1 month', column_only_after = '0', partition_by = 'tenant', \
             partitions = 8, row_group_size = 4096)"
        );
        options.set(OptionKey::Partitions, "300".into());
        assert!(options.with_clause().unwrap_err().contains("2 to 256"));
    }

    #[test]
    fn a_time_is_a_number_and_a_unit() {
        for good in ["1 day", "3 years", "90 days", "1 day 12 hours", "2 Weeks"] {
            assert!(interval("x", good).is_ok(), "{good}");
        }
        for bad in ["", "day", "1", "0 days", "-1 day", "1 fortnight", "1 day; drop", "1 day 2"] {
            assert!(interval("x", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_options_change_sets_and_resets() {
        let was = Options::of(&Relation {
            name: "e".into(),
            method: Method::Rows,
            kind: 'p',
            options: parse_options(r#"{analytics=true,"retention=3 years","column_only_after=1 day"}"#),
        });
        assert_eq!(was.retention, "3 years");
        assert!(was.partition_interval.is_empty(), "the form's default is not the table's");
        assert!(was.alter_sql("e", &was).is_err(), "nothing changed");
        let mut now = was.clone();
        now.retention.clear();
        now.column_only_after = "2 days".into();
        assert_eq!(
            now.alter_sql("e", &was).unwrap(),
            "ALTER TABLE \"e\" SET (column_only_after = '2 days');\nALTER TABLE \"e\" RESET (retention)"
        );
    }

    #[test]
    fn an_analytics_table_needs_a_time() {
        let mut ts = starting_columns(Flavor::Rasterized).remove(0);
        ts.nullable = true;
        let options = Options::default();
        assert!(check_analytics(&[ts.clone()], &options).is_err(), "nullable");
        ts.nullable = false;
        assert!(check_analytics(&[ts.clone()], &options).is_ok());

        let mut keyed = ts.clone();
        keyed.name = "id".into();
        keyed.primary_key = true;
        let from_the_start = Options { column_only_after: "0".into(), ..Options::default() };
        assert!(check_analytics(&[ts.clone(), keyed.clone()], &options).is_ok());
        assert!(check_analytics(&[ts.clone(), keyed], &from_the_start).is_err());
        let by = Options { partition_by: "nobody".into(), partitions: "4".into(), ..Options::default() };
        assert!(check_analytics(&[ts], &by).is_err());
    }

    #[test]
    fn a_rule_is_one_condition() {
        assert_eq!(check_rule("  status = 'done' ").unwrap(), "status = 'done'");
        assert!(check_rule("note = 'a;b)--'").is_ok(), "inside a string nothing counts");
        for bad in ["", "a = 1;", "(a = 1", "a = 1)", "a = 'x", "a = 1 -- b", "a = 1) OR (b = 2) OR ("] {
            assert!(check_rule(bad).is_err(), "{bad}");
        }
        assert_eq!(
            alter_rule_sql("carts", "NOT open").unwrap(),
            "ALTER SETTLING TABLE \"carts\" SETTLE WHEN (NOT open)"
        );
        assert_eq!(
            preview_rule_sql("carts", "NOT open").unwrap(),
            "SELECT (SELECT count(*) FROM \"carts\" WHERE (NOT open)) AS settles, \
             (SELECT count(*) FROM \"carts\") AS all_rows"
        );
    }

    #[test]
    fn a_summary_is_written_from_its_form() {
        let mut form = SummaryForm { source: "events".into(), time: "ts".into(), ..SummaryForm::default() };
        assert!(form.sql().is_err(), "no name");
        form.name = "hourly".into();
        form.group_by = "tenant_id, kind".into();
        form.aggregates = "sum(value), arg_max(kind, value) AS top".into();
        form.filter = "value > 0".into();
        let sql = form.sql().unwrap();
        assert_eq!(
            sql,
            "CREATE MATERIALIZED VIEW \"hourly\" WITH (refresh = 'continuous', refresh_every = '1 hour') AS\n\
             SELECT time_bucket('1 hour', \"ts\") AS bucket,\n       \"tenant_id\",\n       \"kind\",\n       \
             count(*) AS rows,\n       sum(value) AS \"sum_value\",\n       arg_max(kind, value) AS top\n\
             FROM \"events\"\nWHERE value > 0\nGROUP BY 1, 2, 3"
        );
        assert_eq!(crate::sqllex::statements(&sql).len(), 1);
        form.aggregates = "stddev(value)".into();
        assert!(form.sql().unwrap_err().contains("not an aggregate"));
        form.aggregates = "sum(value".into();
        assert!(form.sql().is_err());
    }

    #[test]
    fn an_import_sets_a_column_to_a_value_or_the_time() {
        let mut form = TransferForm::default();
        assert_eq!(import_options(&form).unwrap(), crdb::Import::new().once(true));
        form.set_column = "loaded_at".into();
        assert!(import_options(&form).is_err(), "a column without a value");
        form.set_value = "NOW()".into();
        assert_eq!(import_options(&form).unwrap(), crdb::Import::new().once(true).set_now("loaded_at").unwrap());
        form.set_value = "blue".into();
        form.once = false;
        form.publish_to = "loads".into();
        assert_eq!(
            import_options(&form).unwrap(),
            crdb::Import::new().set("loaded_at", &"blue".to_string()).unwrap().publish_to("loads")
        );
    }

    #[test]
    fn a_conversion_names_the_method() {
        assert_eq!(convert_sql("t", Method::ColumnOnly), "ALTER TABLE \"t\" SET ACCESS METHOD column_only");
        assert_eq!(convert_sql("t", Method::Rows), "ALTER TABLE \"t\" SET ACCESS METHOD heap");
    }
}

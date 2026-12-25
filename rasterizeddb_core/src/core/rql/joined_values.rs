//! The values an `UPDATE` of many rows gives them, each chosen by its key.
//!
//! `UPDATE … FROM` and a multi-row `ON CONFLICT … DO UPDATE` write a batch of
//! rows by one statement (`executor::batch_update_sql`) whose every value was
//! a `CASE` with a branch for each row. Reading that text and walking it, to
//! the row's own branch and for every row, was three quarters of the
//! statement. Here a branch is what the same text is read as, and is found by
//! the key the row holds. The statement keeps a `CASE` of its first row alone,
//! by whose `ELSE` the value is known when it is parsed ([`named_in`]); that
//! `ELSE` is a cast that fails, so read anywhere else it stores nothing.
//!
//! Only for keys whose equal values are equal bytes, and for values that are
//! read alike wherever they stand ([`Batch::of`]); any other column has the
//! `CASE` it had. Off with `RDB_WRITE_RUNS=0`.

use std::sync::Arc;

use crate::core::db_type::DbType;
use crate::core::row::identifying_key::IdentifyingKey;
use crate::core::row::row::Row;
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::expr::{self, Expr, Value};
use crate::core::rql::type_modifier::TextTypmod;
use crate::core::rql::{asked, collation, generated, nullable};
use crate::core::sql_scan;
use crate::core::value_codec;

tokio::task_local! {
    /// Those of the statement being run.
    static HELD: Arc<Values>;
}

/// `run`, in which the values `values` are known by their names.
pub(crate) async fn within<F: Future>(values: Option<Arc<Values>>, run: F) -> F::Output {
    match values {
        Some(values) => HELD.scope(values, run).await,
        None => run.await,
    }
}

/// A value for each of many rows.
#[derive(Debug)]
pub struct ByKey {
    /// The key's columns.
    key: Arc<[SchemaField]>,
    branches: ahash::HashMap<Vec<u8>, Expr>,
    /// One of the branches, which are all casts to one type.
    sample: Expr,
    /// The columns they read, the key's among them.
    reads: Vec<SchemaField>,
    /// What is asked of a whole `CASE`: whether one reads a `NUMERIC` of more
    /// places than the engine's, and whether one has a product or a quotient.
    pub(crate) wide: bool,
    pub(crate) product: bool,
}

impl ByKey {
    /// A branch, for what all have in common.
    pub(crate) fn sample(&self) -> &Expr {
        &self.sample
    }

    pub(crate) fn reads(&self) -> &[SchemaField] {
        &self.reads
    }

    /// The branch of `row`. The statement's `WHERE` names the same keys, so
    /// every row has one: not a NULL, were that ever wrong.
    pub(crate) fn of(&self, row: &Row, schema: &[SchemaField]) -> Result<&Expr, String> {
        let mut key = Vec::with_capacity(12 * self.key.len());
        for field in self.key.iter() {
            match expr::column_value(field, row, schema) {
                Value::Data { bytes, .. } => frame(&mut key, &bytes),
                Value::Null => return Err("a joined row has no key".to_string()),
            }
        }
        self.branches.get(&key).ok_or_else(|| "a joined row that no key names".to_string())
    }
}

/// One value of a key of several: `(1, 23)` is not `(12, 3)`.
fn frame(key: &mut Vec<u8>, bytes: &[u8]) {
    key.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    key.extend_from_slice(bytes);
}

/// The values of a statement, each with the mark its text has.
#[derive(Debug, Default)]
pub(crate) struct Values(Vec<(String, Arc<ByKey>)>);

/// The value `text` stands for, in a statement run [`within`] it.
pub(crate) fn named_in(text: &str) -> Option<Expr> {
    HELD.try_with(|held| {
        let (_, value) = held.0.iter().find(|(mark, _)| text.contains(mark.as_str()))?;
        Some(Expr::ByKey(value.clone()))
    })
    .ok()
    .flatten()
}

/// Whether the rows of a table of `schema`, named by `key`, may be given
/// their values so. Not where something else reads the assignment's text: a
/// generated column computed from it, a document taken apart, a check that
/// asks a table. (Nor on a replicated node, whose peers are sent the
/// statement; the caller knows that.)
pub(crate) fn may(schema: &TableSchema, key: &IdentifyingKey) -> bool {
    let plain_key = |f: &SchemaField| {
        !f.json_text
            && match f.db_type {
                DbType::I16 | DbType::I32 | DbType::I64 | DbType::UUID => true,
                DbType::STRING => {
                    !matches!(f.text_typmod(), Some(TextTypmod::Bpchar(_))) && collation::of(&f.name, &schema.fields).is_binary()
                }
                _ => false,
            }
    };
    crate::core::row::table::write_runs_enabled()
        && !by_case(&schema.name)
        && !key.whole_row
        && !key.spelled.contains(&true)
        && !key.fields.is_empty()
        && key.fields.iter().all(plain_key)
        && !schema.special.is_special()
        && !schema.special.is_column_only()
        && schema.generated.iter().all(|g| g.is_deleted)
        && schema.json_columns.iter().all(|c| c.is_deleted)
        && !asked::may_ask(schema)
        && schema.fields.iter().all(|f| f.is_deleted || !nullable::is_hidden(&f.name) || nullable::is_flag(&f.name))
        && crate::core::session_zone::current().is_utc()
}

/// The rows of one statement, while its text is made.
pub(crate) struct Batch<'a> {
    schema: &'a TableSchema,
    key: Arc<[SchemaField]>,
    /// Of each row, its key as [`ByKey::of`] frames it.
    keys: Vec<Vec<u8>>,
    /// What the target's columns may be written after.
    qualifiers: Vec<String>,
    id: u64,
    values: Values,
}

impl<'a> Batch<'a> {
    /// Of a table for which [`may`] holds, by the literals of each row's key;
    /// `None` when one is not as such a key is written.
    pub(crate) fn of<'k>(
        schema: &'a TableSchema,
        table: &str,
        key: &IdentifyingKey,
        rows: impl Iterator<Item = &'k [String]>,
    ) -> Option<Self> {
        let mut keys = Vec::with_capacity(rows.size_hint().0);
        for literals in rows {
            if literals.len() != key.fields.len() {
                return None;
            }
            let mut framed = Vec::with_capacity(12 * literals.len());
            for (field, literal) in key.fields.iter().zip(literals) {
                frame(&mut framed, &stored(field, literal)?);
            }
            keys.push(framed);
        }
        Some(Batch {
            schema,
            key: key.fields.clone().into(),
            keys,
            qualifiers: sql_scan::relation_qualifiers(table, None),
            // Drawn, not counted: a client's own text beside the mark must
            // not be able to hold another column's.
            id: rand::random::<u64>(),
            values: Values::default(),
        })
    }

    /// Takes the values of `field`, one a row, each to be cast to `cast`, and
    /// gives the mark they are known by; `None`, and none is taken, when one
    /// is not a constant or plain arithmetic.
    pub(crate) fn take<'v>(&mut self, field: &SchemaField, cast: &str, values: impl Iterator<Item = &'v str>) -> Option<String> {
        if !self.may_hold(field) {
            return None;
        }
        let qualifiers: Vec<&str> = self.qualifiers.iter().map(String::as_str).collect();
        let fields = self.schema.fields.as_slice();
        let mut branches: ahash::HashMap<Vec<u8>, Expr> =
            ahash::HashMap::with_capacity_and_hasher(self.keys.len(), Default::default());
        let mut reads: Vec<SchemaField> = self.key.to_vec();
        let (mut wide, mut product, mut rows) = (false, false, 0usize);
        for (key, value) in self.keys.iter().zip(values) {
            let branch = branch(value, cast, &qualifiers, fields)?;
            for read in expr::columns_of(&branch) {
                if !reads.iter().any(|f| f.name == read.name) {
                    reads.push(read);
                }
            }
            wide |= expr::reads_wide_decimal(&branch, fields);
            product |= expr::numeric_product_or_quotient(&branch);
            // The first of two for one row, as a `CASE` takes it.
            branches.entry(key.clone()).or_insert(branch);
            rows += 1;
        }
        if rows != self.keys.len() {
            return None;
        }
        let sample = branches.values().next()?.clone();
        // (One type of them all, which the parser asks of a `CASE`.)
        let of = expr::static_type(&sample);
        if branches.values().any(|b| expr::static_type(b) != of || expr::yields_timestamp(b) != expr::yields_timestamp(&sample)) {
            return None;
        }
        let mark = format!("joined_batch_{}_{}_", self.id, self.values.0.len());
        self.values.0.push((mark.clone(), Arc::new(ByKey { key: self.key.clone(), branches, sample, reads, wide, product })));
        Some(mark)
    }

    /// What was taken; `None` when nothing was.
    pub(crate) fn finish(self) -> Option<Arc<Values>> {
        #[cfg(test)]
        {
            *TAKEN.lock().unwrap().entry(self.schema.name.clone()).or_insert(0) += self.values.0.len() * self.keys.len();
        }
        (!self.values.0.is_empty()).then(|| Arc::new(self.values))
    }

    /// Whether the column's assignment is only a value stored in it. A key's
    /// and a foreign key's is read by more than the write; a condition given
    /// to a boolean is parsed as one.
    fn may_hold(&self, field: &SchemaField) -> bool {
        let schema = self.schema;
        let is = |other: &String| other.eq_ignore_ascii_case(&field.name);
        matches!(
            field.db_type,
            DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::DECIMAL | DbType::STRING | DbType::BYTEA
                | DbType::UUID | DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP
        ) && !field.json_text
            && !field.is_unique
            && !schema.primary_key.as_ref().is_some_and(is)
            && !schema.unique_keys.iter().any(|k| !k.is_deleted && k.columns.iter().any(is))
            && !schema.foreign_keys.iter().any(|k| !k.is_deleted && k.columns.iter().any(is))
            && generated::expression_for(&field.name, &schema.generated).is_none()
    }
}

/// The bytes `field` holds for the value `literal` of a key, as
/// `IdentifyingKey::literals` or `plain_key_literal` writes it.
fn stored(field: &SchemaField, literal: &str) -> Option<Vec<u8>> {
    let literal = literal.trim();
    let text = || expr::is_one_literal(literal).then(|| value_codec::unquote_sql(literal));
    Some(match field.db_type {
        DbType::I16 => literal.parse::<i16>().ok()?.to_le_bytes().to_vec(),
        DbType::I32 => literal.parse::<i32>().ok()?.to_le_bytes().to_vec(),
        DbType::I64 => literal.parse::<i64>().ok()?.to_le_bytes().to_vec(),
        DbType::STRING => text()?.as_bytes().to_vec(),
        DbType::UUID => value_codec::parse_uuid(&text()?)?.to_vec(),
        _ => return None,
    })
}

/// What `CAST((value) AS cast)` is read as, the branch of a batch's `CASE`,
/// where `value` is a constant or arithmetic over constants and columns.
fn branch(value: &str, cast: &str, qualifiers: &[&str], schema: &[SchemaField]) -> Option<Expr> {
    let value = value.trim();
    if let Some(read) = constant(value, cast) {
        return Some(read);
    }
    let literal = value.eq_ignore_ascii_case("NULL") || expr::is_plain_number(value) || expr::is_one_literal(value);
    if literal {
        return expr::parse(&format!("CAST(({value}) AS {cast})"), schema).ok();
    }
    let value = sql_scan::strip_qualifiers(value, qualifiers);
    let read = expr::parse(&format!("CAST(({}) AS {cast})", value.trim()), schema).ok()?;
    plain(&read, schema).then_some(read)
}

/// [`branch`] of the constants most batches are of, without the parser.
fn constant(value: &str, cast: &str) -> Option<Expr> {
    let of = |bytes: Vec<u8>, db_type: DbType, target: DbType| {
        Some(Expr::Cast(Box::new(Expr::Literal { bytes, db_type }), target))
    };
    let whole = |target: DbType| {
        let digits = value.as_bytes();
        let plain = (1..=9).contains(&digits.len()) && digits.iter().all(u8::is_ascii_digit) && (digits.len() == 1 || digits[0] != b'0');
        of(value.parse::<i32>().ok().filter(|_| plain)?.to_le_bytes().to_vec(), DbType::I32, target)
    };
    match cast {
        "SMALLINT" => whole(DbType::I16),
        "INTEGER" => whole(DbType::I32),
        "BIGINT" => whole(DbType::I64),
        "TEXT" if expr::is_one_literal(value) => {
            of(value_codec::unquote_sql(value).as_bytes().to_vec(), DbType::STRING, DbType::STRING)
        }
        _ => None,
    }
}

/// Whether `read` calls nothing: constants and columns, cast and computed.
fn plain(read: &Expr, schema: &[SchemaField]) -> bool {
    let number = |t: &DbType| matches!(t, DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::DECIMAL);
    match read {
        Expr::Null | Expr::Literal { .. } => true,
        Expr::Column(f) => {
            schema.iter().any(|own| !own.is_deleted && own.write_order == f.write_order && own.name == f.name)
                && !nullable::is_hidden(&f.name)
                && (number(&f.db_type)
                    || f.db_type == DbType::STRING
                        && !f.json_text
                        && !matches!(f.text_typmod(), Some(TextTypmod::Bpchar(_)))
                        && collation::of(&f.name, schema).is_binary())
        }
        Expr::Cast(value, target) => (number(target) || *target == DbType::STRING) && plain(value, schema),
        Expr::NumericCast { value, .. } => plain(value, schema),
        Expr::Arith(a, _, b) | Expr::Concat(a, b) => plain(a, schema) && plain(b, schema),
        Expr::Coalesce(args) => args.iter().all(|a| plain(a, schema)),
        _ => false,
    }
}

/// Tables whose batches choose by a `CASE`: what a batch that does not is
/// compared with.
#[cfg(test)]
pub(crate) static BY_CASE: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// How many values each table was given so: a test's proof that it was.
#[cfg(test)]
pub(crate) static TAKEN: std::sync::Mutex<std::collections::BTreeMap<String, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
fn by_case(table: &str) -> bool {
    BY_CASE.lock().unwrap().iter().any(|t| t == table)
}

#[cfg(not(test))]
fn by_case(_: &str) -> bool {
    false
}

#[cfg(test)]
#[path = "joined_values_tests.rs"]
mod tests;

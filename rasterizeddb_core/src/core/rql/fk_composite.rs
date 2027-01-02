//! Composite foreign keys: the checks of a key over several columns, whose
//! values are compared as one tuple.
//!
//! A child row references the one parent row whose referenced columns hold
//! all of its key values at once. Checking each column on its own would
//! accept `(1, 2)` against parents `(1, 1)` and `(2, 2)`, and acting on each
//! column on its own would cascade a parent's delete into the children of
//! another parent sharing one of its values; so a composite key never goes
//! through the one-column paths (`ForeignKey::single` keeps it out of them)
//! and is handled here, with the same steps they take:
//!
//! - a child's check finds its parent as of now, takes the key-share lock
//!   on that parent's key (every key column's stored bytes, as one lock key,
//!   [`lock_key`]) and looks again under it;
//! - a parent's `DELETE` or key-moving `UPDATE` reads the tuples it removes
//!   through the statement's snapshot, locks each exclusively under the same
//!   name ([`lock_column`]), and then judges the referencing rows as of now.
//!
//! Probes are phrased as the queries the one-column paths phrase, with a
//! tuple's equalities joined by `AND` and tuples by `OR`.
//!
//! **MATCH SIMPLE** (the default): a row with any key column NULL references
//! nothing and is exempt. **MATCH FULL**: such a row must have every key
//! column NULL, else 23503. A parent tuple with a NULL in it is referenced by
//! no row under either.
//!
//! Only what a table with composite keys does reaches this module: a table
//! without one pays the `is_composite` test of each key on the paths it
//! already walked.

use super::*;
use crate::core::rql::foreign_key::ForeignKey;

/// A boxed future of this module's entry points.
pub(super) type Boxed<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// The lock name of a composite key's referenced columns: their names in
/// key order, joined by a byte no name holds. The child's check and the
/// parent's `DELETE` and `UPDATE` all take a key's locks under it.
pub(super) fn lock_column(parent_columns: &[String]) -> String {
    let mut out = String::from("\u{1f}");
    for (i, column) in parent_columns.iter().enumerate() {
        if i > 0 {
            out.push('\u{1f}');
        }
        out.push_str(&column.to_ascii_lowercase());
    }
    out
}

/// The lock key of one parent tuple: each key column's stored bytes, length
/// first, in key order.
pub(super) fn lock_key(cells: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(cells.iter().map(|c| c.len() + 4).sum());
    for cell in cells {
        out.extend_from_slice(&(cell.len() as u32).to_le_bytes());
        out.extend_from_slice(cell);
    }
    out
}

/// A [`lock_key`] with each cell as what `=` compares it by, the columns
/// being of `types`; as it is when it cannot be read as one.
fn lock_key_by_value(key: &[u8], types: &[crate::core::db_type::DbType]) -> Vec<u8> {
    let read = || -> Option<Vec<Vec<u8>>> {
        let (mut at, mut cells) = (0usize, Vec::with_capacity(types.len()));
        for ty in types {
            let len = u32::from_le_bytes(key.get(at..at + 4)?.try_into().ok()?) as usize;
            at += 4;
            cells.push(crate::core::value_codec::equality_key(ty, key.get(at..at + len)?).into_owned());
            at += len;
        }
        (at == key.len()).then_some(cells)
    };
    read().map_or_else(|| key.to_vec(), |cells| lock_key(&cells))
}

/// Which of `change`'s old keys no row of `parent_table` holds the value of
/// now. `present`: the keys as stored that its rows hold, of those asked
/// for. A key spelled otherwise by its update (1.0 set to 1.00) is not gone.
pub(super) fn values_gone(
    database: &Arc<Database>,
    parent_table: &str,
    change: &KeyChange,
    present: &std::collections::HashSet<Vec<u8>>,
) -> Vec<bool> {
    let single = change.columns.is_empty();
    let names: Vec<&str> =
        if single { vec![change.column.as_str()] } else { change.columns.iter().map(String::as_str).collect() };
    let types: Option<Vec<crate::core::db_type::DbType>> = database.schema_view(parent_table).and_then(|view| {
        let fields = &view.schema().fields;
        names
            .iter()
            .map(|name| {
                fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)).map(|f| f.db_type.clone())
            })
            .collect()
    });
    // Most keys have one form per value: their bytes answer it.
    let types = types.filter(|types| types.iter().any(crate::core::value_codec::needs_equality_key));
    let Some(types) = types else {
        return change.old_stored.iter().map(|k| !present.contains(k)).collect();
    };
    let by_value = |key: &[u8]| -> Vec<u8> {
        if single {
            crate::core::value_codec::equality_key(&types[0], key).into_owned()
        } else {
            lock_key_by_value(key, &types)
        }
    };
    let held: std::collections::HashSet<Vec<u8>> = present.iter().map(|k| by_value(k)).collect();
    change.old_stored.iter().map(|k| !held.contains(&by_value(k))).collect()
}

/// `(a = 1 AND b = 2) OR (a = 3 AND b = 4)`: rows holding one of `tuples`
/// in `columns`.
pub(super) fn tuple_predicate(columns: &[String], tuples: &[Vec<String>]) -> String {
    let one = |tuple: &Vec<String>| {
        columns
            .iter()
            .zip(tuple)
            .map(|(column, value)| format!("{column} = {value}"))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    match tuples {
        [tuple] => one(tuple),
        _ => tuples.iter().map(|t| format!("({})", one(t))).collect::<Vec<_>>().join(" OR "),
    }
}

/// Up to so many keys a row group's filter is asked for each.
#[cfg(feature = "columnar")]
const ASKED_OF_GROUPS: usize = 64;

/// Whether two values of `field` are equal exactly when their bytes are, to
/// a foreign key as to a unique one.
#[cfg(feature = "columnar")]
fn one_spelling(field: &crate::core::row::schema::SchemaField) -> bool {
    use crate::core::db_type::DbType;
    matches!(field.db_type, DbType::I16 | DbType::I32 | DbType::I64 | DbType::DATE | DbType::UUID | DbType::STRING)
        && !matches!(field.text_typmod(), Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(_)))
        && crate::core::rql::collation::companion_of(&field.name).is_none()
}

/// The rows of column-only `table` holding one of `tuples` (a literal per
/// field of `fields`), each as those fields' stored bytes, deduplicated and
/// as of now, for `tuples_now_fut` and `referenced_values_now`: such a
/// table's rows are in its row groups and in its row files, and a scan reads
/// the one or the other. A group none of whose numbers is wanted is not read.
#[cfg(feature = "columnar")]
pub(super) async fn keys_in_columns(
    table: &crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>,
    fields: &[crate::core::row::schema::SchemaField],
    tuples: &[Vec<String>],
    tx: TxId,
    limit: Option<u64>,
) -> Result<Vec<Vec<Vec<u8>>>, String> {
    use crate::core::columnar::{store, types};
    let by_value = |cells: &[Vec<u8>]| -> Vec<u8> {
        let keys: Vec<Vec<u8>> =
            fields.iter().zip(cells).map(|(f, c)| crate::core::value_codec::equality_key(&f.db_type, c).into_owned()).collect();
        lock_key(&keys)
    };
    let mut wanted: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::with_capacity(tuples.len());
    // Between which numbers the first field's are.
    let class = fields.first().map(store::class_for);
    let mut within: Option<(i128, i128)> = None;
    let mut numbers = true;
    // The few keys of a row being written are asked of each group first.
    let mut few: Vec<Vec<Vec<u8>>> = Vec::new();
    'tuples: for tuple in tuples {
        let mut cells = Vec::with_capacity(fields.len());
        for (field, literal) in fields.iter().zip(tuple) {
            let literal = literal.trim();
            // No key is NULL, and an empty text is stored as no bytes too.
            if literal.eq_ignore_ascii_case("NULL") {
                continue 'tuples;
            }
            let encoded = crate::core::rql::lexer_ir::encode_column_value(literal, field, &table.schema.type_modifiers)
                .map(|block| block.into_slice().to_vec());
            // An encoder's refusal is this probe's only, never a later
            // statement's reason.
            let _ = crate::core::rql::lexer_ir::take_refusal();
            let Some(bytes) = encoded else {
                return Err(format!("the key value {literal} is no value of column \"{}\"", field.name));
            };
            cells.push(bytes);
        }
        if let (Some(types::Class::Int { width, signed, big_endian }), Some(first)) = (class, cells.first())
            && first.len() == usize::from(width)
        {
            let v = types::to_int(first, width, signed, big_endian);
            within = Some(within.map_or((v, v), |(lo, hi)| (lo.min(v), hi.max(v))));
        } else {
            numbers = false;
        }
        wanted.insert(by_value(&cells));
        if tuples.len() <= ASKED_OF_GROUPS {
            few.push(cells);
        }
    }
    let mut out = Vec::new();
    if wanted.is_empty() {
        return Ok(out);
    }
    let key = with_flags(fields, &table.schema.fields);
    let seen = table.visibility_now_for(tx);
    let mut found: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut rows = store::stored::AllRows::new(table, &seen, fields, within.filter(|_| numbers)).await.map_err(|e| e.to_string())?;
    if !few.is_empty() && fields.iter().all(one_spelling) {
        rows.only_with(&few).await.map_err(|e| e.to_string())?;
    }
    while let Some(some) = rows.next().await.map_err(|e| e.to_string())? {
        for row in &some {
            let cells: Option<Vec<Vec<u8>>> = key_values(row, &key).into_iter().map(|v| v.map(<[u8]>::to_vec)).collect();
            let Some(cells) = cells else { continue };
            if wanted.contains(&by_value(&cells)) && found.insert(lock_key(&cells)) {
                out.push(cells);
                if limit.is_some_and(|k| out.len() as u64 >= k) {
                    return Ok(out);
                }
            }
        }
    }
    Ok(out)
}

/// A key's columns, each with its NULL companion.
#[cfg(feature = "columnar")]
type FlaggedKey = Vec<(crate::core::row::schema::SchemaField, Option<crate::core::row::schema::SchemaField>)>;

#[cfg(feature = "columnar")]
fn with_flags(fields: &[crate::core::row::schema::SchemaField], schema: &[crate::core::row::schema::SchemaField]) -> FlaggedKey {
    fields.iter().map(|f| (f.clone(), crate::core::rql::nullable::flag_field(&f.name, schema).cloned())).collect()
}

/// The stored bytes of each of `key`'s columns in `row`, `None` for a NULL.
#[cfg(feature = "columnar")]
fn key_values<'r>(
    row: &'r crate::core::row::row::Row,
    key: &[(crate::core::row::schema::SchemaField, Option<crate::core::row::schema::SchemaField>)],
) -> Vec<Option<&'r [u8]>> {
    let cell = |write_order: u64| row.columns.iter().find(|c| u64::from(c.schema_id) == write_order);
    key.iter()
        .map(|(field, flag)| {
            let null = flag
                .as_ref()
                .is_some_and(|f| cell(f.write_order).is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice())));
            let held = cell(field.write_order).filter(|c| !null && c.column_type != crate::core::db_type::DbType::NULL);
            held.map(|c| c.data.into_slice())
        })
        .collect()
}

/// `existing_rows_break_foreign_key` for column-only `table`, whose rows are
/// not all in its row files: each distinct key of them probed, some at a
/// time.
#[cfg(feature = "columnar")]
pub(super) async fn columns_break_foreign_key(
    database: &Arc<Database>,
    table: &crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>,
    fk: &ForeignKey,
    visibility: &crate::core::mvcc::Visibility,
    tx: TxId,
) -> Result<Option<String>, String> {
    let name = table.schema.name.clone();
    let fields = key_fields(&table.schema.fields, &fk.columns, &name)?;
    let key = with_flags(&fields, &table.schema.fields);
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut pending: Vec<Vec<String>> = Vec::new();
    let mut rows =
        crate::core::columnar::store::stored::AllRows::new(table, visibility, &fields, None).await.map_err(|e| e.to_string())?;
    loop {
        let some = rows.next().await.map_err(|e| e.to_string())?;
        for row in some.iter().flatten() {
            let values = key_values(row, &key);
            let nulls = values.iter().filter(|v| v.is_none()).count();
            if nulls > 0 {
                // MATCH SIMPLE: a row with a NULL key column references
                // nothing. MATCH FULL: only a row with all of them NULL.
                if fk.match_full && nulls < values.len() {
                    return Ok(Some(match_full_violation(&name, fk)));
                }
                continue;
            }
            let cells: Vec<Vec<u8>> = values.iter().map(|v| v.unwrap_or_default().to_vec()).collect();
            let seen_key = lock_key(&cells);
            if seen.contains(&seen_key) {
                continue;
            }
            if seen.len() >= VALIDATION_SEEN_CAP {
                seen.clear();
            }
            seen.insert(seen_key);
            pending.push(fields.iter().zip(&cells).map(|(f, c)| key_literal(f, c)).collect::<Result<Vec<String>, String>>()?);
        }
        if pending.len() >= REFERENCED_PROBE_CHUNK || some.is_none() {
            let broken = if fk.is_composite() {
                Box::pin(first_tuple_without_parent(database, &name, fk, &pending, tx)).await?
            } else {
                let literals: Vec<String> = pending.iter().flatten().cloned().collect();
                Box::pin(first_value_without_parent(database, &name, fk, &literals, tx)).await?
            };
            if broken.is_some() {
                return Ok(broken);
            }
            pending.clear();
        }
        if some.is_none() {
            return Ok(None);
        }
    }
}

/// How many tuples one probe carries: the one-column probe's literal count,
/// spread over the columns.
fn chunk_for(columns: usize) -> usize {
    (REFERENCED_PROBE_CHUNK / columns.max(1)).max(1)
}

/// The live fields `columns` name in `fields`, in that order.
fn key_fields(
    fields: &[crate::core::row::schema::SchemaField],
    columns: &[String],
    table: &str,
) -> Result<Vec<crate::core::row::schema::SchemaField>, String> {
    columns
        .iter()
        .map(|column| {
            fields
                .iter()
                .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))
                .cloned()
                .ok_or_else(|| format!("column \"{column}\" of relation \"{table}\" does not exist"))
        })
        .collect()
}

/// The rows of `table_name` holding one of `tuples` (a literal per column of
/// `columns`), each as its key columns' stored bytes in `columns` order,
/// deduplicated — read **as of now** on `tx`'s behalf, as
/// `referenced_values_now` reads a one-column key's, and for the same
/// reason: a foreign key's question is about what is committed (and `tx`'s
/// own writes), never about an older snapshot.
///
/// A partitioned table is read under one as-of-now snapshot, only in the
/// partitions the tuples' keys hash to when `columns` hold every partition
/// key column ([`tuple_key_ranges`]: each tuple routed by the bytes an
/// insert of it stores and routes by). Otherwise the parent side
/// ([`KeySide::Parent`]) is refused, never read everywhere or skipped (the
/// declaration rule makes the referenced columns cover the key, so only a
/// record written behind the DDL gets there), and the child side reads every
/// partition the predicate does not rule out: the question there is whether
/// any row anywhere references the tuples.
async fn tuples_now_fut(
    database: &Arc<Database>,
    table_name: &str,
    columns: &[String],
    tuples: &[Vec<String>],
    tx: TxId,
    limit: Option<u64>,
    side: KeySide,
) -> Result<Vec<Vec<Vec<u8>>>, String> {
    let Some(relation) = database.relation_for_check(table_name, owner(), TableMode::AccessShare).await? else {
        return Err(format!("relation \"{}\" does not exist", table_name));
    };
    if let crate::core::database::Relation::Plain(table) = &relation {
        // A shell with no partitioned table behind it holds no rows: its
        // data calls refuse, which is the error, never an empty answer.
        table.data().map_err(|e| e.to_string())?;
    }
    // A declared parent's rows are its partitions' (`referenced_values_now`).
    if side == KeySide::Parent
        && crate::core::rql::declared_partitions::may_be_a_parent(database, table_name)
        && let Some(partitions) =
            crate::core::rql::declared_partitions::holding(database, table_name, columns, tuples, tx).await?
    {
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        let mut out = Vec::new();
        for (partition, which) in partitions {
            let tuples: Vec<Vec<String>> = which.into_iter().map(|i| tuples[i].clone()).collect();
            let found = tuples_now(database, &partition, columns, &tuples, tx, limit, side).await?;
            out.extend(found.into_iter().filter(|cells| seen.insert(lock_key(cells))));
            if limit.is_some_and(|k| out.len() as u64 >= k) {
                break;
            }
        }
        return Ok(out);
    }
    let schema = &relation.schema().fields;
    let fields = key_fields(schema, columns, table_name)?;
    #[cfg(feature = "columnar")]
    if let crate::core::database::Relation::Plain(table) = &relation
        && table.schema.special.is_column_only()
    {
        return keys_in_columns(table, &fields, tuples, tx, limit).await;
    }
    let names: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
    let requested = crate::core::rql::join::fetch_for(&fields, schema);
    let all_fields = schema.to_vec();
    // Where each partition key level is among `fields`, leading level first.
    let key_at: Option<Vec<usize>> = match &relation {
        crate::core::database::Relation::Partitioned(pt) => {
            let spec = pt.spec().map_err(|e| e.to_string())?;
            let at: Option<Vec<usize>> = spec
                .levels()
                .iter()
                .map(|level| fields.iter().position(|f| f.write_order == u64::from(level.write_order)))
                .collect();
            if at.is_none() && side == KeySide::Parent {
                return Err(format!(
                    "a foreign key referencing ({}) of partitioned table \"{}\" cannot be checked: its partition \
                     key is ({}), so the check would read every partition; this is not supported",
                    names.join(", "),
                    table_name,
                    pt.key_columns().map_err(|e| e.to_string())?.join(", ")
                ));
            }
            at
        }
        crate::core::database::Relation::Plain(_) => None,
    };

    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut out = Vec::new();
    for chunk in tuples.chunks(chunk_for(columns.len())) {
        let predicate = tuple_predicate(&names, chunk);
        // The constant fold works on a statement, so it is given one.
        let statement =
            fold_where_constants(&format!("SELECT {} FROM {} WHERE {}", names.join(", "), table_name, predicate));
        let Some(where_at) = crate::core::rql::join::find_keyword(&statement, "WHERE", 0) else {
            return Err("the probe lost its WHERE clause".to_string());
        };
        let raw = statement[where_at + "WHERE".len()..].trim();
        let rewritten = crate::core::tokenizer::predicate_rewrite::rewrite_where(raw, schema)?;
        let mut predicate_fields: Vec<crate::core::row::schema::SchemaField> = Vec::new();
        for name in crate::core::rql::lexer_query::extract_where_columns(&rewritten, schema) {
            if let Some(f) = schema.iter().find(|f| f.name == name) {
                predicate_fields.push(f.clone());
            }
        }
        let query_fetch = crate::core::rql::join::fetch_for(&predicate_fields, schema);
        let rows = match &relation {
            crate::core::database::Relation::Plain(table) => table
                .query_row_with_visibility(
                    &rewritten,
                    &all_fields,
                    query_fetch,
                    requested.clone(),
                    limit,
                    None,
                    table.visibility_now_for(tx),
                )
                .await
                .map_err(|e| e.to_string())?,
            crate::core::database::Relation::Partitioned(pt) => {
                // The snapshot first, then the partitions (§4.4's order).
                let visibility = pt.visibility_now_for(tx);
                #[cfg(test)]
                super::fk_probe_hooks::note(table_name, side);
                let ranges = key_at.as_deref().and_then(|at| tuple_key_ranges(pt, &fields, at, chunk));
                let source = match ranges {
                    Some(ranges) => {
                        crate::core::rql::row_source::RowSource::partitioned_in(pt.clone(), &ranges, visibility)
                    }
                    None => {
                        if key_at.is_some() {
                            // A value that encodes as no key of its column
                            // (`7.5` for a BIGINT): read where the predicate
                            // may match, as a plain table's scan decides.
                            warn!(
                                "foreign key probe of partitioned table {table_name} is routed on its predicate: a \
                                 value in ({predicate}) is no key of its type"
                            );
                        }
                        crate::core::rql::row_source::RowSource::partitioned_with(pt.clone(), &rewritten, visibility)
                    }
                };
                source
                    .map_err(|e| e.to_string())?
                    .query_rows(&rewritten, &all_fields, query_fetch, requested.clone(), limit, None, tx)
                    .await
                    .map_err(|e| e.to_string())?
            }
        };
        for row in &rows {
            let mut cells = Vec::with_capacity(fields.len());
            for field in &fields {
                match row.columns.iter().find(|c| u64::from(c.schema_id) == field.write_order) {
                    Some(cell) => cells.push(cell.data.into_slice().to_vec()),
                    None => break,
                }
            }
            if cells.len() == fields.len() && seen.insert(lock_key(&cells)) {
                out.push(cells);
            }
        }
        if limit.is_some_and(|k| out.len() as u64 >= k) {
            break;
        }
    }
    Ok(out)
}

/// The point range of each of `tuples` on partitioned table `pt`, whose key
/// level `i` is `fields[key_at[i]]`: each key value encoded as an `INSERT`
/// of it into that column stores it (`lexer_ir::encode_column_value`, the
/// one encoder: casts, signs, quoted strings, UUIDs), so routed by the bytes
/// its row was routed by (`keyed_range`), as `parent_key_ranges` routes a
/// one-column key's values. `None` when a value does not encode as a key of
/// its column, or the key changed under the caller: the caller then routes
/// on the predicate, never skipping a partition that may hold the tuple.
fn tuple_key_ranges(
    pt: &crate::core::partition::table::PartitionedTable,
    fields: &[crate::core::row::schema::SchemaField],
    key_at: &[usize],
    tuples: &[Vec<String>],
) -> Option<Vec<crate::core::partition::PointRange>> {
    let modifiers = &pt.shell().schema.type_modifiers;
    tuples
        .iter()
        .map(|tuple| {
            let mut levels = Vec::with_capacity(key_at.len());
            for &at in key_at {
                let field = &fields[at];
                let encoded = crate::core::rql::lexer_ir::encode_column_value(tuple.get(at)?.trim(), field, modifiers);
                // An encoder's refusal is this probe's only, never a later
                // statement's reason.
                let _ = crate::core::rql::lexer_ir::take_refusal();
                let bytes = encoded?.into_slice().to_vec();
                // An empty block is a NULL, which no key is.
                if bytes.is_empty() {
                    return None;
                }
                levels.push((u32::try_from(field.write_order).ok()?, field.db_type.clone(), bytes));
            }
            pt.keyed_range(pt.uid(), &levels)
        })
        .collect()
}

/// The distinct tuples of `columns` in the rows `where_clause` (engine form,
/// the statement's own) matches under `visibility`, with no key column NULL:
/// each as its lock key and its literals. What a parent's `DELETE` is about
/// to remove, read through the snapshot it then scans with.
async fn tuples_as_of_fut(
    target: &crate::core::database::Relation,
    columns: &[String],
    where_clause: &str,
    query_row_fetch: &crate::core::row::row::RowFetch,
    visibility: &crate::core::mvcc::Visibility,
    tx: TxId,
) -> Result<Vec<(Vec<u8>, Vec<String>)>, String> {
    let schema = &target.schema().fields;
    let fields = key_fields(schema, columns, &target.schema().name)?;
    let flags: Vec<Option<crate::core::row::schema::SchemaField>> = fields
        .iter()
        .map(|f| crate::core::rql::nullable::flag_field(&f.name, schema).cloned())
        .collect();
    let wanted: Vec<crate::core::row::schema::SchemaField> =
        fields.iter().cloned().chain(flags.iter().flatten().cloned()).collect();
    let requested = crate::core::rql::join::fetch_for(&wanted, schema);
    let rows = relation_rows_as_of(
        target,
        where_clause,
        &schema.to_vec(),
        query_row_fetch.clone(),
        requested,
        visibility,
        tx,
    )
    .await?;
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut out = Vec::new();
    for row in &rows {
        if let Some(tuple) = row_tuple(row, &fields, &flags)? {
            let key = lock_key(&tuple.iter().map(|(bytes, _)| bytes.clone()).collect::<Vec<_>>());
            if seen.insert(key.clone()) {
                out.push((key, tuple.into_iter().map(|(_, literal)| literal).collect()));
            }
        }
    }
    Ok(out)
}

/// A row's key tuple, `(stored bytes, literal)` per column, or `None` when
/// a key column is NULL or not in the row.
fn row_tuple(
    row: &crate::core::row::row::Row,
    fields: &[crate::core::row::schema::SchemaField],
    flags: &[Option<crate::core::row::schema::SchemaField>],
) -> Result<Option<Vec<(Vec<u8>, String)>>, String> {
    let mut tuple = Vec::with_capacity(fields.len());
    for (field, flag) in fields.iter().zip(flags) {
        let cell = |write_order: u64| row.columns.iter().find(|c| u64::from(c.schema_id) == write_order);
        if let Some(f) = flag
            && cell(f.write_order).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0)
        {
            return Ok(None);
        }
        let Some(value) = cell(field.write_order) else {
            return Ok(None);
        };
        if value.column_type == crate::core::db_type::DbType::NULL {
            return Ok(None);
        }
        let bytes = value.data.into_slice();
        tuple.push((bytes.to_vec(), key_literal(field, bytes)?));
    }
    Ok(Some(tuple))
}

/// PostgreSQL's 23503 for a child tuple with no parent.
pub(super) fn violation(table: &str, fk: &ForeignKey, values: &[String]) -> String {
    format!(
        "insert or update on table \"{}\" violates foreign key constraint \"{}\": key ({})=({}) is not present in \
         table \"{}\"",
        table,
        fk.name,
        fk.column_list(),
        values.iter().map(|v| key_display(v)).collect::<Vec<_>>().join(", "),
        fk.parent_table
    )
}

/// PostgreSQL's 23503 for a `MATCH FULL` key given some NULLs and some not.
pub(super) fn match_full_violation(table: &str, fk: &ForeignKey) -> String {
    format!(
        "insert or update on table \"{}\" violates foreign key constraint \"{}\": MATCH FULL does not allow mixing \
         of null and nonnull key values",
        table, fk.name
    )
}

/// What a row's key values `values` (a literal per key column, `NULL` for
/// none) ask of `fk`: `Ok(None)` when the row references nothing (MATCH
/// SIMPLE with a NULL, or every column NULL), `Err` for a MATCH FULL mix,
/// else the values.
pub(super) fn referenced_values<'v>(
    table: &str,
    fk: &ForeignKey,
    values: &'v [String],
) -> Result<Option<&'v [String]>, String> {
    let nulls = values.iter().filter(|v| v.trim().eq_ignore_ascii_case("NULL")).count();
    if nulls == 0 {
        return Ok(Some(values));
    }
    if fk.match_full && nulls < values.len() {
        return Err(match_full_violation(table, fk));
    }
    Ok(None)
}

/// The child side: `fk`, a composite key of `table_name` (`schema`, the
/// child's), holds for a row whose key columns are `values`, a literal per
/// column in key order.
///
/// The three steps of `check_foreign_keys_of`, on the tuple: found as of
/// now, its key-share lock taken, found again under the lock. A table's key
/// onto itself whose parent the statement may yet write is asked again at
/// the statement's end (`defer_self_reference`).
async fn check_child_row_fut(
    database: &Arc<Database>,
    schema: Option<&crate::core::row::schema::TableSchema>,
    table_name: &str,
    fk: &ForeignKey,
    values: &[String],
    tx: TxId,
) -> Result<(), String> {
    use crate::core::rql::declared_partitions;
    if declared_partitions::is_moving(database, table_name) {
        return Ok(());
    }
    let onto_the_parent = declared_partitions::onto_the_parent(database, table_name, fk, tx).await?;
    let fk = onto_the_parent.as_ref().unwrap_or(fk);
    // A deferred key waits for COMMIT, its MATCH FULL rule too
    // (`deferred_constraints`).
    if fk.deferral.deferrable() && crate::core::rql::deferred_constraints::defer(database, tx, table_name, fk) {
        return Ok(());
    }
    let Some(values) = referenced_values(table_name, fk, values)? else {
        return Ok(());
    };
    if !database.has_table(&fk.parent_table) {
        return Err(format!(
            "foreign key \"{}\" references relation \"{}\", which does not exist",
            fk.name, fk.parent_table
        ));
    }
    let unchecked = |e: String| format!("foreign key \"{}\" could not be checked: {}", fk.name, e);
    // Each value at its parent column's type (P4 round 3): one that type
    // cannot hold unchanged equals no parent.
    let mut probe = Vec::with_capacity(values.len());
    for (at, literal) in values.iter().enumerate() {
        let coerced = match schema.and_then(|child| fk_key_fields(database, child, fk, at)) {
            Some(((child, child_mods), (parent, parent_mods))) => {
                coerce_key_literal(literal, &child, &child_mods, &parent, &parent_mods)
            }
            None => Some(literal.clone()),
        };
        match coerced {
            Some(value) => probe.push(value),
            None => return Err(violation(table_name, fk, values)),
        }
    }
    let pairs = || -> Vec<(String, String)> { fk.columns.iter().cloned().zip(values.iter().cloned()).collect() };
    let deferred = || {
        let deferred = defer_self_reference(database, schema, table_name, fk, pairs());
        if deferred {
            database.transactions.forbid_in_place(tx);
        }
        deferred
    };
    let probes = std::slice::from_ref(&probe);
    let found = tuples_now(database, &fk.parent_table, &fk.parent_columns, probes, tx, Some(1), KeySide::Parent)
        .await
        .map_err(unchecked)?;
    let Some(key) = found.into_iter().next() else {
        if deferred() {
            return Ok(());
        }
        return Err(violation(table_name, fk, values));
    };
    acquire_referenced_waiting(
        database,
        &fk.parent_table,
        &lock_column(&fk.parent_columns),
        &lock_key(&key),
        tx,
        crate::core::rql::row_lock::LockStrength::Share,
    )
    .await?;
    let still = tuples_now(database, &fk.parent_table, &fk.parent_columns, probes, tx, Some(1), KeySide::Parent)
        .await
        .map_err(unchecked)?;
    if still.is_empty() {
        if deferred() {
            return Ok(());
        }
        return Err(violation(table_name, fk, values));
    }
    Ok(())
}

/// Parent tuples (literals of `fk`'s referenced columns) at the child's
/// column types, index for index: `None` for a tuple no child value can
/// equal (a value its child column's type cannot hold unchanged).
pub(super) fn parent_tuples_for_child(
    database: &Arc<Database>,
    child_table: &str,
    fk: &ForeignKey,
    tuples: &[Vec<String>],
) -> Vec<Option<Vec<String>>> {
    let view = database.schema_view(child_table);
    let fields: Vec<Option<_>> = (0..fk.columns.len())
        .map(|at| view.as_ref().and_then(|view| fk_key_fields(database, view.schema(), fk, at)))
        .collect();
    tuples
        .iter()
        .map(|tuple| {
            tuple
                .iter()
                .enumerate()
                .map(|(at, literal)| match &fields[at] {
                    Some(((child, child_mods), (parent, parent_mods))) => {
                        coerce_key_literal(literal, parent, parent_mods, child, child_mods)
                    }
                    None => Some(literal.clone()),
                })
                .collect::<Option<Vec<String>>>()
        })
        .collect()
}

/// Whether any row of `child_table` references one of `tuples` (child-typed
/// literals of `fk`'s columns), as of now.
async fn referenced_by_child_fut(
    database: &Arc<Database>,
    child_table: &str,
    fk: &ForeignKey,
    tuples: &[Vec<String>],
    tx: TxId,
) -> Result<bool, String> {
    if tuples.is_empty() {
        return Ok(false);
    }
    let found = tuples_now(database, child_table, &fk.columns, tuples, tx, Some(1), KeySide::Child)
        .await
        .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
    Ok(!found.is_empty())
}

/// PostgreSQL's 23503 for a parent change a child still references.
pub(super) fn parent_violation(parent_table: &str, fk: &ForeignKey, child_table: &str) -> String {
    format!(
        "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
        parent_table, fk.name, child_table
    )
}

/// The refusal of a parent change by `fk`'s action `action`, `NO ACTION` or
/// `RESTRICT`: PostgreSQL gives the second a code (23001) and words of its
/// own. `found` is the key of a row of `child_table` that references it, a
/// stored value per column of the key; one that cannot be shown is left out.
pub(super) fn refused_by(
    database: &Arc<Database>,
    parent_table: &str,
    fk: &ForeignKey,
    child_table: &str,
    action: crate::core::rql::foreign_key::ReferentialAction,
    found: &[Vec<u8>],
) -> String {
    let restrict = action == crate::core::rql::foreign_key::ReferentialAction::Restrict;
    let mut message = if restrict {
        format!(
            "update or delete on table \"{}\" violates RESTRICT setting of foreign key constraint \"{}\" on table \"{}\"",
            parent_table, fk.name, child_table
        )
    } else {
        parent_violation(parent_table, fk, child_table)
    };
    // A column compared without case is known by its companion's folded
    // value alone, which is not what the client wrote.
    let folded = fk.columns.iter().any(|c| crate::core::rql::collation::companion_of(c.trim_matches('"')).is_some());
    let shown = (!folded && found.len() == fk.columns.len())
        .then(|| database.schema_view(child_table))
        .flatten()
        .and_then(|view| {
            let fields = key_fields(&view.schema().fields, &fk.columns, child_table).ok()?;
            fields
                .iter()
                .zip(found)
                .map(|(field, bytes)| key_literal(field, bytes).ok().map(|v| key_display(&v)))
                .collect::<Option<Vec<String>>>()
        });
    if let Some(shown) = shown {
        message.push_str(&format!(
            ": key ({})=({}) is {}referenced from table \"{}\"",
            fk.parent_column_list(),
            shown.join(", "),
            if restrict { "" } else { "still " },
            child_table
        ));
    }
    message
}

/// Refuses a parent change while a row of `child_table` references one of
/// `tuples` (child-typed literals of `fk`'s columns), as of now.
pub(super) fn refuse_referenced<'a>(
    database: &'a Arc<Database>,
    parent_table: &'a str,
    fk: &'a ForeignKey,
    child_table: &'a str,
    action: crate::core::rql::foreign_key::ReferentialAction,
    tuples: &'a [Vec<String>],
    tx: TxId,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(async move {
        if tuples.is_empty() {
            return Ok(());
        }
        let found = tuples_now(database, child_table, &fk.columns, tuples, tx, Some(1), KeySide::Child)
            .await
            .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
        match found.first() {
            Some(key) => Err(refused_by(database, parent_table, fk, child_table, action, key)),
            None => Ok(()),
        }
    })
}

/// `ON DELETE` of composite key `fk` (on `child_table`) for the tuples a
/// `DELETE` from `parent_table` removes, already locked by the caller
/// (`child_tuples`, at the child's types): `NO ACTION` and `RESTRICT` refuse
/// while a child references one; `CASCADE` deletes the referencing rows;
/// `SET NULL` and `SET DEFAULT` set the key's columns (or the ones the action
/// lists). The actions run as statements in the delete's transaction, and
/// what they lead to joins the queue (`KeyAction`); afterwards, anything still
/// referencing a deleted tuple as of now is refused, as the one-column path
/// refuses it.
#[allow(clippy::too_many_arguments)]
async fn on_delete_fut(
    database: &Arc<Database>,
    parent_table: &str,
    child_table: &str,
    fk: &ForeignKey,
    child_tuples: Vec<Vec<String>>,
    depth: usize,
    tx: TxId,
) -> Result<(), String> {
    use crate::core::rql::foreign_key::ReferentialAction;
    if child_tuples.is_empty() {
        return Ok(());
    }
    if fk.on_delete.blocks() {
        return refuse_referenced(database, parent_table, fk, child_table, fk.on_delete, &child_tuples, tx).await;
    }
    // Left to the listener when the child has triggers for it, as the
    // one-column path leaves it (`triggers::holding`).
    let event = match fk.on_delete {
        ReferentialAction::Cascade => crate::core::rql::triggers::Event::Delete,
        _ => crate::core::rql::triggers::Event::Update,
    };
    if crate::core::rql::triggers::is_holding()
        && Box::pin(crate::core::rql::triggers::holds(database, child_table, event, tx)).await?
    {
        let (child, columns) = held_names(child_table, &fk.columns);
        let (_, written) = held_names(child_table, fk.on_delete_set_columns());
        let value = if fk.on_delete == ReferentialAction::SetNull { "NULL" } else { "DEFAULT" };
        let set = written.iter().map(|c| format!("{c} = {value}")).collect::<Vec<_>>().join(", ");
        for chunk in child_tuples.chunks(chunk_for(fk.columns.len())) {
            let predicate = tuple_predicate(&columns, chunk);
            crate::core::rql::triggers::hold(crate::core::rql::triggers::HeldAction {
                statement: match fk.on_delete {
                    ReferentialAction::Cascade => format!("DELETE FROM {child} WHERE {predicate}"),
                    _ => format!("UPDATE {child} SET {set} WHERE {predicate}"),
                },
                rows: format!("{child} WHERE {predicate}"),
                to_default: fk.on_delete == ReferentialAction::SetDefault,
                parent: parent_table.to_string(),
                child: child_table.to_string(),
                fk: fk.clone(),
                keys: chunk.to_vec(),
            });
        }
        return Ok(());
    }
    let set = |columns: &[String], value: &dyn Fn(&str) -> String| {
        columns
            .iter()
            .map(|c| {
                let column = crate::core::rql::collation::base_of_key(c);
                format!("{column} = {}", value(&column))
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    for chunk in child_tuples.chunks(chunk_for(fk.columns.len())) {
        let predicate = tuple_predicate(&fk.columns, chunk);
        let statement = match fk.on_delete {
            ReferentialAction::Cascade => format!("DELETE FROM {child_table} WHERE {predicate}"),
            ReferentialAction::SetNull => {
                format!("UPDATE {child_table} SET {} WHERE {predicate}", set(fk.on_delete_set_columns(), &|_| "NULL".to_string()))
            }
            ReferentialAction::SetDefault => format!(
                "UPDATE {child_table} SET {} WHERE {predicate}",
                set(fk.on_delete_set_columns(), &|c| default_literal_for(database, child_table, c))
            ),
            // The blocking actions returned above.
            _ => return Ok(()),
        };
        if let Err(e) = run_action(database, fk, child_table, &statement, depth, tx).await {
            // The declared default is itself one of the deleted tuples, which
            // the child's own check finds gone.
            let default_gone = fk.on_delete == ReferentialAction::SetDefault
                && fk.on_delete_set_columns().len() == fk.columns.len()
                && child_tuples.iter().any(|tuple| {
                    fk.columns.iter().zip(tuple).all(|(c, value)| {
                        *value == default_literal_for(database, child_table, &crate::core::rql::collation::base_of_key(c))
                    })
                })
                && e.contains("violates foreign key constraint");
            return Err(if default_gone { parent_violation(parent_table, fk, child_table) } else { e });
        }
    }
    // As of now, past this transaction's snapshot: a child committed while
    // the tuple's lock was waited for is refused, never left an orphan.
    if referenced_by_child(database, child_table, fk, &child_tuples, tx).await? {
        return Err(match fk.on_delete {
            // The declared default is itself one of the deleted tuples.
            ReferentialAction::SetDefault => parent_violation(parent_table, fk, child_table),
            _ => serialization_failure(parent_table, fk, child_table),
        });
    }
    Ok(())
}

/// Runs a foreign key's action `statement` on `child_table` in `tx`, one
/// level below the statement that led to it.
async fn run_action(
    database: &Arc<Database>,
    fk: &ForeignKey,
    child_table: &str,
    statement: &str,
    depth: usize,
    tx: TxId,
) -> Result<(), String> {
    let Some(purpose) = recognize_query_purpose(statement) else {
        return Err(format!("could not build the action for \"{}\"", fk.name));
    };
    // As the key's, not the role's: it needs no right to the child.
    let action = execute_with_context_boxed(purpose, database.clone(), depth + 1, tx);
    let response = crate::core::rights::engine_step(crate::core::rights::Step::ForeignKey, action).await;
    if response.first() == Some(&3) {
        let message = String::from_utf8_lossy(&response[1..]).to_string();
        return Err(format!("foreign key \"{}\" action on \"{}\" failed: {}", fk.name, child_table, message));
    }
    Ok(())
}

/// What the one-column path reports for a child row an action could not
/// see: committed after the statement's snapshot (40001).
fn serialization_failure(parent_table: &str, fk: &ForeignKey, child_table: &str) -> String {
    format!(
        "could not serialize access: a row of \"{}\" referencing \"{}\" was committed after this transaction's \
         snapshot, so foreign key \"{}\" could not act on it",
        child_table, parent_table, fk.name
    )
}

/// The old tuples of `change` (a composite key's referenced columns moved by
/// an `UPDATE`) no row of `parent_table` holds any more, as of now: what a
/// child can no longer reference. Indexes into `change.old_tuples`, and for
/// each of `change`'s tuples whether its value is gone too ([`values_gone`]).
async fn vanished_tuples_fut(
    database: &Arc<Database>,
    parent_table: &str,
    change: &KeyChange,
    tx: TxId,
) -> Result<(Vec<usize>, Vec<bool>), String> {
    let present: std::collections::HashSet<Vec<u8>> =
        tuples_now(database, parent_table, &change.columns, &change.old_tuples, tx, None, KeySide::Parent)
            .await?
            .iter()
            .map(|cells| lock_key(cells))
            .collect();
    let gone = values_gone(database, parent_table, change, &present);
    Ok(((0..change.old_stored.len()).filter(|i| !present.contains(&change.old_stored[*i])).collect(), gone))
}

/// For each of the `moved` tuples of `change`, the place among them of the
/// tuple it moves to (`cascade_order`).
fn places_of_new(change: &KeyChange, moved: &[(usize, Vec<String>)]) -> Vec<Option<usize>> {
    let places: std::collections::HashMap<&[String], usize> =
        moved.iter().enumerate().map(|(at, (i, _))| (change.old_tuples[*i].as_slice(), at)).collect();
    moved
        .iter()
        .map(|(i, _)| {
            let new: Option<Vec<String>> = change.new_tuples[*i].iter().cloned().collect();
            new.and_then(|new| places.get(new.as_slice()).copied())
        })
        .collect()
}

/// `ON UPDATE` of composite key `fk` (on `child_table`) once the `UPDATE`
/// of `parent_table` has written, for the old tuples no parent row holds
/// now: `NO ACTION` refuses while a child references one (`RESTRICT` of a
/// table onto itself, put off by `lock_keys_before_update`, every moved
/// tuple); `CASCADE` moves each child's tuple to its parent's new one, all
/// pairs in one statement (`CASE`), so pairs that chain are applied to the
/// children as they were; `SET NULL` and `SET DEFAULT` set every key column.
/// Afterwards anything still referencing a vanished tuple is refused.
async fn on_update_fut(
    database: &Arc<Database>,
    parent_table: &str,
    child_table: &str,
    fk: &ForeignKey,
    change: &KeyChange,
    depth: usize,
    tx: TxId,
) -> Result<(), String> {
    use crate::core::rql::foreign_key::ReferentialAction;
    let restrict_self = fk.on_update == ReferentialAction::Restrict
        && crate::core::rql::declared_partitions::onto_itself(database, child_table, fk);
    let (mut vanished, gone): (Vec<usize>, Vec<bool>) = if restrict_self {
        ((0..change.old_stored.len()).collect(), vec![true; change.old_stored.len()])
    } else {
        vanished_tuples(database, &fk.parent_table, change, tx).await.map_err(|e| {
            format!("foreign key \"{}\" could not be checked: {}", fk.name, e)
        })?
    };
    match fk.on_update {
        // A tuple still held in another spelling (1.0 set to 1.00) leaves no
        // child without a parent.
        ReferentialAction::NoAction => vanished.retain(|i| gone[*i]),
        ReferentialAction::Restrict => {}
        // An action still runs for it, as PostgreSQL's does, and for one
        // another row of the parent has taken: the children follow the row
        // they referenced.
        _ => vanished = (0..change.old_stored.len()).collect(),
    }
    if vanished.is_empty() {
        return Ok(());
    }
    let old: Vec<Vec<String>> = vanished.iter().map(|i| change.old_tuples[*i].clone()).collect();
    // (index into `change`, the old tuple at the child's types), for each
    // old tuple some child value can equal.
    let moved: Vec<(usize, Vec<String>)> = parent_tuples_for_child(database, child_table, fk, &old)
        .into_iter()
        .zip(&vanished)
        .filter_map(|(child, i)| child.map(|t| (*i, t)))
        .collect();
    if moved.is_empty() {
        return Ok(());
    }
    let child_old: Vec<Vec<String>> = moved.iter().filter(|(i, _)| gone[*i]).map(|(_, t)| t.clone()).collect();
    if !fk.on_update.blocks()
        && crate::core::rql::triggers::is_holding()
        && Box::pin(crate::core::rql::triggers::holds(
            database,
            child_table,
            crate::core::rql::triggers::Event::Update,
            tx,
        ))
        .await?
    {
        let (child, columns) = held_names(child_table, &fk.columns);
        // As the one-column path: a CASE would compare a column with a
        // case-insensitive collation by its bytes.
        if fk.on_update == ReferentialAction::Cascade && fk.columns.iter().any(|c| keyed_by_companion(c)) {
            let Some(order) = cascade_order(&places_of_new(change, &moved)) else {
                return Err(keys_change_places(fk, child_table));
            };
            for (i, tuple) in order.into_iter().map(|at| &moved[at]) {
                let set = columns
                    .iter()
                    .zip(&change.written[*i])
                    .map(|(c, value)| format!("{c} = {}", value.as_deref().unwrap_or("NULL")))
                    .collect::<Vec<_>>()
                    .join(", ");
                let predicate = tuple_predicate(&columns, std::slice::from_ref(tuple));
                crate::core::rql::triggers::hold(crate::core::rql::triggers::HeldAction {
                    statement: format!("UPDATE {child} SET {set} WHERE {predicate}"),
                    rows: format!("{child} WHERE {predicate}"),
                    to_default: false,
                    parent: parent_table.to_string(),
                    child: child_table.to_string(),
                    fk: fk.clone(),
                    keys: if gone[*i] { vec![tuple.clone()] } else { Vec::new() },
                });
            }
            return Ok(());
        }
        for chunk in moved.chunks(chunk_for(fk.columns.len())) {
            let tuples: Vec<Vec<String>> = chunk.iter().map(|(_, t)| t.clone()).collect();
            let value = |at: usize| match fk.on_update {
                ReferentialAction::Cascade => {
                    let new_of = |i: usize| change.written[i][at].clone().unwrap_or_else(|| "NULL".to_string());
                    match chunk {
                        [(i, _)] => new_of(*i),
                        _ => {
                            let whens: String = chunk
                                .iter()
                                .map(|(i, tuple)| {
                                    format!(" WHEN {} THEN {}", tuple_predicate(&columns, std::slice::from_ref(tuple)), new_of(*i))
                                })
                                .collect();
                            format!("CASE{whens} ELSE {} END", columns[at])
                        }
                    }
                }
                ReferentialAction::SetNull => "NULL".to_string(),
                _ => "DEFAULT".to_string(),
            };
            let set = columns.iter().enumerate().map(|(at, c)| format!("{c} = {}", value(at))).collect::<Vec<_>>().join(", ");
            crate::core::rql::triggers::hold(crate::core::rql::triggers::HeldAction {
                statement: format!("UPDATE {child} SET {set} WHERE {}", tuple_predicate(&columns, &tuples)),
                rows: format!("{child} WHERE {}", tuple_predicate(&columns, &tuples)),
                to_default: fk.on_update == ReferentialAction::SetDefault,
                parent: parent_table.to_string(),
                child: child_table.to_string(),
                fk: fk.clone(),
                // A key still held in another spelling is not gone.
                keys: chunk.iter().filter(|(i, _)| gone[*i]).map(|(_, t)| t.clone()).collect(),
            });
        }
        return Ok(());
    }
    if !fk.on_update.blocks() {
        let mut moved = moved;
        // In several statements, a tuple moved by one is not to be moved
        // again by the next.
        if fk.on_update == ReferentialAction::Cascade && moved.len() > chunk_for(fk.columns.len()) {
            let Some(order) = cascade_order(&places_of_new(change, &moved)) else {
                return Err(format!(
                    "ON UPDATE CASCADE of foreign key \"{}\" is not supported for this many keys that change places",
                    fk.name
                ));
            };
            moved = order.into_iter().map(|at| moved[at].clone()).collect();
        }
        for chunk in moved.chunks(chunk_for(fk.columns.len())) {
            let tuples: Vec<Vec<String>> = chunk.iter().map(|(_, t)| t.clone()).collect();
            let predicate = tuple_predicate(&fk.columns, &tuples);
            let assignments: Vec<String> = fk
                .columns
                .iter()
                .enumerate()
                .map(|(at, key)| {
                    // Found by its key, written through the column itself.
                    let column = &crate::core::rql::collation::base_of_key(key);
                    let value = match fk.on_update {
                        ReferentialAction::Cascade => {
                            let new_of = |i: usize| change.written[i][at].clone().unwrap_or_else(|| "NULL".to_string());
                            match chunk {
                                [(i, _)] => new_of(*i),
                                _ => {
                                    let mut case = "CASE".to_string();
                                    for (i, tuple) in chunk {
                                        case.push_str(&format!(
                                            " WHEN {} THEN {}",
                                            tuple_predicate(&fk.columns, std::slice::from_ref(tuple)),
                                            new_of(*i)
                                        ));
                                    }
                                    case.push_str(&format!(" ELSE {column} END"));
                                    case
                                }
                            }
                        }
                        ReferentialAction::SetNull => "NULL".to_string(),
                        _ => default_literal_for(database, child_table, column),
                    };
                    format!("{column} = {value}")
                })
                .collect();
            let statement = format!("UPDATE {child_table} SET {} WHERE {predicate}", assignments.join(", "));
            run_action(database, fk, child_table, &statement, depth, tx).await?;
        }
    }
    if fk.on_update.blocks() {
        return refuse_referenced(database, parent_table, fk, child_table, fk.on_update, &child_old, tx).await;
    }
    if !child_old.is_empty() && referenced_by_child(database, child_table, fk, &child_old, tx).await? {
        return Err(match fk.on_update {
            ReferentialAction::Cascade | ReferentialAction::SetNull => {
                serialization_failure(parent_table, fk, child_table)
            }
            _ => parent_violation(parent_table, fk, child_table),
        });
    }
    Ok(())
}

/// `ON UPDATE RESTRICT` of composite key `fk` (on another table), before the
/// `UPDATE` writes: refused at once when a child references a moved tuple.
async fn restrict_update_fut(
    database: &Arc<Database>,
    parent_table: &str,
    child_table: &str,
    fk: &ForeignKey,
    change: &KeyChange,
    tx: TxId,
) -> Result<(), String> {
    let child_old: Vec<Vec<String>> =
        parent_tuples_for_child(database, child_table, fk, &change.old_tuples).into_iter().flatten().collect();
    refuse_referenced(database, parent_table, fk, child_table, fk.on_update, &child_old, tx).await
}

/// A written cell of key column `field` as a literal: by the column's
/// declared type, or, for an expression's result still in the type it
/// computed in (`a + 1` over an INT is a BIGINT, which the write narrows),
/// by that type, as `check_foreign_keys_for_update` renders one.
fn written_literal(
    field: &crate::core::row::schema::SchemaField,
    ty: &crate::core::db_type::DbType,
    bytes: &[u8],
) -> Result<String, String> {
    if *ty == field.db_type {
        return key_literal(field, bytes);
    }
    crate::core::rql::subquery::value_to_literal(ty, bytes)
        .or_else(|| key_literal(field, bytes).ok())
        .ok_or_else(|| format!("the new value of \"{}\" is unrepresentable", field.name))
}

/// The child side of an `UPDATE` that assigns a column of a composite key,
/// once the rows are written: each written row's new tuple, from `written`
/// (`Table::returning_image`: the rows with their computed assignments)
/// with the statement's constant assignments `constants` laid over them, is
/// checked as an insert's would be. A violation fails the statement, whose
/// abort takes the rows back (the write ran under the statement's snapshot,
/// so none was overwritten in place).
///
/// A row that has the key it had is not checked, as in PostgreSQL: its parent
/// may be gone. `written` holds a constant's column as it was, and
/// `after.kept` says it of the computed ones.
async fn check_written_rows_fut(
    database: &Arc<Database>,
    table_name: &str,
    after: &KeysAfterWrite,
    written: &[crate::core::row::row::Row],
    tx: TxId,
) -> Result<(), String> {
    let Some(view) = database.schema_view(table_name) else {
        return Err(format!("relation \"{table_name}\" does not exist"));
    };
    let schema = std::sync::Arc::new(view.schema().clone());
    drop(view);
    let constants = &after.constants;
    for (fk, kept) in after.composite.iter().zip(&after.kept) {
        let fields = key_fields(&schema.fields, &fk.columns, table_name)?;
        let flags: Vec<Option<crate::core::row::schema::SchemaField>> = fields
            .iter()
            .map(|f| crate::core::rql::nullable::flag_field(&f.name, &schema.fields).cloned())
            .collect();
        let mut seen = std::collections::HashSet::new();
        for row in written {
            let mut values = Vec::with_capacity(fields.len());
            let mut same = true;
            for (field, flag) in fields.iter().zip(&flags) {
                let constant = |write_order: u64| constants.iter().find(|c| u64::from(c.write_order) == write_order);
                let null_constant = flag
                    .as_ref()
                    .and_then(|f| constant(f.write_order))
                    .map(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()));
                let value = match (constant(field.write_order), null_constant) {
                    (_, Some(true)) => None,
                    (Some(c), _) if c.column_type != crate::core::db_type::DbType::NULL => {
                        Some(written_literal(field, &c.column_type, c.data.into_slice())?)
                    }
                    (Some(_), _) => None,
                    (None, Some(false)) | (None, None) => {
                        let cell = |write_order: u64| row.columns.iter().find(|c| u64::from(c.schema_id) == write_order);
                        let is_null = null_constant.is_none()
                            && flag.as_ref().is_some_and(|f| {
                                cell(f.write_order).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0)
                            });
                        match cell(field.write_order) {
                            Some(c) if !is_null && c.column_type != crate::core::db_type::DbType::NULL => {
                                Some(written_literal(field, &c.column_type, c.data.into_slice())?)
                            }
                            Some(_) => None,
                            None => {
                                return Err(format!(
                                    "the foreign key \"{}\" could not be checked: the written row does not carry \
                                     column \"{}\"",
                                    fk.name, field.name
                                ));
                            }
                        }
                    }
                };
                if constant(field.write_order).is_some() || null_constant.is_some() {
                    let cell = |write_order: u64| row.columns.iter().find(|c| u64::from(c.schema_id) == write_order);
                    let was_null = flag.as_ref().is_some_and(|f| {
                        cell(f.write_order).is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()))
                    });
                    let was = match cell(field.write_order) {
                        Some(c) if !was_null && c.column_type != crate::core::db_type::DbType::NULL => {
                            Some(written_literal(field, &c.column_type, c.data.into_slice())?)
                        }
                        _ => None,
                    };
                    same &= was == value;
                }
                values.push(value.unwrap_or_else(|| "NULL".to_string()));
            }
            let rewritten = fields.iter().any(|f| after.rewritten.contains(&(f.write_order as u32)));
            let unchanged = if rewritten { kept.contains(&values) } else { same };
            if unchanged {
                continue;
            }
            // A deferred key waits for COMMIT.
            if fk.deferral.deferrable() && crate::core::rql::deferred_constraints::defer(database, tx, table_name, fk) {
                break;
            }
            if seen.insert(values.clone()) {
                check_child_row(database, Some(&schema), table_name, fk, &values, tx).await?;
            }
        }
    }
    Ok(())
}

/// [`tuples_now_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn tuples_now<'a>(
    database: &'a Arc<Database>,
    table_name: &'a str,
    columns: &'a [String],
    tuples: &'a [Vec<String>],
    tx: TxId,
    limit: Option<u64>,
    side: KeySide,
) -> Boxed<'a, Result<Vec<Vec<Vec<u8>>>, String>> {
    Box::pin(tuples_now_fut(database, table_name, columns, tuples, tx, limit, side))
}

/// [`tuples_as_of_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn tuples_as_of<'a>(
    target: &'a crate::core::database::Relation,
    columns: &'a [String],
    where_clause: &'a str,
    query_row_fetch: &'a crate::core::row::row::RowFetch,
    visibility: &'a crate::core::mvcc::Visibility,
    tx: TxId,
) -> Boxed<'a, Result<Vec<(Vec<u8>, Vec<String>)>, String>> {
    Box::pin(tuples_as_of_fut(target, columns, where_clause, query_row_fetch, visibility, tx))
}

/// [`check_child_row_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn check_child_row<'a>(
    database: &'a Arc<Database>,
    schema: Option<&'a crate::core::row::schema::TableSchema>,
    table_name: &'a str,
    fk: &'a ForeignKey,
    values: &'a [String],
    tx: TxId,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(check_child_row_fut(database, schema, table_name, fk, values, tx))
}

/// [`referenced_by_child_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn referenced_by_child<'a>(
    database: &'a Arc<Database>,
    child_table: &'a str,
    fk: &'a ForeignKey,
    tuples: &'a [Vec<String>],
    tx: TxId,
) -> Boxed<'a, Result<bool, String>> {
    Box::pin(referenced_by_child_fut(database, child_table, fk, tuples, tx))
}

/// [`on_delete_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn on_delete<'a>(
    database: &'a Arc<Database>,
    parent_table: &'a str,
    child_table: &'a str,
    fk: &'a ForeignKey,
    child_tuples: Vec<Vec<String>>,
    depth: usize,
    tx: TxId,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(on_delete_fut(database, parent_table, child_table, fk, child_tuples, depth, tx))
}

/// [`vanished_tuples_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn vanished_tuples<'a>(
    database: &'a Arc<Database>,
    parent_table: &'a str,
    change: &'a KeyChange,
    tx: TxId,
) -> Boxed<'a, Result<(Vec<usize>, Vec<bool>), String>> {
    Box::pin(vanished_tuples_fut(database, parent_table, change, tx))
}

/// [`on_update_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn on_update<'a>(
    database: &'a Arc<Database>,
    parent_table: &'a str,
    child_table: &'a str,
    fk: &'a ForeignKey,
    change: &'a KeyChange,
    depth: usize,
    tx: TxId,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(on_update_fut(database, parent_table, child_table, fk, change, depth, tx))
}

/// [`restrict_update_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn restrict_update<'a>(
    database: &'a Arc<Database>,
    parent_table: &'a str,
    child_table: &'a str,
    fk: &'a ForeignKey,
    change: &'a KeyChange,
    tx: TxId,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(restrict_update_fut(database, parent_table, child_table, fk, change, tx))
}

/// [`check_written_rows_fut`], boxed where it is made, so a caller's frame never holds
/// the future (a debug build's executor frames are near their stack limit).
#[inline(never)]
pub(super) fn check_written_rows<'a>(
    database: &'a Arc<Database>,
    table_name: &'a str,
    after: &'a KeysAfterWrite,
    written: &'a [crate::core::row::row::Row],
    tx: TxId,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(check_written_rows_fut(database, table_name, after, written, tx))
}
